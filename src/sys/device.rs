//! Adapted from OrbiTE's sys/device.rs. Open the selected device before releasing the list.
use super::*;
use crate::{DeviceCapabilities, Link, Port};

pub(crate) type Context = Handle<ffi::ibv_context>;
pub(crate) type Pd = Handle<ffi::ibv_pd>;

impl Native {
    pub(crate) fn open(&self, name: &OsStr) -> RdmaResult<Context> {
        let list = self.list().map_err(Error::DeviceList)?;
        for entry in list.entries() {
            let (device, found) = entry.map_err(Error::DeviceList)?;
            if name == found {
                return handle(
                    // SAFETY: the list retains this device through open, which acquires its own reference.
                    unsafe { (self.ibv_open_device)(device.as_ptr()) },
                    "ibv_open_device",
                );
            }
        }
        Err(Error::DeviceNotFound(name.to_owned()))
    }
    pub(crate) fn caps(&self, ctx: Context) -> RdmaResult<DeviceCapabilities> {
        let mut attr = ffi::ibv_device_attr::default();
        // SAFETY: the context is live; attr is writable at the system-header size.
        check("ibv_query_device", unsafe {
            (self.ibv_query_device)(ctx.0.as_ptr(), &mut attr)
        })?;
        let depth = |v: i32| v.clamp(0, i32::from(u8::MAX)) as u8;
        Ok(DeviceCapabilities {
            physical_ports: attr.phys_port_cnt,
            max_qp_wr: attr.max_qp_wr.max(0) as u32,
            max_sge: attr.max_sge.max(0) as u32,
            max_read_sge: attr.max_sge_rd.max(0) as u32,
            max_srq_wr: attr.max_srq_wr.max(0) as u32,
            remote_atomics: attr.atomic_cap != ffi::IBV_ATOMIC_NONE,
            max_cq_entries: attr.max_cqe.max(0) as u32,
            max_initiator_depth: depth(attr.max_qp_init_rd_atom),
            max_responder_depth: depth(attr.max_qp_rd_atom),
            type_2b_windows: attr.device_cap_flags & ffi::IBV_DEVICE_MEM_WINDOW_TYPE_2B != 0,
        })
    }
    pub(crate) fn port(&self, ctx: Context, number: u8, index: u8) -> RdmaResult<Port> {
        let mut attr = ffi::ibv_port_attr::default();
        // SAFETY: the owner retains the provider and context throughout the query.
        check("ibv_query_port", unsafe {
            port::query(ctx.0.as_ptr(), number, &mut attr, Some(self.ibv_query_port))
        })?;
        if attr.state != ffi::IBV_PORT_ACTIVE || !(1..=5).contains(&attr.active_mtu) {
            return Err(Error::Invalid("inactive port or MTU"));
        }
        if i32::from(index) >= attr.gid_tbl_len {
            return Err(Error::Invalid("GID index"));
        }
        let mut gid = ffi::ibv_gid::default();
        // SAFETY: the device owns this port and the caller provides an entire writable GID.
        check("ibv_query_gid", unsafe {
            (self.ibv_query_gid)(ctx.0.as_ptr(), number, i32::from(index), &mut gid)
        })?;
        let mut entry = ffi::ibv_gid_entry::default();
        // SAFETY: this is rdma-core's size-aware exported query, using the build header's layout.
        check("ibv_query_gid_ex", unsafe {
            (self._ibv_query_gid_ex)(
                ctx.0.as_ptr(),
                number.into(),
                index.into(),
                &mut entry,
                0,
                size_of_val(&entry),
            )
        })?;
        // SAFETY: both queries initialized the 16 raw address bytes.
        let (gid, verified) = unsafe { (gid.raw, entry.gid.raw) };
        let link = match (u32::from(attr.link_layer), entry.gid_type) {
            (ffi::IBV_LINK_LAYER_INFINIBAND, ffi::IBV_GID_TYPE_IB) => Link::InfiniBand,
            (ffi::IBV_LINK_LAYER_ETHERNET, ffi::IBV_GID_TYPE_ROCE_V1) => Link::RoceV1,
            (ffi::IBV_LINK_LAYER_ETHERNET, ffi::IBV_GID_TYPE_ROCE_V2) => Link::RoceV2,
            _ => return Err(Error::Unsupported("port link and GID type")),
        };
        if entry.gid_index != u32::from(index)
            || entry.port_num != u32::from(number)
            || gid != verified
            || gid == [0; 16]
            || gid[0] == 0xff
            || (link == Link::InfiniBand && attr.lid == 0)
        {
            return Err(Error::Invalid("selected port address"));
        }
        Ok(Port {
            number,
            gid_index: index,
            gid,
            link,
            lid: attr.lid,
            mtu: attr.active_mtu as u8,
        })
    }
    pub(crate) fn pd(&self, ctx: Context) -> RdmaResult<Pd> {
        handle(
            // SAFETY: the domain will retain ctx for the entire lifetime of the new PD.
            unsafe { (self.ibv_alloc_pd)(ctx.0.as_ptr()) },
            "ibv_alloc_pd",
        )
    }

    pub(crate) fn async_fd(ctx: Context) -> RdmaResult<std::os::fd::RawFd> {
        // SAFETY: the owning context remains live while inspecting its async_fd.
        let fd = unsafe { (*ctx.0.as_ptr()).async_fd };
        if fd < 0 {
            return Err(Error::Invalid("async event fd"));
        }
        // SAFETY: setting O_NONBLOCK on the context's async_fd is standard verbs practice.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 {
            return Err(Error::Native {
                operation: "async event fcntl F_GETFL",
                code: io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EIO),
            });
        }
        if flags & libc::O_NONBLOCK == 0 {
            // SAFETY: preserve existing flags on the live async_fd.
            if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
                return Err(Error::Native {
                    operation: "async event fcntl F_SETFL",
                    code: io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EIO),
                });
            }
        }
        Ok(fd)
    }

    pub(crate) fn poll_async_event(&self, ctx: Context) -> RdmaResult<Option<(u32, u8)>> {
        let _ = Self::async_fd(ctx)?;
        let mut event = ffi::ibv_async_event::default();
        // SAFETY: ctx is live and event is writable; we acknowledge immediately on success.
        let rc = unsafe { (self.ibv_get_async_event)(ctx.0.as_ptr(), &mut event) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                return Ok(None);
            }
            return Err(Error::Native {
                operation: "ibv_get_async_event",
                code: err.raw_os_error().unwrap_or(libc::EIO),
            });
        }
        let kind = event.event_type;
        // SAFETY: port_num is a small integer union member valid for port-scoped events;
        // for device/QP events we read zero-initialized or union bytes safely as u8.
        let port = unsafe { event.element.port_num }.clamp(0, 255) as u8;
        // SAFETY: acknowledge the exact event obtained above.
        unsafe { (self.ibv_ack_async_event)(&mut event) };
        Ok(Some((kind, port)))
    }

    pub(crate) fn query_port_attributes(
        &self,
        ctx: Context,
        port: u8,
    ) -> RdmaResult<crate::PortAttributes> {
        let mut a = ffi::ibv_port_attr::default();
        // SAFETY: the owner retains the provider and context throughout the query.
        check("ibv_query_port", unsafe {
            port::query(ctx.0.as_ptr(), port, &mut a, Some(self.ibv_query_port))
        })?;
        let active_speed = u32::from(a.active_speed);
        #[cfg(orbit_active_speed_ex)]
        let active_speed = if a.active_speed_ex != 0 {
            a.active_speed_ex
        } else {
            active_speed
        };
        Ok(crate::PortAttributes {
            state: a.state,
            active_mtu: a.active_mtu,
            gid_tbl_len: a.gid_tbl_len,
            active_speed,
            lid: a.lid,
            link_layer: a.link_layer,
            active_width: a.active_width,
        })
    }

    pub(crate) fn query_port_speed(&self, ctx: Context, port: u8) -> RdmaResult<Option<u64>> {
        let Some(query) = self.port_speed else {
            return Ok(None);
        };
        let mut speed = 0u64;
        // SAFETY: the retained context and port are passed to the loaded ABI with writable u64 output.
        let code = unsafe { query(ctx.0.as_ptr(), u32::from(port), &mut speed) };
        if code != 0 {
            return Err(Error::Native {
                operation: "ibv_query_port_speed",
                code,
            });
        }
        // The native result is in 100 Mb/s units.
        speed.checked_mul(100).map(Some).ok_or(Error::Native {
            operation: "ibv_query_port_speed overflow",
            code: libc::EOVERFLOW,
        })
    }
}
