//! RDMA-CM connection management for an application-owned core RC QP.
use super::*;
use crate::core::device::PdInner;
use crate::core::qp::{Init, Qp as CoreQp, Rts};
use crate::{ConnectionParams, Link};

impl CmListener {
    /// Accept one connection on an existing `Init` core QP on the resolved device and port.
    ///
    /// The listener may be dropped after acceptance. The returned `Rts` QP retains its CM id.
    pub fn accept_qp<T>(&mut self, qp: CoreQp<Init, T>) -> RdmaResult<CoreQp<Rts, T>> {
        qp.establish_cm(self.request()?, true)
    }
}

impl Endpoint {
    fn attributes(&self, state: u32) -> RdmaResult<(ffi::ibv_qp_attr, u32)> {
        let mut attr = ffi::ibv_qp_attr {
            qp_state: state,
            ..Default::default()
        };
        let mut mask = 0;
        // SAFETY: the connected or requested id is live and both outputs are writable.
        cm_check("rdma_init_qp_attr", unsafe {
            (self.api.qp_attr)(self.id.0.as_ptr(), &mut attr, &mut mask)
        })?;
        Ok((attr, mask as u32))
    }

    fn check_route(&self, pd: &PdInner) -> RdmaResult<()> {
        let (api, ctx, _) = pd.native()?;
        let port = pd.port;
        // SAFETY: both contexts and their devices live until the endpoint and queue retire.
        let same_device = unsafe {
            let id = self.id.0.as_ref();
            let resolved = id
                .verbs
                .as_ref()
                .ok_or(Error::Invalid("unresolved CM route"))?;
            let name = |dev| {
                NonNull::new((api.ibv_get_device_name)(dev).cast_mut())
                    .map(|p| CStr::from_ptr(p.as_ptr()))
            };
            let wanted = name(ctx.0.as_ref().device).ok_or(Error::Invalid("verbs device name"))?;
            id.qp.is_null() && id.port_num == port.number && name(resolved.device) == Some(wanted)
        };
        if !same_device || api.port(ctx, port.number, port.gid_index)? != port {
            return Err(Error::Invalid(
                "CM route does not match the selected device and port",
            ));
        }
        Ok(())
    }

    pub(crate) fn establish_core_qp(
        &self,
        pd: &PdInner,
        qp: Qp,
        has_srq: bool,
        atomics: bool,
        mut local: ConnectionParams,
        passive: bool,
    ) -> RdmaResult<(ConnectionParams, ConnectionParams)> {
        self.check_route(pd)?;
        let (api, _, _) = pd.native()?;
        let raw = self.id.0.as_ptr();
        let mut params = ffi::rdma_conn_param {
            qp_num: local.qpn,
            srq: u8::from(has_srq),
            initiator_depth: local.initiator_depth,
            responder_resources: local.responder_depth,
            retry_count: 7,
            rnr_retry_count: 7,
            ..Default::default()
        };
        if !passive {
            // SAFETY: external-QP CM uses our live QPN and never owns or destroys the QP.
            cm_check("rdma_connect", unsafe {
                (self.api.connect)(raw, &mut params)
            })?;
        }
        let expected = if passive {
            ffi::RDMA_CM_EVENT_CONNECT_REQUEST
        } else {
            ffi::RDMA_CM_EVENT_CONNECT_RESPONSE
        };
        let event = self.event(expected)?;
        // SAFETY: the checked RC event discriminant selects the connection parameters.
        let conn = unsafe { event.param.conn };
        params.initiator_depth = params.initiator_depth.min(conn.initiator_depth);
        params.responder_resources = params.responder_resources.min(conn.responder_resources);

        let (mut init, mask) = self.attributes(ffi::IBV_QPS_INIT)?;
        init.qp_access_flags = RC_READ_WRITE
            | if atomics {
                ffi::IBV_ACCESS_REMOTE_ATOMIC
            } else {
                0
            };
        api.modify(
            qp,
            init,
            mask | ffi::IBV_QP_ACCESS_FLAGS,
            "ibv_modify_qp CM INIT",
        )?;

        let (mut rtr, mut mask) = self.attributes(ffi::IBV_QPS_RTR)?;
        let global = rtr.ah_attr.is_global != 0;
        if rtr.ah_attr.port_num != pd.port.number
            || (global && rtr.ah_attr.grh.sgid_index != pd.port.gid_index)
            || (!global && local.link != Link::InfiniBand)
        {
            return Err(Error::Invalid("CM route does not match the selected GID"));
        }
        if local.link == Link::InfiniBand {
            // rdma-core ucma_modify_qp_rtr strips obsolete RoCE-only kernel mask bits on IB.
            mask &= !0xe00000;
        }
        rtr.max_dest_rd_atomic = params.responder_resources;
        let peer = ConnectionParams {
            qpn: rtr.dest_qp_num,
            psn: rtr.rq_psn,
            link: local.link,
            lid: rtr.ah_attr.dlid,
            gid: if global {
                // SAFETY: the kernel populated the complete address vector for this RTR transition.
                unsafe { rtr.ah_attr.grh.dgid.raw }
            } else {
                [0; 16]
            },
            mtu: u8::try_from(rtr.path_mtu).map_err(|_| Error::Invalid("CM path MTU"))?,
            initiator_depth: params.responder_resources,
            responder_depth: params.initiator_depth,
        };
        peer.validate(local.link)?;
        api.modify(qp, rtr, mask, "ibv_modify_qp CM RTR")?;
        let (mut rts, mask) = self.attributes(ffi::IBV_QPS_RTS)?;
        rts.max_rd_atomic = params.initiator_depth;
        local.psn = rts.sq_psn;
        local.initiator_depth = params.initiator_depth;
        local.responder_depth = params.responder_resources;
        local.mtu = peer.mtu;
        local.validate(local.link)?;
        api.modify(qp, rts, mask, "ibv_modify_qp CM RTS")?;
        if passive {
            // SAFETY: the QP is RTS, params references our external QPN, and the request is live.
            cm_check("rdma_accept", unsafe {
                (self.api.accept)(raw, &mut params)
            })?;
            self.event(ffi::RDMA_CM_EVENT_ESTABLISHED)?;
        } else {
            // SAFETY: an active external QP must send RTU after installing the response's path.
            cm_check("rdma_establish", unsafe { (self.api.establish)(raw) })?;
        }
        Ok((local, peer))
    }
}
