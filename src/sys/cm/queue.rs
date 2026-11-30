//! RDMA-CM connection management for an application-owned verbs QP.
use super::*;
use crate::{ConnectionParams, Link, QueuePair, queue::QueueData};

impl CmListener {
    /// Accept one connection on an existing INIT QP on the resolved device and port.
    /// The listener may be dropped after acceptance. The QP retains its own CM id.
    pub fn accept_queue(&mut self, queue: &mut QueuePair) -> RdmaResult<()> {
        queue.unconnected()?;
        queue.establish_cm(self.request()?, true)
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

    fn check_route(&self, data: &QueueData) -> RdmaResult<()> {
        let (api, ctx, _) = data.domain.native()?;
        let port = data.domain.port;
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

    pub(crate) fn establish_queue(
        &self,
        data: &mut QueueData,
        mut local: ConnectionParams,
        passive: bool,
    ) -> RdmaResult<(ConnectionParams, ConnectionParams)> {
        self.check_route(data)?;
        let raw = self.id.0.as_ptr();
        let qp = data.qp.ok_or(Error::Closed)?;
        let mut params = ffi::rdma_conn_param {
            qp_num: local.qpn,
            srq: u8::from(data.srq.is_some()),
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
        // SAFETY: the synchronous id owns this event up to its next CM operation.
        let event = unsafe { self.id.0.as_ref().event.as_ref() }
            .ok_or(Error::Invalid("missing CM connection event"))?;
        let expected = if passive {
            ffi::RDMA_CM_EVENT_CONNECT_REQUEST
        } else {
            ffi::RDMA_CM_EVENT_CONNECT_RESPONSE
        };
        if event.event != expected || event.status != 0 {
            return Err(Error::Invalid("unexpected CM connection event"));
        }
        // SAFETY: the checked RC event discriminant selects the connection parameters.
        let conn = unsafe { event.param.conn };
        // CM event depths are reported from the local endpoint's perspective.
        params.initiator_depth = params.initiator_depth.min(conn.initiator_depth);
        params.responder_resources = params.responder_resources.min(conn.responder_resources);

        let (mut init, mask) = self.attributes(ffi::IBV_QPS_INIT)?;
        init.qp_access_flags = RC_READ_WRITE
            | if data.atomics {
                ffi::IBV_ACCESS_REMOTE_ATOMIC
            } else {
                0
            };
        data.api.modify(
            qp,
            init,
            mask | ffi::IBV_QP_ACCESS_FLAGS,
            "ibv_modify_qp CM INIT",
        )?;

        let (mut rtr, mut mask) = self.attributes(ffi::IBV_QPS_RTR)?;
        let global = rtr.ah_attr.is_global != 0;
        if rtr.ah_attr.port_num != data.domain.port.number
            || (global && rtr.ah_attr.grh.sgid_index != data.domain.port.gid_index)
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
        data.entering_rtr();
        data.api.modify(qp, rtr, mask, "ibv_modify_qp CM RTR")?;
        let (mut rts, mask) = self.attributes(ffi::IBV_QPS_RTS)?;
        rts.max_rd_atomic = params.initiator_depth;
        local.psn = rts.sq_psn;
        local.initiator_depth = params.initiator_depth;
        local.responder_depth = params.responder_resources;
        local.mtu = peer.mtu;
        local.validate(local.link)?;
        data.api.modify(qp, rts, mask, "ibv_modify_qp CM RTS")?;
        if passive {
            // SAFETY: the QP is RTS, params references our external QPN, and the request is live.
            cm_check("rdma_accept", unsafe {
                (self.api.accept)(raw, &mut params)
            })?;
        } else {
            // SAFETY: an active external QP must send RTU after installing the response's path.
            cm_check("rdma_establish", unsafe { (self.api.establish)(raw) })?;
        }
        Ok((local, peer))
    }
}
