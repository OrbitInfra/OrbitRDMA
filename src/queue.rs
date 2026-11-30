//! Each RC QP owns one private CQ and completion channel.
pub(crate) mod group;
use crate::device::{Charge, Domain, Permit};
use crate::resource::{Cleanup, Fault, Owner, Result};
use crate::{Device, Error, Link, sys};
use std::sync::Arc;

/// Requested queue capacities, initial 24-bit packet sequence number and RDMA read depth.
#[derive(Debug, Clone, Copy)]
pub struct QueueConfig {
    /// Maximum ordered SEND/WRITE group per post. READ and RECV each get a receipt.
    pub signal_interval: u32,
    pub send_depth: u32,
    pub receive_depth: u32,
    pub psn: u32,
    pub read_depth: u8,
}
impl QueueConfig {
    pub fn new(psn: u32) -> Self {
        Self {
            signal_interval: 1,
            send_depth: 16,
            receive_depth: 16,
            psn,
            read_depth: 1,
        }
    }
}
/// Optional verbs requested when creating an RC queue. Creation fails if the provider
/// cannot grant the requested minima. Existing constructors request one SGE and zero inline bytes.
#[non_exhaustive]
#[derive(Clone, Copy, Debug)]
pub struct QueueOptions {
    /// Minimum send and receive scatter/gather entries per request.
    pub max_sge: u32,
    /// Minimum bytes that can be copied into one SEND work request.
    pub max_inline_data: u32,
    /// Enable remote atomic access on this QP when the device supports it.
    pub remote_atomics: bool,
}
impl QueueOptions {
    pub fn with_inline_data(mut self, minimum_bytes: u32) -> Self {
        self.max_inline_data = minimum_bytes;
        self
    }
}
impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            max_sge: 1,
            max_inline_data: 0,
            remote_atomics: false,
        }
    }
}

/// Actual capacities returned by the provider after QP creation. Software admission
/// still enforces the requested queue depths and the protection-domain budgets.
#[non_exhaustive]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct QueueCapabilities {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    pub max_inline_data: u32,
}
/// Exchange these fields over the application's existing control channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionParams {
    pub qpn: u32,
    pub psn: u32,
    pub link: Link,
    pub lid: u16,
    pub gid: [u8; 16],
    pub mtu: u8,
    pub initiator_depth: u8,
    pub responder_depth: u8,
}
impl ConnectionParams {
    pub(crate) fn validate(&self, link: Link) -> Result<()> {
        if self.link != link
            || !(2..=0xff_ffff).contains(&self.qpn)
            || self.psn > 0xff_ffff
            || !(1..=5).contains(&self.mtu)
            || (link != Link::InfiniBand && self.gid == [0; 16])
            || self.gid[0] == 0xff
            || (link == Link::InfiniBand && self.lid == 0)
        {
            return Err(Error::Invalid("RC connection parameters"));
        }
        Ok(())
    }
}
pub(crate) struct QueueData {
    pub domain: Arc<Domain>,
    pub api: &'static sys::Native,
    pub qp: Option<sys::Qp>,
    pub cq: Option<sys::Cq>,
    pub shared_cq: Option<Arc<group::CqOwner>>,
    pub channel: Option<sys::Channel>,
    pub payload: crate::operation::PayloadQueue,
    pub route: Option<sys::shared::DatagramRoute>,
    pub srq: Option<crate::SharedReceiveQueue>,
    // RTR may receive SRQ work even if the following RTS transition fails.
    srq_exposed: bool,
    pub max_sge: u32,
    pub caps: QueueCapabilities,
    pub atomics: bool,
    pub windows: crate::window::Windows,
    #[cfg(feature = "cm")]
    cm: Option<sys::cm::Endpoint>,
    #[cfg(feature = "tokio")]
    pub notifier: Option<crate::operation::notification::Notifier>,
    _permit: Permit,
}
impl QueueData {
    pub(crate) fn entering_rtr(&mut self) {
        self.srq_exposed = self.srq.is_some();
    }
    fn destroy_qp(&mut self) -> std::result::Result<(), Fault> {
        if !self.windows.is_empty() {
            // RESET removes outstanding local WRs, including a delayed or uncertain
            // bind. RXE can reject QP destruction while a type-2 MW is still bound.
            self.api.reset(
                self.qp
                    .ok_or(Fault("reset shared-window QP", libc::EBADF))?,
            )?;
            self.windows.detach()?;
        }
        sys::destroy(&mut self.qp, "ibv_destroy_qp", self.api.ibv_destroy_qp)
    }
}
impl Cleanup for QueueData {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        #[cfg(feature = "tokio")]
        self.notifier.take();
        let srq = self.srq.clone().filter(|_| self.srq_exposed);
        let destroyed = match srq {
            Some(pool) => pool
                .detach(false, || self.destroy_qp())
                .map_err(|_| Fault("detach shared receive queue", libc::EIO))?,
            None => self.destroy_qp(),
        };
        if let Err(fault) = destroyed {
            self.payload.quarantine(fault);
            return Err(fault);
        }
        self.payload.drained();
        if let Some(route) = &mut self.route {
            route.close()?;
        }
        let windows = self.windows.drain();
        if self.shared_cq.is_some() {
            self.cq.take();
        } else {
            sys::destroy(&mut self.cq, "ibv_destroy_cq", self.api.ibv_destroy_cq)?;
        }
        sys::destroy(
            &mut self.channel,
            "ibv_destroy_comp_channel",
            self.api.ibv_destroy_comp_channel,
        )?;
        windows
    }
}

/// A reliable connected queue pair with a dedicated completion queue and channel.
pub struct QueuePair {
    pub(crate) owner: Owner<QueueData>,
    local: ConnectionParams,
    pub(crate) peer: Option<ConnectionParams>,
}
impl Device {
    /// Creates an RC queue pair in INIT. Its PSN comes from the caller's connection policy.
    pub fn queue_pair(&self, config: QueueConfig) -> Result<QueuePair> {
        self.queue_pair_with_sge(config, 1)
    }
    /// Request a per-WR scatter/gather capacity for both send and receive queues.
    pub fn queue_pair_with_sge(&self, config: QueueConfig, max_sge: u32) -> Result<QueuePair> {
        self.queue_pair_with_options(
            config,
            QueueOptions {
                max_sge,
                ..Default::default()
            },
        )
    }
    /// Opt in to standard 64-bit remote atomics on an atomic-capable device.
    pub fn atomic_queue_pair(&self, config: QueueConfig, max_sge: u32) -> Result<QueuePair> {
        self.queue_pair_with_options(
            config,
            QueueOptions {
                max_sge,
                remote_atomics: true,
                ..Default::default()
            },
        )
    }
    pub fn queue_pair_with_srq(
        &self,
        config: QueueConfig,
        max_sge: u32,
        srq: &crate::SharedReceiveQueue,
    ) -> Result<QueuePair> {
        self.create_qp(
            config,
            QueueOptions {
                max_sge,
                ..Default::default()
            },
            Some(srq.clone()),
            None,
            None,
        )
    }
    pub fn queue_pair_with_options(
        &self,
        config: QueueConfig,
        options: QueueOptions,
    ) -> Result<QueuePair> {
        self.create_qp(config, options, None, None, None)
    }
    pub(crate) fn create_qp(
        &self,
        config: QueueConfig,
        options: QueueOptions,
        srq: Option<crate::SharedReceiveQueue>,
        ud_key: Option<u32>,
        shared_cq: Option<Arc<group::CqOwner>>,
    ) -> Result<QueuePair> {
        let domain = self.domain()?;
        let QueueOptions {
            max_sge,
            max_inline_data,
            remote_atomics: atomics,
        } = options;
        let shared = srq.as_ref().map(|s| s.native(domain)).transpose()?;
        let caps = domain.caps;
        if atomics && (!caps.remote_atomics || config.read_depth == 0) {
            return Err(Error::Unsupported("RC atomic operations"));
        }
        if max_sge == 0 || max_sge > caps.max_sge {
            return Err(Error::Unsupported("requested QP scatter/gather limit"));
        }
        let depth = config
            .send_depth
            .checked_add(shared.map_or(config.receive_depth, |(_, depth)| depth))
            .filter(|&v| v <= caps.max_cq_entries)
            .ok_or(Error::Invalid("completion queue depth"))?;
        if config.psn > 0xff_ffff
            || config.send_depth == 0
            || config.receive_depth == 0
            || config.signal_interval == 0
            || config.send_depth.max(config.receive_depth) > caps.max_qp_wr
        {
            return Err(Error::Invalid("RC queue configuration"));
        }
        let (api, ctx, pd) = domain.native()?;
        let port = domain.port;
        if api.port(ctx, port.number, port.gid_index)? != port {
            return Err(Error::Invalid("selected route changed"));
        }
        let mut payload = crate::operation::PayloadQueue::new(config);
        payload.datagram = ud_key.is_some();
        let mut owner = Owner::new(QueueData {
            domain: domain.clone(),
            api,
            qp: None,
            cq: None,
            channel: None,
            shared_cq,
            payload,
            srq,
            srq_exposed: false,
            route: None,
            caps: Default::default(),
            max_sge,
            atomics,
            windows: Default::default(),
            #[cfg(feature = "cm")]
            cm: None,
            #[cfg(feature = "tokio")]
            notifier: None,
            _permit: domain.reserve(Charge::Queue)?,
        });
        let create = (|| {
            let r = owner.get_mut()?;
            let cq = if let Some(shared) = &r.shared_cq {
                let cq = shared.handle()?;
                r.cq = Some(cq);
                cq
            } else {
                let channel = api.channel(ctx)?;
                r.channel = Some(channel);
                let (cq, enough_entries) = api.cq(ctx, Some(channel), depth as i32)?;
                r.cq = Some(cq);
                if !enough_entries {
                    return Err(Error::Unsupported("requested CQ depth"));
                }
                cq
            };
            let requested = sys::Creation {
                send_depth: config.send_depth,
                receive_depth: config.receive_depth,
                max_sge,
                max_inline_data,
                srq: shared.map(|(handle, _)| handle),
                kind: if ud_key.is_some() {
                    sys::ffi::IBV_QPT_UD
                } else {
                    sys::ffi::IBV_QPT_RC
                },
            };
            let (qp, qpn, caps_granted) = api.qp(pd, cq, cq, requested)?;
            r.qp = Some(qp);
            r.caps = caps_granted;
            if !requested.satisfied_by(caps_granted) {
                return Err(Error::Unsupported("requested QP capabilities"));
            }
            let local = ConnectionParams {
                qpn,
                psn: config.psn,
                link: port.link,
                lid: port.lid,
                gid: port.gid,
                mtu: port.mtu,
                initiator_depth: config.read_depth.min(caps.max_initiator_depth),
                responder_depth: config.read_depth.min(caps.max_responder_depth),
            };
            local.validate(port.link)?;
            let access = sys::RC_READ_WRITE
                | if atomics {
                    sys::ffi::IBV_ACCESS_REMOTE_ATOMIC
                } else {
                    0
                };
            if let Some(qkey) = ud_key {
                api.start_ud(qp, port.number, qkey, config.psn)?;
            } else {
                api.init(qp, port.number, access)?;
            }
            Ok(local)
        })();
        let local = create.map_err(|e| owner.rollback(e))?;
        Ok(QueuePair {
            owner,
            local,
            peer: None,
        })
    }
}
impl QueuePair {
    /// The actual SQ, RQ and inline limits returned by this queue's provider.
    pub fn capabilities(&self) -> Result<QueueCapabilities> {
        Ok(self.owner.get()?.caps)
    }
    /// Returns the local address, queue identity and limits to send to the peer.
    pub fn parameters(&self) -> ConnectionParams {
        self.local
    }
    /// Moves INIT to RTR and RTS using the parameters supplied by the peer.
    ///
    /// ```no_run
    /// # use orbit_rdma::{ConnectionParams, Device, Error, QueueConfig, QueuePair};
    /// fn connect_peer(device: &Device, psn: u32,
    ///     exchange: impl FnOnce(ConnectionParams) -> Result<ConnectionParams, Error>,
    /// ) -> Result<QueuePair, Error> {
    ///     let mut qp = device.queue_pair(QueueConfig::new(psn))?;
    ///     let peer = exchange(qp.parameters())?;
    ///     qp.connect(&peer)?;
    ///     Ok(qp)
    /// }
    /// ```
    pub fn connect(&mut self, peer: &ConnectionParams) -> Result<()> {
        self.unconnected()?;
        let data = self.owner.get_mut()?;
        peer.validate(self.local.link)?;
        let port = data.domain.port;
        let (_, ctx, _) = data.domain.native()?;
        if data.api.port(ctx, port.number, port.gid_index)? != port {
            return Err(Error::Invalid("selected route changed"));
        }
        let qp = data.qp.ok_or(Error::Closed)?;
        data.entering_rtr();
        if let Err(e) = data.api.connect(
            qp,
            sys::RcPath {
                port: port.number,
                gid_index: port.gid_index,
                global: port.link != crate::Link::InfiniBand || peer.gid != [0; 16],
                mtu: self.local.mtu.min(peer.mtu),
                remote_qpn: peer.qpn,
                remote_psn: peer.psn,
                local_psn: self.local.psn,
                lid: peer.lid,
                gid: peer.gid,
                initiator: self.local.initiator_depth.min(peer.responder_depth),
                responder: self.local.responder_depth.min(peer.initiator_depth),
                service_level: 0,
                traffic_class: 0,
                hop_limit: 64,
            },
        ) {
            return Err(self.owner.rollback(e));
        }
        self.peer = Some(*peer);
        Ok(())
    }
    /// Connect this INIT QP with the standard RDMA connection manager. Its PD, CQ,
    /// memory registrations and data-plane API remain the ones selected at creation.
    /// CM supplies the route and packet sequence numbers. The peer may use native CM.
    #[cfg(feature = "cm")]
    pub fn connect_cm(&mut self, address: std::net::SocketAddr) -> Result<()> {
        self.unconnected()?;
        let endpoint = sys::cm::Endpoint::create(address, false, false)?;
        self.establish_cm(endpoint, false)
    }
    #[cfg(feature = "cm")]
    pub(crate) fn establish_cm(
        &mut self,
        endpoint: sys::cm::Endpoint,
        passive: bool,
    ) -> Result<()> {
        self.unconnected()?;
        let data = self.owner.get_mut()?;
        let connected = endpoint.establish_queue(data, self.local, passive);
        // Retain the CM id even if a partially transitioned QP cannot be destroyed.
        data.cm = Some(endpoint);
        let (local, peer) = connected.map_err(|e| self.owner.rollback(e))?;
        self.local = local;
        self.peer = Some(peer);
        Ok(())
    }
    pub(crate) fn unconnected(&self) -> Result<()> {
        self.owner.get()?;
        if self.peer.is_some() {
            return Err(Error::Invalid("QP is already connected"));
        }
        Ok(())
    }
    pub(crate) fn connected(&self) -> Result<&QueueData> {
        let data = self.owner.get()?;
        if self.peer.is_none() {
            return Err(Error::Invalid("QP has not reached RTS"));
        }
        Ok(data)
    }
    pub(crate) fn drained(&self) -> bool {
        self.owner.retained().is_none_or(|r| r.qp.is_none())
    }
    /// Retires remaining grants, the QP, CQ and completion channel. With live
    /// windows it resets the QP and detaches their keys before destroying the QP.
    /// The backing stays held through QP destruction and MR deregistration.
    /// A failed native teardown step is terminal.
    /// An SRQ-attached RC QP returns Busy while a healthy pool has outstanding
    /// receives. Drive their receiving QPs and retry. Dropping a connected QP
    /// instead fences such a pool; its SRQ retains outstanding DMA loans until
    /// their own CQEs or successful SRQ destruction.
    pub fn close(&mut self) -> Result<()> {
        if let Some(pool) = self
            .owner
            .get()
            .ok()
            .filter(|q| q.srq_exposed)
            .and_then(|q| q.srq.clone())
        {
            return pool.detach(true, || {
                // Posting to this SRQ stays locked through native QP destruction.
                self.owner.get_mut()?.srq_exposed = false;
                self.owner.release().map(drop)
            })?;
        }
        self.owner.release().map(drop)
    }
}
