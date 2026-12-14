//! Shared RDMA value types: port identity, capabilities, budgets, connection
//! parameters, remote access descriptors, and atomic operands.
#![forbid(unsafe_code)]

use crate::Error;
use crate::resource::Result;

/// Link protocol for the selected port and GID entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    InfiniBand,
    RoceV1,
    RoceV2,
}

impl Link {
    /// Linux name of the selected InfiniBand or RoCE protocol.
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::InfiniBand => "IB",
            Self::RoceV1 => "RoCE v1",
            Self::RoceV2 => "RoCE v2",
        }
    }
}

/// Address and active MTU observed on an explicitly selected device port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Port {
    pub number: u8,
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub link: Link,
    pub lid: u16,
    /// Verbs MTU encoding (1 through 5 for 256 through 4096 bytes).
    pub mtu: u8,
}

/// Raw port attributes queried from `ibv_query_port`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PortAttributes {
    pub state: u32,
    pub active_mtu: u32,
    pub gid_tbl_len: i32,
    pub active_speed: u32,
    pub lid: u16,
    pub link_layer: u8,
    pub active_width: u8,
}

/// Limits advertised by the selected verbs device, before per-QP negotiation.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceCapabilities {
    pub physical_ports: u8,
    pub max_qp_wr: u32,
    pub max_sge: u32,
    /// Maximum local scatter/gather entries for one RDMA READ.
    pub max_read_sge: u32,
    pub max_srq_wr: u32,
    pub remote_atomics: bool,
    pub max_cq_entries: u32,
    /// Maximum concurrent outbound RDMA READ or atomic operations per RC QP.
    pub max_initiator_depth: u8,
    /// Maximum concurrent inbound RDMA READ or atomic operations per RC QP.
    pub max_responder_depth: u8,
    pub type_2b_windows: bool,
}

/// Admission limits for one protection domain, including quarantined resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Combined byte budget for all SQ and RQ payloads retained by the provider.
    pub in_flight_bytes: usize,
    pub queue_pairs: usize,
    pub regions: usize,
    pub registered_bytes: usize,
    pub windows: usize,
    pub key_indices: usize,
    pub range_loans: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            in_flight_bytes: 1 << 30,
            queue_pairs: 128,
            regions: 256,
            registered_bytes: 1 << 30,
            windows: 128,
            key_indices: 1024,
            range_loans: 1024,
        }
    }
}

/// Live and quarantined reservations in a protection domain.
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
pub struct Usage {
    pub send_requests: usize,
    pub receive_requests: usize,
    pub in_flight_bytes: usize,
    pub queue_pairs: usize,
    pub regions: usize,
    pub registered_bytes: usize,
    pub windows: usize,
    pub key_indices: usize,
    pub range_loans: usize,
}

/// Additional shared queues charged to the protection domain's queue budget.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct SharedQueueUsage {
    pub receive_queues: usize,
    pub completion_queues: usize,
}

/// Actual capacities returned by the provider after QP creation.
#[non_exhaustive]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct QueueCapabilities {
    pub max_send_wr: u32,
    pub max_recv_wr: u32,
    pub max_send_sge: u32,
    pub max_recv_sge: u32,
    pub max_inline_data: u32,
}

/// Exchange these fields over the application's control channel to connect RC QPs.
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

/// Direction of a peer's remote access grant (for Type-2B memory windows).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteAccess {
    Read,
    Write,
}

/// Capability exchanged with a peer for bounded remote RDMA access.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteDescriptor {
    pub qpn: u32,
    pub address: u64,
    pub length: u64,
    pub rkey: u32,
    pub access: RemoteAccess,
}

impl RemoteDescriptor {
    /// Checks direction and bounds before computing a remote address.
    #[inline]
    pub fn checked_address(&self, offset: u64, length: u64, access: RemoteAccess) -> Result<u64> {
        if self.access != access {
            return Err(Error::PermissionDenied);
        }
        if length == 0
            || offset
                .checked_add(length)
                .is_none_or(|end| end > self.length)
            || self.address.checked_add(self.length).is_none()
        {
            return Err(Error::Invalid("remote range"));
        }
        self.address
            .checked_add(offset)
            .ok_or(Error::Invalid("remote address"))
    }
}

/// Standard 64-bit RC atomic operands. Completion writes the previous remote value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AtomicOperation {
    FetchAdd(u64),
    CompareSwap { compare: u64, swap: u64 },
}
