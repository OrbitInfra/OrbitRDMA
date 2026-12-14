//! Synchronous rdma-core CM endpoints. The default verbs path never loads librdmacm.
use super::*;
use crate::core::wr::{Cqe, PostOutcome, RecvWr, SendWr, Sge};
use crate::resource::{Cleanup, Owner};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{ffi::CString, net::SocketAddr};
mod queue;

static CM_WR_ID: AtomicU64 = AtomicU64::new(1);

type Id = *mut ffi::rdma_cm_id;
type Addr = *mut ffi::rdma_addrinfo;
struct CmApi {
    resolve: unsafe extern "C" fn(
        *const c_char,
        *const c_char,
        *const ffi::rdma_addrinfo,
        *mut Addr,
    ) -> c_int,
    free: unsafe extern "C" fn(Addr),
    create:
        unsafe extern "C" fn(*mut Id, Addr, *mut ffi::ibv_pd, *mut ffi::ibv_qp_init_attr) -> c_int,
    destroy: unsafe extern "C" fn(Id),
    create_qp: unsafe extern "C" fn(Id, *mut ffi::ibv_pd, *mut ffi::ibv_qp_init_attr) -> c_int,
    qp_attr: unsafe extern "C" fn(Id, *mut ffi::ibv_qp_attr, *mut c_int) -> c_int,
    establish: unsafe extern "C" fn(Id) -> c_int,
    listen: unsafe extern "C" fn(Id, c_int) -> c_int,
    request: unsafe extern "C" fn(Id, *mut Id) -> c_int,
    connect: unsafe extern "C" fn(Id, *mut ffi::rdma_conn_param) -> c_int,
    accept: unsafe extern "C" fn(Id, *mut ffi::rdma_conn_param) -> c_int,
    port: unsafe extern "C" fn(Id) -> u16,
    _lib: Library,
}
impl CmApi {
    fn load() -> RdmaResult<Self> {
        // SAFETY: the named system library provides the standard CM ABI from rdma_cma.h.
        let lib = unsafe { Library::new("librdmacm.so.1") }
            .map_err(|e| Error::Load(LoadError::Unavailable(e.to_string())))?;
        macro_rules! symbol { ($name:literal) => {{
            // SAFETY: the destination field specifies the matching header signature. The table owns the DSO.
            *unsafe { lib.get(concat!($name,"\0").as_bytes()) }.map_err(|e|Error::Load(LoadError::Unavailable(e.to_string())))?
        }}; }
        Ok(Self {
            resolve: symbol!("rdma_getaddrinfo"),
            free: symbol!("rdma_freeaddrinfo"),
            create: symbol!("rdma_create_ep"),
            destroy: symbol!("rdma_destroy_ep"),
            create_qp: symbol!("rdma_create_qp"),
            qp_attr: symbol!("rdma_init_qp_attr"),
            establish: symbol!("rdma_establish"),
            listen: symbol!("rdma_listen"),
            request: symbol!("rdma_get_request"),
            connect: symbol!("rdma_connect"),
            accept: symbol!("rdma_accept"),
            port: symbol!("rdma_get_src_port"),
            _lib: lib,
        })
    }
}
fn cm_check(op: &'static str, rc: i32) -> RdmaResult<()> {
    check(
        op,
        if rc == -1 {
            io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO)
        } else {
            rc
        },
    )
}
fn resolver_node(addr: SocketAddr) -> RdmaResult<CString> {
    let node = match addr {
        SocketAddr::V6(v6) if v6.scope_id() != 0 => format!("{}%{}", v6.ip(), v6.scope_id()),
        _ => addr.ip().to_string(),
    };
    CString::new(node).map_err(|_| Error::Invalid("CM address"))
}

pub(crate) struct Endpoint {
    api: std::sync::Arc<CmApi>,
    id: Handle<ffi::rdma_cm_id>,
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        // SAFETY: this is the sole endpoint owner; a connection holds it back while DMA is uncertain.
        unsafe { (self.api.destroy)(self.id.0.as_ptr()) };
    }
}
impl Endpoint {
    fn event(&self, expected: ffi::rdma_cm_event_type) -> RdmaResult<&ffi::rdma_cm_event> {
        // SAFETY: the synchronous CM id owns its latest event until the next CM operation.
        let event = unsafe { self.id.0.as_ref().event.as_ref() }
            .ok_or(Error::Invalid("missing CM connection event"))?;
        if event.id != self.id.0.as_ptr() || event.event != expected || event.status != 0 {
            return Err(Error::Invalid("unexpected CM connection event"));
        }
        Ok(event)
    }

    pub(crate) fn create(addr: SocketAddr, passive: bool, message_qp: bool) -> RdmaResult<Self> {
        let api = std::sync::Arc::new(CmApi::load()?);
        let node = resolver_node(addr)?;
        let service =
            CString::new(addr.port().to_string()).map_err(|_| Error::Invalid("CM service"))?;
        let hints = ffi::rdma_addrinfo {
            ai_flags: (ffi::RAI_NUMERICHOST | if passive { ffi::RAI_PASSIVE } else { 0 }) as i32,
            ai_port_space: ffi::RDMA_PS_TCP as i32,
            ai_qp_type: ffi::IBV_QPT_RC as i32,
            ..Default::default()
        };
        let mut info = std::ptr::null_mut();
        // SAFETY: numeric C strings, hints and output pointer live through resolution.
        let rc = unsafe { (api.resolve)(node.as_ptr(), service.as_ptr(), &hints, &mut info) };
        cm_check("rdma_getaddrinfo", rc)?;
        let info = NonNull::new(info).ok_or(Error::Invalid("null CM address info"))?;
        let mut init = message_qp.then(message_attributes);
        let mut id = std::ptr::null_mut();
        // SAFETY: info and the optional message-QP attributes are live through endpoint creation.
        let rc = unsafe {
            (api.create)(
                &mut id,
                info.as_ptr(),
                std::ptr::null_mut(),
                init.as_mut().map_or(std::ptr::null_mut(), |a| a),
            )
        };
        // SAFETY: create_ep no longer references the resolver's address list.
        unsafe { (api.free)(info.as_ptr()) };
        cm_check("rdma_create_ep", rc)?;
        Ok(Self {
            api,
            id: handle(id, "CM endpoint")?,
        })
    }
}

fn message_attributes() -> ffi::ibv_qp_init_attr {
    ffi::ibv_qp_init_attr {
        qp_type: ffi::IBV_QPT_RC,
        cap: ffi::ibv_qp_cap {
            max_send_wr: 1,
            max_recv_wr: 1,
            max_send_sge: 1,
            max_recv_sge: 1,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// A listening standard RDMA-CM RC endpoint. Accept waits for one incoming connection.
pub struct CmListener(Endpoint);
impl CmListener {
    pub fn bind(addr: SocketAddr, backlog: i32) -> RdmaResult<Self> {
        if backlog <= 0 {
            return Err(Error::Invalid("CM listen backlog"));
        }
        let ep = Endpoint::create(addr, true, false)?;
        // SAFETY: ep is a private passive CM endpoint.
        cm_check("rdma_listen", unsafe {
            (ep.api.listen)(ep.id.0.as_ptr(), backlog)
        })?;
        Ok(Self(ep))
    }
    pub fn local_port(&self) -> u16 {
        // SAFETY: the listener retains this bound CM id.
        u16::from_be(unsafe { (self.0.api.port)(self.0.id.0.as_ptr()) })
    }
    pub(crate) fn request(&mut self) -> RdmaResult<Endpoint> {
        let mut id = std::ptr::null_mut();
        // SAFETY: the exclusively borrowed listener retains its event channel; id is writable.
        cm_check("rdma_get_request", unsafe {
            (self.0.api.request)(self.0.id.0.as_ptr(), &mut id)
        })?;
        Ok(Endpoint {
            api: self.0.api.clone(),
            id: handle(id, "CM request")?,
        })
    }
    pub fn accept(&mut self) -> RdmaResult<CmConnection> {
        let ep = self.request()?;
        let mut init = message_attributes();
        // SAFETY: only the simple message connection delegates its QP and CQs to CM.
        cm_check("rdma_create_qp", unsafe {
            (ep.api.create_qp)(ep.id.0.as_ptr(), std::ptr::null_mut(), &mut init)
        })?;
        // SAFETY: CM owns the newly created child QP; null selects standard connection parameters.
        cm_check("rdma_accept", unsafe {
            (ep.api.accept)(ep.id.0.as_ptr(), std::ptr::null_mut())
        })?;
        CmConnection::new(ep)
    }
}

struct Posted {
    id: u64,
    receive: bool,
    bytes: Vec<u8>,
    mr: Option<Mr>,
}
struct Connection {
    _ep: Endpoint,
    verbs: &'static Native,
    qp: Qp,
    pd: Pd,
    send: Cq,
    recv: Cq,
    pending: Option<Posted>,
    flushing: bool,
}
impl Connection {
    fn receipt(&self) -> RdmaResult<Option<std::result::Result<usize, u32>>> {
        let Some(p) = &self.pending else {
            return Ok(None);
        };
        let mut cqe = [Cqe::default(); 1];
        let count = self.verbs.poll_cq_core(
            if p.receive { self.recv } else { self.send },
            &mut cqe,
            false,
        )?;
        if count == 0 {
            return Ok(None);
        }
        let wc = cqe[0];
        // SAFETY: the connection owns the QP through every outstanding message.
        let expected_qpn = unsafe { (*self.qp.0.as_ptr()).qp_num };
        let expected_opcode = if p.receive {
            ffi::IBV_WC_RECV
        } else {
            ffi::IBV_WC_SEND
        };
        let result = if wc.wr_id == p.id && wc.qpn == expected_qpn {
            if !wc.is_success() {
                Err(wc.status)
            } else if wc.opcode == expected_opcode
                && (!p.receive || wc.bytes as usize <= p.bytes.len())
            {
                Ok(if p.receive {
                    wc.bytes as usize
                } else {
                    p.bytes.len()
                })
            } else {
                return Err(Error::Invalid("foreign or malformed CM completion"));
            }
        } else {
            return Err(Error::Invalid("foreign or malformed CM completion"));
        };
        Ok(Some(result))
    }
}
impl Connection {
    fn flush_until(&mut self, deadline: std::time::Instant) -> std::result::Result<bool, Fault> {
        if self.pending.is_none() {
            return Ok(true);
        }
        if !self.flushing {
            self.verbs.error_state(self.qp)?;
            self.flushing = true;
        }
        // Synchronous CM destroys its QP through a void API. Obtain the matching
        // success or flush CQE before deregistering. A missing receipt keeps every owner.
        loop {
            match self.receipt() {
                Ok(Some(_)) => break,
                Ok(None) if std::time::Instant::now() < deadline => std::thread::yield_now(),
                Err(Error::Native { operation, code }) => return Err(Fault(operation, code)),
                Ok(None) => return Ok(false),
                Err(_) => return Err(Fault("malformed CM completion", libc::EPROTO)),
            }
        }
        let p = self
            .pending
            .as_mut()
            .ok_or(Fault("CM pending message", libc::EINVAL))?;
        destroy(&mut p.mr, "ibv_dereg_mr", self.verbs.ibv_dereg_mr)?;
        self.pending.take();
        Ok(true)
    }
}
impl Cleanup for Connection {
    fn cleanup(&mut self) -> std::result::Result<(), Fault> {
        if self.flush_until(std::time::Instant::now() + std::time::Duration::from_millis(2))? {
            Ok(())
        } else {
            Err(Fault("CM message not quiesced", libc::EBUSY))
        }
    }
}
/// A message recovered after a matching successful work completion and MR deregistration.
pub struct CmMessage {
    pub buffer: Vec<u8>,
    pub bytes: usize,
}
/// A synchronous CM connection with one outstanding SEND or RECV. Each post
/// takes an initialized Vec. Poll before reusing it or closing the connection.
pub struct CmConnection(Owner<Connection>);
impl CmConnection {
    pub fn connect(addr: SocketAddr) -> RdmaResult<Self> {
        let ep = Endpoint::create(addr, false, true)?;
        // SAFETY: ep owns an active RC id and CM-created QP.
        cm_check("rdma_connect", unsafe {
            (ep.api.connect)(ep.id.0.as_ptr(), std::ptr::null_mut())
        })?;
        Self::new(ep)
    }
    fn new(ep: Endpoint) -> RdmaResult<Self> {
        ep.event(ffi::RDMA_CM_EVENT_ESTABLISHED)?;
        let verbs = get().map_err(Error::Load)?;
        // SAFETY: the established endpoint owns its QP, PD and completion queues.
        let id = unsafe { ep.id.0.as_ref() };
        let qp = handle(id.qp, "CM QP")?;
        let pd = handle(id.pd, "CM PD")?;
        let send = handle(id.send_cq, "CM send CQ")?;
        let recv = handle(id.recv_cq, "CM receive CQ")?;
        Ok(Self(Owner::new(Connection {
            _ep: ep,
            verbs,
            qp,
            pd,
            send,
            recv,
            pending: None,
            flushing: false,
        })))
    }
    pub fn send(&mut self, bytes: Vec<u8>) -> RdmaResult<PostOutcome> {
        self.post(bytes, false)
    }
    pub fn receive(&mut self, buffer: Vec<u8>) -> RdmaResult<PostOutcome> {
        self.post(buffer, true)
    }
    fn post(&mut self, mut bytes: Vec<u8>, receive: bool) -> RdmaResult<PostOutcome> {
        let d = self.0.get_mut()?;
        if d.flushing {
            return Err(Error::Closed);
        }
        if d.pending.is_some() {
            return Err(Error::Busy);
        }
        let length = u32::try_from(bytes.len())
            .ok()
            .filter(|n| *n > 0)
            .ok_or(Error::Invalid("CM message length"))?;
        let id = CM_WR_ID.fetch_add(1, Ordering::Relaxed);
        let ptr = NonNull::new(bytes.as_mut_ptr()).ok_or(Error::Invalid("CM message address"))?;
        let mr = d.verbs.register_access(
            d.pd,
            ptr.as_ptr().cast(),
            bytes.len(),
            ffi::IBV_ACCESS_LOCAL_WRITE,
        )?;
        let sge = Sge::new(ptr.as_ptr() as usize as u64, length, local_key(mr));
        d.pending = Some(Posted {
            id,
            receive,
            bytes,
            mr: Some(mr),
        });
        let posted = if receive {
            let wr = RecvWr::one(sge);
            d.verbs.post_recv_core(d.qp, &[id], &[wr])
        } else {
            let wr = SendWr::send(sge);
            d.verbs
                .post_send_core(d.qp, &[id], &[wr], &[true], &[false])
        };
        match posted {
            Ok(r) if r.accepted == Some(1) && r.code == 0 => Ok(PostOutcome {
                accepted: 1,
                rejected: 0,
                uncertain: false,
                code: 0,
            }),
            Ok(r) if r.accepted != Some(0) => Ok(PostOutcome {
                accepted: 1,
                rejected: 0,
                uncertain: true,
                code: r.code,
            }),
            other => {
                let err = match other {
                    Err(e) => e,
                    Ok(r) => Error::Native {
                        operation: "CM post",
                        code: r.code,
                    },
                };
                self.retire()?;
                Err(err)
            }
        }
    }
    fn retire(&mut self) -> RdmaResult<Posted> {
        self.0
            .cleanup_step(|d| {
                let p = d
                    .pending
                    .as_mut()
                    .ok_or(Fault("CM pending message", libc::EINVAL))?;
                destroy(&mut p.mr, "ibv_dereg_mr", d.verbs.ibv_dereg_mr)
            })
            .map_err(Fault::unquiesced)?;
        self.0.get_mut()?.pending.take().ok_or(Error::Closed)
    }
    pub fn poll(&mut self) -> RdmaResult<Option<CmMessage>> {
        let Some(result) = self.0.get()?.receipt()? else {
            return Ok(None);
        };
        let message = self.retire()?;
        let n = result.map_err(|status| Error::Native {
            operation: "CM work completion",
            code: status as i32,
        })?;
        Ok(Some(CmMessage {
            buffer: message.bytes,
            bytes: n,
        }))
    }
    /// Start QP flush and wait until the deadline. False keeps the same pending
    /// message available for another drain attempt. A timeout never releases its buffer.
    pub fn abort_until(&mut self, deadline: std::time::Instant) -> RdmaResult<bool> {
        let mut done = false;
        self.0
            .cleanup_step(|d| {
                done = d.flush_until(deadline)?;
                Ok(())
            })
            .map_err(Fault::unquiesced)?;
        if done {
            self.0.release()?;
        }
        Ok(done)
    }
    /// Move the QP to ERR and collect a matching success or flush receipt before
    /// deregistration. Unproven drain keeps the native endpoint and backing together.
    pub fn abort(&mut self) -> RdmaResult<()> {
        self.0.release().map(drop)
    }
    /// Returns Busy while a message can still complete. Its owner may keep polling.
    pub fn close(&mut self) -> RdmaResult<()> {
        if self.0.get()?.pending.is_some() {
            return Err(Error::Busy);
        }
        self.0.release().map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cm_preserves_numeric_interface_scopes() {
        for (address, host) in [
            ("127.0.0.1:1", "127.0.0.1"),
            ("[::1]:1", "::1"),
            ("[fe80::1%7]:1", "fe80::1%7"),
        ] {
            assert_eq!(
                resolver_node(address.parse().unwrap())
                    .unwrap()
                    .to_str()
                    .unwrap(),
                host
            );
        }
    }
}
