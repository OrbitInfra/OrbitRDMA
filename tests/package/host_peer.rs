//! Minimal two-peer RC RDMA example using OrbitRDMA v0.4 (`core` + `safe`).
use orbit_rdma::{
    AccessFlags, BufferLoan, CompletionStatus, HostBuffer, Limits, ProtectionDomain, QpBuilder,
    RecvWr, SendWr,
};
use std::{
    error::Error,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    time::{Duration, Instant},
};

fn usage() -> &'static str {
    "usage: host_peer listen|connect ADDR DEVICE PORT GID"
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [role, addr, dev, port, gid] = args.as_slice() else {
        return Err(usage().into());
    };
    let pd = ProtectionDomain::open(dev, port.parse()?, gid.parse()?, Limits::default())?;
    let mut stream = match role.as_str() {
        "listen" => {
            let listener = TcpListener::bind(addr)?;
            eprintln!("listening on {}", listener.local_addr()?);
            listener.accept()?.0
        }
        "connect" => TcpStream::connect(addr)?,
        _ => return Err(usage().into()),
    };
    stream.set_nodelay(true)?;

    let mut qp_init = QpBuilder::<BufferLoan>::new()
        .psn(if role == "listen" { 0x1001 } else { 0x2002 })
        .build(&pd)?;
    let mut buf = pd.register_buffer(HostBuffer::from_vec(vec![0u8; 64])?, AccessFlags::SLAB_RW)?;

    if role == "listen" {
        let (sge, loan) = buf.write_loan(0..16)?;
        qp_init
            .post_recv_one(RecvWr::one(sge), loan)
            .map_err(|(e, _)| e)?;
        let mut qp = qp_init.connect_over(&mut stream)?;
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut received = 0usize;
        while received == 0 {
            qp.wait_progress(deadline, |c| {
                if let CompletionStatus::Success { bytes, .. } = c.status {
                    received = bytes as usize;
                }
            })?;
            if Instant::now() >= deadline && received == 0 {
                return Err("receive timed out".into());
            }
        }
        let msg = String::from_utf8_lossy(&buf.read(0..received)?).into_owned();
        println!("received ({received}B): {msg}");
        qp.close()?;
    } else {
        let mut qp = qp_init.connect_over(&mut stream)?;
        let payload = b"hello orbit-v0.4";
        buf.write(0..payload.len())?.copy_from_slice(payload);
        let (sge, loan) = buf.read_loan(0..payload.len())?;
        qp.post_send_one(SendWr::send(sge), loan)
            .map_err(|(e, _)| e)?;
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut sent = false;
        while !sent {
            qp.wait_progress(deadline, |c| {
                if matches!(c.status, CompletionStatus::Success { .. }) {
                    sent = true;
                }
            })?;
            if Instant::now() >= deadline && !sent {
                return Err("send timed out".into());
            }
        }
        let _ = stream.write_all(b"ok");
        let mut ack = [0u8; 2];
        let _ = stream.read(&mut ack);
        qp.close()?;
    }
    buf.deregister()?;
    pd.close()?;
    Ok(())
}
