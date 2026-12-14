//! RDMA-CM peer example using `CmListener::accept_qp` and `Qp::connect_cm`.
use orbit_rdma::{
    AccessFlags, BufferLoan, CompletionStatus, HostBuffer, Limits, ProtectionDomain, QpBuilder,
    RecvWr, SendWr, cm::CmListener,
};
use std::{
    error::Error,
    net::SocketAddr,
    time::{Duration, Instant},
};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [role, addr, dev, port, gid] = args.as_slice() else {
        return Err("usage: cm_peer listen|connect ADDR DEVICE PORT GID".into());
    };
    let addr: SocketAddr = addr.parse()?;
    let pd = ProtectionDomain::open(dev, port.parse()?, gid.parse()?, Limits::default())?;
    let mut buf = pd.register_buffer(HostBuffer::from_vec(vec![0u8; 64])?, AccessFlags::SLAB_RW)?;
    let mut qp_init = QpBuilder::<BufferLoan>::new().build(&pd)?;

    let mut qp = if role == "listen" {
        let (sge, loan) = buf.write_loan(0..12)?;
        qp_init
            .post_recv_one(RecvWr::new(sge), loan)
            .map_err(|(e, _)| e)?;
        let mut listener = CmListener::bind(addr, 16)?;
        eprintln!("CM listening on port {}", listener.local_port());
        listener.accept_qp(qp_init)?
    } else {
        qp_init.connect_cm(addr)?
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    if role == "listen" {
        let mut got = 0usize;
        while got == 0 {
            qp.poll(|c| {
                if let CompletionStatus::Success { bytes, .. } = c.status {
                    got = bytes as usize;
                }
            })?;
            if got == 0 && Instant::now() >= deadline {
                return Err("CM receive timed out".into());
            }
            std::thread::yield_now();
        }
        println!(
            "CM received: {}",
            String::from_utf8_lossy(&buf.read(0..got)?)
        );
    } else {
        buf.write(0..12)?.copy_from_slice(b"cm-orbit-v04");
        let (sge, loan) = buf.read_loan(0..12)?;
        qp.post_send_one(SendWr::send(sge), loan)
            .map_err(|(e, _)| e)?;
        let mut sent = false;
        while !sent {
            qp.poll(|c| {
                if matches!(c.status, CompletionStatus::Success { .. }) {
                    sent = true;
                }
            })?;
            if !sent && Instant::now() >= deadline {
                return Err("CM send timed out".into());
            }
            std::thread::yield_now();
        }
    }
    qp.close()?;
    buf.deregister()?;
    pd.close()?;
    Ok(())
}
