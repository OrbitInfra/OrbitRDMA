//! Async Tokio completion-channel peer example for OrbitRDMA v0.4.
use orbit_rdma::{
    AccessFlags, BufferLoan, CompletionStatus, HostBuffer, Limits, ProtectionDomain, QpBuilder,
    RecvWr, SendWr,
};
use std::error::Error;
use tokio::net::{TcpListener, TcpStream};

fn main() -> Result<(), Box<dyn Error>> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()?;
    rt.block_on(run())
}

async fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [role, addr, dev, port, gid] = args.as_slice() else {
        return Err("usage: async_peer listen|connect ADDR DEVICE PORT GID".into());
    };
    let pd = ProtectionDomain::open(dev, port.parse()?, gid.parse()?, Limits::default())?;
    let mut stream = match role.as_str() {
        "listen" => TcpListener::bind(addr).await?.accept().await?.0,
        "connect" => TcpStream::connect(addr).await?,
        _ => return Err("role must be listen or connect".into()),
    };

    let mut qp_init = QpBuilder::<BufferLoan>::new()
        .with_event_channel(true)
        .psn(if role == "listen" { 0x3001 } else { 0x4002 })
        .build(&pd)?;
    let mut buf = pd.register_buffer(HostBuffer::from_vec(vec![0u8; 64])?, AccessFlags::SLAB_RW)?;

    if role == "listen" {
        let (sge, loan) = buf.write_loan(0..16)?;
        qp_init
            .post_recv_one(RecvWr::one(sge), loan)
            .map_err(|(e, _)| e)?;
        let mut qp = qp_init.connect_over_async(&mut stream).await?;
        let mut got = 0usize;
        while got == 0 {
            qp.wait_progress_async(|c| {
                if let CompletionStatus::Success { bytes, .. } = c.status {
                    got = bytes as usize;
                }
            })
            .await?;
        }
        println!(
            "async received ({got}B): {}",
            String::from_utf8_lossy(&buf.read(0..got)?)
        );
        qp.close()?;
    } else {
        let mut qp = qp_init.connect_over_async(&mut stream).await?;
        let payload = b"async-orbit-v0.4";
        buf.write(0..payload.len())?.copy_from_slice(payload);
        let (sge, loan) = buf.read_loan(0..payload.len())?;
        qp.post_send_one(SendWr::send(sge), loan)
            .map_err(|(e, _)| e)?;
        let mut done = false;
        while !done {
            qp.wait_progress_async(|c| {
                if matches!(c.status, CompletionStatus::Success { .. }) {
                    done = true;
                }
            })
            .await?;
        }
        qp.close()?;
    }
    buf.deregister()?;
    pd.close()?;
    Ok(())
}
