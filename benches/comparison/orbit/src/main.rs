#![forbid(unsafe_code)]
#[path = "../../common.rs"]
mod common;

use common::*;
use orbit_rdma::{
    AccessFlags, CompletionStatus, HostBuffer, Limits, ProtectionDomain, Qp, QpBuilder, RecvWr,
    RegisteredBuffer, RemoteAddr, Rts, SendWr,
};
use std::{
    io::{Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};

fn wait_one(qp: &mut Qp<Rts, u32>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut ok = None;
        qp.poll(|c| {
            ok = Some(matches!(
                c.status,
                CompletionStatus::Success { bytes, .. } if bytes as usize == N
            ));
        })?;
        if let Some(success) = ok {
            return if success {
                Ok(())
            } else {
                Err("unexpected CQE status or length".into())
            };
        }
        if Instant::now() >= deadline {
            return Err("CQ poll timed out".into());
        }
        std::hint::spin_loop();
    }
}

fn send_bench(
    server: bool,
    qp: &mut Qp<Rts, u32>,
    buf: &RegisteredBuffer,
    s: &mut TcpStream,
) -> Result<()> {
    let mut samples = Vec::with_capacity(COUNT);
    let sge = buf.mr()?.sge(1, N as u32)?;
    for i in 0..TOTAL {
        let start;
        if server {
            buf.write(1..N + 1)?.fill(0);
            qp.post_recv_one(RecvWr::one(sge), i as u32)
                .map_err(|(e, _)| e)?;
            signal(s)?;
            start = Instant::now();
            wait_one(qp)?;
        } else {
            wait(s)?;
            buf.write(1..N + 1)?.copy_from_slice(&pattern(i));
            start = Instant::now();
            qp.post_send_one(SendWr::send(sge), i as u32)
                .map_err(|(e, _)| e)?;
            wait_one(qp)?;
        }
        sample(&mut samples, i, start);
    }
    check(&buf.read(0..N + 2)?, TOTAL - 1)?;
    barrier(s)?;
    if !server {
        report("send", samples);
    }
    Ok(())
}

fn rw_bench(
    server: bool,
    qp: &mut Qp<Rts, u32>,
    buf: &RegisteredBuffer,
    s: &mut TcpStream,
) -> Result<()> {
    let local_remote = buf.remote(1..N + 1)?;
    let mut tx = [0u8; 12];
    tx[..8].copy_from_slice(&local_remote.addr.to_be_bytes());
    tx[8..12].copy_from_slice(&local_remote.rkey.to_be_bytes());
    s.write_all(&tx)?;
    let mut rx = [0u8; 12];
    s.read_exact(&mut rx)?;
    let peer_remote = RemoteAddr::new(
        u64::from_be_bytes(rx[..8].try_into().unwrap()),
        u32::from_be_bytes(rx[8..12].try_into().unwrap()),
    );
    let sge = buf.mr()?.sge(1, N as u32)?;

    if server {
        barrier(s)?;
        check(&buf.read(0..N + 2)?, TOTAL - 1)?;
        barrier(s)?;
        return Ok(());
    }

    let mut write_samples = Vec::with_capacity(COUNT);
    for i in 0..TOTAL {
        buf.write(1..N + 1)?.copy_from_slice(&pattern(i));
        let start = Instant::now();
        qp.post_send_one(SendWr::write(sge, peer_remote), i as u32)
            .map_err(|(e, _)| e)?;
        wait_one(qp)?;
        sample(&mut write_samples, i, start);
    }
    barrier(s)?;
    let mut read_samples = Vec::with_capacity(COUNT);
    for i in 0..TOTAL {
        let start = Instant::now();
        qp.post_send_one(SendWr::read(sge, peer_remote), i as u32)
            .map_err(|(e, _)| e)?;
        wait_one(qp)?;
        sample(&mut read_samples, i, start);
    }
    barrier(s)?;
    check(&buf.read(0..N + 2)?, TOTAL - 1)?;
    report("write", write_samples);
    report("read", read_samples);
    Ok(())
}

fn main() -> Result<()> {
    let (server, work, mut stream) = connection()?;
    let device = std::env::var("BENCH_DEVICE").unwrap_or_else(|_| "orbit_rxe".into());
    let gid: u8 = std::env::var("BENCH_GID")
        .unwrap_or_else(|_| "1".into())
        .parse()?;
    let pd = ProtectionDomain::open(&device, 1, gid, Limits::default())?;
    let qp_init = QpBuilder::<u32>::new()
        .psn(if server { 0x111 } else { 0x222 })
        .build(&pd)?;
    let mut qp = qp_init.connect_over(&mut stream)?;
    let mut buf = pd.register_buffer(
        HostBuffer::from_vec(vec![GUARD; N + 2])?,
        AccessFlags::SLAB_RW,
    )?;
    match work.as_str() {
        "send" => send_bench(server, &mut qp, &buf, &mut stream)?,
        "rw" => rw_bench(server, &mut qp, &buf, &mut stream)?,
        _ => return Err("unknown workload".into()),
    }
    qp.close()?;
    buf.deregister()?;
    pd.close()?;
    Ok(())
}
