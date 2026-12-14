//! Exercises 0-RTT static-slab RDMA READ/WRITE, SEND/RECV, and O(1) CqGroup dispatch.
use orbit_rdma::{
    AccessFlags, BufferLoan, Completed, CompletionStatus, CqGroup, HostBuffer, Limits,
    ProtectionDomain, Qp, QpBuilder, RecvWr, RemoteAccess, Rts, SendWr,
};
use std::{
    error::Error,
    ffi::OsStr,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn drain_n<T>(qp: &mut Qp<Rts, T>, expected: usize) -> Result<Vec<Completed<T>>> {
    let limit = deadline();
    let mut done = Vec::with_capacity(expected);
    while done.len() < expected {
        qp.poll(|c| done.push(c))?;
        if done.len() < expected {
            if Instant::now() >= limit {
                return Err("CQ completion timed out".into());
            }
            std::thread::yield_now();
        }
    }
    Ok(done)
}

fn connect(
    left: &ProtectionDomain,
    right: &ProtectionDomain,
) -> Result<(Qp<Rts, BufferLoan>, Qp<Rts, BufferLoan>)> {
    let a = QpBuilder::new()
        .psn(0x192ab)
        .signal_interval(2)
        .build(left)?;
    let b = QpBuilder::new().psn(0x374cd).build(right)?;
    let (l, r) = (a.params(), b.params());
    Ok((a.connect(&r)?, b.connect(&l)?))
}

fn one_sided_slab(
    left: &ProtectionDomain,
    right: &ProtectionDomain,
    access: RemoteAccess,
) -> Result<()> {
    let (mut q, server) = connect(left, right)?;
    let mut local = left.register_buffer(
        HostBuffer::from_vec(vec![0x11; 12])?,
        AccessFlags::LOCAL_WRITE,
    )?;
    let mut remote =
        right.register_buffer(HostBuffer::from_vec(vec![0xee; 12])?, AccessFlags::SLAB_RW)?;
    let mut expected_local = [0x11; 12];
    let mut expected_remote = [0xee; 12];
    match access {
        RemoteAccess::Read => {
            remote.write(4..8)?.copy_from_slice(b"read");
            expected_remote[4..8].copy_from_slice(b"read");
            expected_local[2..6].copy_from_slice(b"read");
        }
        RemoteAccess::Write => {
            local.write(2..6)?.copy_from_slice(b"send");
            expected_local[2..6].copy_from_slice(b"send");
            expected_remote[4..8].copy_from_slice(b"send");
        }
    }
    let remote_base = remote.remote(4..8)?;
    let (sge, loan) = match access {
        RemoteAccess::Read => local.write_loan(2..6)?,
        RemoteAccess::Write => local.read_loan(2..6)?,
    };
    let wr = match access {
        RemoteAccess::Read => SendWr::read(sge, remote_base),
        RemoteAccess::Write => SendWr::write(sge, remote_base),
    };
    q.post_send_one(wr, loan).map_err(|(e, _)| e)?;
    let done = drain_n(&mut q, 1)?;
    if !matches!(done[0].status, CompletionStatus::Success { bytes: 4, .. }) {
        return Err("one-sided slab completion failed".into());
    }
    drop(done);
    q.close()?;
    server.close()?;
    if local.deregister()?.as_ref() != expected_local
        || remote.deregister()?.as_ref() != expected_remote
    {
        return Err("one-sided payload or guard mismatch".into());
    }
    Ok(())
}

fn two_sided_and_group(left: &ProtectionDomain, right: &ProtectionDomain) -> Result<()> {
    let mut group: CqGroup<BufferLoan> = left.create_cq_group(64, false)?;
    let m_id = group.add(QpBuilder::new().send_depth(16).recv_depth(16).psn(0x4100))?;
    let mut rx_init = QpBuilder::<BufferLoan>::new().psn(0x4200).build(right)?;
    let mut rx_buf = right.register_buffer(
        HostBuffer::from_vec(vec![0xaa; 16])?,
        AccessFlags::LOCAL_WRITE,
    )?;
    let (rx_sge, rx_loan) = rx_buf.write_loan(2..10)?;
    rx_init
        .post_recv_one(RecvWr::one(rx_sge), rx_loan)
        .map_err(|(e, _)| e)?;

    let tx_params = group.params(m_id)?;
    let rx_params = rx_init.params();
    group.connect(m_id, &rx_params)?;
    let mut rx = rx_init.connect(&tx_params)?;

    let mut tx_buf = left.register_buffer(
        HostBuffer::from_vec(vec![0x55; 16])?,
        AccessFlags::LOCAL_WRITE,
    )?;
    tx_buf.write(4..12)?.copy_from_slice(b"orbitv04");
    let (tx_sge, tx_loan) = tx_buf.read_loan(4..12)?;
    group
        .post_send_one(m_id, SendWr::send(tx_sge), tx_loan)
        .map_err(|(e, _)| e)?;

    let limit = deadline();
    let mut tx_done = false;
    while !tx_done {
        group.poll(|id, done| {
            if id == m_id && matches!(done.status, CompletionStatus::Success { bytes: 8, .. }) {
                tx_done = true;
            }
        })?;
        if !tx_done && Instant::now() >= limit {
            return Err("CqGroup SEND timed out".into());
        }
    }
    let rx_done = drain_n(&mut rx, 1)?;
    if !matches!(
        rx_done[0].status,
        CompletionStatus::Success { bytes: 8, .. }
    ) {
        return Err("RECV completion mismatch".into());
    }
    drop(rx_done);
    group.close()?;
    rx.close()?;
    let rx_bytes = rx_buf.deregister()?;
    let tx_bytes = tx_buf.deregister()?;
    if &rx_bytes.as_ref()[2..10] != b"orbitv04" || &tx_bytes.as_ref()[4..12] != b"orbitv04" {
        return Err("SEND/RECV payload mismatch".into());
    }
    Ok(())
}

pub fn exercise(name: &OsStr, port: u8, gid_index: u8) -> Result<()> {
    let left = ProtectionDomain::open(name, port, gid_index, Limits::default())?;
    let right = ProtectionDomain::open(name, port, gid_index, Limits::default())?;
    one_sided_slab(&left, &right, RemoteAccess::Read)?;
    one_sided_slab(&left, &right, RemoteAccess::Write)?;
    two_sided_and_group(&left, &right)?;
    left.close()?;
    right.close()?;
    println!("0-RTT slab READ/WRITE, SEND/RECV and CqGroup passed");
    Ok(())
}
