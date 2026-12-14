//! External consumer of the extracted .crate; exercises PD, Type-State QP,
//! RegisteredBuffer, Type-2B MemoryWindow bind/invalidate, and clean teardown.
use orbit_rdma::{
    AccessFlags, Completed, CompletionStatus, HostBuffer, Limits, ProtectionDomain, QpBuilder,
    RemoteAccess,
};
use std::{
    ffi::OsStr,
    time::{Duration, Instant},
};

fn wait_one<T>(
    qp: &mut orbit_rdma::Qp<orbit_rdma::Rts, T>,
    deadline: Instant,
) -> Result<Completed<T>, Box<dyn std::error::Error>> {
    loop {
        let mut out = None;
        qp.poll(|c| out = Some(c))?;
        if let Some(c) = out {
            return Ok(c);
        }
        if Instant::now() >= deadline {
            return Err("CQ completion timed out".into());
        }
        std::thread::yield_now();
    }
}

pub fn exercise(name: &OsStr, port: u8, gid_index: u8) -> Result<(), Box<dyn std::error::Error>> {
    let first = ProtectionDomain::open(name, port, gid_index, Limits::default())?;
    let second = ProtectionDomain::open(name, port, gid_index, Limits::default())?;
    let a_init = QpBuilder::<u64>::new().psn(0x124).build(&first)?;
    let b_init = QpBuilder::<u64>::new().psn(0x547).build(&second)?;
    let (left, right) = (a_init.local(), b_init.local());
    let mut a = a_init.connect(&right)?;
    let b = b_init.connect(&left)?;

    let mut region = first.register_buffer(
        HostBuffer::from_vec(vec![0x31; 32])?,
        AccessFlags::SLAB_RW.with(AccessFlags::MW_BIND),
    )?;
    region.write(8..12)?.copy_from_slice(b"rust");

    let mw = first.allocate_window()?;
    let mr = region.mr()?;
    let (desc, _) = a
        .bind_window(&mw, mr, 8, 4, RemoteAccess::Read, 1)
        .map_err(|(e, _)| e)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let done = wait_one(&mut a, deadline)?;
    if !matches!(done.status, CompletionStatus::Success { .. }) || done.token != 1 {
        return Err("window bind completion failed".into());
    }
    if desc.length != 4 || desc.qpn != left.qpn {
        return Err("invalid window descriptor".into());
    }
    a.invalidate_window(&mw, 2).map_err(|(e, _)| e)?;
    let done = wait_one(&mut a, deadline)?;
    if !matches!(done.status, CompletionStatus::Success { .. }) || done.token != 2 {
        return Err("window invalidation completion failed".into());
    }
    mw.close()?;
    a.close()?;
    b.close()?;

    let bytes = region.deregister()?;
    let (prefix, rest) = bytes.as_ref().split_at(8);
    let (value, suffix) = rest.split_at(4);
    if prefix != [0x31; 8] || value != b"rust" || suffix != [0x31; 20] {
        return Err("host buffer or guard changed".into());
    }
    let usage = first.usage();
    if usage.queue_pairs != 0
        || usage.regions != 0
        || usage.windows != 0
        || usage.in_flight_bytes != 0
        || usage.registered_bytes != 0
    {
        return Err("healthy close retained a live resource".into());
    }
    first.close()?;
    second.close()?;
    println!("RC connection, host registration, type-2B window and teardown passed");
    Ok(())
}
