use super::{Result, completion};
use orbit_rdma::{
    Device, HostBuffer, Permissions, PostStatus, QueueConfig, QueuePair, RegisteredMemory,
    RemoteAccess, RemoteDescriptor, Request, Transfer, cm::CmListener,
};
use std::{net::SocketAddr, ops::Range, time::Instant};

fn transfer(
    q: &mut QueuePair,
    mr: &RegisteredMemory,
    range: Range<usize>,
    kind: Transfer,
) -> Result {
    let len = range.len() as u32;
    let post = q.submit_one(Request::new(mr.range(range)?, kind))?;
    if post.status != PostStatus::Complete {
        return Err("uncertain CM work request".into());
    }
    completion::finish(q, vec![post.operation], &[len])
}

// Exchange window descriptors over this CM-established QP and verify both one-sided verbs.
pub(super) fn run(d: &Device, listener: Option<&mut CmListener>, address: SocketAddr) -> Result {
    let mut q = d.queue_pair(QueueConfig::new(0))?;
    let mut control = d.register(HostBuffer::from_vec(vec![0; 51])?, Permissions::Local)?;
    if let Some(l) = listener {
        l.accept_queue(&mut q)?;
        let mut mr = d.register(
            HostBuffer::from_vec(vec![0x41; 10])?,
            Permissions::RemoteReadWrite,
        )?;
        let mut win = q.expose_window(&mr, 1..9, Permissions::RemoteReadWrite)?;
        let end = completion::deadline();
        for (index, access) in [RemoteAccess::Read, RemoteAccess::Write]
            .into_iter()
            .enumerate()
        {
            let desc = loop {
                if let Some(desc) = win.descriptor(&mut q, access)? {
                    break desc;
                }
                if Instant::now() >= end {
                    return Err("CM window bind deadline".into());
                }
            };
            control
                .write(index * 25..(index + 1) * 25)?
                .copy_from_slice(&desc.to_bytes());
        }
        transfer(&mut q, &control, 0..50, Transfer::Send)?;
        transfer(&mut q, &control, 50..51, Transfer::Receive)?;
        if control.read(50..51)?[0] != 1 {
            return Err("missing CM write acknowledgement".into());
        }
        let end = completion::deadline();
        while !win.revoke(&mut q)? {
            if Instant::now() >= end {
                return Err("CM window revoke deadline".into());
            }
        }
        if *mr.read(0..10)? != [0x41, 1, 2, 3, 4, 5, 6, 7, 8, 0x41] {
            return Err("remote WRITE or guards".into());
        }
        mr.deregister()?;
    } else {
        q.connect_cm(address)?;
        transfer(&mut q, &control, 0..50, Transfer::Receive)?;
        let descriptor = |range| -> Result<RemoteDescriptor> {
            Ok(RemoteDescriptor::from_bytes(
                (*control.read(range)?).try_into()?,
            )?)
        };
        let read = descriptor(0..25)?;
        let write = descriptor(25..50)?;
        transfer(
            &mut q,
            &control,
            0..8,
            Transfer::Read {
                remote: read,
                offset: 0,
            },
        )?;
        if *control.read(0..8)? != [0x41; 8] {
            return Err("remote READ".into());
        }
        control
            .write(0..8)?
            .copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        transfer(
            &mut q,
            &control,
            0..8,
            Transfer::Write {
                remote: write,
                offset: 0,
            },
        )?;
        transfer(&mut q, &control, 0..1, Transfer::Send)?;
    }
    q.close()?;
    control.deregister()?;
    Ok(())
}
