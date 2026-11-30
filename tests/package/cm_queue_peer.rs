//! Two standard CM connections share one CQ and reuse registered receive buffers.
#![forbid(unsafe_code)]
mod cm_window;
mod completion;
use orbit_rdma::{
    Device, HostBuffer, Limits, Outcome, Permissions, PostStatus, QueueConfig, QueueOptions,
    Reclaim, Request, Transfer, cm::CmListener,
};
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
const PER_QUEUE: usize = 4;

fn main() -> Result {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [role, address, name, port, gid] = args.as_slice() else {
        return Err("expected listen|connect ADDRESS DEVICE PORT GID".into());
    };
    let address: SocketAddr = address.parse()?;
    let mut d = Device::open(name, port.parse()?, gid.parse()?, Limits::default())?;
    let mut listener = match role.as_str() {
        "listen" => {
            let l = CmListener::bind(address, 4)?;
            let mut bound = address;
            bound.set_port(l.local_port());
            println!("Listening on {bound}");
            Some(l)
        }
        "connect" => None,
        _ => return Err("invalid role".into()),
    };
    let receive_tag = if listener.is_some() { 0x40 } else { 0x80 };
    let mut group = d.completion_group(32)?;
    let mut queues = Vec::new();
    for _ in 0..2 {
        let cfg = QueueConfig {
            send_depth: 8,
            receive_depth: 8,
            ..QueueConfig::new(0)
        };
        let id = group.add_with_options(cfg, QueueOptions::default().with_inline_data(8))?;
        if let Some(l) = listener.as_mut() {
            group.accept_cm(id, l)?;
        } else {
            group.connect_cm(id, address)?;
        }
        queues.push(id);
    }
    cm_window::run(&d, listener.as_mut(), address)?;
    drop(listener);
    let mut mr = d.register(HostBuffer::from_vec(vec![0xbd; 80])?, Permissions::Local)?;
    for round in 0..2u8 {
        let mut receiving = Vec::new();
        let mut sending = Vec::new();
        for (q, id) in queues.iter().copied().enumerate() {
            for i in 0..PER_QUEUE {
                let offset = 10 * (q * PER_QUEUE + i) + 1;
                let r = group.submit_one(
                    id,
                    Request::new(mr.range(offset..offset + 8)?, Transfer::Receive),
                )?;
                if r.status != PostStatus::Complete {
                    return Err("uncertain receive".into());
                }
                receiving.push((offset, r.operation));
            }
        }
        for (q, id) in queues.iter().copied().enumerate() {
            for i in 0..PER_QUEUE {
                let mut source = [(receive_tag ^ 0xc0) + (q * PER_QUEUE + i) as u8 + 8 * round; 8];
                let sent = group.send_inline(id, &source)?;
                if sent.status != PostStatus::Complete {
                    return Err("uncertain send".into());
                }
                source.fill(0);
                sending.push(sent);
            }
        }
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let mut pending = receiving.iter().any(|(_, r)| !r.is_reusable());
            for sent in &sending {
                pending |= sent.completion()?.is_none();
            }
            if !pending {
                break;
            }
            if Instant::now() >= until {
                return Err("CM shared CQ deadline".into());
            }
            group.progress()?;
            std::thread::yield_now();
        }
        for sent in sending {
            if !matches!(sent.completion()?, Some(Outcome::Success { bytes: 8, .. })) {
                return Err("inline SEND receipt".into());
            }
        }
        for (index, (offset, op)) in receiving.into_iter().enumerate() {
            if !matches!(op.try_reclaim(), Reclaim::Ready(c) if matches!(c.outcome, Outcome::Success {bytes:8,..}))
            {
                return Err("RECV receipt".into());
            }
            let mut expected = [receive_tag + index as u8 + round * 8; 10];
            expected[0] = 0xbd;
            expected[9] = 0xbd;
            if *mr.read(offset - 1..offset + 9)? != expected {
                return Err("CM data or guard mismatch".into());
            }
        }
    }
    group.close()?;
    drop(group);
    mr.deregister()?;
    d.close()?;
    println!(
        "Verified two CM QPs, shared CQ, registered receives, inline sends and CM window READ/WRITE ({role})."
    );
    Ok(())
}
