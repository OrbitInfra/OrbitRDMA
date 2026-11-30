#![forbid(unsafe_code)]
#[path = "shared-orbit/inline.rs"]
mod inline;
#[path = "../../../shared.rs"]
mod shared;

use orbit_rdma::{
    CompletionGroup, Device, HostBuffer, Limits, Operation, Outcome, Permissions, PostStatus,
    QueueConfig, QueueId, Reclaim, RegisteredMemory, Request, Transfer,
};
use shared::{Load, Result, Sender, Ticket};
use std::collections::VecDeque;

struct Orbit<'a> {
    cfg: &'a Load,
    group: CompletionGroup,
    queues: Vec<QueueId>,
    memory: Vec<RegisteredMemory>,
    pending: Vec<VecDeque<(Ticket, Operation)>>,
}
impl Sender for Orbit<'_> {
    fn post(&mut self, t: Ticket) -> Result {
        let range = self.cfg.range(t.seq);
        let mr = &self.memory[self.cfg.slot(t)];
        mr.write(range.start..range.start + 8)?
            .copy_from_slice(&t.tag());
        let posted = self.group.submit_one(
            self.queues[t.q],
            Request::new(mr.range(range)?, Transfer::Send),
        )?;
        if posted.status != PostStatus::Complete {
            return Err("uncertain SEND post".into());
        }
        self.pending[t.q].push_back((t, posted.operation));
        Ok(())
    }
    fn poll(&mut self, done: &mut Vec<Ticket>) -> Result {
        let count = self.group.progress()?;
        if count == 0 {
            return Ok(());
        }
        for queue in &mut self.pending {
            while queue.front().is_some_and(|(_, op)| op.is_reusable()) {
                let (ticket, op) = queue.pop_front().ok_or("missing SEND handle")?;
                match op.try_reclaim() {
                    Reclaim::Ready(c) if matches!(c.outcome, Outcome::Success{bytes,invalidated_rkey:None} if bytes as usize==self.cfg.bytes) => {
                        done.push(ticket)
                    }
                    _ => return Err("SEND completion or buffer reclamation failed".into()),
                }
            }
        }
        if done.len() != count {
            return Err("unrouted CQE on shared sender".into());
        }
        Ok(())
    }
}
fn main() -> Result {
    let (cfg, listen, mut socket) = Load::open()?;
    if listen {
        return Err("use the common shared-verbs receiver".into());
    }
    let mut device = Device::open(&cfg.device, 1, cfg.gid as u8, Limits::default())?;
    let mut group = device.completion_group(cfg.capacity() as u32)?;
    let mut queues = Vec::new();
    for _ in 0..cfg.qps {
        let config = QueueConfig {
            send_depth: cfg.depth as u32,
            receive_depth: cfg.rx_depth() as u32,
            ..QueueConfig::new(0)
        };
        let id = if cfg!(feature = "inline-send") {
            group.add_with_options(
                config,
                orbit_rdma::QueueOptions::default().with_inline_data(cfg.bytes as u32),
            )?
        } else {
            group.add(config)?
        };
        let local = group.parameters(id)?;
        let (qpn, lid, gid) = shared::peer(&mut socket, local.qpn, local.lid, local.gid)?;
        group.connect(
            id,
            &orbit_rdma::ConnectionParams {
                qpn,
                lid,
                gid,
                ..local
            },
        )?;
        queues.push(id);
    }
    if cfg!(feature = "inline-send") {
        let mut sender = inline::InlineOrbit {
            cfg: &cfg,
            group: &mut group,
            queues: &queues,
            buffers: (0..cfg.qps * cfg.depth)
                .map(|s| cfg.send_buffer(s % cfg.qps))
                .collect(),
            pending: (0..cfg.qps)
                .map(|_| VecDeque::with_capacity(cfg.depth))
                .collect(),
        };
        shared::send(&cfg, &mut sender, &mut socket)?;
        group.close()?;
        drop(group);
        device.close()?;
        return Ok(());
    }
    let mut memory = Vec::new();
    for slot in 0..cfg.qps * cfg.depth {
        memory.push(device.register(
            HostBuffer::from_vec(cfg.send_buffer(slot % cfg.qps))?,
            Permissions::Local,
        )?);
    }
    let pending = (0..cfg.qps)
        .map(|_| VecDeque::with_capacity(cfg.depth))
        .collect();
    let mut sender = Orbit {
        cfg: &cfg,
        group,
        queues,
        memory,
        pending,
    };
    shared::send(&cfg, &mut sender, &mut socket)?;
    sender.group.close()?;
    for mut mr in sender.memory {
        mr.deregister()?;
    }
    drop(sender.group);
    device.close()?;
    Ok(())
}
