#![forbid(unsafe_code)]
#[path = "shared-orbit/inline.rs"]
mod inline;
#[path = "../../../shared.rs"]
mod shared;

use orbit_rdma::{
    AccessFlags, CompletionStatus, ConnectionParams, CqGroup, HostBuffer, Limits, MemberId,
    ProtectionDomain, QpBuilder, RegisteredBuffer, SendWr,
};
use shared::{Load, Result, Sender, Ticket};

struct Orbit<'a> {
    cfg: &'a Load,
    group: CqGroup<Ticket>,
    queues: Vec<MemberId>,
    /// Two independent registered banks per `(qp, depth_slot)` so writing the
    /// next bank never collides with an in-flight read lease on the active bank.
    banks: Vec<[RegisteredBuffer; 2]>,
}

impl Sender for Orbit<'_> {
    fn post(&mut self, t: Ticket) -> Result {
        let bank = self.cfg.bank(t.seq);
        let buf = &self.banks[self.cfg.slot(t)][bank];
        buf.write(1..9)?.copy_from_slice(&t.tag());
        let sge = buf.mr()?.sge(1, self.cfg.bytes as u32)?;
        let (_, outcome) = self
            .group
            .post_send_one(self.queues[t.q], SendWr::send(sge), t)
            .map_err(|(e, _)| e)?;
        if outcome.uncertain || outcome.accepted != 1 {
            return Err("uncertain SEND post".into());
        }
        Ok(())
    }

    fn poll(&mut self, done: &mut Vec<Ticket>) -> Result {
        let mut failed = false;
        let expected_bytes = self.cfg.bytes as u32;
        let count = self.group.poll(|_, c| {
            if matches!(
                c.status,
                CompletionStatus::Success {
                    bytes,
                    invalidated_rkey: None,
                    ..
                } if bytes == expected_bytes
            ) {
                done.push(c.token);
            } else {
                failed = true;
            }
        })?;
        if failed || done.len() != count {
            return Err("SEND completion failed or unrouted".into());
        }
        Ok(())
    }
}

fn main() -> Result {
    let (cfg, listen, mut socket) = Load::open()?;
    if listen {
        return Err("use the common shared-verbs receiver".into());
    }
    let pd = ProtectionDomain::open(&cfg.device, 1, cfg.gid as u8, Limits::default())?;
    let mut group: CqGroup<Ticket> = pd.create_cq_group(cfg.capacity() as u32, false)?;
    let mut queues = Vec::with_capacity(cfg.qps);
    for _ in 0..cfg.qps {
        let mut builder = QpBuilder::new()
            .send_depth(cfg.depth as u32)
            .recv_depth(cfg.rx_depth() as u32)
            .psn(0);
        if cfg!(feature = "inline-send") {
            builder = builder.max_inline_data(cfg.bytes as u32);
        }
        let id = group.add(builder)?;
        let local = group.params(id)?;
        let (qpn, lid, gid) = shared::peer(&mut socket, local.qpn, local.lid, local.gid)?;
        group.connect(
            id,
            &ConnectionParams {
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
        };
        shared::send(&cfg, &mut sender, &mut socket)?;
        group.close()?;
        pd.close()?;
        return Ok(());
    }

    let mut banks = Vec::with_capacity(cfg.qps * cfg.depth);
    for slot in 0..cfg.qps * cfg.depth {
        let q = slot % cfg.qps;
        let mut make_bank = |b: usize| -> Result<RegisteredBuffer> {
            let mut bytes = vec![shared::GUARD; cfg.bytes + 2];
            bytes[1..1 + cfg.bytes].copy_from_slice(&cfg.pattern(q, b));
            Ok(pd.register_buffer(HostBuffer::from_vec(bytes)?, AccessFlags::LOCAL_WRITE)?)
        };
        banks.push([make_bank(0)?, make_bank(1)?]);
    }
    let mut sender = Orbit {
        cfg: &cfg,
        group,
        queues,
        banks,
    };
    shared::send(&cfg, &mut sender, &mut socket)?;
    sender.group.close()?;
    for [mut b0, mut b1] in sender.banks {
        b0.deregister()?;
        b1.deregister()?;
    }
    pd.close()?;
    Ok(())
}
