#[path = "../../../shared.rs"]
mod shared;
use ibverbs::{
    CompletionQueue, Gid, MemoryRegion, QueuePair, QueuePairEndpoint, ibv_qp_type, ibv_wc,
    ibv_wc_opcode,
};
use shared::{GUARD, Load, POLL_BATCH, Result, Sender, Ticket};
use std::net::TcpStream;
use std::time::Instant;

struct Native<'a, 'ctx> {
    cfg: &'a Load,
    cq: &'a CompletionQueue<'ctx>,
    queues: Vec<QueuePair<'a>>,
    qpns: Vec<u32>,
    memory: Vec<MemoryRegion<u8>>,
    cqes: [ibv_wc; POLL_BATCH],
}
fn decode(w: &ibv_wc, opcode: ibv_wc_opcode::Type, qpns: &[u32]) -> Result<Ticket> {
    let id = w.wr_id();
    let t = Ticket {
        q: (id & 255) as usize,
        seq: (id >> 8) as usize,
    };
    if !w.is_valid() || w.opcode() != opcode || qpns.get(t.q) != Some(&w.qp_num) {
        return Err(format!(
            "foreign or failed CQE: QPN {}, WR {id}, {:?}",
            w.qp_num,
            w.error()
        )
        .into());
    }
    Ok(t)
}
impl Sender for Native<'_, '_> {
    fn post(&mut self, t: Ticket) -> Result {
        let range = self.cfg.range(t.seq);
        let mr = &mut self.memory[self.cfg.slot(t)];
        mr[range.start..range.start + 8].copy_from_slice(&t.tag());
        // SAFETY: each slot has its own MR. The shared loop only reposts it after
        // its own successful, identity-checked SEND CQE. Both banks stay registered.
        unsafe {
            self.queues[t.q].post_send(mr, range, u64::from_be_bytes(t.tag()))?;
        }
        Ok(())
    }
    fn poll(&mut self, done: &mut Vec<Ticket>) -> Result {
        for w in self.cq.poll(&mut self.cqes)? {
            done.push(decode(w, ibv_wc_opcode::IBV_WC_SEND, &self.qpns)?);
        }
        Ok(())
    }
}
fn receive_slot(cfg: &Load, t: Ticket) -> usize {
    (t.seq % cfg.rx_depth()) * cfg.qps + t.q
}
impl Native<'_, '_> {
    fn post_rx(&mut self, t: Ticket) -> Result {
        let mr = &mut self.memory[receive_slot(self.cfg, t)];
        // SAFETY: the receive ring only posts a fresh or retired slot. The
        // successful RECV CQE is validated before reading or recycling its bytes.
        unsafe {
            self.queues[t.q].post_receive(
                mr,
                1..1 + self.cfg.bytes,
                u64::from_be_bytes(t.tag()),
            )?;
        }
        Ok(())
    }
    fn receive(&mut self, s: &mut TcpStream) -> Result {
        let cfg = self.cfg;
        let patterns: Vec<_> = (0..cfg.qps)
            .map(|q| [cfg.pattern(q, 0), cfg.pattern(q, 1)])
            .collect();
        for (first, count) in [(0, cfg.warm), (cfg.warm, cfg.count)] {
            for seq in first..first + count.min(cfg.rx_depth()) {
                for q in 0..cfg.qps {
                    self.post_rx(Ticket { q, seq })?;
                }
            }
            let mut next = vec![first; cfg.qps];
            let total = cfg.qps * count;
            let mut received = 0usize;
            let mut refill = Vec::with_capacity(POLL_BATCH);
            shared::barrier(s)?;
            let begin = Instant::now();
            let start_cpu = shared::cpu_ns()?;
            while received < total {
                refill.clear();
                for w in self.cq.poll(&mut self.cqes)? {
                    let t = decode(w, ibv_wc_opcode::IBV_WC_RECV, &self.qpns)?;
                    if t.seq != next[t.q] || t.seq >= first + count || w.len() != cfg.bytes {
                        return Err(format!("bad RECV slot or length {t:?} {}", w.len()).into());
                    }
                    let mr = &self.memory[receive_slot(cfg, t)];
                    let pattern = &patterns[t.q][cfg.bank(t.seq)];
                    if mr[0] != GUARD
                        || mr[cfg.bytes + 1] != GUARD
                        || mr[1..9] != t.tag()
                        || mr[9..1 + cfg.bytes] != pattern[8..]
                    {
                        return Err(format!("RECV payload or guard mismatch {t:?}").into());
                    }
                    next[t.q] += 1;
                    received += 1;
                    let seq = t.seq + cfg.rx_depth();
                    if seq < first + count {
                        refill.push(Ticket { seq, ..t });
                    }
                }
                for &t in &refill {
                    self.post_rx(t)?;
                }
                if begin.elapsed().as_secs() > 120 {
                    return Err("receiver timeout".into());
                }
            }
            let cpu = shared::cpu_ns()? - start_cpu;
            shared::barrier(s)?;
            if first != 0 {
                println!("RX {received} {cpu}");
            }
        }
        Ok(())
    }
}
fn main() -> Result {
    let (cfg, listen, mut socket) = Load::open()?;
    let devices = ibverbs::devices()?;
    let dev = devices
        .iter()
        .find(|d| {
            d.name()
                .is_some_and(|n| n.to_bytes() == cfg.device.as_bytes())
        })
        .ok_or("device missing")?;
    let ctx = dev.open()?;
    if ctx
        .gid_table()
        .get(cfg.gid as usize)
        .is_none_or(|entry| entry.port_num != 1 || entry.gid_index != cfg.gid)
    {
        return Err("select a populated GID entry on port 1".into());
    }
    let pd = ctx.alloc_pd()?;
    let cq = ctx.create_cq(cfg.capacity() as i32, 0)?;
    let mut queues = Vec::new();
    let mut qpns = Vec::new();
    for _ in 0..cfg.qps {
        let pre = pd
            .create_qp(&cq, &cq, ibv_qp_type::IBV_QPT_RC)
            .set_gid_index(cfg.gid)
            .set_max_send_wr(cfg.depth as u32)
            .set_max_recv_wr(cfg.rx_depth() as u32)
            .set_min_rnr_timer(12)
            .set_timeout(14)
            .set_retry_count(7)
            .set_rnr_retry(7)
            .build()?;
        let local = pre.endpoint();
        let gid = local.gid.ok_or("GID missing")?;
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&gid.subnet_prefix().to_be_bytes());
        bytes[8..].copy_from_slice(&gid.interface_id().to_be_bytes());
        let (num, lid, raw) = shared::peer(&mut socket, local.num, local.lid, bytes)?;
        let mut gid = Gid::default();
        gid.as_mut().raw = raw;
        queues.push(pre.handshake(QueuePairEndpoint {
            num,
            lid,
            gid: Some(gid),
        })?);
        qpns.push(local.num);
    }
    let mut memory = Vec::new();
    let slots = if listen { cfg.rx_depth() } else { cfg.depth };
    for slot in 0..slots * cfg.qps {
        let size = (cfg.bytes + 2) * if listen { 1 } else { 2 };
        let mut mr = pd.allocate::<u8>(size)?;
        if listen {
            mr.fill(GUARD);
        } else {
            mr.copy_from_slice(&cfg.send_buffer(slot % cfg.qps));
        }
        memory.push(mr);
    }
    let mut port = Native {
        cfg: &cfg,
        cq: &cq,
        queues,
        qpns,
        memory,
        cqes: [ibv_wc::default(); POLL_BATCH],
    };
    let run = if listen {
        port.receive(&mut socket)
    } else {
        shared::send(&cfg, &mut port, &mut socket)
    };
    if let Err(error) = run {
        // The baseline API exposes raw DMA ownership. Terminate this isolated
        // process on an uncertain post/poll rather than dropping live MRs.
        eprintln!("{error}");
        std::process::exit(1);
    }
    Ok(())
}
