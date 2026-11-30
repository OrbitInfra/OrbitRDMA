//! Matched, continuously refilled SEND queues. Each peer owns one shared CQ.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::ops::Range;
use std::time::{Duration, Instant};

pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const GUARD: u8 = 0xbd;
pub const POLL_BATCH: usize = 32;

pub struct Load {
    pub device: String,
    pub gid: u32,
    pub bytes: usize,
    pub qps: usize,
    pub depth: usize,
    pub warm: usize,
    pub count: usize,
}
impl Load {
    pub fn open() -> Result<(Self, bool, TcpStream)> {
        let args: Vec<_> = std::env::args().skip(1).collect();
        let [role, addr, bytes, qps, depth, warm, count] = args.as_slice() else {
            return Err(
                "expected listen|connect ADDR BYTES QPS DEPTH WARM_PER_QP COUNT_PER_QP".into(),
            );
        };
        let cfg = Self {
            device: std::env::var("BENCH_DEVICE").unwrap_or_else(|_| "orbit_rxe".into()),
            gid: std::env::var("BENCH_GID")
                .unwrap_or_else(|_| "1".into())
                .parse()?,
            bytes: bytes.parse()?,
            qps: qps.parse()?,
            depth: depth.parse()?,
            warm: warm.parse()?,
            count: count.parse()?,
        };
        if !(16..=1 << 20).contains(&cfg.bytes)
            || !(1..=32).contains(&cfg.qps)
            || !(1..=64).contains(&cfg.depth)
            || cfg.qps * cfg.depth > 256
            || cfg.warm < cfg.depth
            || cfg.count < cfg.depth
            || cfg.warm > 1_000_000
            || cfg.count > 1_000_000
            || cfg.gid > 255
        {
            return Err("invalid message, queue, iteration or GID limit".into());
        }
        let listen = role == "listen";
        let mut socket = match role.as_str() {
            "listen" => {
                let listener = TcpListener::bind(addr)?;
                println!("LISTEN {}", listener.local_addr()?);
                listener.accept()?.0
            }
            "connect" => TcpStream::connect(addr)?,
            _ => return Err("unknown role".into()),
        };
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(Duration::from_secs(60)))?;
        socket.set_write_timeout(Some(Duration::from_secs(60)))?;
        for value in [cfg.bytes, cfg.qps, cfg.depth, cfg.warm, cfg.count] {
            if exchange(&mut socket, (value as u64).to_be_bytes())? != (value as u64).to_be_bytes()
            {
                return Err("peer workload differs".into());
            }
        }
        Ok((cfg, listen, socket))
    }
    pub fn rx_depth(&self) -> usize {
        self.depth * 2
    }
    pub fn capacity(&self) -> usize {
        self.qps * (self.depth + self.rx_depth())
    }
    pub fn slot(&self, ticket: Ticket) -> usize {
        (ticket.seq % self.depth) * self.qps + ticket.q
    }
    pub fn bank(&self, seq: usize) -> usize {
        (seq / self.rx_depth()) % 2
    }
    pub fn range(&self, seq: usize) -> Range<usize> {
        let start = self.bank(seq) * (self.bytes + 2) + 1;
        start..start + self.bytes
    }
    pub fn send_buffer(&self, q: usize) -> Vec<u8> {
        let mut bytes = vec![GUARD; 2 * (self.bytes + 2)];
        for bank in 0..2 {
            let start = bank * (self.bytes + 2) + 1;
            bytes[start..start + self.bytes].copy_from_slice(&self.pattern(q, bank));
        }
        bytes
    }
    pub fn pattern(&self, q: usize, bank: usize) -> Vec<u8> {
        (0..self.bytes)
            .map(|i| ((q * 37 + i * 73 + (i >> 8)) as u8) ^ if bank == 0 { 0 } else { 255 })
            .collect()
    }
}
fn exchange<const N: usize>(s: &mut TcpStream, local: [u8; N]) -> Result<[u8; N]> {
    s.write_all(&local)?;
    let mut peer = [0; N];
    s.read_exact(&mut peer)?;
    Ok(peer)
}
pub fn peer(s: &mut TcpStream, qpn: u32, lid: u16, gid: [u8; 16]) -> Result<(u32, u16, [u8; 16])> {
    let qpn = u32::from_be_bytes(exchange(s, qpn.to_be_bytes())?);
    let lid = u16::from_be_bytes(exchange(s, lid.to_be_bytes())?);
    Ok((qpn, lid, exchange(s, gid)?))
}
pub fn barrier(s: &mut TcpStream) -> Result {
    if exchange(s, *b"R")? != *b"R" {
        return Err("bad phase barrier".into());
    }
    Ok(())
}
pub fn cpu_ns() -> Result<u64> {
    Ok(std::fs::read_to_string("/proc/thread-self/schedstat")?
        .split_whitespace()
        .next()
        .ok_or("missing Linux thread runtime")?
        .parse()?)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ticket {
    pub q: usize,
    pub seq: usize,
}
impl Ticket {
    pub fn tag(self) -> [u8; 8] {
        (((self.seq as u64) << 8) | self.q as u64).to_be_bytes()
    }
}
pub trait Sender {
    fn post(&mut self, t: Ticket) -> Result;
    fn poll(&mut self, done: &mut Vec<Ticket>) -> Result;
}
pub fn send(cfg: &Load, port: &mut impl Sender, s: &mut TcpStream) -> Result {
    for (first, count) in [(0, cfg.warm), (cfg.warm, cfg.count)] {
        barrier(s)?; // Every receiver QP has spare receives before the timer starts.
        let total = cfg.qps * count;
        let mut next = vec![first; cfg.qps];
        let mut retired = next.clone();
        let mut started = vec![0u64; cfg.qps * cfg.depth];
        let mut latencies = Vec::with_capacity(total);
        let mut ready = Vec::with_capacity(POLL_BATCH);
        let mut refill_slots = vec![0_usize; cfg.qps];
        let mut stats = Occupancy::default();
        let mut empty = 0usize;
        let mut polls = 0usize;
        let mut done = 0usize;
        let mut refills = 0usize;
        let mut live_refills = 0usize;
        #[cfg(feature = "send-stages")]
        let (mut post_ns, mut poll_ns) = (0u64, 0u64);
        let cpu_start = cpu_ns()?;
        let begin = Instant::now();
        let ns = || begin.elapsed().as_nanos() as u64;
        // Stripe the initial fill to put every QP to work before filling its SQ.
        for _ in 0..cfg.depth {
            for (q, seq) in next.iter_mut().enumerate() {
                let t = Ticket { q, seq: *seq };
                let now = ns();
                started[cfg.slot(t)] = now;
                port.post(t)?;
                #[cfg(feature = "send-stages")]
                {
                    post_ns += ns() - now;
                }
                stats.post(now, *seq == first);
                *seq += 1;
            }
        }
        while done < total {
            ready.clear();
            #[cfg(feature = "send-stages")]
            let poll_begin = ns();
            port.poll(&mut ready)?;
            polls += 1;
            let observed = ns();
            #[cfg(feature = "send-stages")]
            {
                poll_ns += observed - poll_begin;
            }
            if ready.is_empty() {
                if observed > 120_000_000_000 {
                    return Err("shared CQ progress timeout".into());
                }
                empty += 1;
                std::hint::spin_loop();
                continue;
            }
            let mut to_post = 0;
            for &t in &ready {
                if t.q >= cfg.qps || t.seq != retired[t.q] || t.seq >= next[t.q] {
                    return Err(format!("unexpected SEND completion {t:?}").into());
                }
                latencies.push(observed - started[cfg.slot(t)]);
                retired[t.q] += 1;
                stats.retire(observed, retired[t.q] == next[t.q]);
                if next[t.q] + refill_slots[t.q] < first + count {
                    refill_slots[t.q] += 1;
                    to_post += 1;
                }
            }
            done += ready.len();
            if to_post > 0 {
                refills += 1;
                live_refills += usize::from(stats.pending > 0);
            }
            // Stripe available slots across QPs in the same order for both
            // callers, regardless of the order in which they expose CQEs.
            while to_post > 0 {
                for (q, slots) in refill_slots.iter_mut().enumerate() {
                    if *slots == 0 {
                        continue;
                    }
                    let seq = next[q];
                    let new = Ticket { q, seq };
                    let now = ns();
                    started[cfg.slot(new)] = now;
                    port.post(new)?;
                    #[cfg(feature = "send-stages")]
                    {
                        post_ns += ns() - now;
                    }
                    stats.post(now, seq == retired[q]);
                    next[q] += 1;
                    *slots -= 1;
                    to_post -= 1;
                }
            }
        }
        let elapsed = ns();
        let cpu = cpu_ns()? - cpu_start;
        if retired.iter().any(|&n| n != first + count) || stats.active != 0 || stats.pending != 0 {
            return Err("incomplete shared CQ drain".into());
        }
        barrier(s)?; // A successful phase also requires peer byte and guard validation.
        if first != 0 {
            latencies.sort_unstable();
            println!(
                "TX {total} {elapsed} {cpu} {} {} {} {} {} {polls} {empty} {live_refills} {refills}",
                latencies[total.div_ceil(2) - 1],
                latencies[(total * 99).div_ceil(100) - 1],
                stats.max,
                stats.area,
                stats.multi
            );
            #[cfg(feature = "send-stages")]
            println!("STAGES {post_ns} {poll_ns}");
        }
    }
    Ok(())
}
#[derive(Default)]
struct Occupancy {
    last: u64,
    pending: usize,
    active: usize,
    max: usize,
    area: u128,
    multi: u64,
}
impl Occupancy {
    fn tick(&mut self, now: u64) {
        let dt = now - self.last;
        self.area += dt as u128 * self.pending as u128;
        if self.active >= 2 {
            self.multi += dt;
        }
        self.last = now;
    }
    fn post(&mut self, now: u64, first_on_qp: bool) {
        self.tick(now);
        self.pending += 1;
        self.max = self.max.max(self.pending);
        self.active += usize::from(first_on_qp);
    }
    fn retire(&mut self, now: u64, last_on_qp: bool) {
        self.tick(now);
        self.pending -= 1;
        self.active -= usize::from(last_on_qp);
    }
}
