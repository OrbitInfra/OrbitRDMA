# RC latency comparison

The three binaries use the same 4,096-byte payload and guard bytes. Each pair of peers uses one long-lived RC QP on the RXE device named `orbit_rxe`, port 1, GID index 1. The runner pins the two processes to different CPUs and alternates execution order across rounds. Use a quiet machine. QD1 measures local completion latency, including the respective public submission and completion APIs. The receiver checks the payload separately. The TCP readiness byte happens before the timed interval. Busy-poll SEND and Tokio SEND use different waiting strategies.

From the repository root on Linux with rdma-core, CMake, libclang and librdmacm development files installed:

```bash
export CARGO_TARGET_DIR=/tmp/orbit-compare
for peer in verbs asyn orbit; do
    cargo build --release --locked --manifest-path "benches/comparison/$peer/Cargo.toml"
done
BENCH_BIN_DIR="$CARGO_TARGET_DIR/release" python3 benches/comparison/run.py 16
```

Build the Orbit caller with `--features single` to select `submit_one`. Its default calls the existing list API even at QD1. To compare revisions, build the same caller against each checkout, save each executable with its own `bench-NAME` basename, then supply pairs such as `old:send new:send old:burst new:burst` after the round count. QD1 has 500 warmups and 5,000 timed operations per process pair. The QD32 burst posts 32 individually signaled WRITEs in one native list and drains all receipts before starting the next batch. It reports time per batch over 450 measured batches after 50 warmups. All 32 writes target the same 4 KiB range on a single RC QP. This measures queue overhead and is not a streaming link-bandwidth test. The summary is the median of the individual round percentiles.

The lockfiles pin ibverbs 0.9.2 and async-rdma 0.5.0, including the previously published transitive dependency used by async-rdma. Soft-RoCE timings characterize the software provider and this workload. Run on two physical hosts to publish NIC throughput or cross-host tail latency.

For the busy-polling RC SEND path, compare these workloads with the same build and receiver:

```bash
cargo build --release --locked --features single --manifest-path benches/comparison/orbit/Cargo.toml
BENCH_BIN_DIR="$CARGO_TARGET_DIR/release" python3 benches/comparison/run.py 24 \
    verbs:send orbit:send orbit:send_polled orbit:send_reuse
```

`send` selects a fresh range and uses the ordinary submit/progress/reclaim loop. `send_polled` selects the same range inside the timer and calls `send_and_poll`. `send_reuse` gives the previous completion's range back to the next SEND. All three include the DMA loan, its retirement, and a successful byte-count check in the timed interval. The receiver uses the ordinary RECV path in all three modes.

Build both callers a second time with `--features send-stages` (and `single` for OrbitRDMA) to time submit, CQ progress and reclaim separately. Stage timestamps perturb the run. Use ordinary release builds for end-to-end comparisons. When benchmarking a published OrbitRDMA version, set the Orbit caller's dependency to the exact registry version, resolve its lockfile, and check the registry checksum.

## Continuous SENDs on a shared CQ

Each sender uses one RC QP per lane and one poller for a single physical CQ.
Compare OrbitRDMA's public `CompletionGroup` to Rust `ibverbs` 0.9.2 with
the same `shared-verbs` receiver binary in every run. Each SEND is signaled.
The client refills retired slots in the same round-robin QP order for both senders, without a per-message TCP handshake. One
CQ poll can return up to 32 completions. With four QPs at depth 16, the
64-slot sender checks that it refilled while other sends were outstanding.
These are ordinary SENDs. OrbiTE's fenced grant protocol has a separate ACK.

On a Linux Docker host configured for RXE, pass the RDMA device to the
container, use host networking and allow sufficient locked memory. The
reference wrapper uses port 1. Choose active matching Ethernet GIDs; the
defaults are `BENCH_DEVICE=orbit_rxe` and `BENCH_GID=1`.

```bash
for tc in stable 1.85.0; do
    for impl in verbs orbit; do
        cargo +"$tc" build --locked --release \
            --manifest-path "benches/comparison/$impl/Cargo.toml" \
            --bin "shared-$impl" --target-dir "/tmp/shared-$tc"
    done
done
python3 benches/comparison/shared_load.py \
    --build stable=/tmp/shared-stable/release --build 1.85.0=/tmp/shared-1.85.0/release \
    --rounds 8 --out /tmp/shared-cq-results
```

The runner chooses two different available CPUs, or accepts `--cpus RX TX`.
It rotates workloads and alternates the order of the two senders within each
paired round. The default matrix measures 64 B, 4 KiB and 1 MiB with QP
count × sender depth 1×1, 1×8, 4×1, 4×8 and 4×16. Warmup and measured phases
each drain once at their boundary. The receiver preposts two slots per sender
slot, verifies QP, work ID, receive length, sequence, every payload byte and
both guards before recycling each slot. The payload body alternates on every
reuse of a receive slot. Both senders use the same registered-buffer layout.

`samples.jsonl` holds one record per process pair and `summary.json` reports
medians across pairs. Latency runs from the start of submission (including
stamping the sequence in the slot) to application observation of a matching
local completion. Payload throughput and completions per second use sender
wall time. OrbitRDMA routes the shared CQEs and the caller reclaims its per-QP operation handles. The reference checks the QPN, WR ID, status and opcode directly in the CQ batch. Completions per sender CPU-second use Linux thread runtime;
receiver CPU time is also recorded. The mean and peak outstanding SENDs,
time with two or more QPs outstanding, and the share of refills with pending
SENDs describe software-visible work. They do not measure packets simultaneously
on the wire. End-to-end OrbiTE ACK latency and NIC line rate require their own runs.

For a separate diagnostic, rebuild the two senders with `--features send-stages`
in a different output directory. Pass `--stages --receiver PATH` to the driver,
using the original receiver. The extra clocks report submission (including the
slot stamp) and shared CQ poll, dispatch and reclaim per completed SEND. Use
the uninstrumented binaries for throughput and tail-latency comparisons.

### Docker Soft-RoCE measurements on 2026-11-30

On one Debian 12 arm64 VM (Linux 6.1.0-57, rdma-core 44.0-2, active MTU 1024),
four QPs at depth 16 kept about 46–49 SENDs outstanding on average. The sender
refilled while other work remained outstanding in every measured refill in
these runs. Each cell below is the median of eight within-round ratios of
OrbitRDMA throughput to ibverbs 0.9.2. All runs used the same receiver and
round-robin refill order. Ratios near 1 varied across rounds.

| Payload | Rust 1.100.1 | Rust 1.85.0 |
| --- | ---: | ---: |
| 64 B | 0.844 | 0.818 |
| 4 KiB | 0.926 | 0.937 |
| 1 MiB | 1.004 | 0.989 |

At 64 B, the diagnostic runs attributed an additional 201 ns (stable) and
221 ns (1.85) per SEND to the submission interval, and 63 ns and 64 ns to
polling, dispatch and reclaim. These are medians of paired differences. The
submission interval includes the checked buffer update, DMA loan and provider
call. Runs on physical NICs and OrbiTE protocol ACKs require separate evidence.

### Inline SEND on the same RXE workload

To build the inline sender, rebuild `shared-orbit` from the orbit benchmark manifest
with `--features inline-send` into a separate target directory. Place the same
`shared-verbs` build beside the two senders and pass their directories to
`shared_load.py --build registered=DIR --build inline=DIR --sizes 64 --shapes 4x16`.
Use a fixed receiver binary. Each slot submits the same changing tag and payload,
and the receiver checks every byte and guard. Both senders request a signaled CQE
for every SEND. The inline build requests the payload length at QP creation.

On the 2026-11-30 Debian 12 arm64 Docker/RXE run (Linux 6.1.0-57, MTU 1024),
four QPs at depth 16 each sent 512 warm-up and 4096 measured messages per QP per
process. Eight balanced rounds used a single stable-built receiver. The values
below are medians of within-round throughput ratios for 64-byte messages.

| Sender comparison | Rust 1.100.1 | Rust 1.85.0 |
| --- | ---: | ---: |
| Candidate inline / released 0.3.0 registered SEND | 1.215 | 1.152 |
| Candidate inline / candidate registered SEND | 1.161 | 1.121 |
| Candidate inline / Rust ibverbs 0.9.2 ordinary SEND | 0.928 | 0.867 |

Separate clock-instrumented runs measured the following mean nanoseconds per
SEND in each process, reported as the median across eight rounds. The middle
interval covers the DMA loan on a registered source or the in-flight byte charge
on an inline source. The last interval measures the provider callback itself.
The timestamped build adds clock overhead and excludes other preparation and
completion work from these three intervals.

| Submission interval | Stable registered / inline (ns) | Rust 1.85 registered / inline (ns) |
| --- | ---: | ---: |
| Update message tag and prepare the source range | 54.5 / 17.6 | 66.0 / 18.5 |
| Acquire source loan or inline byte charge | 29.0 / 21.1 | 28.5 / 21.0 |
| Provider post | 1345.8 / 1262.1 | 1348.8 / 1316.1 |

OrbiTE at `ede37dd` uses its existing provider-owned fenced SEND and peer grant ACK.
A separate two-QP RXE run kept that protocol identical with the released and patched
libraries. Each toolchain/build contributed 960 measured grants over eight paired
process blocks. From requester post entry to protocol ACK, pooled P50 was
163.8 / 166.4 µs (released / candidate) on stable and 164.5 / 164.1 µs on 1.85.
The paired block-median difference intervals included zero on both compilers.
These timings apply to software RXE and the measured application protocol.
