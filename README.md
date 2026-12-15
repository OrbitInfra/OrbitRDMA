# OrbitRDMA

**OrbitRDMA** (`orbit-rdma` v0.4.0) is a zero-allocation, lock-free Linux RDMA library in Rust designed for high-throughput transfer engines such as [OrbiTE](https://github.com/OrbitInfra/OrbiTE) and [OrbitKV](https://github.com/OrbitInfra/OrbitKV).

It supports one-sided RDMA `READ` / `WRITE` / atomics and two-sided `SEND` / `RECV` over Reliable Connected (RC) queue pairs, with runtime-loaded `libibverbs.so.1` (zero link-time dependency on native verbs libraries).

## Architecture (`v0.4.0`)

OrbitRDMA is organized into three crisp layers:

1. **`sys` (private runtime loader)**: Dynamically resolves `libibverbs.so.1` (and optionally `librdmacm.so.1` under `cm`) on first device open/discovery. Applications that do not initialize RDMA never load verbs libraries.
2. **`core` (zero-allocation O(1) data plane)**:
   - **`ProtectionDomain`**: Device/port/GID open, capabilities query, async events, and lock-free atomic resource budgeting (`Limits::default()` or `Limits::unlimited()`).
   - **`MemoryRegion` & `MemoryWindow`**: Default **0-RTT persistent slab MR** (`AccessFlags::SLAB_RW`) for RDMA READ/WRITE without per-transfer handshakes, plus optional Type-2B `MemoryWindow` (`bind_window` / `invalidate_window`) for strict per-transfer hardware revocation. Supports standard Linux `dma-buf` registration (`dmabuf` feature) for NVIDIA GPUDirect RDMA.
   - **Type-State RC `Qp<T, State>`**: `QpBuilder` → `Qp<T, Init>` (pre-post receives safely before connection) → `Qp<T, Rts>` (batched `post_send` / `post_recv`, selective signaling, inline `SEND`, O(1) `SlotRing` tracking).
   - **`CqGroup<T>`**: O(1) tag-routed shared completion queue across multiple QPs on one worker thread (eliminating per-QP locks and heap allocations on poll/dispatch).
   - **`SharedReceiveQueue<T>`**: Shared receive queue with O(1) slot reclamation across RC QPs.
   - **`inventory`**: Linux sysfs/verbs port, GID, netdev, and link-speed discovery helpers.
3. **`safe` (thin lock-free host-buffer facade)**:
   - `HostBuffer`, `RegisteredBuffer`, and `BufferLoan` provide `#![forbid(unsafe_code)]` safe host memory ownership with atomic shared-read / exclusive-write loans directly over `core`.

## Prerequisites

- Linux (`x86_64` or `aarch64`), Rust **1.85+** (edition 2024).
- Build-time headers: `gcc`, `clang`, `libclang-dev`, `libibverbs-dev` (plus `librdmacm-dev` if enabling `cm`).

## Cargo Features

| Feature | Default | Description |
| --- | --- | --- |
| *(default)* | yes | Runtime-loaded `libibverbs`, `core`, `safe`, `inventory`, no Tokio or CM dependency |
| `dmabuf` | no | Standard `ibv_reg_dmabuf_mr` registration on `ProtectionDomain::register_dmabuf` |
| `tokio` | no | Async `connect_over_async` and reactor-integrated CQ event waiting |
| `cm` | no | Blocking RDMA-CM (`librdmacm.so.1`) listener/connector (`orbit_rdma::cm`) |

## Quick Start

### 1. Discover RDMA devices

```rust,no_run
fn main() -> Result<(), orbit_rdma::Error> {
    for (name, node) in orbit_rdma::inventory::device_nodes()? {
        println!("{name} ({node})");
    }
    Ok(())
}
```

### 2. Connect a Type-State RC QP and Transfer Registered Buffers

```rust,no_run
use orbit_rdma::{
    AccessFlags, BufferLoan, CompletionStatus, HostBuffer, Limits, ProtectionDomain, QpBuilder,
    SendWr,
};
use std::{net::TcpStream, time::{Duration, Instant}};

fn send_message(
    dev: &str,
    port: u8,
    gid_index: u8,
    stream: &mut TcpStream,
) -> Result<(), orbit_rdma::Error> {
    let pd = ProtectionDomain::open(dev, port, gid_index, Limits::default())?;
    let mut buf = pd.register_buffer(
        HostBuffer::from_vec(vec![0u8; 4096])?,
        AccessFlags::SLAB_RW,
    )?;
    buf.write(0..16)?.copy_from_slice(b"hello orbit-v0.4");

    let qp_init = QpBuilder::<BufferLoan>::new().psn(0x1001).build(&pd)?;
    let mut qp = qp_init.connect_over(stream)?;

    let (sge, loan) = buf.read_loan(0..16)?;
    qp.post_send_one(SendWr::send(sge), loan).map_err(|(e, _)| e)?;

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut done = false;
    while !done {
        qp.wait_progress(deadline, |c| {
            if matches!(c.status, CompletionStatus::Success { .. }) {
                done = true;
            }
        })?;
    }
    qp.close()?;
    buf.deregister()?;
    pd.close()
}
```

See the runnable examples in [tests/package/](tests/package/):
- `host_peer`: two-process RC SEND/RECV over TCP handshake
- `async_peer`: Tokio-integrated async handshake and CQ waiting (`--features tokio`)
- `cm_peer`: RDMA-CM establishment (`--features cm`)
- `dmabuf_registration`: standard `ibv_reg_dmabuf_mr` registration (`--features dmabuf`)

## Verification & Hardware Scope

- **Linux CPU CI** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)): Runs `rustfmt`, `clippy -D warnings`, unit/ownership tests, packaged consumer builds, ELF no-native-link checks, and shared-CQ comparison harness builds on `ubuntu-24.04` and `ubuntu-24.04-arm` across Rust `stable` and `1.85.0`.
- **Hardware qualification**: Physical InfiniBand / RoCEv2 RNIC and GPUDirect RDMA throughput/tail-latency benchmarks require dedicated two-host hardware runs; CPU CI verifies API, ownership, and runtime isolation contracts only.

See [docs/development-plan.md](docs/development-plan.md) for architecture notes and single-host Soft-RoCE (`rxe`) commands.

## License

Licensed under [Apache-2.0](LICENSE).
