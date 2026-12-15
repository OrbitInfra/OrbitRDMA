# OrbitRDMA v0.4 Architecture & Qualification Notes

## Overview

OrbitRDMA `0.4.0` consolidates the crate into a single zero-allocation, lock-free RDMA foundation directly powering [OrbiTE](https://github.com/OrbitInfra/OrbiTE) and standalone Rust RDMA callers:

- **Removed legacy layers**: The redundant `0.3.x` `provider` abstraction and vendor-specific `mlx5` DevX module were removed (`-10,170` net LOC across PR #11 and PR #12).
- **Unified `core` API**:
  - `ProtectionDomain`: Lock-free atomic `Budget` / `Limits` (`Limits::unlimited()` compiles to relaxed atomic adds with zero mutexes).
  - `MemoryRegion` & `MemoryWindow`: Static slab MRs (`AccessFlags::SLAB_RW`) for 0-RTT RDMA READ/WRITE plus optional Type-2B MW bind/invalidate for strict per-transfer hardware scoping, and `register_dmabuf` (`dmabuf` feature) for standard GPUDirect RDMA.
  - `Qp<T, Init>` / `Qp<T, Rts>`: Compile-time RC queue state transitions with O(1) fixed `SlotRing` tracking, batched `post_send` / `post_recv`, and selective signaling.
  - `CqGroup<T>`: Single-thread-owned, O(1) tag-routed shared completion queue across multiple QPs.
  - `SharedReceiveQueue<T>`: Shared receive ring across RC QPs.
- **Thin `safe` facade**: `HostBuffer`, `RegisteredBuffer`, and `BufferLoan` built directly on `core` with atomic shared-read / exclusive-write loans.

## Single-host Soft-RoCE (`rxe`) smoke test

On a Linux host with a configured `rdma_rxe` device:

```sh
cargo build --locked --example host_peer
bash tests/peer-loopback.sh target/debug/examples/host_peer orbit_rxe 1 1 50

cargo build --locked --features tokio --example async_peer
bash tests/peer-loopback.sh target/debug/examples/async_peer orbit_rxe 1 1 50
```

## Two-host physical RNIC qualification (pending hardware run)

1. Build and run `host_peer` and `benches/comparison` (`shared-orbit` vs raw `shared-verbs`) across InfiniBand and RoCEv2 pairs at QD1, QD16, and QD32.
2. Verify `dmabuf_registration` on an NVIDIA GPU + `ibv_reg_dmabuf_mr`-capable RNIC.
3. Publish `orbit-rdma 0.4.0` to crates.io and drop `[patch.crates-io]` from downstream `OrbiTE` and `OrbitKV`.
