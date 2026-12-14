//! Standard `ibv_reg_dmabuf_mr` registration example (standard verbs headers only).
#![allow(unsafe_code)]

use orbit_rdma::{AccessFlags, Limits, ProtectionDomain};
use std::{error::Error, fs::File, os::fd::AsRawFd};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dev, port, gid, fd_path, iova, offset, len] = args.as_slice() else {
        return Err(
            "usage: dmabuf_registration DEVICE PORT GID DMABUF_PATH IOVA OFFSET LEN".into(),
        );
    };
    let pd = ProtectionDomain::open(dev, port.parse()?, gid.parse()?, Limits::default())?;
    let file = File::open(fd_path)?;
    let iova: u64 = iova.parse()?;
    let offset: u64 = offset.parse()?;
    let len: usize = len.parse()?;

    // SAFETY: example demonstrates the standard IOVA-aware dma-buf registration API;
    // the caller keeps `file` alive until `mr.deregister()` succeeds.
    let mr = unsafe {
        pd.register_dmabuf(
            iova,
            offset,
            len,
            file.as_raw_fd(),
            AccessFlags::SLAB_RW,
            None,
        )
    }?;
    println!(
        "registered dma-buf MR: iova=0x{:x} len={} lkey=0x{:x} rkey=0x{:x}",
        mr.iova(),
        mr.len(),
        mr.lkey(),
        mr.rkey()
    );
    mr.deregister()?;
    pd.close()?;
    Ok(())
}
