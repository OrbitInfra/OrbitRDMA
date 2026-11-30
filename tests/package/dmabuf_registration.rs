//! Register the entire exported allocation supplied as stdin on a named RDMA device.
use orbit_rdma::provider::{self, DeviceHandles, Memory, RegistrationSource};
use std::{
    ffi::CString,
    io,
    os::fd::{AsFd, AsRawFd},
    process,
};

fn check(operation: &str, result: i32) {
    if result != 0 {
        eprintln!(
            "{operation}: {} (errno {result})",
            io::Error::from_raw_os_error(result)
        );
        // This isolated probe never posts work. Leave any partial or uncertain
        // native handles and the export FD with the process through kernel teardown.
        process::exit(1);
    }
}

#[allow(unsafe_code)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let name = CString::new(
        args.next()
            .ok_or("expected DEVICE; pass a dma-buf FD on stdin")?,
    )?;
    if args.next().is_some() {
        return Err("expected just DEVICE".into());
    }
    let export = io::stdin().as_fd().try_clone_to_owned()?;
    let mut file = std::fs::File::from(export);
    // DMA-BUF implements SEEK_END at offset zero to report the export size.
    use std::io::{Seek, SeekFrom};
    let size = usize::try_from(file.seek(SeekFrom::End(0))?)?;
    file.rewind()?;
    if size == 0 {
        return Err("empty export".into());
    }
    let register = provider::dmabuf_verb().ok_or("ibv_reg_dmabuf_mr unavailable")?;
    let mut device = DeviceHandles::default();
    let mut memory = Memory::default();
    // Offset zero maps to this page-aligned IOVA. The CPU never dereferences it.
    const IOVA: usize = 0x10000;
    let source = RegistrationSource::DmaBuf {
        base: IOVA as u64,
        size,
        fd: file.as_raw_fd(),
        register,
    };
    // SAFETY: the process owns the PD and live export FD through successful
    // deregistration. Both MR and PD slots start empty. No QP refers to this MR.
    unsafe {
        check(
            "open_device",
            provider::open_device(&mut device, name.as_ptr()),
        );
        check(
            "ibv_reg_dmabuf_mr",
            provider::register_memory(&mut memory, &device, IOVA as *mut _, size, false, source),
        );
        check(
            "local_key for registered IOVA",
            provider::local_key(&memory, IOVA as u64, size)
                .err()
                .unwrap_or(0),
        );
        if provider::local_key(&memory, IOVA as u64 - 1, 1) != Err(libc::EINVAL) {
            check("out-of-range IOVA accepted", libc::EPROTO);
        }
        check("ibv_dereg_mr", provider::deregister(&mut memory));
        check("ibv_dealloc_pd", provider::dealloc_pd(&mut device));
        check("ibv_close_device", provider::close_device(&mut device));
    }
    println!("Registered and retired {size} dma-buf bytes");
    Ok(())
}
