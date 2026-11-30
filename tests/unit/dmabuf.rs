use super::provider::isolated;
use orbit_rdma::provider::{
    DeviceHandles, Memory, RegistrationSource, deregister, dmabuf_verb, open_device,
    register_memory,
};
use std::{fs::File, os::fd::AsRawFd};

#[test]
#[allow(unsafe_code)]
fn standard_import_and_failed_retirement_keep_the_callers_handles() {
    isolated(
        "dmabuf::standard_import_and_failed_retirement_keep_the_callers_handles",
        |p| {
            let mut device = DeviceHandles::default();
            let mut memory = Memory::default();
            // The fixture checks a real file descriptor and the verbs arguments; it does not perform DMA.
            let export = File::open("/dev/zero").unwrap();
            #[repr(align(65536))]
            struct Allocation([u8; 96]);
            let mut bytes = Box::new(Allocation([0; 96]));
            let base = bytes.0.as_mut_ptr();
            let address = base.wrapping_add(32);
            let register = dmabuf_verb().unwrap();
            let source = |size, fd| RegistrationSource::DmaBuf {
                base: base as u64,
                size,
                fd,
                register,
            };
            // SAFETY: the isolated CPU provider owns the handles, and the PD, FD and
            // bytes remain live through all calls. No QP or device accesses these bytes.
            unsafe {
                assert_eq!(open_device(&mut device, c"cpu-first".as_ptr()), 0);
                let mut import = |source, ptr, length| {
                    register_memory(&mut memory, &device, ptr, length, false, source)
                };
                let fd = export.as_raw_fd();
                assert_eq!(
                    import(RegistrationSource::Unavailable, address.cast(), 64),
                    libc::EOPNOTSUPP
                );
                assert_eq!(import(source(96, -1), address.cast(), 64), libc::EBADF);
                assert_eq!(import(source(95, fd), address.cast(), 64), libc::EINVAL);
                assert_eq!(
                    import(source(96, fd), base.wrapping_sub(1).cast(), 1),
                    libc::EINVAL
                );
                assert_eq!(import(source(96, fd), address.cast(), 0), libc::EINVAL);
                assert_eq!(p.count("dmabuf"), 0);
                p.fault("dmabuf", "");
                assert_eq!(import(source(96, fd), address.cast(), 64), libc::EOPNOTSUPP);
                assert_eq!(p.count("mr"), 0);
                p.fault("", "");
                assert_eq!(import(source(96, fd), address.cast(), 64), 0);
                let mr = memory.mr;
                assert!(!mr.is_null());
                assert!(orbit_rdma::provider::local_key(&memory, address as u64, 64).is_ok());
                assert!(orbit_rdma::provider::local_key(&memory, base as u64, 64).is_err());
                assert_eq!(deregister(&mut memory), 0);
                assert!(memory.mr.is_null());
                assert_eq!(
                    register_memory(
                        &mut memory,
                        &device,
                        address.cast(),
                        64,
                        false,
                        source(96, fd)
                    ),
                    0
                );
                let live = memory.mr;
                p.fault("free_mr", "");
                assert_eq!(deregister(&mut memory), libc::EIO);
                assert_eq!(memory.mr, live);
                assert_eq!(p.count("mr"), 0);
                export.metadata().unwrap();
                // Quarantine the external owners on an ambiguous destroy. The isolated
                // fixture process reclaims them on exit; never retry or tear down the PD.
                let _quarantine = Box::leak(Box::new((device, memory, bytes, export)));
            }
        },
    );
}
