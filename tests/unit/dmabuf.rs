use super::provider::isolated;
use orbit_rdma::{AccessFlags, Error, Limits, ProtectionDomain};
use std::{fs::File, os::fd::AsRawFd};

#[test]
#[allow(unsafe_code)]
fn dmabuf_registration_tracks_iova_and_quarantines_on_dereg_failure() {
    isolated(
        "dmabuf::dmabuf_registration_tracks_iova_and_quarantines_on_dereg_failure",
        |p| {
            let pd = ProtectionDomain::open("cpu-first", 1, 1, Limits::default()).unwrap();
            let export = File::open("/dev/zero").unwrap();
            let fd = export.as_raw_fd();
            #[repr(align(65536))]
            struct Allocation([u8; 96]);
            let mut bytes = Box::new(Allocation([0; 96]));
            let base = bytes.0.as_mut_ptr() as u64;
            let iova = base + 32;

            // Invalid fd / length rejected before native failure.
            // SAFETY: CPU fixture checks arguments without DMA; `export` and `bytes` stay live.
            unsafe {
                assert!(matches!(
                    pd.register_dmabuf(iova, 32, 64, -1, AccessFlags::SLAB_RW, None),
                    Err(Error::Invalid(_))
                ));
                assert!(matches!(
                    pd.register_dmabuf(iova, 32, 0, fd, AccessFlags::SLAB_RW, None),
                    Err(Error::Invalid(_))
                ));

                p.fault("dmabuf", "");
                assert!(matches!(
                    pd.register_dmabuf(iova, 32, 64, fd, AccessFlags::SLAB_RW, None),
                    Err(Error::Native {
                        operation: "ibv_reg_dmabuf_mr",
                        ..
                    })
                ));
                p.fault("", "");

                let mr = pd
                    .register_dmabuf(iova, 32, 64, fd, AccessFlags::SLAB_RW, None)
                    .unwrap();
                // Even though libibverbs records `offset=32` in `ibv_mr::addr`,
                // `core::MemoryRegion` anchors SGE and RemoteAddr strictly to `iova`.
                assert_eq!(mr.iova(), iova);
                assert_eq!(mr.len(), 64);
                let sge = mr.sge(8, 16).unwrap();
                assert_eq!(sge.addr, iova + 8);
                assert_eq!(sge.len, 16);
                assert_eq!(sge.lkey, mr.lkey());
                let rem = mr.remote(8, 16).unwrap();
                assert_eq!(rem.addr, iova + 8);
                assert_eq!(rem.rkey, mr.rkey());
                assert!(matches!(mr.sge(60, 8), Err(Error::Invalid(_))));
                mr.deregister().unwrap();
                assert_eq!(pd.usage().regions, 0);

                // Failed deregistration quarantines MR and keeps budget charged.
                let mr2 = pd
                    .register_dmabuf(iova, 32, 64, fd, AccessFlags::SLAB_RW, None)
                    .unwrap();
                p.fault("free_mr", "");
                assert!(matches!(
                    mr2.deregister(),
                    Err(Error::Unquiesced {
                        operation: "ibv_dereg_mr",
                        ..
                    })
                ));
                assert_eq!(pd.usage().regions, 1);
            }
        },
    );
}
