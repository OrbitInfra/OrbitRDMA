use super::{device, provider::isolated};
use orbit_rdma::*;
use std::net::SocketAddr;

#[test]
fn connection_uses_existing_qp_and_cm_depths() {
    isolated("cm_owned::connection_uses_existing_qp_and_cm_depths", |p| {
        let d = device();
        let mut q = d
            .queue_pair(QueueConfig {
                read_depth: 3,
                ..QueueConfig::new(1)
            })
            .unwrap();
        let original = q.parameters();
        q.connect_cm(SocketAddr::from(([127, 0, 0, 1], 4444)))
            .unwrap();
        let local = q.parameters();
        assert_eq!(local.qpn, original.qpn);
        assert_eq!(
            (local.psn, local.initiator_depth, local.responder_depth),
            (0x567, 1, 2)
        );
        assert_eq!(p.count("qp"), 1);
        assert_eq!(p.count("cm_destroy"), 0);
        q.close().unwrap();
        let events = p.events();
        let pos = |s: &str| events.iter().position(|v| v == s).unwrap();
        assert!(pos("free_qp") < pos("cm_destroy"));
        assert_eq!(d.usage().unwrap().queue_pairs, 0);
    });
}
#[test]
fn route_mismatch_and_failed_teardown_keep_correct_owners() {
    isolated(
        "cm_owned::route_mismatch_and_failed_teardown_keep_correct_owners",
        |p| {
            let addr = SocketAddr::from(([127, 0, 0, 1], 4444));
            let d = device();
            for mode in ["cm_other_device", "cm_other_gid"] {
                let mut q = d.queue_pair(QueueConfig::new(1)).unwrap();
                p.option(mode);
                assert!(matches!(q.connect_cm(addr), Err(Error::Invalid(_))));
                assert!(matches!(q.capabilities(), Err(Error::Closed)));
                assert_eq!(d.usage().unwrap().queue_pairs, 0);
                p.option("");
            }
            let mut q = d.queue_pair(QueueConfig::new(1)).unwrap();
            p.fault("cm_establish", "free_qp");
            assert!(matches!(q.connect_cm(addr), Err(Error::Unquiesced { .. })));
            let destroyed = p.count("cm_destroy");
            let frees = p.count("free_qp");
            assert!(matches!(q.close(), Err(Error::Unquiesced { .. })));
            drop(q);
            assert_eq!(p.count("cm_destroy"), destroyed);
            assert_eq!(p.count("free_qp"), frees);
            assert_eq!(d.usage().unwrap().queue_pairs, 1);
        },
    );
}

#[test]
fn route_rejection_before_rtr_leaves_shared_receives_available() {
    isolated(
        "cm_owned::route_rejection_before_rtr_leaves_shared_receives_available",
        |p| {
            let d = device();
            let mut pool = d.shared_receive_queue(4).unwrap();
            let mr = d.register(super::bytes(8), Permissions::Local).unwrap();
            let pending = pool.post(&mr.range(0..4).unwrap()).unwrap().operation;
            let mut q = d
                .queue_pair_with_srq(QueueConfig::new(1), 1, &pool)
                .unwrap();
            p.option("cm_other_gid");
            assert!(matches!(
                q.connect_cm(SocketAddr::from(([127, 0, 0, 1], 4444))),
                Err(Error::Invalid(_))
            ));
            assert!(!pending.is_reusable());
            pool.post(&mr.range(4..8).unwrap()).unwrap();
            pool.close().unwrap();
            assert!(mr.write(0..8).is_ok());
        },
    );
}
