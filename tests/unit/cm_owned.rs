use super::{domain, host, provider::isolated};
use orbit_rdma::*;
use std::net::SocketAddr;

#[test]
fn cm_connects_core_qp_and_orders_teardown() {
    isolated("cm_owned::cm_connects_core_qp_and_orders_teardown", |p| {
        let pd = domain();
        let q = QpBuilder::<()>::new()
            .psn(1)
            .read_depth(3)
            .build(&pd)
            .unwrap();
        let original = q.params();
        let rts = q
            .connect_cm(SocketAddr::from(([127, 0, 0, 1], 4444)))
            .unwrap();
        let local = rts.params();
        assert_eq!(local.qpn, original.qpn);
        assert_eq!(
            (local.psn, local.initiator_depth, local.responder_depth),
            (0x567, 1, 2)
        );
        assert_eq!(p.count("qp"), 1);
        assert_eq!(p.count("cm_destroy"), 0);
        rts.close().unwrap();
        let events = p.events();
        let pos = |s: &str| events.iter().position(|v| v == s).unwrap();
        assert!(pos("free_qp") < pos("cm_destroy"));
        assert_eq!(pd.usage().queue_pairs, 0);
    });
}

#[test]
fn cm_route_mismatch_and_failed_teardown_quarantine() {
    isolated(
        "cm_owned::cm_route_mismatch_and_failed_teardown_quarantine",
        |p| {
            let addr = SocketAddr::from(([127, 0, 0, 1], 4444));
            let pd = domain();
            for mode in ["cm_other_device", "cm_other_gid"] {
                let q = QpBuilder::<()>::new().psn(1).build(&pd).unwrap();
                p.option(mode);
                assert!(matches!(q.connect_cm(addr), Err(Error::Invalid(_))));
                assert_eq!(pd.usage().queue_pairs, 0);
                p.option("");
            }
            let q = QpBuilder::<()>::new().psn(1).build(&pd).unwrap();
            p.fault("cm_establish", "free_qp");
            assert!(matches!(q.connect_cm(addr), Err(Error::Unquiesced { .. })));
            assert_eq!(pd.usage().queue_pairs, 1);
        },
    );
}

#[test]
fn cm_passive_listener_accepts_core_qp_and_srq_survives_route_reject() {
    isolated(
        "cm_owned::cm_passive_listener_accepts_core_qp_and_srq_survives_route_reject",
        |p| {
            let pd = domain();
            let srq = pd.create_srq::<u32>(4).unwrap();
            let mut buf = pd
                .register_buffer(host(8), AccessFlags::LOCAL_WRITE)
                .unwrap();
            let sge = buf.mr().unwrap().sge(0, 4).unwrap();
            srq.post_recv(sge, 1).unwrap();
            let q = QpBuilder::new()
                .psn(1)
                .with_srq(srq.clone())
                .build(&pd)
                .unwrap();
            p.option("cm_other_gid");
            assert!(matches!(
                q.connect_cm(SocketAddr::from(([127, 0, 0, 1], 4444))),
                Err(Error::Invalid(_))
            ));
            p.option("");
            assert_eq!(srq.in_flight(), 1);
            srq.close().unwrap();
            buf.deregister().unwrap();

            let addr = SocketAddr::from(([127, 0, 0, 1], 4444));
            let mut listener = cm::CmListener::bind(addr, 1).unwrap();
            for mode in [
                "cm_accept_disconnected",
                "cm_accept_removed",
                "cm_accept_foreign",
                "cm_accept_status",
                "cm_accept_missing",
            ] {
                let q = QpBuilder::<()>::new().psn(1).build(&pd).unwrap();
                let destroyed = p.count("cm_destroy");
                p.option(mode);
                assert!(
                    matches!(listener.accept_qp(q), Err(Error::Invalid(_))),
                    "{mode}"
                );
                assert_eq!(pd.usage().queue_pairs, 0);
                assert_eq!(p.count("cm_destroy"), destroyed + 1);
            }
            p.option("");
            let q = QpBuilder::<()>::new().psn(1).build(&pd).unwrap();
            let rts = listener.accept_qp(q).unwrap();
            drop(listener);
            assert_eq!(rts.params().psn, 0x567);
            rts.close().unwrap();
            assert_eq!(pd.usage().queue_pairs, 0);
        },
    );
}
