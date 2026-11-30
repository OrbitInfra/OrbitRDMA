use super::provider::{Provider, isolated};
use super::{bytes, device};
use orbit_rdma::*;

fn options() -> QueueOptions {
    QueueOptions::default().with_inline_data(8)
}
fn group(d: &Device) -> (CompletionGroup, QueueId, u32) {
    let mut g = d.completion_group(8).unwrap();
    let id = g
        .add_with_options(
            QueueConfig {
                send_depth: 1,
                receive_depth: 1,
                ..QueueConfig::new(1)
            },
            options(),
        )
        .unwrap();
    let mut peer = g.parameters(id).unwrap();
    let qpn = peer.qpn;
    peer.qpn += 7;
    g.connect(id, &peer).unwrap();
    (g, id, qpn)
}
#[test]
fn actual_caps_delayed_inline_and_registered_receive() {
    isolated(
        "inline::actual_caps_delayed_inline_and_registered_receive",
        |p| {
            let d = device();
            let caps = d.capabilities().unwrap();
            assert_eq!(
                (caps.physical_ports, caps.max_qp_wr, caps.max_read_sge),
                (2, 128, 1)
            );
            assert!(caps.type_2b_windows && caps.remote_atomics);
            p.option("short_inline");
            assert!(matches!(
                d.queue_pair_with_options(QueueConfig::new(1), options()),
                Err(Error::Unsupported(_))
            ));
            assert_eq!(d.usage().unwrap().queue_pairs, 0);
            p.option("");
            let mut a = d
                .queue_pair_with_options(QueueConfig::new(1), options())
                .unwrap();
            let mut b = d.queue_pair(QueueConfig::new(2)).unwrap();
            let (l, r) = (a.parameters(), b.parameters());
            a.connect(&r).unwrap();
            b.connect(&l).unwrap();
            assert_eq!(a.capabilities().unwrap().max_inline_data, 64);
            assert_eq!(b.capabilities().unwrap().max_inline_data, 0);
            assert!(b.send_inline(&[1]).is_err());
            assert!(a.send_inline(&[0; 65]).is_err());
            assert_eq!(p.count("post_send"), 0);
            let mr = d.register(bytes(10), Permissions::Local).unwrap();
            let recv = b
                .submit_one(Request::new(mr.range(1..9).unwrap(), Transfer::Receive))
                .unwrap()
                .operation;
            p.option("delay_inline");
            let mut source = [0x5a; 8];
            let sent = a.send_inline(&source).unwrap();
            source.fill(0x33);
            assert_eq!(a.progress().unwrap(), 0);
            assert_eq!(sent.completion().unwrap(), None);
            assert_eq!(p.count("inline"), 1);
            assert!(matches!(mr.write(1..9), Err(Error::Busy)));
            b.progress().unwrap();
            assert!(recv.is_reusable());
            assert_eq!(
                &*mr.read(0..10).unwrap(),
                &[0, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0]
            );
            let u = d.usage().unwrap();
            assert_eq!(
                (u.send_requests, u.in_flight_bytes, u.range_loans),
                (1, 8, 0)
            );
            p.emit(l.qpn, sent.id(), l.qpn, (0, 0, 0), None);
            a.progress().unwrap();
            assert!(matches!(
                sent.completion().unwrap(),
                Some(Outcome::Success { bytes: 8, .. })
            ));
            assert_eq!(d.usage().unwrap().send_requests, 0);
        },
    );
}
#[test]
fn inline_post_identity_ambiguity_and_quarantine() {
    isolated(
        "inline::inline_post_identity_ambiguity_and_quarantine",
        |p: &Provider| {
            let d = device();
            let (mut g, id, qpn) = group(&d);
            p.option("manual");
            p.post_result(0, 0);
            assert!(matches!(
                g.send_inline(id, &[7; 8]),
                Err(Error::Native { .. })
            ));
            assert_eq!(d.usage().unwrap().send_requests, 0);
            p.post_result(0, 1);
            let s = g.send_inline(id, &[7; 8]).unwrap();
            assert!(matches!(s.status, PostStatus::Uncertain { .. }));
            assert_eq!(s.completion().unwrap(), None);
            assert!(g.send_inline(id, &[0]).is_err());
            p.emit(qpn, s.id(), qpn + 1, (0, 0, 0), None);
            assert!(g.progress().is_err());
            assert_eq!(s.completion().unwrap(), None);
            assert_eq!(d.usage().unwrap().send_requests, 1);
            p.fault("free_qp", "");
            assert!(matches!(g.close_queue(id), Err(Error::Unquiesced { .. })));
            assert!(matches!(s.completion(), Err(Error::Unquiesced { .. })));
            drop(s);
            drop(g);
            assert_eq!(d.usage().unwrap().in_flight_bytes, 8);
            assert_eq!(p.count("free_qp"), 1);
        },
    );
}

#[test]
fn inline_and_partially_posted_registered_batch_retire_independently() {
    isolated(
        "inline::inline_and_partially_posted_registered_batch_retire_independently",
        |p| {
            let d = device();
            let mut q = d
                .queue_pair_with_options(QueueConfig::new(1), options())
                .unwrap();
            let mut peer = q.parameters();
            let qpn = peer.qpn;
            peer.qpn += 1;
            q.connect(&peer).unwrap();
            p.option("manual");
            let mr = d.register(bytes(8), Permissions::Local).unwrap();
            let remote = RemoteDescriptor {
                qpn: peer.qpn,
                address: 16,
                length: 8,
                rkey: 1,
                access: RemoteAccess::Read,
            };
            let read = q
                .submit_one(Request::new(
                    mr.range(4..6).unwrap(),
                    Transfer::Read { remote, offset: 0 },
                ))
                .unwrap()
                .operation;
            let inline = q.send_inline(&[1; 8]).unwrap();
            assert_eq!(p.count("fence"), 1);
            p.post_result(1, 0);
            let batch = q
                .submit(
                    (0..3)
                        .map(|i| Request::new(mr.range(i..i + 1).unwrap(), Transfer::Send))
                        .collect(),
                )
                .unwrap();
            assert!(matches!(batch.status, PostStatus::Partial { .. }));
            assert_eq!(batch.unposted.len(), 2);
            assert_eq!(d.usage().unwrap().send_requests, 3);
            assert!(mr.write(1..3).is_ok());
            p.emit(qpn, inline.id(), qpn, (0, 0, 0), None);
            q.progress().unwrap();
            assert!(inline.completion().unwrap().is_some());
            assert!(!read.is_reusable());
            assert!(matches!(mr.write(4..6), Err(Error::Busy)));
            assert!(!batch.operations[0].is_reusable());
            assert!(matches!(mr.write(0..1), Err(Error::Busy)));
            q.close().unwrap();
            assert!(mr.write(0..1).is_ok());
            assert_eq!(d.usage().unwrap().in_flight_bytes, 0);
        },
    );
}
