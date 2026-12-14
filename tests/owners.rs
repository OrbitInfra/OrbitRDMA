#[cfg(feature = "tokio")]
#[path = "unit/async_progress.rs"]
mod async_progress;
#[cfg(feature = "cm")]
#[path = "unit/cm_owned.rs"]
mod cm_owned;
#[cfg(feature = "dmabuf")]
#[path = "unit/dmabuf.rs"]
mod dmabuf;
#[path = "support/provider.rs"]
mod provider;

use orbit_rdma::*;
use provider::{Provider, isolated};

fn domain() -> ProtectionDomain {
    ProtectionDomain::open("cpu-first", 1, 1, Limits::default()).unwrap()
}

fn host(n: usize) -> HostBuffer {
    HostBuffer::from_vec(vec![0u8; n]).unwrap()
}

fn connect_pair<T>(d: &ProtectionDomain) -> (Qp<Rts, T>, Qp<Rts, T>) {
    let a = QpBuilder::new().psn(0x1111).build(d).unwrap();
    let b = QpBuilder::new().psn(0x2222).build(d).unwrap();
    let (pa, pb) = (a.params(), b.params());
    (a.connect(&pb).unwrap(), b.connect(&pa).unwrap())
}

fn check_unquiesced(err: Error, op: &str) {
    assert!(
        matches!(err, Error::Unquiesced { operation, code } if operation == op && code == libc::EIO),
        "unexpected error: {err:?}"
    );
}

#[test]
fn selection_and_type_state_rc_transitions() {
    isolated("selection_and_type_state_rc_transitions", |p| {
        assert!(matches!(
            ProtectionDomain::open("absent", 1, 0, Limits::default()),
            Err(Error::DeviceNotFound(_))
        ));
        assert!(matches!(
            ProtectionDomain::open("cpu-first", 0, 0, Limits::default()),
            Err(Error::Invalid(_))
        ));
        for (port, index, mode) in [(3, 0, ""), (1, 2, ""), (1, 1, "down"), (1, 1, "stale_gid")] {
            p.option(mode);
            let opens = p.count("open");
            let closes = p.count("close");
            assert!(matches!(
                ProtectionDomain::open("cpu-first", port, index, Limits::default()),
                Err(Error::Invalid(_))
            ));
            assert_eq!(p.count("open"), opens + 1);
            assert_eq!(p.count("close"), closes + 1);
        }
        p.option("");
        let pd = ProtectionDomain::open("cpu-first", 2, 1, Limits::default()).unwrap();
        let port = pd.port();
        assert_eq!(
            (port.number, port.link, port.lid),
            (2, Link::InfiniBand, 17)
        );
        p.option("new_mtu");
        assert!(matches!(
            QpBuilder::<()>::new().build(&pd),
            Err(Error::Invalid(_))
        ));
        p.option("");

        let q = QpBuilder::<()>::new()
            .psn(123)
            .read_depth(10)
            .build(&pd)
            .unwrap();
        let local = q.params();
        assert_eq!((local.responder_depth, local.initiator_depth), (3, 5));
        let mut peer = local;
        peer.qpn = 456;
        peer.psn = 78;
        peer.mtu = 2;
        peer.responder_depth = 2;
        peer.initiator_depth = 1;
        let bad = ConnectionParams { qpn: 0, ..peer };
        assert!(matches!(q.connect(&bad), Err(Error::Invalid(_))));
        assert_eq!(pd.usage().queue_pairs, 0);

        let q = QpBuilder::<()>::new().psn(123).build(&pd).unwrap();
        let rts = q.connect(&peer).unwrap();
        assert_eq!(rts.peer(), peer);
        rts.close().unwrap();
        assert_eq!(pd.usage().queue_pairs, 0);
        pd.close().unwrap();
    });
}

#[test]
fn static_slab_rdma_read_write_and_type_2b_window() {
    isolated("static_slab_rdma_read_write_and_type_2b_window", |_p| {
        let pd = domain();
        let (mut a, mut b) = connect_pair::<BufferLoan>(&pd);

        let mut local = pd
            .register_buffer(host(32), AccessFlags::LOCAL_WRITE)
            .unwrap();
        let mut remote = pd
            .register_buffer(host(32), AccessFlags::SLAB_RW.with(AccessFlags::MW_BIND))
            .unwrap();

        // 0-RTT Static Slab RDMA WRITE + READ (zero MW round-trip!)
        local.write(0..8).unwrap().copy_from_slice(b"0rttslab");
        let (sge, loan) = local.read_loan(0..8).unwrap();
        let raddr = remote.remote(8..16).unwrap();
        a.post_send_one(SendWr::write(sge, raddr), loan).unwrap();
        let mut done = Vec::new();
        a.poll(|c| done.push(c)).unwrap();
        assert_eq!(done.len(), 1);
        assert!(matches!(
            done[0].status,
            CompletionStatus::Success { bytes: 8, .. }
        ));
        drop(done);
        assert_eq!(&*remote.read(8..16).unwrap(), b"0rttslab");

        // Concurrent read loans succeed without blocking; write guard returns Busy while read is live.
        let (_s1, l1) = remote.read_loan(0..8).unwrap();
        let (_s2, l2) = remote.read_loan(8..16).unwrap();
        assert!(matches!(remote.write(0..8), Err(Error::Busy)));
        assert!(matches!(remote.deregister(), Err(Error::Busy)));
        drop(l1);
        drop(l2);

        // Optional Type-2B MW bind + invalidate on the same QP.
        let mw = pd.allocate_window().unwrap();
        let (_sge_r, loan_r) = local.write_loan(16..24).unwrap();
        let remote_mr = remote.mr().unwrap();
        let mw_remote = RemoteAddr::new(remote_mr.addr() + 8, mw.rkey());
        b.bind_window(&mw, remote_mr, 8, 8, RemoteAccess::Read, loan_r)
            .map_err(|(e, _)| e)
            .unwrap();
        let mut b_done = Vec::new();
        b.poll(|c| b_done.push(c)).unwrap();
        assert_eq!(b_done.len(), 1);
        drop(b_done);

        let (sge_l, loan_l) = local.write_loan(16..24).unwrap();
        a.post_send_one(SendWr::read(sge_l, mw_remote), loan_l)
            .unwrap();
        let mut a_done = Vec::new();
        a.poll(|c| a_done.push(c)).unwrap();
        assert_eq!(a_done.len(), 1);
        drop(a_done);
        assert_eq!(&*local.read(16..24).unwrap(), b"0rttslab");

        let (_sge_i, loan_i) = local.read_loan(0..4).unwrap();
        b.invalidate_window(mw.rkey(), loan_i)
            .map_err(|(e, _)| e)
            .unwrap();
        b.poll(|_| {}).unwrap();
        mw.close().unwrap();

        a.close().unwrap();
        b.close().unwrap();
        local.deregister().unwrap();
        remote.deregister().unwrap();
        assert_eq!(pd.usage().regions, 0);
        assert_eq!(pd.usage().windows, 0);
        assert_eq!(pd.usage().queue_pairs, 0);
        pd.close().unwrap();
    });
}

#[test]
fn cq_group_o1_dispatch_and_selective_signaling() {
    isolated("cq_group_o1_dispatch_and_selective_signaling", |_p| {
        let pd = domain();
        let mut tx_group = pd.create_cq_group::<u32>(64, false).unwrap();
        let mut rx_group = pd.create_cq_group::<u32>(64, false).unwrap();

        let m0 = tx_group
            .add(
                QpBuilder::new()
                    .send_depth(16)
                    .recv_depth(16)
                    .signal_interval(2)
                    .psn(10),
            )
            .unwrap();
        let m1 = tx_group
            .add(
                QpBuilder::new()
                    .send_depth(16)
                    .recv_depth(16)
                    .signal_interval(1)
                    .psn(20),
            )
            .unwrap();
        let r0 = rx_group
            .add(QpBuilder::new().send_depth(16).recv_depth(16).psn(30))
            .unwrap();
        let r1 = rx_group
            .add(QpBuilder::new().send_depth(16).recv_depth(16).psn(40))
            .unwrap();

        let (tm0, tm1) = (tx_group.params(m0).unwrap(), tx_group.params(m1).unwrap());
        let (tr0, tr1) = (rx_group.params(r0).unwrap(), rx_group.params(r1).unwrap());
        tx_group.connect(m0, &tr0).unwrap();
        tx_group.connect(m1, &tr1).unwrap();
        rx_group.connect(r0, &tm0).unwrap();
        rx_group.connect(r1, &tm1).unwrap();

        let mut tx_buf = pd
            .register_buffer(host(64), AccessFlags::LOCAL_WRITE)
            .unwrap();
        let mut rx_buf = pd
            .register_buffer(host(64), AccessFlags::LOCAL_WRITE)
            .unwrap();
        tx_buf.write(0..8).unwrap().copy_from_slice(b"msg0msg1");

        let rx_sge0 = rx_buf.mr().unwrap().sge(0, 4).unwrap();
        let rx_sge1 = rx_buf.mr().unwrap().sge(4, 4).unwrap();
        rx_group
            .post_recv_one(r0, RecvWr::one(rx_sge0), 100)
            .unwrap();
        rx_group
            .post_recv_one(r0, RecvWr::one(rx_sge0), 101)
            .unwrap();
        rx_group
            .post_recv_one(r1, RecvWr::one(rx_sge1), 200)
            .unwrap();

        let tx_sge0 = tx_buf.mr().unwrap().sge(0, 4).unwrap();
        let tx_sge1 = tx_buf.mr().unwrap().sge(4, 4).unwrap();
        // Batch of 2 on m0 (signal_interval = 2): first unsignaled, second signaled!
        let wrs = [SendWr::send(tx_sge0), SendWr::send(tx_sge0)];
        let mut toks = [Some(1u32), Some(2u32)];
        let out = tx_group
            .qp_mut(m0)
            .unwrap()
            .post_send(&wrs, &mut toks)
            .unwrap();
        assert_eq!(out.accepted, 2);
        tx_group
            .post_send_one(m1, SendWr::send(tx_sge1), 3)
            .unwrap();

        let mut tx_done = Vec::new();
        tx_group.poll(|id, c| tx_done.push((id, c.token))).unwrap();
        assert_eq!(tx_done, vec![(m0, 1), (m0, 2), (m1, 3)]);

        let mut rx_done = Vec::new();
        rx_group.poll(|id, c| rx_done.push((id, c.token))).unwrap();
        assert_eq!(rx_done, vec![(r0, 100), (r0, 101), (r1, 200)]);

        tx_group.close().unwrap();
        rx_group.close().unwrap();
        tx_buf.deregister().unwrap();
        rx_buf.deregister().unwrap();
        assert_eq!(pd.usage().queue_pairs, 0);
        pd.close().unwrap();
    });
}

#[test]
fn quarantine_on_failed_destroy_retains_ancestors_and_budget() {
    isolated(
        "quarantine_on_failed_destroy_retains_ancestors_and_budget",
        |p: &Provider| {
            let pd = domain();
            let mut buf = pd
                .register_buffer(host(16), AccessFlags::LOCAL_WRITE)
                .unwrap();
            p.fault("free_mr", "");
            check_unquiesced(buf.deregister().unwrap_err(), "ibv_dereg_mr");
            // Failed deregistration quarantined MR + PD + budget; PD cannot close while quarantined.
            assert_eq!(pd.usage().regions, 1);
            assert_eq!(pd.usage().registered_bytes, 16);
            assert!(matches!(pd.clone().close(), Err(Error::Busy)));
            p.fault("", "");
        },
    );
}
