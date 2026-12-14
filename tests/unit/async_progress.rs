#![forbid(unsafe_code)]
use super::*;
use std::future::{Future, poll_fn};
use std::task::Poll;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::time::timeout;

fn runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .unwrap()
}

fn connect_async<T>(pd: &ProtectionDomain) -> Qp<Rts, T> {
    let q = QpBuilder::new()
        .with_event_channel(true)
        .psn(0x1234)
        .build(pd)
        .unwrap();
    let mut peer = q.params();
    peer.qpn += 10;
    q.connect(&peer).unwrap()
}

#[test]
fn cancelled_async_wait_reuses_arm_across_runtimes() {
    isolated(
        "async_progress::cancelled_async_wait_reuses_arm_across_runtimes",
        |p| {
            let pd = domain();
            let buf = pd
                .register_buffer(host(8), AccessFlags::LOCAL_WRITE)
                .unwrap();
            let mut q = connect_async::<u32>(&pd);
            let qpn = q.params().qpn;
            let sge = buf.mr().unwrap().sge(0, 4).unwrap();
            let (wr_id, out) = q.post_recv_one(RecvWr::one(sge), 42).unwrap();
            assert_eq!(out.accepted, 1);

            let first = runtime();
            first.block_on(async {
                assert!(
                    timeout(Duration::from_millis(5), q.wait_progress_async(|_| {}))
                        .await
                        .is_err()
                );
            });
            assert_eq!(p.count("arm"), 1);
            drop(first);

            // Switch to a fresh Tokio runtime, then inject the CQE after the waiter sleeps.
            let mut got = None;
            runtime().block_on(async {
                let mut wait = Box::pin(q.wait_progress_async(|c| got = Some(c.token)));
                let mut emitted = false;
                let completed = timeout(
                    Duration::from_secs(3),
                    poll_fn(|cx| match wait.as_mut().poll(cx) {
                        Poll::Pending if !emitted => {
                            emitted = true;
                            p.emit(qpn, wr_id, qpn, (128, 4, 0), None);
                            Poll::Pending
                        }
                        polled => polled,
                    }),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(emitted);
                assert_eq!(completed, 1);
            });
            assert_eq!(got, Some(42));
            assert_eq!(p.count("ack"), 1);
            assert_eq!(p.count("arm"), 1);
            assert_eq!(pd.usage().receive_requests, 0);
        },
    );
}

#[test]
fn async_event_races_and_errors() {
    isolated("async_progress::async_event_races_and_errors", |p| {
        let rt = runtime();
        let pd = domain();
        let buf = pd
            .register_buffer(host(8), AccessFlags::LOCAL_WRITE)
            .unwrap();
        let sge = buf.mr().unwrap().sge(0, 4).unwrap();
        for mode in ["arm_race", "on_event", "get_event", "poll", "arm"] {
            p.fault("", "");
            p.option(if mode == "get_event" {
                "on_event"
            } else {
                mode
            });
            let mut q = connect_async::<u32>(&pd);
            q.post_recv_one(RecvWr::one(sge), 7).unwrap();
            if ["get_event", "poll", "arm"].contains(&mode) {
                p.fault(mode, "");
                assert!(
                    rt.block_on(q.wait_progress_async(|_| {})).is_err(),
                    "{mode}"
                );
                p.fault("", "");
            } else {
                let mut got = None;
                let n = rt
                    .block_on(async {
                        timeout(
                            Duration::from_secs(2),
                            q.wait_progress_async(|c| got = Some(c.token)),
                        )
                        .await
                    })
                    .unwrap()
                    .unwrap();
                assert_eq!(n, 1, "{mode}");
                assert_eq!(got, Some(7), "{mode}");
            }
            q.close().unwrap();
        }
    });
}
