//! The links of runtimes over the in-memory net, with tokio's clock paused: how a
//! link comes up or is refused, how a lost link is found and dialed again, how a dial
//! that failed waits, and how many links to one peer stay.

mod members;
pub mod mesh;
pub mod net;

use std::collections::BTreeMap;

use messaging_identity::public_key;
use messaging_link::{MAX_MESSAGE_LEN, PeerKey};
use messaging_runtime::RuntimeConfig;
use messaging_wire::MAX_FRAME_LEN;
use model_testkit::running::Running;

use crate::mesh::{Mesh, Plan, mesh, mesh_peering};
use crate::net::{MESH_PROTO, Nodes, TestResult, attempts, cut, live_links};

#[test]
fn link_message_limit_equals_frame_limit() {
    assert_eq!(MAX_MESSAGE_LEN, MAX_FRAME_LEN);
}

#[tokio::test(start_paused = true)]
async fn lost_link_is_detected_and_redialed() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?
    );
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "never re-dialed"
    );
    running.nodes[0]
        .notify(peer, None, b"after redial".to_vec())
        .unwrap();
    Ok(())
}

/// A link whose peer presents a key no member record holds is closed
/// at once, as the link layer would have refused it; the dialer keeps dialing.
#[tokio::test(start_paused = true)]
async fn a_link_from_a_key_without_a_record_is_refused() -> TestResult {
    let mut nodes = Nodes::new(2)?;
    nodes.keys[0] = PeerKey::from_bytes(public_key([77; 32]));
    let plan = Plan {
        nodes,
        config: MESH_PROTO,
        neighbours: mesh_peering(),
        runtime: RuntimeConfig::default(),
        dials: vec![(0, 1)],
    };
    let mut running = Running::default();
    for i in 0..2 {
        running.start(Box::new(plan.runtime(i, u64::try_from(i)?)?));
    }
    let (dialer, acceptor) = (members::id(0), members::id(1));
    assert!(
        !running
            .advance_until(1, 3_000, |s| s.adjacent.contains(&dialer))
            .await?,
        "the acceptor took a link from a key without a record"
    );
    assert!(!running.nodes[0].status().adjacent.contains(&acceptor));
    assert!(
        plan.nodes
            .net
            .lock()
            .map_err(|_| "poisoned")?
            .cuts
            .get(&(0, 1))
            .map_or(0, Vec::len)
            > 1,
        "the dialer stopped dialing"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_dropped_runtime_stops_its_tasks_and_is_seen_as_gone() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    running.stop_last();
    running.advance(50).await?;
    assert!(
        net.lock().unwrap().inboxes[&1].is_closed(),
        "a task of the dropped runtime still holds its transport"
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the dropped runtime stayed adjacent"
    );
    Ok(())
}

/// The runtime tells its core why a dial failed by the error of the link layer: a
/// dial it refused as untrusted waits the longest backoff, which nothing but a change
/// of configuration mends, and one that reached no one is tried again up to
/// `probe_max_ms`.
#[tokio::test(start_paused = true)]
async fn a_static_dial_refused_as_untrusted_waits_the_longest_backoff_and_one_that_reached_no_one_does_not()
-> TestResult {
    let window_ms = 60_000;
    let mut made = BTreeMap::new();
    for untrusted in [false, true] {
        let Mesh {
            mut running, net, ..
        } = mesh(2, &[(0, 1)])?;
        {
            let mut net = net.lock().map_err(|_| "poisoned")?;
            if untrusted {
                net.untrusted.insert((0, 1));
            } else {
                net.apart.insert((0, 1));
            }
        }
        running.advance(window_ms).await?;
        made.insert(untrusted, attempts(&net, 0, 1)?);
    }
    let config = mesh_peering();
    let untrusted_most = window_ms / (config.backoff_max_ms / 2) + 1;
    let unreachable_fewest = window_ms / config.probe_max_ms;
    assert!(
        made.get(&true).is_some_and(|made| *made <= untrusted_most),
        "a static address refused as untrusted was dialed {made:?} times in {window_ms} ms, not at most {untrusted_most}"
    );
    assert!(
        made.get(&false)
            .is_some_and(|made| *made >= unreachable_fewest),
        "a static address that reached no one was dialed {made:?} times in {window_ms} ms, not at least {unreachable_fewest}"
    );
    Ok(())
}

/// F: two static addresses that reach one peer on one attachment leave one link to
/// it, the newer, and losing it brings one back; without an attachment both stay.
#[tokio::test(start_paused = true)]
async fn two_links_to_a_peer_on_one_attachment_leave_one() -> TestResult {
    for (attachment, kept) in [(Some(1), 1), (None, 2)] {
        let Mesh {
            mut running,
            ids,
            net,
            ..
        } = mesh(2, &[(0, 1), (0, 1)])?;
        net.lock().map_err(|_| "poisoned")?.attachment = attachment;
        assert!(
            running
                .advance_until(0, 2_000, |s| s.adjacent.contains(&ids[1]))
                .await?
        );
        running.advance(2_000).await?;
        assert_eq!(
            live_links(&net, 0, 1)?,
            kept,
            "attachment {attachment:?}: links to one peer"
        );
        assert!(running.nodes[0].status().adjacent.contains(&ids[1]));
    }
    Ok(())
}
