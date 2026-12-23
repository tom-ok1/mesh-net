//! The links of runtimes over the in-memory net, with tokio's clock paused: how a
//! link comes up or is refused, how a lost link is found and dialed again, how a dial
//! that failed waits, how many links to one peer stay, and what a runtime lists of
//! its links.

mod members;
pub mod mesh;
pub mod net;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use messaging_link::{LinkSample, MAX_MESSAGE_LEN};
use messaging_wire::MAX_FRAME_LEN;
use model::{CandidateSource, CandidateState, LinkOrigin, NetworkName, PeerCandidate, Route};
use model_testkit::running::Running;

use crate::mesh::{Mesh, mesh, mesh_peering};
use crate::net::{MESH_PROTO, TestResult, attempts, cut, live_links};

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

/// Two runtimes read back, through the port, the link between them, the route over
/// it, one digest of their LSDBs and the static address that made it; once one
/// stops, the other lists no link within the dead interval.
#[tokio::test(start_paused = true)]
async fn two_runtimes_list_their_link_two_way_and_the_survivor_drops_it_once_one_stops()
-> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (dialer, acceptor) = (ids[0], ids[1]);
    assert!(
        running
            .advance_until(1, 2_000, |s| s.reachable.contains(&dialer))
            .await?
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&acceptor))
            .await?
    );
    for (i, peer, origin) in [
        (0, acceptor, LinkOrigin::DialedStatic),
        (1, dialer, LinkOrigin::Accepted),
    ] {
        let links = running.nodes[i].links();
        let [link] = links.as_slice() else {
            return Err(format!("node {i} lists {links:?}").into());
        };
        assert_eq!((link.peer, link.origin), (peer, origin), "{link:?}");
        assert!(link.heard && link.two_way, "{link:?}");
        assert_eq!(link.transport, None);
        assert_eq!(
            running.nodes[i].routes(),
            vec![Route {
                dst: peer,
                via: peer,
                link: link.link
            }]
        );
    }
    assert_eq!(
        running.nodes[0].peering(),
        vec![PeerCandidate {
            peer: Some(acceptor),
            network: NetworkName::DEFAULT,
            source: CandidateSource::Static { index: 0 },
            state: CandidateState::Linked,
            last_failure: None,
        }]
    );
    let mut agreed = false;
    for _ in 0..40 {
        let digests = [0, 1].map(|i| running.nodes[i].status().link_state_digest);
        let versions = [0, 1].map(|i| {
            running.nodes[i]
                .link_state()
                .iter()
                .map(|r| (r.origin, r.seq, r.run))
                .collect::<Vec<_>>()
        });
        assert_eq!(
            digests[0] == digests[1],
            versions[0] == versions[1],
            "digests {digests:?} disagree with the versions {versions:?}"
        );
        if versions[0] == versions[1] && versions[0].len() == 2 {
            agreed = true;
            break;
        }
        running.advance(50).await?;
    }
    assert!(agreed, "the two LSDBs never held the same versions");

    running.stop_last();
    let bound_ms = MESH_PROTO.dead_interval_ms;
    let mut emptied = false;
    for _ in 0..bound_ms / 50 {
        running.advance(50).await?;
        if running.nodes[0].links().is_empty() {
            emptied = true;
            break;
        }
    }
    assert!(
        emptied,
        "the survivor still lists {:?} {bound_ms} ms after its peer stopped",
        running.nodes[0].links()
    );
    Ok(())
}

/// A link each runtime lists carries what the transport of the link samples at the
/// moment the owner asks, and no sample while the transport measures nothing.
#[tokio::test(start_paused = true)]
async fn a_listed_link_carries_what_its_transport_samples_when_the_owner_asks() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
    } = mesh(2, &[(0, 1)]).unwrap();
    let sample = Arc::clone(&net.lock().map_err(|_| "poisoned")?.sample);
    let measure = |measured: Option<LinkSample>| -> TestResult {
        *sample.lock().map_err(|_| "poisoned")? = measured;
        Ok(())
    };
    measure(Some(LinkSample {
        rtt: Duration::from_millis(7),
        sent_packets: 11,
        lost_packets: 2,
        congestion_window: 4_800,
        mtu: 1_200,
    }))?;
    for (i, peer) in [(0, ids[1]), (1, ids[0])] {
        assert!(
            running
                .advance_until(i, 2_000, |s| s.adjacent.contains(&peer))
                .await?
        );
    }
    let transport_of = |running: &Running, i: usize| -> TestResult<Option<model::LinkSample>> {
        let links = running.nodes[i].links();
        let [link] = links.as_slice() else {
            return Err(format!("node {i} lists {links:?}").into());
        };
        Ok(link.transport)
    };
    for i in [0, 1] {
        assert_eq!(
            transport_of(&running, i)?,
            Some(model::LinkSample {
                rtt: Duration::from_millis(7),
                sent_packets: 11,
                lost_packets: 2,
                congestion_window: 4_800,
                mtu: 1_200,
            }),
            "node {i}"
        );
    }
    measure(Some(LinkSample {
        rtt: Duration::from_millis(9),
        sent_packets: 30,
        lost_packets: 3,
        congestion_window: 2_400,
        mtu: 1_280,
    }))?;
    assert_eq!(
        transport_of(&running, 0)?,
        Some(model::LinkSample {
            rtt: Duration::from_millis(9),
            sent_packets: 30,
            lost_packets: 3,
            congestion_window: 2_400,
            mtu: 1_280,
        })
    );
    measure(None)?;
    assert_eq!(transport_of(&running, 0)?, None);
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

/// The runtime tells its core whom a dial reached that the acceptor closed: node 1 closes
/// each link node 0 dials, since the two have the one it dialed itself. Node 0 dials its
/// static address no more.
#[tokio::test(start_paused = true)]
async fn a_static_address_whose_node_is_linked_and_closes_the_dial_is_not_dialed_again()
-> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1), (1, 0)])?;
    net.lock().map_err(|_| "poisoned")?.closed.insert((0, 1));
    assert!(
        running
            .advance_until(0, 10_000, |s| s.adjacent.contains(&ids[1]))
            .await?
    );
    running.advance(5_000).await?;
    let before = attempts(&net, 0, 1)?;
    running.advance(60_000).await?;
    assert_eq!(attempts(&net, 0, 1)?, before, "dialed again while linked");
    Ok(())
}

/// F: two static addresses that reach one peer on one network leave one link to it, the
/// newer, whether or not the transport names an attachment.
#[tokio::test(start_paused = true)]
async fn two_links_to_a_peer_on_one_attachment_leave_one() -> TestResult {
    for attachment in [Some(1), None] {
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
            1,
            "attachment {attachment:?}: links to one peer"
        );
        assert!(running.nodes[0].status().adjacent.contains(&ids[1]));
    }
    Ok(())
}
