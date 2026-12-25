//! Runtimes on a segment, an in-memory beacon that carries the announcements of
//! each node to the others on the same attachment, with tokio's clock paused:
//! attachments that come and go, a second link to a peer heard on a preferred
//! attachment, and the notices and announcements a node drops when its owner or its
//! beacon cannot keep up.

mod members;
pub mod net;
pub mod segment;

use std::collections::BTreeMap;
use std::time::Duration;

use messaging_link::{AttachmentId, BeaconEvent, ExtraCost};
use messaging_proto::ORDERED;
use messaging_runtime::Notice;
use model::LinkInfo;
use model_testkit::capture::Capture;
use model_testkit::running::Running;

use crate::net::{
    TestResult, WAIT_MS, attempts, data_begun_on_each, lane_logs_of, link_lane, live_links,
};
use crate::segment::{Segment, Spec};

#[tokio::test(start_paused = true)]
async fn attachment_events_reach_discovery() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let quiet = |attachments: Vec<u32>| Spec {
        attachments,
        dialable: false,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, quiet(vec![1])).unwrap().0));
    running.start(Box::new(
        segment.start_with(1, quiet(Vec::new())).unwrap().0,
    ));
    let (id0, id1) = (segment.nodes.ids[0], segment.nodes.ids[1]);
    assert!(
        !running
            .advance_until(1, 2_000, |s| !s.discovered.is_empty())
            .await?,
        "a node without attachments discovered someone"
    );
    assert!(running.nodes[0].status().discovered.is_empty());

    segment.set_attachment(1, 1, true).unwrap();
    assert!(
        running
            .advance_until(1, 2_000, |s| s.discovered == vec![id0])
            .await?
    );
    assert!(
        running
            .advance_until(0, 2_000, |s| s.discovered == vec![id1])
            .await?
    );

    segment.set_attachment(1, 1, false).unwrap();
    assert!(
        running
            .advance_until(1, 1_000, |s| s.discovered.is_empty())
            .await?,
        "a peer heard only on a downed attachment was not forgotten"
    );
    running.advance(500).await?;
    let sent_before = segment.sent(1, 1).unwrap();
    let peer_sent_before = segment.sent(0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 4_000, |s| s.discovered.is_empty())
            .await?,
        "a peer that stopped announcing was never forgotten"
    );
    running.advance(2_000).await?;
    assert_eq!(
        segment.sent(1, 1).unwrap(),
        sent_before,
        "announced on an attachment that is down"
    );
    assert!(segment.sent(0, 1).unwrap() > peer_sent_before);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_second_attachment_is_dialed_with_that_scope() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, on(vec![1, 2])).unwrap().0));
    running.start(Box::new(segment.start_with(1, on(vec![2])).unwrap().0));
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.reachable.contains(&peer))
            .await?,
        "{:?}: never linked over attachment 2",
        running.nodes[0].status()
    );
    Ok(())
}

/// The beacon of each node reports nine addresses, one more than an announcement holds:
/// the nodes announce the first eight, which are enough to link, and say once each time
/// the attachment comes up that one was left out.
#[tokio::test(start_paused = true)]
async fn an_attachment_with_more_addresses_than_an_announcement_holds_is_announced_with_the_first()
-> TestResult {
    let (capture, _guard) = Capture::install();
    let segment = Segment::new(2)?;
    let mut running = Running::default();
    for i in 0..2 {
        let spec = Spec {
            spare_addrs: 8,
            interface_poll_ms: 100,
            ..Spec::on_attachment_1(1)
        };
        running.start(Box::new(segment.start_with(i, spec)?.0));
    }
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.adjacent.contains(&peer))
            .await?,
        "never linked: {:?}",
        running.nodes[0].status()
    );
    let left_out = || -> Vec<Option<String>> {
        capture
            .seen()
            .events_saying("beacon addresses left out")
            .map(|e| e.field("left_out").map(str::to_owned))
            .collect()
    };
    assert_eq!(left_out(), vec![Some("1".to_owned()); 2]);
    for up in [false, true] {
        segment.set_attachment(1, 1, up)?;
        running.advance(500).await?;
    }
    assert_eq!(left_out(), vec![Some("1".to_owned()); 3]);
    Ok(())
}

/// The beacon of each node reports nine addresses that any node can dial from any
/// attachment, one more than a statement holds. The attachment comes up all the same, and the node
/// says once that one was left out.
#[tokio::test(start_paused = true)]
async fn an_attachment_with_more_routable_addresses_than_a_statement_holds_comes_up() -> TestResult
{
    let (capture, _guard) = Capture::install();
    let segment = Segment::new(2)?;
    let mut running = Running::default();
    for i in 0..2 {
        let spec = Spec {
            spare_routable: 9,
            ..Spec::on_attachment_1(1)
        };
        running.start(Box::new(segment.start_with(i, spec)?.0));
    }
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.adjacent.contains(&peer))
            .await?,
        "never linked: {:?}",
        running.nodes[0].status()
    );
    let seen = capture.seen();
    let left_out: Vec<_> = seen
        .events_saying("beacon addresses left out")
        .map(|e| (e.field("reported"), e.field("kept"), e.field("left_out")))
        .collect();
    assert_eq!(left_out, [(Some("routable"), Some("8"), Some("1")); 2]);
    Ok(())
}

/// Node 0, whose beacon adds to the cost of attachment 1, is linked to node 1 over it and
/// then hears it on attachment 2: it dials node 1 there too, and what waits for node 1
/// leaves on the new link, the link over attachment 1 staying up.
#[tokio::test(start_paused = true)]
async fn a_peer_heard_on_a_cheaper_attachment_gets_a_second_link_that_carries_its_queue()
-> TestResult {
    let segment = Segment::new(2)?;
    let extra_cost = ExtraCost::new(40)?;
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        extra_costs: BTreeMap::from([(1, extra_cost)]),
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, on(vec![1, 2]))?.0));
    running.start(Box::new(segment.start_with(1, on(vec![1]))?.0));
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.adjacent.contains(&peer))
            .await?
    );
    running.advance(1_000).await?;
    assert_eq!(live_links(&segment.nodes.net, 0, 1)?, 1);

    segment.set_attachment(1, 2, true)?;
    let mut waited = 0;
    while live_links(&segment.nodes.net, 0, 1)? < 2 {
        if waited >= 5_000 {
            return Err("node 0 never dialed node 1 on attachment 2".into());
        }
        running.advance(100).await?;
        waited += 100;
    }
    running.advance(1_000).await?;
    assert_eq!(attempts(&segment.nodes.net, 0, 1)?, 2);

    for log in lane_logs_of(&segment.nodes.net, 0)? {
        log.begun.lock().map_err(|_| "poisoned")?.clear();
    }
    running.nodes[0].notify(peer, None, b"after".to_vec())?;
    assert_eq!(
        running.delivery(1, WAIT_MS).await?.map(|d| d.payload),
        Some(b"after".to_vec())
    );
    assert_eq!(
        data_begun_on_each(&segment.nodes.net, 0, link_lane(ORDERED)?)?,
        [0, 1],
        "the notification did not leave on the link over attachment 2"
    );
    assert_eq!(live_links(&segment.nodes.net, 0, 1)?, 2);
    assert_eq!(
        links_over(&running, 0),
        BTreeMap::from([(1, (Some(1), 50)), (2, (Some(2), 10))])
    );
    Ok(())
}

/// The attachment at the other end and the cost of each link of node `i`, by the
/// attachment it is on.
fn links_over(running: &Running, i: usize) -> BTreeMap<u32, (Option<u32>, u16)> {
    let links = running.nodes.get(i).map(|node| node.links());
    let there = |link: &LinkInfo| link.peer_attachment.map(AttachmentId::as_raw);
    links
        .iter()
        .flatten()
        .map(|link| {
            let ends = (there(link), link.cost.as_raw());
            (link.attachment.as_raw(), ends)
        })
        .collect()
}

/// Neither beacon tells an address, so all the links come from the one static address of
/// node 0, which it dials from each of its attachments.
#[tokio::test(start_paused = true)]
async fn a_static_address_is_dialed_over_every_attachment() -> TestResult {
    let segment = Segment::new(2)?;
    let on = |dial: Vec<usize>| Spec {
        attachments: vec![1, 2],
        dialable: false,
        dial,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, on(vec![1]))?.0));
    running.start(Box::new(segment.start_with(1, on(Vec::new()))?.0));
    running.advance(5_000).await?;
    let both = BTreeMap::from([(1, (Some(1), 10)), (2, (Some(2), 10))]);
    assert_eq!(
        [0, 1].map(|i| links_over(&running, i)),
        [both.clone(), both]
    );
    Ok(())
}

/// N5: a node at its neighbour limit whose owner does not read its
/// notices counts every notice it could not queue, and drops no other.
#[tokio::test(start_paused = true)]
async fn notices_the_owner_does_not_read_are_dropped_and_counted() -> TestResult {
    let n = 12;
    let segment = Segment::new(n).unwrap();
    let ids = segment.nodes.ids.clone();
    let (r0, mut notices) = segment
        .start_with(
            0,
            Spec {
                attachments: Vec::new(),
                max_neighbors: 1,
                ..Spec::on_attachment_1(1)
            },
        )
        .unwrap();
    let mut running = Running::default();
    running.start(Box::new(r0));
    running.start(Box::new(segment.start_plain(1, vec![0]).unwrap()));
    assert!(
        running
            .advance_until(0, 2_000, |s| s.adjacent == vec![ids[1]])
            .await?
    );
    for i in 2..n {
        running.start(Box::new(segment.start_plain(i, vec![0]).unwrap()));
    }
    assert!(
        running
            .advance_until(0, 60_000, |s| s.notices_dropped > 0)
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    let status = running.nodes[0].status();
    let mut read = 0u64;
    while let Ok(Some(notice)) =
        tokio::time::timeout(Duration::from_millis(1), notices.next()).await
    {
        let Notice::LinkRefused { peer } = notice else {
            return Err(format!("{notice:?}").into());
        };
        assert!(ids[2..].contains(&peer), "{notice:?}");
        assert_eq!(
            notice.to_string(),
            format!("refused {peer} neighbour-limit")
        );
        read += 1;
    }
    assert!(read > 0);
    assert_eq!(read + status.notices_dropped, status.counters.links_refused);
    Ok(())
}

/// N5: announcements the beacon cannot send fast enough are dropped and
/// counted.
#[tokio::test(start_paused = true)]
async fn announcements_the_beacon_cannot_send_are_dropped_and_counted() -> TestResult {
    let segment = Segment::new(1).unwrap();
    let mut running = Running::default();
    running.start(Box::new(segment.start(0, 1).unwrap()));
    running.advance(1_000).await?;
    let sent = segment.sent(0, 1).unwrap();
    assert!(sent > 0, "nothing was announced");
    assert_eq!(running.nodes[0].status().announcements_dropped, 0);
    segment.stall_beacon(0).unwrap();
    assert!(
        running
            .advance_until(0, 60_000, |s| s.announcements_dropped > 0)
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    assert_eq!(
        segment.sent(0, 1).unwrap(),
        sent,
        "the stalled beacon sent an announcement"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_node_on_twenty_attachments_is_announced_on_every_one() -> TestResult {
    let segment = Segment::new(2).unwrap();
    let on = |attachments: Vec<u32>| Spec {
        attachments,
        interface_poll_ms: 100,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(
        segment.start_with(0, on((1..=20).collect())).unwrap().0,
    ));
    running.start(Box::new(segment.start_with(1, on(vec![20])).unwrap().0));
    let id0 = segment.nodes.ids[0];
    assert!(
        running
            .advance_until(1, 10_000, |s| s.discovered.contains(&id0))
            .await?,
        "node 1 never heard node 0 on its twentieth attachment"
    );
    for attachment in 1..=20 {
        assert!(
            segment.sent(0, attachment).unwrap() > 0,
            "nothing announced on attachment {attachment}"
        );
    }
    Ok(())
}

/// More errors than a node that pauses between them meets in a test, and few enough for
/// one that does not to run through.
const ERRORS: usize = 10_000;

/// A beacon that fails at once whenever it is asked gives its thread back to whatever
/// else runs on it: the node asks it again, and pauses in between.
#[tokio::test(start_paused = true)]
async fn a_node_pauses_between_the_errors_of_its_beacon() -> TestResult {
    let segment = Segment::new(1)?;
    let spec = Spec {
        recv_errors: ERRORS,
        ..Spec::on_attachment_1(1)
    };
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, spec)?.0));
    running.advance(1_000).await?;
    let failed = ERRORS - segment.recv_errors(0)?;
    assert!(
        (2..=20).contains(&failed),
        "the beacon failed {failed} times in a second"
    );
    Ok(())
}

/// A transport that fails at once whenever it is asked for a link lets whatever else is
/// ready on its thread run between two errors.
#[tokio::test(start_paused = true)]
async fn a_node_gives_its_thread_back_between_the_errors_of_its_transport() -> TestResult {
    let segment = Segment::new(1)?;
    fail_to_accept(&segment, 0, ERRORS)?;
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, Spec::on_attachment_1(1))?.0));
    running.advance(0).await?;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let net = segment.nodes.net.lock().map_err(|_| "poisoned")?;
    let failed = ERRORS - net.accept_errors.get(&0).ok_or("no errors to accept")?;
    assert!(
        (2..=1_000).contains(&failed),
        "the transport failed {failed} times in a hundred turns"
    );
    Ok(())
}

fn fail_to_accept(segment: &Segment, i: usize, errors: usize) -> TestResult {
    let mut net = segment.nodes.net.lock().map_err(|_| "poisoned")?;
    net.accept_errors.insert(i, errors);
    Ok(())
}

/// Both nodes link within half a second although their beacons fail once first, and
/// three hundred links fail to be accepted before the one that counts.
#[tokio::test(start_paused = true)]
async fn an_error_of_a_beacon_and_many_of_a_transport_barely_delay_a_link() -> TestResult {
    let segment = Segment::new(2)?;
    let mut running = Running::default();
    for i in 0..2 {
        fail_to_accept(&segment, i, 300)?;
        let spec = Spec {
            recv_errors: 1,
            ..Spec::on_attachment_1(1)
        };
        running.start(Box::new(segment.start_with(i, spec)?.0));
    }
    let peer = segment.nodes.ids[1];
    assert!(
        running
            .advance_until(0, 500, |s| s.adjacent.contains(&peer))
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    Ok(())
}

/// A list of addresses none of which a node can use says nothing of where the node is:
/// it keeps announcing the address reported before, so a peer that starts later links it.
#[tokio::test(start_paused = true)]
async fn an_attachment_reported_with_no_usable_address_keeps_the_ones_it_had() -> TestResult {
    let segment = Segment::new(2)?;
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(1, Spec::on_attachment_1(1))?.0));
    running.advance(500).await?;
    let unusable = || vec![vec![0; 65]];
    for (addrs, routable) in [(unusable(), vec![]), (vec![], unusable())] {
        segment.say(
            1,
            BeaconEvent::AttachmentUp {
                attachment: AttachmentId::from_raw(1),
                addrs,
                routable,
                extra_cost: ExtraCost::default(),
            },
        )?;
    }
    running.advance(500).await?;
    let undialable = Spec {
        dialable: false,
        ..Spec::on_attachment_1(1)
    };
    running.start(Box::new(segment.start_with(0, undialable)?.0));
    let peer = segment.nodes.ids[0];
    assert!(
        running
            .advance_until(0, 5_000, |s| s.adjacent.contains(&peer))
            .await?,
        "{:?}",
        running.nodes[0].status()
    );
    Ok(())
}

/// A node uses no finding on an attachment it is not on, so it says nothing of the
/// addresses left out of one, however many attachments the beacon names.
#[tokio::test(start_paused = true)]
async fn the_addresses_left_out_on_an_attachment_a_node_is_not_on_are_not_said() -> TestResult {
    let (capture, _guard) = Capture::install();
    let segment = Segment::new(2)?;
    let mut running = Running::default();
    running.start(Box::new(segment.start_with(0, Spec::on_attachment_1(1))?.0));
    running.advance(500).await?;
    for attachment in 1..=50 {
        segment.say(
            0,
            BeaconEvent::PeerFound {
                attachment: AttachmentId::from_raw(attachment),
                peer: segment.nodes.ids[1],
                addrs: vec![vec![0; 65]],
            },
        )?;
    }
    running.advance(500).await?;
    let seen = capture.seen();
    let on: Vec<_> = seen
        .events_saying("beacon addresses left out")
        .map(|e| e.field("attachment"))
        .collect();
    assert_eq!(on, [Some("1")]);
    Ok(())
}
