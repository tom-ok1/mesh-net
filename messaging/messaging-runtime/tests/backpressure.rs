//! What a runtime does when a link cannot keep up, over the in-memory net with
//! tokio's clock paused: a lane that holds a long frame while the other goes on, a
//! writer that stalls, the messages for a peer past their limit, and the frames a
//! link that ends leaves unsent.

mod members;
pub mod mesh;
pub mod net;

use messaging_proto::{Config, LIVENESS, ORDERED};
use messaging_wire::{Class, Frame};
use model::Topic;
use model_testkit::running::{Delivery, Running, Source};

use crate::mesh::{Mesh, mesh, mesh_of, pattern, published};
use crate::net::{
    MESH_PROTO, TestResult, WAIT_MS, begun_on, cut, data_len, hold_messages_over, link_lane,
    release_held, stall_dialed_links_of,
};

/// A mesh whose links to a peer end once the messages waiting for the peer pass
/// `link_message_bytes` (S7).
fn mesh_with(n: usize, dials: &[(usize, usize)], link_message_bytes: usize) -> TestResult<Mesh> {
    mesh_of(
        n,
        dials,
        Config {
            link_message_bytes,
            ..MESH_PROTO
        },
    )
}

/// The length of a notification of one byte.
fn note_len() -> usize {
    data_len(Class::Notification, 1)
}

/// L19: while a large frame is being written on the ORDERED lane of a link,
/// Hellos still go out on its LIVENESS lane, so both ends stay adjacent through five
/// dead intervals. The ORDERED lane is asked for nothing more until that frame is
/// written: of two publishes of one topic made behind it, the older waits for the
/// peer and is replaced by the newer, which alone crosses once the lane is free.
#[tokio::test(start_paused = true)]
async fn hellos_go_out_on_the_liveness_lane_while_a_large_frame_holds_the_ordered_lane()
-> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (liveness, ordered) = (link_lane(LIVENESS)?, link_lane(ORDERED)?);
    let topic = Topic::new(b"lanes".to_vec())?;
    running.nodes[1].subscribe(pattern("lanes")?)?;
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    running.advance(1_000).await?;
    hold_messages_over(&net, 0, 1_024)?;
    let large = vec![7; 4_096];
    running.nodes[0].notify(ids[1], None, large.clone())?;
    running.nodes[0].publish(topic.clone(), b"older".to_vec())?;
    running.nodes[0].publish(topic.clone(), b"newer".to_vec())?;
    for step in 1..=20 {
        running.advance(100).await?;
        for (i, peer) in [(0, ids[1]), (1, ids[0])] {
            assert!(
                running.nodes[i].status().adjacent.contains(&peer),
                "node {i} lost its adjacency {} ms into the hold",
                step * 100
            );
        }
    }
    let held = begun_on(&net, 0, ordered)?;
    assert!(
        matches!(held.as_slice(), [Frame::Data(data)] if data.payload.as_bytes() == large),
        "the ORDERED lane began {held:?}"
    );
    let hellos = begun_on(&net, 0, liveness)?
        .into_iter()
        .filter(|frame| matches!(frame, Frame::Hello(_)))
        .count();
    assert!(hellos >= 10, "{hellos} Hellos in 2 s at one every 100 ms");
    let status = running.nodes[0].status();
    assert_eq!(
        (
            status.counters.publishes_without_subscriber,
            status.counters.publishes_dropped
        ),
        (0, 1),
        "{status:?}"
    );
    assert_eq!(running.events(1).find_map(Delivery::of), None);

    release_held(&net, 0)?;
    assert_eq!(
        running.delivery(1, WAIT_MS).await?,
        Some(Delivery {
            from: Source::Notified { claimed: ids[0] },
            payload: large,
        })
    );
    assert_eq!(
        running.delivery(1, WAIT_MS).await?,
        Some(Delivery {
            from: published(ids[0], &topic),
            payload: b"newer".to_vec(),
        })
    );
    running.advance(1_000).await?;
    assert_eq!(
        running.events(1).find_map(Delivery::of),
        None,
        "the older publish crossed too"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_ends_the_link_for_a_notification() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 4 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    assert_eq!(running.nodes[0].status().counters.links_ended_full_queue, 0);
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    let status = running.nodes[0].status();
    assert!(
        !status.adjacent.contains(&peer),
        "a link whose queue was full for a notification was kept"
    );
    assert_eq!(status.counters.links_ended_full_queue, 1);
    assert_eq!(status.counters.publishes_dropped, 0);
    assert!(
        running
            .advance_until(0, 3_000, |s| s.adjacent.contains(&peer)
                && s.reachable.contains(&peer))
            .await?,
        "the link was not made again"
    );
    running.nodes[0]
        .notify(peer, None, b"again".to_vec())
        .unwrap();
    assert_eq!(
        running.delivery(1, WAIT_MS).await?.map(|d| d.payload),
        Some(b"again".to_vec())
    );
    assert_eq!(running.nodes[0].status().counters.links_ended_full_queue, 1);
    Ok(())
}

/// N5: a link cut with nothing waiting to be sent leaves nothing unsent.
#[tokio::test(start_paused = true)]
async fn a_link_cut_with_nothing_waiting_counts_no_unsent_frame() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the cut link was kept"
    );
    assert_eq!(
        running.nodes[0].status().counters.frames_unsent_at_link_end,
        0
    );
    assert_eq!(
        running.nodes[1].status().counters.frames_unsent_at_link_end,
        0
    );
    Ok(())
}

/// N5: notifications taken for a stalled link, one of them being handed to
/// it and the others waiting in its queue, are all counted when the link is cut.
#[tokio::test(start_paused = true)]
async fn a_link_cut_behind_a_stall_counts_every_frame_it_had_not_sent() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 16 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..3 {
        running.nodes[0].notify(peer, None, b"x".to_vec()).unwrap();
    }
    running.advance(10).await?;
    cut(&net, 0, 1).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| !s.adjacent.contains(&peer))
            .await?,
        "the cut link was kept"
    );
    let status = running.nodes[0].status();
    assert_eq!(status.counters.frames_unsent_at_link_end, 3, "{status:?}");
    assert_eq!(status.counters.links_ended_full_queue, 0);
    Ok(())
}

/// Of three notifications for a stalled link, the writer of the link holds one and the
/// queue of the peer the two others: the link reports the three, and their bytes.
#[tokio::test(start_paused = true)]
async fn a_stalled_link_reports_what_its_writers_hold_with_what_waits_for_its_peer() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 16 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..3 {
        running.nodes[0].notify(peer, None, b"x".to_vec()).unwrap();
    }
    running.advance(10).await?;
    let links = running.nodes[0].links();
    let [link] = links.as_slice() else {
        return Err(format!("node 0 lists {links:?}").into());
    };
    assert!(link.queued_frames >= 3, "{link:?}");
    assert!(
        link.queued_bytes >= u64::try_from(3 * note_len())?,
        "{link:?}"
    );
    Ok(())
}

/// S14: a frame the writer of a link has written stays in what the link reports until
/// the node takes the turn that hears it was written: while only the peer runs, and
/// has received the notification, node 0's link still reports its frame and bytes;
/// once node 0 runs, its link reports nothing held.
#[tokio::test(start_paused = true)]
async fn a_written_frame_leaves_what_the_link_reports_on_the_next_turn_of_its_node() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh_with(2, &[(0, 1)], 16 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    let held = |running: &Running| -> TestResult<(u64, u64)> {
        let links = running.nodes[0].links();
        let [link] = links.as_slice() else {
            return Err(format!("node 0 lists {links:?}").into());
        };
        Ok((link.queued_frames, link.queued_bytes))
    };
    let before = held(&running)?;
    running.nodes[0].notify(peer, None, b"x".to_vec()).unwrap();
    let mut received = false;
    for _ in 0..20 {
        running.advance_only(1, 10).await?;
        if running.events(1).any(|e| Delivery::of(e).is_some()) {
            received = true;
            break;
        }
    }
    assert!(received, "node 1 did not receive the notification");
    let written = held(&running)?;
    assert_eq!(
        written,
        (before.0 + 1, before.1 + u64::try_from(note_len())?),
        "before the notification {before:?}"
    );

    for _ in 0..20 {
        running.advance_only(0, 10).await?;
        if held(&running)? == (0, 0) {
            break;
        }
    }
    assert_eq!(held(&running)?, (0, 0));
    Ok(())
}

/// N5, S14: a link ended because the messages for its peer passed their
/// limit counts the frames waiting for the peer, the one that passed the limit among
/// them, and the one being handed to the link.
#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_counts_the_frames_it_had_not_sent() -> TestResult {
    let Mesh {
        mut running,
        ids,
        net,
        ..
    } = mesh_with(2, &[(0, 1)], 3 * note_len()).unwrap();
    let peer = ids[1];
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&peer))
            .await?
    );
    running.advance(200).await?;
    stall_dialed_links_of(&net, 0).unwrap();
    for _ in 0..8 {
        drop(running.nodes[0].notify(peer, None, b"x".to_vec()));
    }
    let status = running.nodes[0].status();
    assert_eq!(status.counters.links_ended_full_queue, 1, "{status:?}");
    assert_eq!(status.counters.publishes_dropped, 0);
    assert_eq!(status.counters.frames_unsent_at_link_end, 5, "{status:?}");
    Ok(())
}
