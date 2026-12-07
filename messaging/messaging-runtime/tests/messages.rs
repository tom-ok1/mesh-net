//! Requests, responses, notifications and channels between runtimes over the
//! in-memory net, with tokio's clock paused: what arrives and in which order, what
//! times out, and what `status` counts of them.

mod members;
pub mod mesh;
pub mod net;

use std::time::Duration;

use messaging_proto::MAX_OPEN_CHANNELS;
use messaging_wire::{MAX_FRAME_LEN, NodeId};
use model::{ChannelId, Event, RequestError, RequestId};
use model_testkit::running::{Delivery, Source};

use crate::mesh::{Mesh, mesh, mesh_of};
use crate::net::{QUIET_PROTO, TestResult, WAIT_MS};

#[tokio::test(start_paused = true)]
async fn three_runtimes_in_a_line_relay_a_payload() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    let far = ids[2];
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&far))
            .await?
    );
    running.nodes[0]
        .notify(far, None, b"over the relay".to_vec())
        .unwrap();
    let got = running
        .delivery(2, WAIT_MS)
        .await?
        .ok_or("nothing was delivered")?;
    assert_eq!(got.from, Source::Notified { claimed: ids[0] });
    assert_eq!(got.payload, b"over the relay".to_vec());
    assert_eq!(
        running.nodes[0].notify(ids[0], None, vec![0; MAX_FRAME_LEN]),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn deliveries_survive_a_next_that_is_dropped() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&ids[1]))
            .await?
    );
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        running.nodes[0]
            .notify(ids[1], None, payload.clone())
            .unwrap();
        running.advance(1).await?;
    }
    running.advance(100).await?;
    let mut got: Vec<Vec<u8>> = running
        .events(1)
        .filter_map(Delivery::of)
        .map(|delivery| delivery.payload)
        .collect();
    got.sort();
    assert_eq!(got, sent);
    Ok(())
}

const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);

fn is_request(event: &Event) -> bool {
    matches!(event, Event::Request { .. })
}

fn answered(id: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::Answered { request, .. } if *request == id)
}

fn timed_out(id: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::TimedOut { request } if *request == id)
}

#[tokio::test(start_paused = true)]
async fn a_request_is_answered_across_three_runtimes() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(3, &[(0, 1), (1, 2)]).unwrap();
    assert!(
        running
            .advance_until(0, 3_000, |s| s.reachable.contains(&ids[2]))
            .await?
    );
    assert!(!running.nodes[0].status().adjacent.contains(&ids[2]));
    let deadline = Duration::from_secs(5);
    let id = running.nodes[0]
        .request(ids[2], None, b"ask".to_vec(), deadline)
        .unwrap();
    let Some(Event::Request {
        claimed,
        channel,
        token,
        remaining,
        payload,
    }) = running.event(2, WAIT_MS, is_request).await?
    else {
        panic!("the request never reached the far node");
    };
    assert_eq!((claimed, channel, payload), (ids[0], None, b"ask".to_vec()));
    assert!(remaining <= deadline && remaining > Duration::from_secs(4));
    running.nodes[2].respond(token, b"answer".to_vec()).unwrap();
    assert_eq!(
        running.event(0, WAIT_MS, answered(id)).await?,
        Some(Event::Answered {
            request: id,
            payload: Some(b"answer".to_vec())
        })
    );
    assert_eq!(running.nodes[0].status().pending_requests, 0);
    running.advance(6_000).await?;
    assert!(
        !running.events(0).any(timed_out(id)),
        "an answered request also timed out"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_request_times_out_at_its_deadline_when_nobody_answers() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh_of(2, &[], QUIET_PROTO).unwrap();
    running.advance_only(0, 1_000).await?;
    let id = running.nodes[0]
        .request(
            ids[1],
            None,
            b"anyone".to_vec(),
            Duration::from_millis(2_500),
        )
        .unwrap();
    assert_eq!(
        running.event_only(0, 2_450, timed_out(id)).await?,
        None,
        "timed out before its deadline"
    );
    assert_eq!(
        running.event_only(0, 100, timed_out(id)).await?,
        Some(Event::TimedOut { request: id }),
        "the deadline did not wake the node"
    );
    let status = running.nodes[0].status();
    assert_eq!(status.pending_requests, 0);
    assert_eq!(status.counters.requests_timed_out, 1);

    for deadline in [Duration::ZERO, Duration::from_micros(999)] {
        let at_once = running.nodes[0]
            .request(ids[1], None, b"no time".to_vec(), deadline)
            .unwrap();
        assert_eq!(
            running.event_only(0, 1, timed_out(at_once)).await?,
            Some(Event::TimedOut { request: at_once }),
            "a request with no whole millisecond left did not end at once"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn notifications_on_a_channel_arrive_in_order_and_an_unopened_channel_drops_them()
-> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[(0, 1)]).unwrap();
    let (a, b) = (ids[0], ids[1]);
    let unopened = ChannelId::from_bytes([8; 16]);
    assert!(
        running
            .advance_until(0, 2_000, |s| s.reachable.contains(&b))
            .await?
    );
    assert_eq!(
        running.nodes[0].notify(b, Some(CHANNEL), b"x".to_vec()),
        Err(RequestError::ChannelNotOpen {
            peer: b,
            channel: CHANNEL
        })
    );
    running.nodes[0].open_channel(b, CHANNEL).unwrap();
    running.nodes[0].open_channel(b, unopened).unwrap();
    running.nodes[1].open_channel(a, CHANNEL).unwrap();
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        running.nodes[0]
            .notify(b, Some(CHANNEL), payload.clone())
            .unwrap();
    }
    running.nodes[0]
        .notify(b, Some(unopened), b"dropped".to_vec())
        .unwrap();
    running.nodes[0]
        .notify(b, None, b"marker".to_vec())
        .unwrap();
    let mut on_channel = Vec::new();
    let mut marked = false;
    while !marked || on_channel.len() < sent.len() {
        let Some(Event::Notification {
            claimed,
            channel,
            payload,
        }) = running
            .event(1, WAIT_MS, |e| matches!(e, Event::Notification { .. }))
            .await?
        else {
            panic!(
                "{} of {} arrived on the channel, marker {marked}",
                on_channel.len(),
                sent.len()
            );
        };
        assert_eq!(claimed, a);
        match channel {
            None => marked = true,
            Some(channel) => {
                assert_eq!(channel, CHANNEL, "a notification on an unopened channel");
                on_channel.push(payload);
            }
        }
    }
    assert_eq!(on_channel, sent);
    running.advance(100).await?;
    let counters = running.nodes[1].status().counters;
    assert_eq!(counters.notifications_unopened, 1);
    assert_eq!(counters.notifications_stale, 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn status_reports_pending_requests_open_channels_and_counters() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh(2, &[]).unwrap();
    let b = ids[1];
    let other = ChannelId::from_bytes([8; 16]);
    let stranger = NodeId::from_raw(99);
    let node = &mut running.nodes[0];
    let status = node.status();
    assert_eq!((status.pending_requests, status.open_channels), (0, 0));
    assert_eq!(status.counters, model::Counters::default());

    node.open_channel(b, CHANNEL).unwrap();
    node.open_channel(b, CHANNEL).unwrap();
    node.open_channel(b, other).unwrap();
    assert_eq!(node.status().open_channels, 2);
    node.close_channel(b, &other);
    assert_eq!(node.status().open_channels, 1);

    assert_eq!(
        node.request(stranger, None, b"?".to_vec(), Duration::from_secs(1)),
        Err(RequestError::NotFound(stranger))
    );
    assert_eq!(
        node.open_channel(stranger, CHANNEL),
        Err(RequestError::NotFound(stranger))
    );
    assert_eq!(
        node.notify(b, None, b"?".to_vec()),
        Err(RequestError::NoRoute(b))
    );
    assert_eq!(
        node.request(b, Some(other), b"?".to_vec(), Duration::from_secs(1)),
        Err(RequestError::ChannelNotOpen {
            peer: b,
            channel: other
        })
    );
    assert_eq!(
        node.request(b, None, vec![0; MAX_FRAME_LEN], Duration::from_secs(1)),
        Err(RequestError::PayloadTooLarge)
    );
    assert_eq!(node.status().pending_requests, 0);

    node.request(b, Some(CHANNEL), b"long".to_vec(), Duration::MAX)
        .unwrap();
    let short = node
        .request(b, None, b"short".to_vec(), Duration::from_millis(500))
        .unwrap();
    assert_eq!(node.status().pending_requests, 2);
    assert_eq!(
        running.event_only(0, 1_000, timed_out(short)).await?,
        Some(Event::TimedOut { request: short })
    );
    let status = running.nodes[0].status();
    assert_eq!(status.pending_requests, 1);
    assert_eq!(status.counters.requests_timed_out, 1);
    assert_eq!(status.counters.requests_timed_out_early, 0);

    let node = &mut running.nodes[0];
    for k in 1..MAX_OPEN_CHANNELS {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&u64::try_from(k)?.to_be_bytes());
        node.open_channel(b, ChannelId::from_bytes(bytes)).unwrap();
    }
    assert_eq!(node.status().open_channels, MAX_OPEN_CHANNELS);
    assert_eq!(
        node.open_channel(b, other),
        Err(RequestError::TooManyChannels)
    );
    node.open_channel(b, CHANNEL).unwrap();
    Ok(())
}
