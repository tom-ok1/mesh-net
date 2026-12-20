use std::error::Error;
use std::task::Poll;
use std::time::Duration;

use model::{
    ChannelId, IncomingEvent as Event, MAX_PAYLOAD_LEN, MAX_SUBSCRIPTIONS, Messaging, NodeId,
    Pattern, RequestError, RequestId, RuntimeError, Status, Topic,
};

use crate::running::{Delivery, Running, Source};

pub type Outcome = Result<(), Box<dyn Error>>;

const LINK_MS: u64 = 5_000;
const WAIT_MS: u64 = 10_000;
const CHANNEL: ChannelId = ChannelId::from_bytes([7; 16]);

fn node(running: &mut Running, i: usize) -> Result<&mut (dyn Messaging + 'static), String> {
    running
        .nodes
        .get_mut(i)
        .map(AsMut::as_mut)
        .ok_or_else(|| format!("no node {i}"))
}

fn id(running: &Running, i: usize) -> Result<NodeId, String> {
    running
        .nodes
        .get(i)
        .map(|node| node.node_id())
        .ok_or_else(|| format!("no node {i}"))
}

fn status(running: &Running, i: usize) -> Result<Status, String> {
    running.status(i).ok_or_else(|| format!("no node {i}"))
}

async fn poll_once(node: &mut dyn Messaging) -> Poll<Result<Event, RuntimeError>> {
    let mut next = node.next();
    std::future::poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx))).await
}

fn too_large() -> Vec<u8> {
    vec![0; MAX_PAYLOAD_LEN + 1]
}

fn answered(request: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::Answered { request: r, .. } if *r == request)
}

fn timed_out(request: RequestId) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::TimedOut { request: r } if *r == request)
}

async fn ends_reach_each_other_through_the_middle(line: &mut Running) -> Outcome {
    let last = id(line, 2)?;
    assert!(
        line.advance_until(0, LINK_MS, |s| s.reachable.contains(&last))
            .await?,
        "the first node of the line never reached the last"
    );
    assert!(
        !status(line, 0)?.adjacent.contains(&last),
        "the ends of the line are adjacent"
    );
    Ok(())
}

pub async fn a_notification_crosses_the_middle_of_a_line(line: &mut Running) -> Outcome {
    let (first, last) = (id(line, 0)?, id(line, 2)?);
    ends_reach_each_other_through_the_middle(line).await?;
    node(line, 0)?.notify(last, None, b"over the relay".to_vec())?;
    assert_eq!(
        line.delivery(2, WAIT_MS).await?,
        Some(Delivery {
            from: Source::Notified { claimed: first },
            payload: b"over the relay".to_vec(),
        })
    );
    assert_eq!(
        node(line, 0)?.notify(last, None, too_large()),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

pub async fn a_publish_crosses_a_relay_that_does_not_subscribe(line: &mut Running) -> Outcome {
    let (first, relay) = (id(line, 0)?, id(line, 1)?);
    let drone = Topic::new(b"drone-a".to_vec())?;
    node(line, 2)?.subscribe("drone**".parse()?)?;
    ends_reach_each_other_through_the_middle(line).await?;
    line.advance(1_000).await?;
    node(line, 0)?.publish(Topic::new(b"car-a".to_vec())?, b"nobody".to_vec())?;
    node(line, 0)?.publish(drone.clone(), b"via the relay".to_vec())?;
    assert_eq!(
        line.delivery(2, WAIT_MS).await?,
        Some(Delivery {
            from: Source::Published {
                origin: first,
                topic: drone.clone(),
            },
            payload: b"via the relay".to_vec(),
        })
    );
    node(line, 0)?.notify(relay, None, b"marker".to_vec())?;
    assert_eq!(
        line.delivery(1, WAIT_MS).await?.map(|d| d.payload),
        Some(b"marker".to_vec()),
        "the relay's owner was handed a publish it does not subscribe to"
    );
    assert_eq!(status(line, 0)?.counters.publishes_without_subscriber, 1);
    assert_eq!(status(line, 2)?.subscriptions, 1);
    assert_eq!(
        node(line, 0)?.publish(drone, too_large()),
        Err(RequestError::PayloadTooLarge)
    );
    Ok(())
}

pub async fn a_request_on_a_channel_is_answered_across_a_line(line: &mut Running) -> Outcome {
    let (first, last) = (id(line, 0)?, id(line, 2)?);
    ends_reach_each_other_through_the_middle(line).await?;
    let deadline = Duration::from_secs(5);
    node(line, 0)?.open_channel(last, CHANNEL)?;
    let asked = node(line, 0)?.request(last, Some(CHANNEL), b"ask".to_vec(), deadline)?;
    let Some(Event::Request {
        claimed,
        channel,
        token,
        remaining,
        payload,
    }) = line
        .event(2, WAIT_MS, |e| matches!(e, Event::Request { .. }))
        .await?
    else {
        return Err("the request never reached the last node of the line".into());
    };
    assert_eq!(
        (claimed, channel, payload),
        (first, Some(CHANNEL), b"ask".to_vec())
    );
    assert!(
        remaining <= deadline && remaining > Duration::from_secs(4),
        "{remaining:?} of {deadline:?} left"
    );
    node(line, 2)?.respond(token, b"answer".to_vec())?;
    assert_eq!(
        line.event(0, WAIT_MS, answered(asked)).await?,
        Some(Event::Answered {
            request: asked,
            payload: Some(b"answer".to_vec()),
        })
    );
    let after = status(line, 0)?;
    assert_eq!((after.pending_requests, after.open_channels), (0, 1));
    node(line, 0)?.close_channel(last, &CHANNEL);
    assert_eq!(status(line, 0)?.open_channels, 0);
    assert_eq!(
        node(line, 0)?.notify(last, Some(CHANNEL), b"closed".to_vec()),
        Err(RequestError::ChannelNotOpen {
            peer: last,
            channel: CHANNEL,
        })
    );
    line.advance(6_000).await?;
    assert!(
        !line.events(0).any(timed_out(asked)),
        "an answered request also timed out"
    );
    Ok(())
}

pub async fn a_node_holding_no_record_of_its_peers_key_takes_no_link_from_it(
    pair: &mut Running,
) -> Outcome {
    let (zero, one) = (id(pair, 0)?, id(pair, 1)?);
    assert!(
        !pair
            .advance_until(1, 3_000, |s| s.adjacent.contains(&zero))
            .await?,
        "a link came up between a node and a peer whose key it holds no record of"
    );
    assert!(!status(pair, 0)?.adjacent.contains(&one));
    Ok(())
}

pub async fn deliveries_survive_a_next_that_is_dropped(pair: &mut Running) -> Outcome {
    let to = id(pair, 1)?;
    assert!(
        pair.advance_until(0, LINK_MS, |s| s.reachable.contains(&to))
            .await?
    );
    let sent: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n]).collect();
    for payload in &sent {
        node(pair, 0)?.notify(to, None, payload.clone())?;
        pair.advance_only(0, 1).await?;
    }
    let mut got = Vec::new();
    for _ in &sent {
        if let Poll::Ready(event) = poll_once(node(pair, 1)?).await {
            got.extend(Delivery::of(&event?).map(|delivery| delivery.payload));
        }
    }
    pair.advance(100).await?;
    got.extend(
        pair.events(1)
            .filter_map(Delivery::of)
            .map(|delivery| delivery.payload),
    );
    got.sort();
    assert_eq!(
        got, sent,
        "a next() dropped after one poll lost a delivery or a later one returned it again"
    );
    Ok(())
}

pub fn a_pattern_past_the_limit_is_refused_until_one_is_dropped(lone: &mut Running) -> Outcome {
    let node = node(lone, 0)?;
    for i in 0..MAX_SUBSCRIPTIONS {
        node.subscribe(format!("p{i}").parse()?)?;
    }
    let one_more: Pattern = "one-more".parse()?;
    assert_eq!(
        node.subscribe(one_more.clone()),
        Err(RequestError::TooManySubscriptions)
    );
    node.subscribe("p0".parse()?)?;
    node.unsubscribe(&"p0".parse()?);
    node.subscribe(one_more)?;
    assert_eq!(node.status().subscriptions, MAX_SUBSCRIPTIONS);
    Ok(())
}

pub async fn a_publish_that_arrived_before_an_unsubscribe_is_not_returned_after_it(
    pair: &mut Running,
) -> Outcome {
    let (origin, to) = (id(pair, 0)?, id(pair, 1)?);
    let three = Topic::new(b"three".to_vec())?;
    let four = Topic::new(b"four".to_vec())?;
    let unsubscribed: Pattern = "thr**".parse()?;
    assert!(
        pair.advance_until(0, LINK_MS, |s| s.reachable.contains(&to))
            .await?
    );
    node(pair, 1)?.subscribe(unsubscribed.clone())?;
    node(pair, 1)?.subscribe("fo**".parse()?)?;
    pair.advance(1_000).await?;
    node(pair, 0)?.publish(three.clone(), b"unsubscribed".to_vec())?;
    node(pair, 0)?.publish(four.clone(), b"still held".to_vec())?;
    node(pair, 0)?.notify(to, None, b"sent".to_vec())?;
    pair.advance_only(0, 200).await?;
    node(pair, 1)?.unsubscribe(&unsubscribed);
    let got = [
        pair.delivery(1, WAIT_MS).await?,
        pair.delivery(1, WAIT_MS).await?,
    ];
    let still_held = Delivery {
        from: Source::Published {
            origin,
            topic: four,
        },
        payload: b"still held".to_vec(),
    };
    let notified = Delivery {
        from: Source::Notified { claimed: origin },
        payload: b"sent".to_vec(),
    };
    assert!(
        got.contains(&Some(still_held)) && got.contains(&Some(notified)),
        "a publish that arrived before the unsubscribe was returned after it: {got:?}"
    );
    node(pair, 1)?.subscribe(unsubscribed)?;
    pair.advance(1_000).await?;
    node(pair, 0)?.publish(three.clone(), b"again".to_vec())?;
    assert_eq!(
        pair.delivery(1, WAIT_MS).await?,
        Some(Delivery {
            from: Source::Published {
                origin,
                topic: three,
            },
            payload: b"again".to_vec(),
        })
    );
    Ok(())
}

pub async fn a_line_forms_from_beacons_alone(line: &mut Running) -> Outcome {
    let ids = [id(line, 0)?, id(line, 1)?, id(line, 2)?];
    let [first, middle, last] = ids;
    for i in 0..ids.len() {
        assert!(
            line.advance_until(i, WAIT_MS, |s| ids
                .iter()
                .all(|id| *id == s.node_id || s.reachable.contains(id)))
                .await?,
            "{:?} never reached every node of the line",
            status(line, i)?
        );
    }
    assert!(!status(line, 0)?.adjacent.contains(&last));
    assert_eq!(status(line, 0)?.discovered, [middle]);
    assert_eq!(status(line, 1)?.discovered, [first, last]);
    assert_eq!(status(line, 2)?.discovered, [middle]);
    Ok(())
}
