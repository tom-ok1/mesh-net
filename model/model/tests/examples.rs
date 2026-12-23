use model::{
    CapacityError, ChannelId, Counters, Event, MAX_TOPIC_LEN, NodeId, Pattern, RequestError,
    RequestId, ResponseToken, RuntimeError, Subscriptions, Topic,
};

#[test]
fn a_published_event_names_the_node_that_published_it() -> Result<(), CapacityError> {
    let peer = NodeId::from_raw(2);
    let topic = Topic::new(b"drone-a".to_vec())?;
    let published: Event = Event::Published {
        origin: peer,
        topic,
        payload: b"hi".to_vec(),
    };
    assert!(matches!(published, Event::Published { origin, .. } if origin == peer));
    Ok(())
}

#[test]
fn node_id_keeps_its_number_displays_it_and_orders_numerically() {
    let id = NodeId::from_raw(258);
    assert_eq!(id.as_raw(), 258);
    assert_eq!(id.to_string(), "258");
    assert!(NodeId::from_raw(2) < NodeId::from_raw(10));
}

#[test]
fn channel_id_keeps_its_bytes_and_displays_them_as_lowercase_hex() {
    let channel = ChannelId::from_bytes([0x0f; 16]);
    assert_eq!(channel.as_bytes(), &[0x0f; 16]);
    assert_eq!(channel.to_string(), "0f".repeat(16));
}

#[test]
fn request_id_keeps_its_number() {
    assert_eq!(RequestId::from_raw(7).as_raw(), 7);
}

#[test]
fn response_token_returns_the_sender_request_and_channel_it_was_built_with() {
    let a = NodeId::from_raw(1);
    let token = ResponseToken::new(
        a,
        RequestId::from_raw(3),
        Some(ChannelId::from_bytes([9; 16])),
    );
    assert_eq!(token.claimed(), a);
    assert_eq!(token.request(), RequestId::from_raw(3));
    assert_eq!(token.channel(), Some(ChannelId::from_bytes([9; 16])));
}

#[test]
fn a_notification_event_names_its_claimed_sender() {
    let a = NodeId::from_raw(1);
    let event: Event = Event::Notification {
        claimed: a,
        channel: None,
        payload: b"hi".to_vec(),
    };
    assert!(matches!(event, Event::Notification { claimed, .. } if claimed == a));
}

#[test]
fn counters_start_at_zero() {
    let counters = Counters::default();
    assert_eq!(counters.requests_timed_out, 0);
    assert_eq!(counters.frames_malformed, 0);
}

#[test]
fn request_error_says_a_node_is_not_trusted_or_a_channel_is_not_open() {
    let peer = NodeId::from_raw(3);
    let channel = ChannelId::from_bytes([1; 16]);
    assert!(
        RequestError::NotFound(peer)
            .to_string()
            .contains("not trusted")
    );
    assert!(
        RequestError::ChannelNotOpen { peer, channel }
            .to_string()
            .contains("not open")
    );
}

#[test]
fn runtime_error_displays_its_detail_after_saying_the_runtime_failed() {
    let error = RuntimeError::new("the event queue closed");
    assert_eq!(
        error.to_string(),
        "mesh runtime failed: the event queue closed"
    );
}

#[test]
fn capacity_error_of_an_over_long_topic_reports_the_rejected_length_and_the_maximum() {
    let err = Topic::new(vec![b'x'; MAX_TOPIC_LEN + 1]).unwrap_err();
    assert_eq!(err.rejected_len(), MAX_TOPIC_LEN + 1);
    assert_eq!(err.max(), MAX_TOPIC_LEN);
}

#[test]
fn capacity_error_of_an_empty_topic_reports_a_minimum_of_one() {
    let err = Topic::new(Vec::new()).unwrap_err();
    assert_eq!((err.rejected_len(), err.min()), (0, 1));
}

#[test]
fn topic_keeps_its_bytes_and_rejects_empty_or_over_long_bytes() -> Result<(), CapacityError> {
    let topic = Topic::new(b"drone-a".to_vec())?;
    assert_eq!(topic.as_bytes(), b"drone-a");
    assert_eq!(topic.to_string(), "drone-a");
    assert!(Topic::new(Vec::new()).is_err());
    assert!(Topic::new(vec![b'x'; MAX_TOPIC_LEN + 1]).is_err());
    Ok(())
}

#[test]
fn pattern_text_ending_in_two_stars_is_a_prefix_and_any_other_is_exact() -> Result<(), CapacityError>
{
    let drones: Pattern = "drone**".parse()?;
    assert_eq!(drones, Pattern::prefix(b"drone".to_vec())?);
    assert!(drones.matches(&Topic::new(b"drone".to_vec())?));
    assert!(drones.matches(&Topic::new(b"drone-a".to_vec())?));
    assert!(!drones.matches(&Topic::new(b"dron".to_vec())?));

    let one: Pattern = "drone-a".parse()?;
    assert!(one.matches(&Topic::new(b"drone-a".to_vec())?));
    assert!(!one.matches(&Topic::new(b"drone-ab".to_vec())?));
    assert_eq!(one.to_string(), "drone-a");
    assert_eq!(drones.to_string(), "drone**");
    Ok(())
}

#[test]
fn pattern_of_a_topic_matches_that_topic() -> Result<(), CapacityError> {
    let topic = Topic::new(b"pump".to_vec())?;
    assert!(Pattern::topic(&topic).matches(&topic));
    Ok(())
}

#[test]
fn empty_prefix_pattern_matches_any_bytes() -> Result<(), CapacityError> {
    assert!(Pattern::prefix(Vec::new())?.matches_bytes(b"anything"));
    Ok(())
}

#[test]
fn prefix_pattern_covers_the_patterns_that_start_with_it_but_not_itself()
-> Result<(), CapacityError> {
    let drones = Pattern::prefix(b"drone".to_vec())?;
    assert!(drones.covers(&Pattern::exact(b"drone".to_vec())?));
    assert!(drones.covers(&Pattern::prefix(b"drone-".to_vec())?));
    assert!(!drones.covers(&drones));
    Ok(())
}

#[test]
fn subscriptions_are_sorted_without_duplicates_or_covered_patterns() -> Result<(), CapacityError> {
    let subs = Subscriptions::new([
        Pattern::exact(b"drone-a".to_vec())?,
        Pattern::prefix(b"drone".to_vec())?,
        Pattern::exact(b"car".to_vec())?,
        Pattern::exact(b"car".to_vec())?,
    ])?;
    assert_eq!(
        subs.as_slice(),
        &[
            Pattern::exact(b"car".to_vec())?,
            Pattern::prefix(b"drone".to_vec())?
        ]
    );
    assert!(subs.matches(&Topic::new(b"drone-b".to_vec())?));
    assert!(!subs.matches(&Topic::new(b"cars".to_vec())?));
    Ok(())
}
