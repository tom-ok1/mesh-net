//! Requests, notifications, channels and notices across a simulated mesh
//! (messaging-sim; N8 to N18).

use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;

use messaging_proto::RETRY_BURST;
use messaging_sim::{
    ChannelId, Config, Counters, DataClass, DataFault, Diagnostic, Event, LinkId, MessageClass,
    MessageError, Path, RequestId, ResponseToken, Sim, SplitMix64, Time, Timeout, Unroutable,
};
use messaging_wire::{Class, Data, Frame, NodeId, Payload};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Runs `ms` while every running node answers every copy of a request it is handed
/// at once, with the payload it was sent prefixed by `re:`.
fn run_answering(sim: &mut Sim, ms: u64) -> TestResult {
    let until = sim.now().plus_millis(ms);
    while let Some(arrival) = sim.next_delivery(until)? {
        if let Event::Request { token, payload, .. } = arrival.event
            && sim.is_running(arrival.node)
        {
            let mut reply = b"re:".to_vec();
            reply.extend_from_slice(&payload);
            match sim.respond(arrival.node, token, &reply) {
                Ok(()) => {}
                Err(e) if e.downcast_ref::<messaging_proto::ReplyError>().is_some() => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

/// How each request of node `i` ended, by id: (instant, answer payload or `None`
/// for a timeout), every end listed.
type Ends = BTreeMap<RequestId, Vec<End>>;

/// When a request ended, and with what answer payload, or `None` for a timeout.
type End = (Time, Option<Option<Vec<u8>>>);

fn results(sim: &Sim, i: usize) -> Ends {
    let mut out: BTreeMap<RequestId, Vec<_>> = BTreeMap::new();
    for (at, event) in sim.events(i) {
        match event {
            Event::Answered { request, payload } => {
                out.entry(*request)
                    .or_default()
                    .push((*at, Some(payload.clone())));
            }
            Event::TimedOut { request } => out.entry(*request).or_default().push((*at, None)),
            _ => {}
        }
    }
    out
}

fn count(sim: &Sim, i: usize, since: Time, wanted: &Event) -> usize {
    sim.events(i)
        .iter()
        .filter(|(at, e)| *at >= since && e == wanted)
        .count()
}

fn line(seed: u64, n: usize) -> TestResult<(Sim, Vec<LinkId>)> {
    let mut sim = Sim::new(seed, n, Config::default())?;
    let links = (1..n).map(|i| sim.connect(i - 1, i)).collect();
    sim.run_for(10_000)?;
    sim.check_converged()?;
    Ok((sim, links))
}

#[test]
fn request_across_a_partition_is_answered_after_the_heal_before_its_deadline() -> TestResult {
    let (mut sim, links) = line(3, 3)?;
    sim.disconnect(links[1]);
    sim.run_for(5_000)?;
    let start = sim.now();
    let id = sim.request(0, 2, None, b"q", 30_000)?;
    run_answering(&mut sim, 8_000)?;
    assert!(results(&sim, 0).is_empty(), "answered across a partition");
    assert!(
        sim.events(2)
            .iter()
            .all(|(_, e)| !matches!(e, Event::Request { .. }))
    );

    sim.reconnect(links[1]);
    run_answering(&mut sim, 10_000)?;
    let ended = results(&sim, 0);
    let ends = ended.get(&id).ok_or("no result")?;
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1, Some(Some(b"re:q".to_vec())));
    assert!(ends[0].0 < start.plus_millis(30_000));
    Ok(())
}

#[test]
fn request_lost_on_a_dying_link_is_answered_over_another_route() -> TestResult {
    let mut sim = Sim::new(11, 4, Config::default())?;
    for i in 0..4 {
        sim.connect(i, (i + 1) % 4);
    }
    sim.run_for(10_000)?;
    sim.check_converged()?;
    let target = sim.id(2).ok_or("no node 2")?;
    let first = sim.next_hop(0, &target).ok_or("no route")?;
    let start = sim.now();
    let id = sim.request(0, 2, None, b"q", 20_000)?;
    sim.disconnect(first);
    run_answering(&mut sim, 900)?;
    let ended = results(&sim, 0);
    let ends = ended
        .get(&id)
        .ok_or("not answered before the first retry")?;
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1, Some(Some(b"re:q".to_vec())));
    assert!(ends[0].0 < start.plus_millis(900));
    let copies = sim
        .events(2)
        .iter()
        .filter(|(_, e)| matches!(e, Event::Request { .. }))
        .count();
    assert_eq!(copies, 1, "the first copy was lost with its link");
    Ok(())
}

#[test]
fn a_lost_response_is_made_up_by_a_retry() -> TestResult {
    let (mut sim, _) = line(5, 2)?;
    let mut dropped = false;
    sim.set_data_fault(move |arrival| {
        if arrival.class == DataClass::Response && !dropped {
            dropped = true;
            DataFault::Drop
        } else {
            DataFault::Deliver
        }
    });
    let id = sim.request(0, 1, None, b"q", 10_000)?;
    run_answering(&mut sim, 15_000)?;
    let ended = results(&sim, 0);
    assert_eq!(
        ended
            .get(&id)
            .map(|ends| ends.iter().map(|e| e.1.clone()).collect::<Vec<_>>()),
        Some(vec![Some(Some(b"re:q".to_vec()))])
    );
    let copies = sim
        .events(1)
        .iter()
        .filter(|(_, e)| matches!(e, Event::Request { .. }))
        .count();
    assert_eq!(copies, 1, "a lost reply must not repeat the operation");
    assert!(sim.counters(0).request_retransmissions >= 1);
    Ok(())
}

struct Gen(SplitMix64);

impl Gen {
    fn below(&mut self, n: u64) -> u64 {
        self.0.next_u64() % n
    }

    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(u64::try_from(n).unwrap_or(1))).unwrap_or(0)
    }
}

struct Issued {
    from: usize,
    id: RequestId,
    at: Time,
    deadline: Time,
}

/// Five nodes in a ring with one chord; links flap and nodes crash and come back
/// while requests are made, then the mesh heals. Returns what was asked and when
/// each node crashed.
fn flapping(seed: u64) -> TestResult<(Sim, Vec<Issued>, Vec<Vec<Time>>)> {
    let n = 5;
    let mut sim = Sim::new(seed, n, Config::default())?;
    let mut links: Vec<LinkId> = (0..n).map(|i| sim.connect(i, (i + 1) % n)).collect();
    links.push(sim.connect(0, 2));
    sim.run_for(5_000)?;
    let mut rng = Gen(SplitMix64::new(seed));
    let mut issued = Vec::new();
    let mut crashes = vec![Vec::new(); n];
    for _ in 0..40 {
        match rng.below(10) {
            0 | 1 => {
                if let Some(link) = links.get(rng.index(links.len())) {
                    sim.disconnect(*link);
                }
            }
            2 | 3 => {
                if let Some(link) = links.get(rng.index(links.len())) {
                    sim.reconnect(*link);
                }
            }
            4 => {
                let i = rng.index(n);
                if sim.is_running(i) {
                    sim.crash(i);
                    if let Some(log) = crashes.get_mut(i) {
                        log.push(sim.now());
                    }
                }
            }
            5 => {
                let i = rng.index(n);
                if !sim.is_running(i) {
                    sim.revive(i)?;
                }
            }
            _ => {
                let from = rng.index(n);
                let to = (from + 1 + rng.index(n - 1)) % n;
                let deadline_ms = 1_000 + rng.below(15_000);
                if sim.is_running(from) {
                    let at = sim.now();
                    let id = sim.request(from, to, None, b"q", deadline_ms)?;
                    issued.push(Issued {
                        from,
                        id,
                        at,
                        deadline: at.plus_millis(deadline_ms),
                    });
                }
            }
        }
        run_answering(&mut sim, rng.below(1_000))?;
    }
    for i in 0..n {
        if !sim.is_running(i) {
            sim.revive(i)?;
        }
    }
    for link in &links {
        sim.reconnect(*link);
    }
    run_answering(&mut sim, 30_000)?;
    Ok((sim, issued, crashes))
}

#[test]
fn every_request_gets_exactly_one_result_under_random_flaps() -> TestResult {
    let mut checked = 0;
    let mut answered = 0;
    for seed in 0..100 {
        let (sim, issued, crash_log) = flapping(seed)?;
        for req in &issued {
            let crashed = crash_log[req.from]
                .iter()
                .any(|t| *t >= req.at && *t <= req.deadline);
            if crashed {
                continue;
            }
            let ended = results(&sim, req.from);
            let ends = ended.get(&req.id).cloned().unwrap_or_default();
            assert_eq!(
                ends.len(),
                1,
                "seed {seed}: request {:?} of node {} ended {} times",
                req.id,
                req.from,
                ends.len()
            );
            assert!(
                ends[0].0 <= req.deadline && ends[0].0 >= req.at,
                "seed {seed}: request {:?} ended at {:?}, deadline {:?}",
                req.id,
                ends[0].0,
                req.deadline
            );
            checked += 1;
            if ends[0].1.is_some() {
                answered += 1;
            }
        }
        for i in 0..sim.len() {
            assert_eq!(sim.pending_requests(i), 0, "seed {seed}: node {i}");
        }
    }
    assert!(checked > 500, "only {checked} requests checked");
    assert!(answered > checked / 2, "{answered} of {checked} answered");
    Ok(())
}

/// Adds the counters of `more` to `total`.
fn add(total: &mut Counters, more: Counters) {
    total.requests_timed_out += more.requests_timed_out;
    total.requests_timed_out_early += more.requests_timed_out_early;
    total.request_retransmissions += more.request_retransmissions;
    total.responses_unmatched += more.responses_unmatched;
    total.responses_stale += more.responses_stale;
    total.notifications_stale += more.notifications_stale;
    total.notifications_unopened += more.notifications_unopened;
    total.messages_old_run += more.messages_old_run;
    total.messages_untrusted += more.messages_untrusted;
    total.frames_unroutable += more.frames_unroutable;
    total.frames_malformed += more.frames_malformed;
}

#[test]
fn every_node_names_as_many_messages_of_each_kind_as_it_counts_under_random_flaps() -> TestResult {
    let mut counted = Counters::default();
    let mut relayed = 0;
    let mut restarted = 0;
    for seed in 0..80 {
        let (sim, _, crashes) = flapping(seed)?;
        sim.check_diagnostics()?;
        restarted += crashes.iter().map(Vec::len).sum::<usize>();
        for i in 0..sim.len() {
            add(&mut counted, sim.counters(i));
            relayed += sim
                .diagnostics(i)
                .iter()
                .filter(|(_, d)| matches!(d, Diagnostic::Relayed { .. }))
                .count();
        }
    }
    assert!(
        restarted > 0,
        "no node restarted, so no count started again"
    );
    assert!(relayed > 0, "no frame was relayed");
    let kinds = [
        counted.requests_timed_out,
        counted.request_retransmissions,
        counted.frames_unroutable,
        counted.responses_unmatched,
    ];
    assert!(
        kinds.iter().all(|n| *n > 0),
        "the flaps left a kind uncounted: {counted:?}"
    );
    Ok(())
}

#[test]
fn a_relay_names_what_it_relays_and_what_it_cannot_route_at_the_time_it_did() -> TestResult {
    let (mut sim, links) = line(9, 3)?;
    let (zero, two) = (sim.id(0).ok_or("no 0")?, sim.id(2).ok_or("no 2")?);
    let asked = sim.now();
    let before = sim.diagnostics(1).len();
    let id = sim.request(0, 2, None, b"q", 10_000)?;
    run_answering(&mut sim, 500)?;
    let relayed: Vec<_> = sim.diagnostics(1)[before..]
        .iter()
        .map(|(_, d)| d.clone())
        .collect();
    assert_eq!(
        relayed,
        vec![
            Diagnostic::Relayed {
                src: zero,
                dst: two,
                class: MessageClass::Request(id),
                channel: None,
                link: links[1],
            },
            Diagnostic::Relayed {
                src: two,
                dst: zero,
                class: MessageClass::Response(id),
                channel: None,
                link: links[0],
            },
        ]
    );
    let answered = asked.plus_millis(500);
    assert!(
        sim.diagnostics(1)[before..]
            .iter()
            .all(|(at, _)| *at > asked && *at < answered),
        "{:?}",
        sim.diagnostics(1)
    );

    let stray = Frame::Data(Data {
        src: zero,
        dst: NodeId::from_raw(77),
        ttl: 4,
        class: Class::Notification,
        channel: None,
        payload: Payload::new(b"lost".to_vec())?,
    });
    sim.inject(1, links[0], &stray.encode());
    sim.inject(1, links[0], &[0xff]);
    let injected = sim.now();
    assert_eq!(
        sim.diagnostics(1)[before + 2..],
        [
            (
                injected,
                Diagnostic::Unroutable {
                    src: zero,
                    dst: NodeId::from_raw(77),
                    class: MessageClass::Notification,
                    channel: None,
                    reason: Unroutable::NoRoute,
                }
            ),
            (injected, Diagnostic::Malformed { link: links[0] }),
        ]
    );
    assert_eq!(sim.counters(1).frames_unroutable, 1);
    assert_eq!(sim.counters(1).frames_malformed, 1);
    sim.check_diagnostics()?;

    let late = sim.request(0, 2, None, b"q", 1_000)?;
    sim.disconnect(links[1]);
    sim.run_for(2_000)?;
    let ended = sim.diagnostics(0).iter().find_map(|(_, d)| match d {
        Diagnostic::TimedOut {
            request,
            dst,
            reason,
        } if *request == late => Some((*dst, *reason)),
        _ => None,
    });
    assert_eq!(ended, Some((two, Timeout::Deadline)));
    Ok(())
}

#[test]
fn a_restart_is_reported_to_every_node_without_a_message() -> TestResult {
    let (mut sim, _) = line(21, 4)?;
    let restarted = sim.id(2).ok_or("no node 2")?;
    let since = sim.now();
    sim.restart(2)?;
    sim.run_for(10_000)?;
    for i in [0, 1, 3] {
        assert_eq!(
            count(&sim, i, since, &Event::Restarted(restarted)),
            1,
            "node {i}"
        );
    }

    let since = sim.now();
    sim.restart_with_clock(2, 1)?;
    sim.run_for(10_000)?;
    for i in [0, 1, 3] {
        assert_eq!(
            count(&sim, i, since, &Event::Restarted(restarted)),
            1,
            "node {i}, clock set back"
        );
    }
    assert!(
        (0..4).all(|i| sim
            .events(i)
            .iter()
            .all(|(_, e)| !matches!(e, Event::Notification { .. } | Event::Request { .. }))),
        "a message was sent"
    );
    Ok(())
}

#[test]
fn partition_reports_unreachable_and_heal_reachable() -> TestResult {
    let (mut sim, links) = line(31, 4)?;
    let ids: Vec<_> = (0..4)
        .map(|i| sim.id(i).ok_or("no node"))
        .collect::<Result<_, _>>()?;
    let cut = sim.now();
    sim.disconnect(links[1]);
    sim.run_for(10_000)?;
    for (i, far) in [(0, [2, 3]), (1, [2, 3]), (2, [0, 1]), (3, [0, 1])] {
        for f in far {
            assert_eq!(
                count(&sim, i, cut, &Event::Unreachable(ids[f])),
                1,
                "{i} of {f}"
            );
        }
        let near = (0..4).filter(|j| *j != i && !far.contains(j));
        for j in near {
            assert_eq!(count(&sim, i, cut, &Event::Unreachable(ids[j])), 0);
        }
    }
    let heal = sim.now();
    sim.reconnect(links[1]);
    sim.run_for(10_000)?;
    for (i, far) in [(0, [2, 3]), (1, [2, 3]), (2, [0, 1]), (3, [0, 1])] {
        for f in far {
            let seen: Vec<bool> = sim
                .events(i)
                .iter()
                .filter(|(at, _)| *at >= heal)
                .filter_map(|(_, e)| match e {
                    Event::Reachable(n) if *n == ids[f] => Some(true),
                    Event::Unreachable(n) if *n == ids[f] => Some(false),
                    _ => None,
                })
                .collect();
            let alternates = seen
                .iter()
                .enumerate()
                .all(|(k, reachable)| *reachable == (k % 2 == 0));
            assert!(
                alternates && seen.last() == Some(&true),
                "{i} of {f}: {seen:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn channel_peer_restart_is_reported_before_the_first_message_of_the_new_run() -> TestResult {
    let (mut sim, _) = line(41, 2)?;
    let c = ChannelId::from_bytes([7; 16]);
    sim.open_channel(0, 1, c)?;
    sim.open_channel(1, 0, c)?;
    sim.notify(1, 0, Some(c), b"old")?;
    sim.run_for(1_000)?;
    sim.restart(1)?;
    sim.open_channel(1, 0, c)?;
    sim.run_for(10_000)?;
    sim.notify(1, 0, Some(c), b"new")?;
    sim.run_for(1_000)?;
    let peer = sim.id(1).ok_or("no node 1")?;
    let notices: Vec<&Event> = sim
        .events(0)
        .iter()
        .map(|(_, e)| e)
        .filter(|e| {
            matches!(
                e,
                Event::Restarted(_)
                    | Event::ChannelPeerRestarted { .. }
                    | Event::Notification { .. }
            )
        })
        .collect();
    let notified = |bytes: &[u8]| Event::Notification {
        claimed: peer,
        channel: Some(c),
        payload: bytes.to_vec(),
    };
    assert_eq!(
        notices,
        vec![
            &notified(b"old"),
            &Event::Restarted(peer),
            &Event::ChannelPeerRestarted { peer, channel: c },
            &notified(b"new"),
        ]
    );
    Ok(())
}

#[test]
fn a_notification_delayed_past_a_restart_of_both_ends_does_not_make_the_live_run_old() -> TestResult
{
    let (mut sim, _) = line(3, 2)?;
    let c = ChannelId::from_bytes([9; 16]);
    sim.open_channel(0, 1, c)?;
    sim.open_channel(1, 0, c)?;
    let delayed = Rc::new(Cell::new(false));
    let flag = Rc::clone(&delayed);
    sim.set_data_fault(move |a| {
        if a.to == 0 && a.class == DataClass::Notification && !flag.get() {
            flag.set(true);
            DataFault::Delay(30_000)
        } else {
            DataFault::Deliver
        }
    });
    sim.notify(1, 0, Some(c), b"old-run")?;
    sim.run_for(1_000)?;
    sim.restart(1)?;
    sim.run_for(5_000)?;
    sim.restart(0)?;
    sim.run_for(5_000)?;
    sim.open_channel(0, 1, c)?;
    sim.open_channel(1, 0, c)?;
    sim.notify(1, 0, Some(c), b"live-1")?;
    sim.run_for(1_000)?;
    let before = sim.now();
    sim.run_for(25_000)?;
    sim.notify(1, 0, Some(c), b"live-2")?;
    sim.run_for(1_000)?;
    let peer = sim.id(1).ok_or("no node 1")?;
    let notified: Vec<&[u8]> = sim
        .events(0)
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Notification { payload, .. } => Some(payload.as_slice()),
            _ => None,
        })
        .collect();
    assert_eq!(notified, vec![b"live-1".as_slice(), b"live-2"]);
    assert_eq!(sim.counters(0).messages_old_run, 1, "the delayed copy");
    assert_eq!(count(&sim, 0, before, &Event::Restarted(peer)), 0);
    Ok(())
}

/// A notification's number and when it left.
type Sent = (u32, Time);

/// A line of `relays + 2` nodes; node 0's channel follows the first run of the last
/// node, R. R restarts while every link but its own is silent, so that node 0 and
/// every relay but R's neighbour miss the flood of its new LSA. R then sends node 0
/// `burst` notifications on the channel every 20 ms, `ticks` times. Returns the sim, R,
/// the notifications, numbered in the order they left, with when each left, and when
/// node 0 reported the restart.
fn restarted_behind_a_lost_lsa(
    seed: u64,
    relays: usize,
    burst: u32,
    ticks: u32,
) -> TestResult<(Sim, usize, Vec<Sent>, Time)> {
    let r = relays + 1;
    let mut sim = Sim::new(seed, r + 1, Config::default())?;
    let cable = sim.add_cable(Path::new(1 + seed % 4, 0, 0)?);
    let far: Vec<LinkId> = (0..relays)
        .map(|i| sim.connect_on(i, i + 1, cable))
        .collect();
    sim.connect_on(relays, r, cable);
    sim.run_for(10_000)?;
    let c = ChannelId::from_bytes([3; 16]);
    sim.open_channel(0, r, c)?;
    sim.open_channel(r, 0, c)?;
    sim.notify(r, 0, Some(c), &u32::MAX.to_be_bytes())?;
    sim.run_for(1_000)?;
    for link in &far {
        sim.silence(*link);
    }
    sim.restart(r)?;
    sim.run_for(500)?;
    for link in &far {
        sim.unsilence(*link);
    }
    sim.open_channel(r, 0, c)?;
    let mut sent = Vec::new();
    let mut k = 0u32;
    for _ in 0..ticks {
        for _ in 0..burst {
            match sim.notify(r, 0, Some(c), &k.to_be_bytes()) {
                Ok(()) => {
                    sent.push((k, sim.now()));
                    k += 1;
                }
                Err(e) if e.downcast_ref::<MessageError>().is_some() => {}
                Err(e) => return Err(e),
            }
        }
        sim.run_for(20)?;
    }
    sim.run_for(1_000)?;
    let peer = sim.id(r).ok_or("no node R")?;
    let restarted = sim
        .events(0)
        .iter()
        .find(|(_, e)| *e == Event::Restarted(peer))
        .map(|(at, _)| *at)
        .ok_or("the restart was never reported")?;
    Ok((sim, r, sent, restarted))
}

/// Checks what node 0 heard from R after R restarted behind a lost flood: one
/// notification of the old run, then every notification from the `dropped` first
/// on, each dropped one counted as old, the restart and the channel's restart
/// reported before the first heard, and the restart learned within `bound_ms` of
/// the first notification R sent. Returns the time from that first notification
/// to the restart, and how many were dropped.
fn heard_again_within(
    seed: u64,
    (sim, r, sent, restarted): &(Sim, usize, Vec<Sent>, Time),
    bound_ms: u64,
) -> TestResult<(u64, usize)> {
    let c = ChannelId::from_bytes([3; 16]);
    let peer = sim.id(*r).ok_or("no node R")?;
    let got = received_on(sim, 0, c);
    assert_eq!(got.first(), Some(&u32::MAX), "seed {seed}: the old run's");
    let heard = got.get(1..).unwrap_or_default();
    let dropped = sent.len() - heard.len();
    assert_eq!(
        sim.counters(0).messages_old_run,
        u64::try_from(dropped)?,
        "seed {seed}"
    );
    let suffix: Vec<u32> = sent.iter().skip(dropped).map(|(k, _)| *k).collect();
    assert_eq!(heard, suffix.as_slice(), "seed {seed}");
    let first_sent = sent.first().map(|(_, at)| *at).ok_or("nothing sent")?;
    let window = restarted.millis_since(first_sent);
    assert!(
        window <= bound_ms,
        "seed {seed}: node 0 learned the new run {window} ms after the first message"
    );
    let notices: Vec<&Event> = sim
        .events(0)
        .iter()
        .filter(|(at, _)| at >= restarted)
        .map(|(_, e)| e)
        .filter(|e| {
            matches!(
                e,
                Event::Restarted(_)
                    | Event::ChannelPeerRestarted { .. }
                    | Event::Notification { .. }
            )
        })
        .take(3)
        .collect();
    assert_eq!(
        notices.get(..2),
        Some(
            [
                &Event::Restarted(peer),
                &Event::ChannelPeerRestarted { peer, channel: c }
            ]
            .as_slice()
        ),
        "seed {seed}"
    );
    Ok((window, dropped))
}

/// The pull: the first message of the new run that node 0 drops
/// as old makes it ask its neighbour, which holds R's new LSA, so node 0 hears R
/// again after one round trip, not at R's next refresh (29 s in these runs before
/// the pull). One request, one answer, one message dropped.
#[test]
fn a_restarted_node_is_heard_on_its_channels_right_after_its_first_message_pulls_its_lsa()
-> TestResult {
    for seed in 0..20 {
        let run = restarted_behind_a_lost_lsa(seed, 1, 1, 2_500)?;
        let (_, dropped) = heard_again_within(seed, &run, 100)?;
        let sim = &run.0;
        assert_eq!(dropped, 1, "seed {seed}");
        assert_eq!(sim.counters(0).lsa_requests_sent, 1, "seed {seed}");
        assert_eq!(sim.counters(1).lsa_requests_answered, 1, "seed {seed}");
        assert_eq!(sim.counters(1).lsa_requests_forwarded, 0, "seed {seed}");
    }
    Ok(())
}

/// A burst of messages of the new run arriving together makes one request
/// (P2).
#[test]
fn a_burst_of_messages_of_a_run_not_held_makes_one_request() -> TestResult {
    for seed in 0..20 {
        let run = restarted_behind_a_lost_lsa(seed, 1, 50, 100)?;
        let (_, dropped) = heard_again_within(seed, &run, 100)?;
        let sim = &run.0;
        assert!(
            dropped <= 50,
            "seed {seed}: {dropped} dropped, more than the first burst"
        );
        assert_eq!(sim.counters(0).lsa_requests_sent, 1, "seed {seed}");
        assert_eq!(sim.counters(1).lsa_requests_answered, 1, "seed {seed}");
    }
    Ok(())
}

/// A neighbour that missed the flood as well holds no newer LSA and sends the
/// request on toward R; the next node answers, and the answer floods back to node 0
/// (P3).
#[test]
fn a_relay_that_missed_the_lsa_too_sends_the_request_on_toward_the_restarted_node() -> TestResult {
    for seed in 0..20 {
        let run = restarted_behind_a_lost_lsa(seed, 2, 1, 2_500)?;
        let (_, dropped) = heard_again_within(seed, &run, 150)?;
        let sim = &run.0;
        assert!(dropped <= 2, "seed {seed}: {dropped} dropped");
        assert_eq!(sim.counters(0).lsa_requests_sent, 1, "seed {seed}");
        assert_eq!(sim.counters(1).lsa_requests_forwarded, 1, "seed {seed}");
        assert_eq!(sim.counters(2).lsa_requests_answered, 1, "seed {seed}");
    }
    Ok(())
}

/// The case the adversarial review found. Line 0-1-2-3, R = 3:
/// node 0 misses a refresh of R's first run, so node 1 holds a later LSA of that
/// run than node 0. Then R restarts while 0-1 and 1-2 are silent, so only node 2
/// holds the live LSA. Node 1 must not answer node 0's request with its LSA of the
/// run node 0 holds already: it sends the request on, and node 2 answers. The silences
/// are shorter than the dead interval: no link ends, so none hands over its LSDB anew.
#[test]
fn a_relay_holding_a_later_lsa_of_the_old_run_sends_the_request_on() -> TestResult {
    for seed in 0..10 {
        let patient = Config {
            dead_interval_ms: 8_000,
            ..Config::default()
        };
        let mut sim = Sim::new(seed, 5, patient)?;
        let l01 = sim.connect(0, 1);
        let l12 = sim.connect(1, 2);
        sim.connect(2, 3);
        sim.run_for(10_000)?;
        let c = ChannelId::from_bytes([3; 16]);
        sim.open_channel(0, 3, c)?;
        sim.open_channel(3, 0, c)?;
        sim.notify(3, 0, Some(c), &u32::MAX.to_be_bytes())?;
        sim.run_for(1_000)?;
        sim.silence(l01);
        sim.connect(3, 4);
        sim.run_for(1_500)?;
        sim.unsilence(l01);
        sim.run_for(200)?;
        let peer = sim.id(3).ok_or("no R")?;
        let held = |sim: &Sim, i: usize| -> Option<(u64, u64)> {
            sim.node(i)?
                .lsdb()
                .find(|b| b.origin == peer)
                .map(|b| (b.seq, b.run))
        };
        let (seq0, run0) = held(&sim, 0).ok_or("node 0 holds no LSA of R")?;
        let (seq1, run1) = held(&sim, 1).ok_or("node 1 holds no LSA of R")?;
        assert!(
            seq1 > seq0 && run1 == run0,
            "seed {seed}: no later LSA at node 1"
        );

        sim.silence(l01);
        sim.silence(l12);
        sim.restart(3)?;
        sim.run_for(1_500)?;
        sim.unsilence(l01);
        sim.unsilence(l12);
        assert_eq!(held(&sim, 1).map(|(_, run)| run), Some(run1), "seed {seed}");
        sim.open_channel(3, 0, c)?;
        let mut first = None;
        for k in 0u32..250 {
            match sim.notify(3, 0, Some(c), &k.to_be_bytes()) {
                Ok(()) => {
                    first.get_or_insert(sim.now());
                }
                Err(e) if e.downcast_ref::<MessageError>().is_some() => {}
                Err(e) => return Err(e),
            }
            sim.run_for(20)?;
        }
        sim.run_for(1_000)?;
        let first = first.ok_or("nothing sent")?;
        let restarted = sim
            .events(0)
            .iter()
            .find(|(at, e)| *e == Event::Restarted(peer) && *at >= first)
            .map(|(at, _)| *at)
            .ok_or("the restart was never reported")?;
        let window = restarted.millis_since(first);
        assert!(window <= 150, "seed {seed}: window {window} ms");
        assert!(sim.counters(0).messages_old_run <= 2, "seed {seed}");
        assert_eq!(sim.counters(0).lsa_requests_sent, 1, "seed {seed}");
        assert_eq!(sim.counters(1).lsa_requests_answered, 0, "seed {seed}");
        assert_eq!(sim.counters(1).lsa_requests_forwarded, 1, "seed {seed}");
        assert_eq!(sim.counters(2).lsa_requests_answered, 1, "seed {seed}");
    }
    Ok(())
}

/// Nodes 0 and 1 hold node 2's LSA when node 2 is cut off and restarts, its clock set
/// back, so that its numbers start below those of the run before; node 3
/// meets only the restarted node 2, then the two sides join over 3-0. Node 3 is
/// handed node 2's LSA of the run before, with a higher seq, and
/// node 2 jumps above it.
#[test]
fn after_a_partition_merges_every_node_follows_the_live_run() -> TestResult {
    let mut sim = Sim::new(5, 4, Config::default())?;
    sim.connect(0, 1);
    let cut = sim.connect(1, 2);
    sim.run_for(100_000)?;
    sim.disconnect(cut);
    sim.run_for(2_000)?;
    sim.restart_with_clock(2, 0)?;
    sim.connect(2, 3);
    sim.run_for(10_000)?;
    let peer = sim.id(2).ok_or("no node 2")?;
    let live = sim.run(2).ok_or("no node 2")?.as_raw();
    let held = |sim: &Sim, i: usize| -> Option<(u64, u64)> {
        sim.node(i)?
            .lsdb()
            .find(|b| b.origin == peer)
            .map(|b| (b.seq, b.run))
    };
    let (old_seq, old_run) = held(&sim, 0).ok_or("node 0 lost the LSA")?;
    let (new_seq, new_run) = held(&sim, 3).ok_or("node 3 has no LSA")?;
    assert!(old_seq > new_seq && old_run != live && new_run == live);

    let c = ChannelId::from_bytes([4; 16]);
    for i in [0, 1, 3] {
        sim.open_channel(i, 2, c)?;
        sim.open_channel(2, i, c)?;
    }
    let heal = sim.now();
    sim.connect(3, 0);
    sim.run_for(20_000)?;
    assert_eq!(count(&sim, 3, heal, &Event::Restarted(peer)), 2);
    for i in [0, 1] {
        assert_eq!(count(&sim, i, heal, &Event::Restarted(peer)), 1, "node {i}");
    }
    for i in [0, 1, 3] {
        assert_eq!(held(&sim, i).map(|(_, run)| run), Some(live), "node {i}");
        sim.notify(2, i, Some(c), &u32::from(u8::try_from(i)?).to_be_bytes())?;
    }
    sim.run_for(1_000)?;
    for i in [0, 1, 3] {
        assert_eq!(
            received_on(&sim, i, c),
            vec![u32::from(u8::try_from(i)?)],
            "node {i}"
        );
    }
    Ok(())
}

/// Node 0 reaches node 2 over node 1 or, longer, over nodes 3 and 4. Returns the
/// sim and the link 0-1.
fn two_paths(seed: u64) -> TestResult<(Sim, LinkId)> {
    let mut sim = Sim::new(seed, 5, Config::default())?;
    let short = sim.connect(0, 1);
    sim.connect(1, 2);
    sim.connect(0, 3);
    sim.connect(3, 4);
    sim.connect(4, 2);
    sim.run_for(10_000)?;
    sim.check_converged()?;
    Ok((sim, short))
}

fn received_on(sim: &Sim, at: usize, c: ChannelId) -> Vec<u32> {
    sim.events(at)
        .iter()
        .filter_map(|(_, e)| match e {
            Event::Notification {
                channel: Some(ch),
                payload,
                ..
            } if *ch == c => Some(u32::from_be_bytes(payload.as_slice().try_into().ok()?)),
            _ => None,
        })
        .collect()
}

fn stream(sim: &mut Sim, short: LinkId, c: ChannelId) -> TestResult {
    for k in 0u32..300 {
        if k % 50 == 10 {
            sim.disconnect(short);
        }
        if k % 50 == 30 {
            sim.reconnect(short);
        }
        match sim.notify(0, 2, Some(c), &k.to_be_bytes()) {
            Ok(()) => {}
            Err(e) if e.downcast_ref::<MessageError>().is_some() => {}
            Err(e) => return Err(e),
        }
        sim.run_for(3)?;
    }
    sim.run_for(2_000)?;
    Ok(())
}

#[test]
fn notifications_on_a_channel_never_go_back_across_a_route_change() -> TestResult {
    let (mut sim, short) = two_paths(51)?;
    let c = ChannelId::from_bytes([5; 16]);
    sim.open_channel(0, 2, c)?;
    sim.open_channel(2, 0, c)?;
    stream(&mut sim, short, c)?;
    let got = received_on(&sim, 2, c);
    assert!(got.len() > 100, "only {} arrived", got.len());
    assert!(got.windows(2).all(|w| w[0] < w[1]), "went back: {got:?}");
    Ok(())
}

#[test]
fn notifications_on_a_channel_never_go_back_under_a_delaying_fault() -> TestResult {
    let (mut sim, short) = two_paths(52)?;
    let c = ChannelId::from_bytes([5; 16]);
    sim.open_channel(0, 2, c)?;
    sim.open_channel(2, 0, c)?;
    let mut k = 0u64;
    let duplicated = Rc::new(Cell::new(0u64));
    let counted = Rc::clone(&duplicated);
    sim.set_data_fault(move |arrival| {
        k += 1;
        match (arrival.class, k % 7) {
            (DataClass::Notification, 0) => DataFault::Delay(40),
            (DataClass::Notification, 3) => {
                counted.set(counted.get() + 1);
                DataFault::Duplicate(25)
            }
            _ => DataFault::Deliver,
        }
    });
    stream(&mut sim, short, c)?;
    let got = received_on(&sim, 2, c);
    assert!(got.len() > 100, "only {} arrived", got.len());
    assert!(got.windows(2).all(|w| w[0] < w[1]), "went back: {got:?}");
    assert!(duplicated.get() > 0);
    assert!(
        sim.counters(2).notifications_stale > duplicated.get(),
        "nothing was reordered: the {} stale notifications are the {} duplicates",
        sim.counters(2).notifications_stale,
        duplicated.get()
    );
    Ok(())
}

#[test]
fn a_response_to_an_untrusted_node_fails_at_once() -> TestResult {
    let (mut sim, _) = line(61, 2)?;
    let stranger = NodeId::from_raw(0xab);
    let token = ResponseToken::new(stranger, RequestId::from_raw(1), None);
    let untrusted = model::ReplyHandle::new(token, u64::MAX);
    let err = sim.respond(0, untrusted, b"no").err().ok_or("accepted")?;
    assert_eq!(
        err.downcast_ref::<messaging_proto::ReplyError>(),
        Some(&messaging_proto::ReplyError::Unavailable)
    );
    Ok(())
}

#[test]
fn a_channel_that_is_not_open_fails_at_the_call() -> TestResult {
    let (mut sim, _) = line(62, 2)?;
    let c = ChannelId::from_bytes([1; 16]);
    let err = sim
        .request(0, 1, Some(c), b"x", 1_000)
        .err()
        .ok_or("accepted")?;
    assert!(matches!(
        err.downcast_ref::<MessageError>(),
        Some(MessageError::ChannelNotOpen { .. })
    ));
    assert_eq!(sim.pending_requests(0), 0);
    Ok(())
}

#[test]
fn same_seed_gives_the_same_events() -> TestResult {
    let (a, issued_a, _) = flapping(77)?;
    let (b, issued_b, _) = flapping(77)?;
    assert!(!issued_a.is_empty());
    assert_eq!(issued_a.len(), issued_b.len());
    for i in 0..a.len() {
        assert!(!a.events(i).is_empty());
        assert_eq!(a.events(i), b.events(i), "node {i}");
        assert_eq!(a.counters(i), b.counters(i), "node {i}");
    }
    Ok(())
}

/// Collects every event `next_delivery` returns over the next `ms`, by node.
fn drain_for(
    sim: &mut Sim,
    ms: u64,
    got: &mut [Vec<Event>],
) -> TestResult<Vec<(usize, model::ReplyHandle)>> {
    let mut handles = Vec::new();
    let until = sim.now().plus_millis(ms);
    while let Some(arrival) = sim.next_delivery(until)? {
        got.get_mut(arrival.node)
            .ok_or("no such node")?
            .push(arrival.event.snapshot());
        if let Event::Request { token, .. } = arrival.event {
            handles.push((arrival.node, token));
        }
    }
    Ok(handles)
}

#[test]
fn next_delivery_returns_the_unreachable_a_disconnect_caused() -> TestResult {
    let (mut sim, links) = line(70, 2)?;
    let mut got = vec![Vec::new(); 2];
    drain_for(&mut sim, 0, &mut got)?;
    let cut = sim.now();
    sim.disconnect(links[0]);
    let arrival = sim
        .next_delivery(cut.plus_millis(1_000))?
        .ok_or("nothing returned")?;
    assert_eq!(sim.now(), cut);
    let ids = [sim.id(0).ok_or("no 0")?, sim.id(1).ok_or("no 1")?];
    assert_eq!(arrival.node, 0);
    assert_eq!(arrival.event, Event::Unreachable(ids[1]));
    Ok(())
}

#[test]
fn next_delivery_returns_every_event_once_in_order_whatever_caused_it() -> TestResult {
    let (mut sim, links) = line(71, 3)?;
    drain_for(&mut sim, 0, &mut [Vec::new(), Vec::new(), Vec::new()])?;
    let mut got = vec![Vec::new(); 3];
    let base: Vec<usize> = (0..3).map(|i| sim.events(i).len()).collect();
    let c = ChannelId::from_bytes([7; 16]);
    sim.open_channel(2, 0, c)?;

    sim.disconnect(links[1]);
    drain_for(&mut sim, 2_000, &mut got)?;
    sim.request(0, 2, None, b"waits", 30_000)?;
    sim.reconnect(links[1]);
    let (_, handle) = drain_for(&mut sim, 3_000, &mut got)?
        .into_iter()
        .find(|(node, _)| *node == 2)
        .ok_or("no request reached 2")?;
    sim.respond(2, handle, b"answer")?;
    sim.notify(1, 1, None, b"to itself")?;
    sim.request(2, 2, None, b"to itself", 1_000)?;
    sim.restart(1)?;
    drain_for(&mut sim, 3_000, &mut got)?;
    sim.crash(2);
    drain_for(&mut sim, 2_000, &mut got)?;
    sim.revive(2)?;
    sim.run_for(3_000)?;
    sim.notify(0, 1, None, b"after run_for")?;
    drain_for(&mut sim, 3_000, &mut got)?;

    for i in 0..3 {
        let logged: Vec<Event> = sim
            .events(i)
            .iter()
            .skip(base[i])
            .map(|(_, e)| e.clone())
            .collect();
        assert!(!logged.is_empty(), "node {i}");
        assert_eq!(got[i], logged, "node {i}");
    }
    Ok(())
}

/// M20: two hundred requests wait for a node behind a partition. When it
/// heals, at most `RETRY_BURST` copies reach the node at any one instant, no link
/// ends and no link is made, and every request is answered once.
#[test]
fn requests_released_by_a_heal_are_paced_and_all_answered_without_ending_a_link() -> TestResult {
    let (mut sim, links) = line(81, 2)?;
    sim.disconnect(links[0]);
    sim.run_for(1_000)?;
    let ids: Vec<RequestId> = (0..200)
        .map(|_| sim.request(0, 1, None, b"q", 60_000))
        .collect::<Result<_, _>>()?;
    let arrived = Rc::new(Cell::new(0usize));
    let seen = Rc::clone(&arrived);
    sim.set_data_fault(move |arrival| {
        if arrival.class == DataClass::Request {
            seen.set(seen.get() + 1);
        }
        DataFault::Deliver
    });
    let created = sim.links_created();
    sim.reconnect(links[0]);
    let mut most = 0;
    for _ in 0..3_000 {
        let before = arrived.get();
        run_answering(&mut sim, 1)?;
        most = most.max(arrived.get() - before);
    }
    assert_eq!(
        most, RETRY_BURST,
        "copies that reached node 1 at one instant"
    );
    assert_eq!(sim.links_created(), created);
    assert_eq!(sim.up_links().len(), 1);
    let ended = results(&sim, 0);
    for id in ids {
        let ends: Vec<_> = ended
            .get(&id)
            .map(|ends| ends.iter().map(|e| e.1.clone()).collect())
            .unwrap_or_default();
        assert_eq!(ends, vec![Some(Some(b"re:q".to_vec()))], "{id:?}");
    }
    Ok(())
}

/// A chain of 100 nodes, each also linked to one node further back, settled, and the
/// links between nodes 0 to 79 and nodes 80 to 99.
fn hundred(seed: u64) -> TestResult<(Sim, Vec<LinkId>)> {
    let mut sim = Sim::new(seed, 100, Config::default())?;
    let mut crossing = Vec::new();
    for i in 1..100usize {
        let far = (i * 37 + usize::try_from(seed % 100)?) % i;
        let ends = if far + 1 == i {
            vec![far]
        } else {
            vec![i - 1, far]
        };
        for a in ends {
            let link = sim.connect(a, i);
            if (a < 80) != (i < 80) {
                crossing.push(link);
            }
        }
    }
    sim.run_for(20_000)?;
    sim.check_converged()?;
    Ok((sim, crossing))
}

/// The one end of request `id` of node `i`, failing if it ended other than once.
fn ended_once(sim: &Sim, i: usize, id: RequestId) -> TestResult<End> {
    let ends = results(sim, i).remove(&id).unwrap_or_default();
    match ends.as_slice() {
        [end] => Ok(end.clone()),
        _ => Err(format!("request {id:?} of node {i} ended {} times", ends.len()).into()),
    }
}

/// Across the 100-node mesh, between node 0 and node 99: a request whose first copy
/// is lost is answered once by a retry; a partition of nodes 80 to 99 is reported
/// unreachable once at each end and reachable after the heal; a request made in the
/// partition times out once if its deadline comes first and is answered once before
/// its deadline if the heal does; a restart of node 99 is reported once to every node.
fn hundred_nodes_requests_and_notices(seeds: std::ops::Range<u64>) -> TestResult {
    for seed in seeds {
        let at = |e: Box<dyn std::error::Error>| format!("seed {seed}: {e}");
        let (mut sim, crossing) = hundred(seed).map_err(at)?;
        let near = sim.id(0).ok_or("no node 0")?;
        let far = sim.id(99).ok_or("no node 99")?;

        let mut dropped = false;
        sim.set_data_fault(move |arrival| {
            if arrival.to == 99 && arrival.class == DataClass::Request && !dropped {
                dropped = true;
                DataFault::Drop
            } else {
                DataFault::Deliver
            }
        });
        let retransmitted = sim.counters(0).request_retransmissions;
        let retried = sim.request(0, 99, None, b"q", 20_000)?;
        run_answering(&mut sim, 20_000)?;
        sim.clear_data_fault();
        let (_, answer) = ended_once(&sim, 0, retried).map_err(at)?;
        assert_eq!(answer, Some(Some(b"re:q".to_vec())), "seed {seed}");
        assert!(
            sim.counters(0).request_retransmissions > retransmitted,
            "seed {seed}: the lost copy was not sent again"
        );

        let cut = sim.now();
        for link in &crossing {
            sim.disconnect(*link);
        }
        let short = sim.request(0, 99, None, b"short", 5_000)?;
        let long = sim.request(0, 99, None, b"long", 60_000)?;
        run_answering(&mut sim, 15_000)?;
        assert_eq!(
            count(&sim, 0, cut, &Event::Unreachable(far)),
            1,
            "seed {seed}: node 0 of node 99"
        );
        assert_eq!(
            count(&sim, 99, cut, &Event::Unreachable(near)),
            1,
            "seed {seed}: node 99 of node 0"
        );
        let (when, answer) = ended_once(&sim, 0, short).map_err(at)?;
        assert_eq!(answer, None, "seed {seed}: answered across the partition");
        assert!(
            when <= cut.plus_millis(5_000),
            "seed {seed}: timed out late"
        );

        let heal = sim.now();
        for link in &crossing {
            sim.reconnect(*link);
        }
        run_answering(&mut sim, 20_000)?;
        let (when, answer) = ended_once(&sim, 0, long).map_err(at)?;
        assert_eq!(answer, Some(Some(b"re:long".to_vec())), "seed {seed}");
        assert!(when < cut.plus_millis(60_000), "seed {seed}: answered late");
        assert_eq!(
            count(&sim, 0, heal, &Event::Reachable(far)),
            1,
            "seed {seed}: node 0 of node 99 after the heal"
        );

        let restarted = sim.now();
        sim.restart(99)?;
        sim.run_for(20_000)?;
        for i in 0..99 {
            assert_eq!(
                count(&sim, i, restarted, &Event::Restarted(far)),
                1,
                "seed {seed}: node {i} of the restart"
            );
        }
    }
    Ok(())
}

#[test]
fn hundred_nodes_answer_requests_and_report_notices_0() -> TestResult {
    hundred_nodes_requests_and_notices(0..10)
}

#[test]
fn hundred_nodes_answer_requests_and_report_notices_1() -> TestResult {
    hundred_nodes_requests_and_notices(10..20)
}

#[test]
fn abandoning_a_local_request_before_poll_suppresses_the_offer()
-> Result<(), Box<dyn std::error::Error>> {
    let mut sim = Sim::new(86, 1, Config::default())?;
    let id = sim.request(0, 0, None, b"self", 100)?;
    sim.abandon(0, id);
    assert_eq!(
        sim.next_delivery(sim.now().plus_millis(1))?
            .map(|a| a.event),
        None
    );
    Ok(())
}

#[test]
fn closing_a_scope_answers_its_requests_and_revokes_their_handles() -> TestResult {
    let mut sim = Sim::new(86, 1, Config::default())?;
    let id = sim.request(0, 0, None, b"local", 500)?;
    let Some(Event::Request { token, .. }) = sim.poll_event(0) else {
        return Err("missing offer".into());
    };
    let scope = model::ResponseScope::from_raw(1);
    sim.assign_reply(0, &token, scope)?;
    sim.close_reply_scope(0, scope, b"closed")?;
    assert_eq!(
        sim.poll_event(0),
        Some(Event::Answered {
            request: id,
            payload: Some(b"closed".to_vec())
        })
    );
    let error = sim
        .respond(0, token, b"late")
        .err()
        .ok_or("accepted after close")?;
    assert_eq!(
        error.downcast_ref::<model::ReplyError>(),
        Some(&model::ReplyError::Unavailable)
    );
    assert!(sim.poll_event(0).is_none());
    Ok(())
}

#[test]
fn a_retry_that_lands_after_the_deadline_is_not_offered_again() -> TestResult {
    let (mut sim, _) = line(5, 2)?;
    let mut copies = 0;
    sim.set_data_fault(move |arrival| match arrival.class {
        DataClass::Response => DataFault::Drop,
        DataClass::Request => {
            copies += 1;
            if copies == 3 {
                DataFault::Delay(900)
            } else {
                DataFault::Deliver
            }
        }
        _ => DataFault::Deliver,
    });
    let start = sim.now();
    sim.request(0, 1, None, b"q", 3_500)?;
    run_answering(&mut sim, 8_000)?;
    let offers: Vec<_> = sim
        .events(1)
        .iter()
        .filter(|(_, e)| matches!(e, Event::Request { .. }))
        .map(|(at, _)| at.millis_since(start))
        .collect();
    assert_eq!(offers.len(), 1, "one request was offered at {offers:?}");
    Ok(())
}
