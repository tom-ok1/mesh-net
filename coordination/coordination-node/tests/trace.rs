//! What coordination-node emits through `tracing`: a `coordination`
//! span on each node, a `task` span on the author and on the owner of each task with
//! the requests made for the task as its children, and events for its tasks and
//! entities, joined with messaging-runtime by request id.
//! The subscriber is model-testkit's capture, as in messaging-runtime's tests. The
//! nodes run on messaging-link-memory under paused tokio time, A - B - C in a line
//! or A and C alone, but for the tests of `link_local`, which run QUIC nodes over an
//! interface with a link-local address to read the preference each link is given.

mod members;

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use coordination_node::{
    CoordinationHandle, EntityId, EntityKind, EntityType, Event, Messaging, NewTask, Outcome,
    Pattern, RuntimeError, StartedOn, Subscription, TaskId, TaskKind, TaskState, TaskView, Watch,
    encode_body,
};
use coordination_proto::wire::Entity;
use coordination_proto::{
    Fault,
    protocol::{FEEDBACK, Request},
};
use members::id as node_id;
use messaging_link_memory::Air;
use messaging_node::{Config, Raw, no_beacon};
use model_testkit::capture::{Capture, EventSeen, Seen, SpanSeen};
use tokio::sync::mpsc;
use tracing::Level;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_mins(10);
const LIFETIME: Duration = Duration::from_secs(20);
const SA: [u8; 32] = [71; 32];
const SB: [u8; 32] = [72; 32];
const SC: [u8; 32] = [73; 32];

#[derive(Clone, PartialEq, Eq, prost::Message)]
struct Pump {
    #[prost(bool, tag = "1")]
    on: bool,
}

impl EntityType for Pump {
    const NAME: &'static str = "test.Pump";
}

const PUMP: EntityKind = EntityKind::of::<Pump>();
const START: TaskKind = TaskKind::named("test.Start");

fn station(seed: [u8; 32]) -> usize {
    usize::from(seed[0])
}

/// A coordination node on the station named by the first byte of its seed, with
/// fast messaging timing.
fn start(
    air: &Air,
    seed: [u8; 32],
    trust: &[[u8; 32]],
    dial: &[[u8; 32]],
) -> TestResult<StartedOn> {
    Ok(coordination_node::start_on(mesh_node(
        air, seed, trust, dial,
    )?))
}

/// The messaging node of [`start`], without coordination.
fn mesh_node(
    air: &Air,
    seed: [u8; 32],
    trust: &[[u8; 32]],
    dial: &[[u8; 32]],
) -> TestResult<Box<dyn Messaging>> {
    let mut config = members::mesh_config(seed, trust);
    config.protocol = Config {
        hello_interval_ms: 100,
        dead_interval_ms: 400,
        lsa_refresh_ms: 2_000,
        lsa_lifetime_ms: 6_000,
        hop_decrement_ms: 100,
        lsa_holddown_ms: 200,
        default_ttl: 16,
        ..Config::default()
    };
    config.neighbours.backoff_min_ms = 200;
    config.neighbours.backoff_max_ms = 400;
    config.neighbours.probe_max_ms = 400;
    let dial = dial.iter().map(|s| station(*s)).collect();
    let (transport, _) = air.radio(station(seed));
    Ok(messaging_node::start(&config, Raw(transport), dial, no_beacon)?.node)
}

/// What [`forger`] is told to do with its messaging node.
type Order = Box<dyn FnOnce(&mut dyn Messaging)>;

/// Runs a messaging node with no coordination above it, which does what it is
/// ordered: sends what a coordination node never would.
async fn forger(
    mut node: Box<dyn Messaging>,
    mut orders: mpsc::UnboundedReceiver<Order>,
) -> Result<(), RuntimeError> {
    loop {
        tokio::select! {
            order = orders.recv() => match order {
                Some(order) => order(node.as_mut()),
                None => return Ok(()),
            },
            event = node.next() => drop(event?),
        }
    }
}

/// Lets `time` pass with whatever runs beside it.
async fn pass(time: Duration) {
    drop(tokio::time::timeout(time, std::future::pending::<()>()).await);
}

/// Runs `body` beside the runners, failing if a runner stops or `DEADLINE` passes.
async fn beside<R, B, T>(runners: R, body: B) -> TestResult<T>
where
    R: Future,
    R::Output: Debug,
    B: Future<Output = TestResult<T>>,
{
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = body => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

/// Subscribes to `id` at `at` until a publish of it by `owner`, with `body`, arrives
/// and `owner` is reachable; the subscription keeps the record held.
async fn until_seen(
    at: &CoordinationHandle,
    owner: &CoordinationHandle,
    id: &EntityId,
    body: &[u8],
    lifetime: Duration,
) -> TestResult<(Subscription, coordination_node::RawServer)> {
    let (_, mut subscription) = at.subscribe(Pattern::topic(id.topic())).await?;
    let server = owner.serve_raw(id, vec![START]).await?;
    loop {
        server.publish(PUMP, lifetime, body.to_vec()).await?;
        let heard = tokio::time::timeout(PROBE, subscription.next()).await;
        let from_owner = matches!(
            heard,
            Ok(Some(Event::EntityChanged(ref r))) if &r.id == id && r.owner == owner.node_id()
        );
        let reachable = at
            .messaging_status()
            .await?
            .reachable
            .contains(&owner.node_id());
        if from_owner && reachable {
            return Ok((subscription, server));
        }
    }
}

fn new_task(assignee: &EntityId, lifetime: Duration, spec: &[u8]) -> NewTask {
    NewTask {
        assignee: assignee.clone(),
        kind: START,
        lifetime,
        spec: spec.to_vec(),
    }
}

/// The first event of task `id` that `wanted` accepts, or `None` within `within`.
async fn task_event(
    watch: &mut Watch,
    id: TaskId,
    within: Duration,
    wanted: impl Fn(&Event) -> bool,
) -> TestResult<Option<TaskView>> {
    let found = tokio::time::timeout(within, async {
        loop {
            let event = watch.next().await?;
            let view = match &event {
                Event::TaskChanged(v) | Event::TaskCancelRequested(v) => v.clone(),
                _ => continue,
            };
            if view.id == id && wanted(&event) {
                return Some(view);
            }
        }
    })
    .await;
    match found {
        Ok(Some(view)) => Ok(Some(view)),
        Ok(None) => Err("the watch closed".into()),
        Err(_) => Ok(None),
    }
}

fn changed_to(state: TaskState) -> impl Fn(&Event) -> bool {
    move |event| matches!(event, Event::TaskChanged(v) if v.state == state)
}

fn names(seeds: [[u8; 32]; 3]) -> [String; 3] {
    seeds.map(|seed| node_id(seed).to_string())
}

/// The `node` field of the nearest span named `name` among `at` and its ancestors:
/// `coordination` for what coordination-node emits, `node` for messaging-runtime.
fn node_in<'a>(seen: &'a Seen, at: Option<usize>, name: &str) -> Option<&'a str> {
    let at = seen.ancestor_named(at, name)?;
    seen.spans.get(at)?.field("node")
}

/// The `task` spans of task `task` on node `node`, in the order they opened.
fn task_spans<'a>(seen: &'a Seen, node: &str, task: &str) -> Vec<(usize, &'a SpanSeen)> {
    seen.spans_named("task")
        .filter(|(at, span)| {
            span.field("task") == Some(task)
                && node_in(seen, Some(*at), "coordination") == Some(node)
        })
        .collect()
}

fn requests_of<'a>(seen: &'a Seen, src: &str, task: &str) -> Vec<(usize, &'a SpanSeen)> {
    seen.spans_named("request")
        .filter(|(_, span)| {
            span.field("src") == Some(src)
                && span
                    .parent
                    .and_then(|parent| seen.spans.get(parent))
                    .is_some_and(|parent| parent.field("task") == Some(task))
        })
        .collect()
}

/// The `request` span node `src` made with id `request`.
fn request_by<'a>(
    seen: &'a Seen,
    src: &str,
    request: Option<&str>,
) -> Option<(usize, &'a SpanSeen)> {
    seen.spans_named("request")
        .find(|(_, span)| span.field("src") == Some(src) && span.field("request") == request)
}

/// The events saying `message` directly inside the span at `at`.
fn inside<'a>(seen: &'a Seen, at: usize, message: &'a str) -> Vec<&'a EventSeen> {
    seen.events_saying(message)
        .filter(|e| e.span == Some(at))
        .collect()
}

/// The states the span at `at` reported, with their outcome and their level.
fn states(seen: &Seen, at: usize) -> Vec<(Level, Option<&str>, Option<&str>)> {
    inside(seen, at, "task state changed")
        .into_iter()
        .map(|e| (e.level, e.field("state"), e.field("outcome")))
        .collect()
}

/// The purposes of the requests made for the task whose span is at `at`, each with
/// the request span it names.
fn made_for(seen: &Seen, at: usize) -> Vec<(Level, Option<&str>, Option<usize>)> {
    inside(seen, at, "task request made")
        .into_iter()
        .map(|e| {
            let src = e.field("src").unwrap_or_default();
            let span = request_by(seen, src, e.field("request")).map(|(i, _)| i);
            (e.level, e.field("purpose"), span)
        })
        .collect()
}

fn only<T: Debug>(items: Vec<T>) -> TestResult<T> {
    let mut items = items.into_iter();
    match (items.next(), items.next()) {
        (Some(item), None) => Ok(item),
        (first, second) => Err(format!("not exactly one: {first:?}, {second:?}").into()),
    }
}

/// What the entity's body, the task's spec, the agent's detail while RUNNING and
/// its result are, in [`follow`].
struct Bytes<'a> {
    body: &'a [u8],
    spec: &'a [u8],
    detail: &'a [u8],
    result: &'a [u8],
}

/// What [`follow`] captured: right after the owner's update to DONE returned, right
/// after the author saw DONE, and at the end.
struct Followed {
    task: String,
    at_owner_done: Seen,
    at_author_done: Seen,
    after: Seen,
}

/// A, B and C in a line. C publishes `pump-c` and A subscribes to it and reads it
/// typed; A creates a task for it through the relay B, which C's agent runs and
/// ends ok. Then the entity expires on A and C, and A drops its subscription.
async fn follow(capture: &Capture, bytes: &Bytes<'_>) -> TestResult<Followed> {
    let air = Air::new();
    let c = start(&air, SC, &[SA, SB], &[])?;
    let b = start(&air, SB, &[SA, SC], &[SC])?;
    let a = start(&air, SA, &[SB, SC], &[SB])?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), b.runner.run(), c.runner.run()) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (subscription, mut server) = until_seen(&ma, &mc, &id, bytes.body, LIFETIME).await?;
        ma.entities::<Pump>(&Pattern::topic(id.topic())).await?;

        let (_, mut watch) = ma.watch_tasks().await?;
        let task = start_task(
            &ma,
            &mut server,
            new_task(&id, Duration::from_secs(30), bytes.spec),
        )
        .await?;
        server
            .report(
                task.author,
                task.id,
                TaskState::Running,
                bytes.detail.to_vec(),
            )
            .await?;
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("the author never saw the task run")?;
        let done = TaskState::Done(Outcome::Ok);
        server
            .report(task.author, task.id, done, bytes.result.to_vec())
            .await?;
        let at_owner_done = capture.seen();
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(done),
        )
        .await?
        .ok_or("the author never saw the task end")?;
        let at_author_done = capture.seen();
        pass(LIFETIME + Duration::from_secs(5)).await;
        drop(subscription);
        pass(PROBE).await;
        Ok(Followed {
            task: task.id.to_string(),
            at_owner_done,
            at_author_done,
            after: capture.seen(),
        })
    })
    .await
}

fn pump() -> Vec<u8> {
    encode_body(&Pump { on: true })
}

/// The first seed of a station after C's whose node id is above C's, so that the
/// entities it publishes lose to C's.
fn above_c() -> TestResult<[u8; 32]> {
    (74..=u8::MAX)
        .map(|n| [n; 32])
        .find(|seed| node_id(*seed) > node_id(SC))
        .ok_or_else(|| "no seed above C".into())
}

/// What [`drops`] captured, with the task, the one it named that no node holds,
/// and the forger's id.
struct Dropped {
    task: String,
    unheld: String,
    forger: String,
    seen: Seen,
}

/// A and C linked, and D, a messaging node with no coordination, linked to A. C
/// publishes `pump-c` and A creates a task for it, which C's agent runs. Then D
/// sends A a Status of that task and of one nobody holds, `mark` as a notification,
/// a notification on the task's channel, which A has not opened toward D, and
/// publishes `pump-c` itself. `mark` is also the task's spec, its detail, the
/// forged Statuses' detail and D's entity body.
async fn drops(capture: &Capture, mark: &[u8]) -> TestResult<Dropped> {
    let sd = above_c()?;
    let air = Air::new();
    let c = start(&air, SC, &[SA, sd], &[])?;
    let a = start(&air, SA, &[SC, sd], &[SC])?;
    let d = mesh_node(&air, sd, &[SA, SC], &[SA])?;
    let (orders, ordered) = mpsc::unbounded_channel::<Order>();
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run(), forger(d, ordered)) };
    beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (_subscription, mut server) = until_seen(&ma, &mc, &id, &pump(), DEADLINE).await?;

        let (_, mut watch) = ma.watch_tasks().await?;
        let task = start_task(&ma, &mut server, new_task(&id, DEADLINE, mark)).await?;
        server
            .report(task.author, task.id, TaskState::Running, mark.to_vec())
            .await?;
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("the author never saw the task run")?;
        let forger_id = node_id(sd);
        while !ma.messaging_status().await?.reachable.contains(&forger_id) {
            pass(PROBE).await;
        }

        let (author, unheld) = (ma.node_id(), TaskId::from_bytes([0x5a; 16]));
        let forged = |task: TaskId| {
            Request {
                op: FEEDBACK,
                id: task.as_bytes().to_vec(),
                entity: id.to_string(),
                kind: 0,
                spec: mark.to_vec(),
                state: 1,
                sequence: 4,
            }
            .encode_packet()
        };
        let entity = Entity {
            kind: PUMP,
            version: 1,
            live: true,
            lifetime_ms: 60_000,
            accepts: Vec::new(),
            body: mark.to_vec(),
        }
        .encode()?;
        let (held, other, topic) = (forged(task.id)?, forged(unheld)?, id.topic().clone());
        let channel = model::ChannelId::from_bytes(*task.id.as_bytes());
        let (note, raw) = (mark.to_vec(), mark.to_vec());
        let order: Order = Box::new(move |node| {
            drop(node.notify(author, None, held));
            drop(node.notify(author, None, other));
            drop(node.notify(author, None, raw));
            drop(node.open_channel(author, channel));
            drop(node.notify(author, Some(channel), note));
            drop(node.publish(topic, entity));
        });
        orders.send(order).map_err(|_| "the forger stopped")?;
        pass(Duration::from_secs(1)).await;
        let held = only(ma.tasks().await?)?;
        assert_eq!(held.state, TaskState::Running);
        assert_eq!(held.id, task.id);
        Ok(Dropped {
            task: task.id.to_string(),
            unheld: unheld.to_string(),
            forger: forger_id.to_string(),
            seen: capture.seen(),
        })
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_dropped_message_warns_with_its_reason_inside_the_span_of_a_task_held_here() -> TestResult
{
    let (capture, _guard) = Capture::install();
    let dropped = drops(&capture, b"").await?;
    let (seen, task, forger) = (
        &dropped.seen,
        dropped.task.as_str(),
        dropped.forger.as_str(),
    );
    let [author, _, owner] = names([SA, SB, SC]);
    let (at, span) = only(task_spans(seen, &author, task))?;
    assert!(!span.closed, "the task ended");

    let statuses: Vec<_> = seen.events_saying("status dropped").collect();
    assert_eq!(statuses.len(), 2, "{statuses:?}");
    for event in &statuses {
        assert_eq!(event.level, Level::WARN);
        assert_eq!(event.field("src"), Some(forger));
        assert_eq!(
            node_in(seen, event.span, "coordination"),
            Some(author.as_str())
        );
    }
    let held = only(inside(seen, at, "status dropped"))?;
    assert_eq!(
        (held.field("task"), held.field("reason")),
        (Some(task), Some("not-owner"))
    );
    let unheld = statuses
        .iter()
        .find(|e| e.field("task") == Some(dropped.unheld.as_str()))
        .ok_or("the Status of a task nobody holds was not named")?;
    assert_eq!(unheld.field("reason"), Some("unknown-task"));
    assert_eq!(seen.ancestor_named(unheld.span, "task"), None);
    assert!(
        task_spans(seen, &author, &dropped.unheld).is_empty(),
        "a dropped Status opened a task span"
    );

    let entity = only(seen.events_saying("entity dropped").collect())?;
    assert_eq!(entity.level, Level::WARN);
    assert_eq!(
        [
            entity.field("entity"),
            entity.field("origin"),
            entity.field("reason")
        ],
        [Some("pump-c"), Some(forger), Some("owned-elsewhere")]
    );
    assert_eq!(entity.field("version"), Some("1"));
    assert!(entity.field("held_version").is_some());
    assert_eq!(
        node_in(seen, entity.span, "coordination"),
        Some(author.as_str())
    );
    assert_ne!(Some(owner.as_str()), entity.field("origin"));

    let undecodable = only(
        seen.events_saying("message dropped")
            .filter(|e| e.field("reason") == Some("undecodable"))
            .collect(),
    )?;
    assert_eq!(
        [undecodable.field("src"), undecodable.field("class")],
        [Some(forger), Some("notification")]
    );
    assert_eq!(
        node_in(seen, undecodable.span, "coordination"),
        Some(author.as_str())
    );

    let unopened = only(
        seen.events_saying("message dropped")
            .filter(|e| e.field("reason") == Some("unopened"))
            .collect(),
    )?;
    assert_eq!(unopened.level, Level::WARN);
    assert_eq!(
        [
            unopened.field("src"),
            unopened.field("channel"),
            unopened.field("class"),
            unopened.field("reason")
        ],
        [
            Some(forger),
            Some(task),
            Some("notification"),
            Some("unopened")
        ]
    );
    assert_eq!(node_in(seen, unopened.span, "node"), Some(author.as_str()));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_entity_there_is_no_room_for_warns_and_is_counted() -> TestResult {
    let (capture, _guard) = Capture::install();
    let air = Air::new();
    let a = start(&air, SA, &[SC], &[])?;
    let c = mesh_node(&air, SC, &[SA], &[SA])?;
    let (orders, ordered) = mpsc::unbounded_channel::<Order>();
    let ma = a.handle.clone();
    let runners = async { tokio::join!(a.runner.run(), forger(c, ordered)) };
    beside(runners, async {
        let (_, _subscription) = ma.subscribe("**".parse()?).await?;
        while !ma
            .messaging_status()
            .await?
            .reachable
            .contains(&node_id(SC))
        {
            pass(PROBE).await;
        }
        pass(Duration::from_secs(5)).await;
        let entity = Entity {
            kind: PUMP,
            version: 1,
            live: true,
            lifetime_ms: 3_600_000,
            accepts: Vec::new(),
            body: vec![0; 64_000],
        }
        .encode()?;
        for i in 0..150 {
            let (topic, entity) = (EntityId::new(format!("e{i}"))?, entity.clone());
            let order: Order = Box::new(move |node| {
                drop(node.publish(topic.topic().clone(), entity));
            });
            orders.send(order).map_err(|_| "the forger stopped")?;
            pass(PROBE).await;
        }
        let (held, dropped) = (ma.entities_raw().await?.len(), ma.counters().await?);
        assert!(dropped.entities_dropped > 0, "{held} are held");
        assert_eq!(held + usize::try_from(dropped.entities_dropped)?, 150);
        Ok(())
    })
    .await?;

    let seen = capture.seen();
    let warned: Vec<_> = seen.events_saying("entity dropped").collect();
    let first = warned.first().ok_or("no entity was dropped")?;
    assert_eq!(first.level, Level::WARN);
    assert_eq!(
        ["entity", "origin", "reason"].map(|field| first.field(field)),
        [
            Some("e131"),
            Some(node_id(SC).to_string().as_str()),
            Some("no-room")
        ]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_task_through_a_relay_is_one_span_on_its_author_and_one_on_its_owner() -> TestResult {
    let (capture, _guard) = Capture::install();
    let body = pump();
    let bytes = Bytes {
        body: &body,
        spec: b"spec",
        detail: b"detail",
        result: b"result",
    };
    let followed = follow(&capture, &bytes).await?;
    let (seen, task) = (&followed.after, followed.task.as_str());
    let [author, relay, owner] = names([SA, SB, SC]);
    let kind = START.as_raw().to_string();
    let wanted = [
        (Level::INFO, Some("pending"), None),
        (Level::INFO, Some("running"), None),
        (Level::INFO, Some("done"), Some("ok")),
    ];
    for node in [&author, &owner] {
        let (at, span) = only(task_spans(seen, node, task))?;
        let fields = ["task", "kind", "author", "owner", "assignee"].map(|f| span.field(f));
        assert_eq!(
            fields,
            [
                Some(task),
                Some(kind.as_str()),
                Some(author.as_str()),
                Some(owner.as_str()),
                Some("pump-c")
            ]
        );
        if node == &author {
            assert_eq!(states(seen, at), wanted);
            let (request, _) = only(requests_of(seen, node, task))?;
            assert_eq!(seen.spans[request].parent, Some(at), "on {node}");
            assert_eq!(
                made_for(seen, at),
                vec![(Level::DEBUG, Some("create"), Some(request))]
            );
        } else {
            assert_delivery(seen, node, task)?;
            assert!(states(seen, at).is_empty());
            assert!(made_for(seen, at).is_empty());
        }
        assert!(span.closed);
        for (_, span) in seen.spans_named("request") {
            if span.field("src") == Some(node.as_str()) {
                assert_eq!(span.field("channel"), None, "{span:?}");
            }
        }
    }
    assert!(task_spans(seen, &relay, task).is_empty());
    let relayed: Vec<_> = seen
        .events_saying("message relayed")
        .filter(|e| node_in(seen, e.span, "node") == Some(relay.as_str()))
        .collect();
    let classes: BTreeSet<_> = relayed.iter().filter_map(|e| e.field("class")).collect();
    assert_eq!(
        classes,
        BTreeSet::from(["notification", "request", "response"])
    );
    for event in relayed {
        assert_eq!(event.level, Level::DEBUG);
        assert_eq!(event.field("channel"), None, "{event:?}");
        if let Some(src) = event.field("src")
            && event.field("class") != Some("notification")
        {
            assert!(
                request_by(seen, src, event.field("request")).is_some(),
                "the relay names a request nobody made: {event:?}"
            );
        }
    }
    let offered: Vec<_> = seen.events_saying("task offered").collect();
    assert_eq!(offered.len(), 1);
    assert_eq!(offered[0].level, Level::INFO);
    assert_eq!(
        node_in(seen, offered[0].span, "coordination"),
        Some(owner.as_str())
    );
    for message in [
        "request received",
        "response sent",
        "notification sent",
        "notification received",
    ] {
        let about: Vec<_> = seen
            .events_saying(message)
            .filter(|e| {
                let node = node_in(seen, e.span, "node");
                node == Some(author.as_str()) || node == Some(owner.as_str())
            })
            .collect();
        assert!(!about.is_empty(), "nothing said {message:?}");
        for event in about {
            assert_eq!(event.field("channel"), None, "{event:?}");
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_authors_span_closes_at_the_final_state_and_the_owners_once_its_done_has_ended()
-> TestResult {
    let (capture, _guard) = Capture::install();
    let body = pump();
    let bytes = Bytes {
        body: &body,
        spec: b"",
        detail: b"",
        result: b"",
    };
    let followed = follow(&capture, &bytes).await?;
    let task = followed.task.as_str();
    let [author, _, owner] = names([SA, SB, SC]);

    let seen = &followed.at_owner_done;
    let (at, span) = only(task_spans(seen, &owner, task))?;
    assert!(states(seen, at).is_empty());
    assert_delivery(seen, &owner, task)?;
    assert!(
        span.closed,
        "the owner's offer span outlived the acknowledgement"
    );
    assert!(
        seen.events_saying("notification sent")
            .any(|e| node_in(seen, e.span, "node") == Some(owner.as_str()))
    );
    let seen = &followed.at_author_done;
    let (_, span) = only(task_spans(seen, &author, task))?;
    assert!(span.closed, "the author's span outlived its final state");
    let (_, create) = only(requests_of(seen, &author, task))?;
    assert!(create.closed);

    for seen in [
        &followed.at_owner_done,
        &followed.at_author_done,
        &followed.after,
    ] {
        let (_, span) = only(task_spans(seen, &owner, task))?;
        assert_delivery(seen, &owner, task)?;
        assert!(span.closed, "the owner's task span reopened after Done");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_cancel_is_requested_inside_the_span_of_its_task() -> TestResult {
    let (capture, _guard) = Capture::install();
    let air = Air::new();
    let c = start(&air, SC, &[SA], &[])?;
    let a = start(&air, SA, &[SC], &[SC])?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    let (task, seen) = beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (_subscription, mut server) = until_seen(&ma, &mc, &id, &pump(), DEADLINE).await?;

        let (_, mut at_author) = ma.watch_tasks().await?;
        let task = start_task(&ma, &mut server, new_task(&id, DEADLINE, b"")).await?;
        server
            .report(task.author, task.id, TaskState::Running, Vec::new())
            .await?;
        task_event(
            &mut at_author,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("the author never saw the task run")?;
        cancel(&ma, &mut server, &task).await?;
        let asked = |e: &Event| matches!(e, Event::TaskCancelRequested(_));
        task_event(&mut at_author, task.id, Duration::from_secs(10), asked)
            .await?
            .ok_or("the author did not observe the accepted cancel")?;
        let cancelled = TaskState::Done(Outcome::Cancelled);
        server
            .report(task.author, task.id, cancelled, Vec::new())
            .await?;
        task_event(
            &mut at_author,
            task.id,
            Duration::from_secs(10),
            changed_to(cancelled),
        )
        .await?
        .ok_or("the author never saw the task cancelled")?;
        pass(Duration::from_secs(1)).await;
        Ok((task.id.to_string(), capture.seen()))
    })
    .await?;

    let [author, _, owner] = names([SA, SB, SC]);
    let (at, span) = only(task_spans(&seen, &author, &task))?;
    let made = made_for(&seen, at);
    let purposes: Vec<_> = made
        .iter()
        .map(|(level, purpose, _)| (*level, *purpose))
        .collect();
    assert_eq!(
        purposes,
        vec![
            (Level::DEBUG, Some("create")),
            (Level::DEBUG, Some("cancel"))
        ]
    );
    let cancel = made
        .get(1)
        .and_then(|(_, _, span)| *span)
        .ok_or("no cancel request span")?;
    assert_eq!(seen.spans[cancel].parent, Some(at));
    assert_eq!(seen.spans[cancel].field("channel"), None);
    let cancelled = (Level::INFO, Some("done"), Some("cancelled"));
    let asked = only(inside(&seen, at, "task cancel requested"))?;
    assert_eq!(asked.level, Level::INFO);
    assert_eq!(states(&seen, at).last(), Some(&cancelled));
    assert_delivery(&seen, &owner, &task)?;
    let (at, offered) = only(task_spans(&seen, &owner, &task))?;
    assert!(offered.closed);
    assert!(states(&seen, at).is_empty());
    assert!(span.closed);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_start_that_timed_out_warns_inside_its_span_and_closes_it() -> TestResult {
    let (capture, _guard) = Capture::install();
    let air = Air::new();
    let c = start(&air, SC, &[SA], &[])?;
    let a = start(&air, SA, &[SC], &[SC])?;
    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async { tokio::join!(a.runner.run(), c.runner.run()) };
    let task_id = TaskId::from_bytes([0x22; 16]);
    let (at_timeout, at_cancel, seen) = beside(runners, async {
        let id = EntityId::new("pump-c")?;
        let (_subscription, mut server) = until_seen(&ma, &mc, &id, &pump(), DEADLINE).await?;

        let (_, mut watch) = ma.watch_tasks().await?;
        air.set_range(station(SA), station(SC), false);
        let run = || {
            ma.run_and_follow(
                mc.node_id(),
                Some(task_id),
                new_task(&id, Duration::from_secs(5), b""),
            )
        };
        assert_eq!(run().await.map(drop), Err(Fault::Timeout));
        assert!(ma.tasks().await?.is_empty());
        assert!(mc.tasks().await?.is_empty());
        let at_timeout = capture.seen();
        air.set_range(station(SA), station(SC), true);
        while !ma
            .messaging_status()
            .await?
            .reachable
            .contains(&mc.node_id())
        {
            pass(PROBE).await;
        }
        let (task, offer) = tokio::join!(run(), next_offer(&mut server));
        let task = task?.view().clone();
        assert_eq!(task.id, task_id);
        assert_eq!(offer.ok_or("missing offer")?.id, task_id);
        server
            .report(task.author, task.id, TaskState::Running, Vec::new())
            .await?;
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(TaskState::Running),
        )
        .await?
        .ok_or("not running")?;
        cancel(&ma, &mut server, &task).await?;
        let at_cancel = capture.seen();
        let cancelled = TaskState::Done(Outcome::Cancelled);
        server
            .report(task.author, task.id, cancelled, Vec::new())
            .await?;
        task_event(
            &mut watch,
            task.id,
            Duration::from_secs(10),
            changed_to(cancelled),
        )
        .await?
        .ok_or("not cancelled")?;
        pass(Duration::from_secs(1)).await;
        Ok((at_timeout, at_cancel, capture.seen()))
    })
    .await?;
    check_retry_spans(task_id, &at_timeout, &at_cancel, &seen)
}

fn check_retry_spans(
    task_id: TaskId,
    at_timeout: &Seen,
    at_cancel: &Seen,
    seen: &Seen,
) -> TestResult {
    let task = task_id.to_string();
    let [author, _, owner] = names([SA, SB, SC]);
    let (at, span) = only(task_spans(at_timeout, &author, &task))?;
    assert!(span.closed);
    assert!(states(at_timeout, at).is_empty());
    let warned = only(inside(at_timeout, at, "task request failed"))?;
    assert_eq!(warned.level, Level::WARN);
    let (create, request) = only(requests_of(at_timeout, &author, &task))?;
    assert_eq!(request.parent, Some(at));
    assert!(request.closed);
    assert_eq!(
        only(inside(at_timeout, create, "request timed out"))?.level,
        Level::WARN
    );

    let spans = task_spans(at_cancel, &author, &task);
    assert_eq!(spans.len(), 2);
    let &(parent, retry) = spans.get(1).ok_or("no retry span")?;
    assert_ne!(parent, at);
    assert!(!retry.closed);
    assert_eq!(retry.field("task"), Some(task.as_str()));
    assert_eq!(
        node_in(at_cancel, Some(parent), "coordination"),
        Some(author.as_str())
    );
    assert_eq!(
        only(inside(at_cancel, parent, "task cancel requested"))?.level,
        Level::INFO
    );
    let made = made_for(at_cancel, parent);
    assert_eq!(made.len(), 2);
    assert_eq!(made.first().ok_or("missing create")?.1, Some("create"));
    assert_eq!(made.get(1).ok_or("missing cancel")?.1, Some("cancel"));
    for (_, _, span) in made {
        assert_eq!(
            at_cancel
                .spans
                .get(span.ok_or("missing request")?)
                .ok_or("no span")?
                .parent,
            Some(parent)
        );
    }

    let (at, span) = only(task_spans(seen, &owner, &task))?;
    assert_delivery(seen, &owner, &task)?;
    assert!(made_for(seen, at).is_empty());
    assert!(states(seen, at).is_empty());
    assert!(span.closed);
    let spans = task_spans(seen, &author, &task);
    assert_eq!(spans.len(), 2);
    assert_eq!(
        states(seen, spans.get(1).ok_or("missing retry span")?.0).last(),
        Some(&(Level::INFO, Some("done"), Some("cancelled")))
    );
    assert!(spans.iter().all(|(_, span)| span.closed), "{spans:?}");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn every_span_and_event_of_coordination_is_inside_the_coordination_span_of_its_node()
-> TestResult {
    let (capture, _guard) = Capture::install();
    let body = pump();
    let bytes = Bytes {
        body: &body,
        spec: b"",
        detail: b"",
        result: b"",
    };
    let followed = follow(&capture, &bytes).await?;
    let seen = &followed.after;
    let ids = names([SA, SB, SC]);
    let ours = |node: Option<&str>| node.is_some_and(|n| ids.iter().any(|id| id == n));
    assert_eq!(
        seen.targets(),
        BTreeSet::from(["coordination_node", "messaging_runtime"])
    );

    let mut coordinations: Vec<_> = seen
        .spans_named("coordination")
        .map(|(at, span)| {
            assert_eq!(seen.ancestor_named(Some(at), "node"), None, "{span:?}");
            span.field("node").unwrap_or_default().to_owned()
        })
        .collect();
    coordinations.sort();
    let mut sorted = ids.to_vec();
    sorted.sort();
    assert_eq!(coordinations, sorted);
    for (at, span) in seen.spans_named("node") {
        assert_eq!(
            seen.ancestor_named(Some(at), "coordination"),
            None,
            "{span:?}"
        );
    }

    let mut inputs = BTreeSet::new();
    for (at, span) in seen.spans.iter().enumerate() {
        let node = node_in(seen, Some(at), "coordination");
        if span.target == "coordination_node" {
            assert!(ours(node), "outside every coordination span: {span:?}");
        }
        match span.name {
            "task" => {
                assert!(
                    node == span.field("author") || node == span.field("owner"),
                    "{span:?}"
                );
            }
            "turn" if span.target == "coordination_node" => {
                inputs.insert(span.field("input").unwrap_or_default().to_owned());
            }
            "request" if node.is_some() => assert_eq!(node, span.field("src"), "{span:?}"),
            _ => {}
        }
    }
    assert_eq!(
        inputs,
        BTreeSet::from(["command", "dropped", "mesh", "timer"].map(String::from))
    );

    let mut said = BTreeSet::new();
    for event in seen
        .events
        .iter()
        .filter(|e| e.target == "coordination_node")
    {
        let node = node_in(seen, event.span, "coordination");
        assert!(ours(node), "outside every coordination span: {event:?}");
        match event.message() {
            "entity published" => assert_eq!(node, event.field("origin"), "{event:?}"),
            "entity applied" => assert_ne!(node, event.field("origin"), "{event:?}"),
            _ => {}
        }
        said.insert(event.message());
    }
    for message in [
        "task state changed",
        "task offered",
        "task request made",
        "entity published",
        "entity applied",
        "entity expired",
    ] {
        assert!(said.contains(message), "nothing said {message:?}");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn no_spec_detail_result_or_body_reaches_a_field_or_a_message() -> TestResult {
    let (capture, _guard) = Capture::install();
    let mark: &[u8] = b"mark-3f9c0e";
    let bytes = Bytes {
        body: mark,
        spec: mark,
        detail: mark,
        result: mark,
    };
    let followed = follow(&capture, &bytes).await?;
    let dropped = drops(&capture, mark).await?;
    let seen = &followed.after;
    let [author, _, owner] = names([SA, SB, SC]);
    for captured in [seen, &dropped.seen] {
        assert_eq!(
            captured.targets(),
            BTreeSet::from(["coordination_node", "messaging_runtime"])
        );
    }
    assert!(seen.events_saying("message relayed").next().is_some());
    for message in ["status dropped", "entity dropped", "message dropped"] {
        assert!(
            dropped.seen.events_saying(message).next().is_some(),
            "nothing said {message:?}"
        );
    }

    let undecodable = only(seen.events_saying("entity body undecodable").collect())?;
    assert_eq!(undecodable.level, Level::WARN);
    assert_eq!(undecodable.field("entity"), Some("pump-c"));
    assert_eq!(undecodable.field("origin"), Some(owner.as_str()));
    assert_eq!(
        node_in(seen, undecodable.span, "coordination"),
        Some(author.as_str())
    );
    let (at, _) = only(task_spans(seen, &author, &followed.task))?;
    assert_eq!(
        states(seen, at),
        vec![
            (Level::INFO, Some("pending"), None),
            (Level::INFO, Some("running"), None),
            (Level::INFO, Some("done"), Some("ok")),
        ]
    );
    assert_eq!(seen.events_saying("task offered").count(), 1);
    assert_eq!(
        seen.events_saying("task request made")
            .map(|event| event.field("purpose"))
            .collect::<Vec<_>>(),
        [Some("create"), Some("done")]
    );
    assert_delivery(seen, &owner, &followed.task)?;

    let hex: String = mark
        .iter()
        .flat_map(|b| [b >> 4, b & 0xf])
        .filter_map(|nibble| char::from_digit(u32::from(nibble), 16))
        .collect();
    let renderings = [
        String::from_utf8(mark.to_vec())?,
        hex.clone(),
        hex.to_uppercase(),
        format!("{mark:?}"),
        format!("{:?}", mark.to_vec()),
        format!("{:?}", mark.get(..4).unwrap_or_default())
            .trim_end_matches(']')
            .to_owned(),
    ];
    for seen in [seen, &dropped.seen] {
        let texts = seen
            .spans
            .iter()
            .flat_map(|span| span.fields.iter())
            .chain(seen.events.iter().flat_map(|event| event.fields.iter()))
            .flat_map(|(name, value)| [name, value]);
        for text in texts {
            for rendering in &renderings {
                assert!(
                    !text.contains(rendering.as_str()),
                    "{text:?} holds a payload as {rendering:?}"
                );
            }
        }
    }
    Ok(())
}

/// The preference each QUIC link is given, read from the link spans of QUIC nodes over
/// an interface with `fe80::1` that carries multicast, named by
/// `MESH_LINK_LOCAL_INTERFACE`: `cargo xtask link-local` runs these in a network
/// namespace with such an interface, and on macOS `lo0` is one.
mod link_local {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
    use std::time::Duration;

    use coordination_node::{Discovery, RuntimeError};
    use messaging_node::{InterfaceSelection, MeshConfig, PeeringConfig, Preference, QuicConfig};

    use super::{TestResult, members, node_id, node_in, pass};
    use model_testkit::capture::{Capture, Seen};

    const BEACON_PORT: u16 = 47_727;
    const SL: [u8; 32] = [81; 32];
    const SH: [u8; 32] = [82; 32];

    /// The name and index of the interface with `fe80::1`.
    fn interface() -> TestResult<(String, u32)> {
        let name = std::env::var("MESH_LINK_LOCAL_INTERFACE").map_err(
            |_| "MESH_LINK_LOCAL_INTERFACE names no interface: run cargo xtask link-local",
        )?;
        let index = nix::net::if_::if_nametoindex(name.as_str())?;
        Ok((name, index))
    }

    fn ranking(interface: &str) -> BTreeMap<String, Preference> {
        BTreeMap::from([(interface.to_owned(), Preference::from_raw(7))])
    }

    fn any_port() -> SocketAddr {
        SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0))
    }

    type LinkFields<'a> = (Option<&'a str>, Option<&'a str>, bool);

    /// The source, preference and closing of each link span of node `of` toward
    /// `peer`, in the order they opened.
    fn links(seen: &Seen, of: [u8; 32], peer: [u8; 32]) -> Vec<LinkFields<'_>> {
        let (of, peer) = (node_id(of).to_string(), node_id(peer).to_string());
        seen.spans_named("link")
            .filter(|(at, span)| {
                span.field("peer") == Some(peer.as_str())
                    && node_in(seen, Some(*at), "node") == Some(of.as_str())
            })
            .map(|(_, span)| (span.field("source"), span.field("preference"), span.closed))
            .collect()
    }

    /// What was captured once `done` holds of it, within ten seconds.
    async fn until(capture: &Capture, done: impl Fn(&Seen) -> bool) -> TestResult<Seen> {
        for _ in 0..500 {
            let seen = capture.seen();
            if done(&seen) {
                return Ok(seen);
            }
            pass(Duration::from_millis(20)).await;
        }
        let seen = capture.seen();
        let spans: Vec<_> = seen
            .spans_named("link")
            .map(|(_, span)| &span.fields)
            .collect();
        Err(format!("not seen within ten seconds, with the link spans {spans:?}").into())
    }

    /// What `test` gives, with `runners` running beside it; one that stops first is an
    /// error.
    async fn beside<T>(
        runners: impl Future<Output = Result<(), RuntimeError>>,
        test: impl Future<Output = TestResult<T>>,
    ) -> TestResult<T> {
        tokio::select! {
            stopped = runners => Err(format!("a node stopped: {stopped:?}").into()),
            tested = test => tested,
        }
    }

    /// The table of `QuicConfig::interface_preference` reaches the QUIC transport
    /// `coordination_node::start` builds: a link the node dials to `fe80::1` on the
    /// interface gets what the table gives that interface, and the peer, whose
    /// table is empty, gives its end of the link the default.
    #[tokio::test(flavor = "current_thread")]
    #[ignore = "needs an interface with fe80::1: cargo xtask link-local"]
    async fn a_link_dialed_to_a_link_local_address_gets_the_preference_the_tuning_gives_its_interface()
    -> TestResult {
        let (interface, index) = interface()?;
        let (capture, _guard) = Capture::install();
        let records = members::records(&[SL, SH]);
        let h_quic = QuicConfig::new(any_port());
        let h = coordination_node::start(
            &MeshConfig::new(SH, members::MESH, members::issuer(), records.clone()),
            h_quic,
            Vec::new(),
            Discovery::Off,
        )?;
        let mut l_quic = QuicConfig::new(any_port());
        l_quic.interface_preference = ranking(&interface);
        let fe80_1 = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);
        let dial = vec![SocketAddr::V6(SocketAddrV6::new(
            fe80_1,
            h.local_addr.port(),
            0,
            index,
        ))];
        let l = coordination_node::start(
            &MeshConfig::new(SL, members::MESH, members::issuer(), records),
            l_quic,
            dial,
            Discovery::Off,
        )?;
        let runners = async {
            let (h, l) = tokio::join!(h.runner.run(), l.runner.run());
            h.and(l)
        };

        let seen = beside(
            runners,
            until(&capture, |seen| {
                !links(seen, SL, SH).is_empty() && !links(seen, SH, SL).is_empty()
            }),
        )
        .await?;
        assert_eq!(links(&seen, SL, SH), [(Some("static"), Some("7"), false)]);
        assert_eq!(links(&seen, SH, SL), [(Some("accepted"), Some("0"), false)]);
        Ok(())
    }

    /// The table reaches the beacon `coordination_node::start` builds. Linked to a peer over
    /// `::1`, which no table ranks, the node whose table ranks the link-local interface
    /// higher dials the peer again over it once it hears the peer there, though its id is the higher
    /// one, which dials no peer it has no link to, and keeps the first link. The
    /// announcements come a minute apart, so the peer, started after the node's first
    /// announcements, hears none before it is linked.
    #[tokio::test(flavor = "current_thread")]
    #[ignore = "needs an interface with fe80::1 that carries multicast: cargo xtask link-local"]
    async fn a_node_linked_over_localhost_dials_a_peer_again_over_a_link_local_interface_its_table_ranks_higher()
    -> TestResult {
        let (interface, _) = interface()?;
        let (capture, _guard) = Capture::install();
        let records = members::records(&[SL, SH]);
        let node = |seed, dial, interface_preference| -> TestResult<_> {
            let mut config =
                MeshConfig::new(seed, members::MESH, members::issuer(), records.clone());
            config.neighbours = PeeringConfig {
                announce_interval_ms: 60_000,
                expiry_ms: 120_000,
                ..PeeringConfig::default()
            };
            let mut quic = QuicConfig::new(any_port());
            quic.interface_preference = interface_preference;
            let discovery = Discovery::LinkLocal {
                interfaces: InterfaceSelection::Named(vec![interface.clone()]),
                port: BEACON_PORT,
            };
            Ok(coordination_node::start(&config, quic, dial, discovery)?)
        };
        let h = node(SH, Vec::new(), ranking(&interface))?;
        let h_port = h.local_addr.port();
        let h_runner = h.runner.run();
        tokio::pin!(h_runner);
        beside(&mut h_runner, async {
            pass(Duration::from_secs(1)).await;
            Ok(())
        })
        .await?;
        let loopback = SocketAddr::from((Ipv6Addr::LOCALHOST, h_port));
        let l = node(SL, vec![loopback], BTreeMap::new())?;
        let runners = async {
            let (h, l) = tokio::join!(h_runner, l.runner.run());
            h.and(l)
        };

        let seen = beside(
            runners,
            until(&capture, |seen| {
                links(seen, SH, SL).len() == 2 && links(seen, SL, SH).len() == 2
            }),
        )
        .await?;
        assert_eq!(
            links(&seen, SH, SL),
            [
                (Some("accepted"), Some("0"), false),
                (Some("discovered"), Some("7"), false)
            ]
        );
        assert_eq!(
            links(&seen, SL, SH),
            [
                (Some("static"), Some("0"), false),
                (Some("accepted"), Some("0"), false)
            ]
        );
        Ok(())
    }
}

async fn next_offer(
    server: &mut coordination_node::RawServer,
) -> Option<coordination_node::TaskView> {
    match server.next().await? {
        coordination_node::AgentEvent::Start {
            task,
            reply: request,
        } => {
            request.accept().await.ok()?;
            Some(task)
        }
        _ => None,
    }
}

fn assert_delivery(seen: &Seen, owner: &str, task: &str) -> TestResult {
    let (request, span) = only(requests_of(seen, owner, task))?;
    let delivery = span.parent.ok_or("missing delivery span")?;
    assert_eq!(
        made_for(seen, delivery),
        vec![(Level::DEBUG, Some("done"), Some(request))]
    );
    assert!(span.closed);
    assert!(
        seen.spans
            .get(delivery)
            .ok_or("missing delivery span")?
            .closed
    );
    Ok(())
}

async fn start_task(
    author: &CoordinationHandle,
    server: &mut coordination_node::RawServer,
    new: NewTask,
) -> TestResult<TaskView> {
    let (result, offer) = tokio::join!(
        author.create_task_raw(new),
        tokio::time::timeout(Duration::from_secs(10), next_offer(server))
    );
    let task = result?;
    assert_eq!(task.id, offer?.ok_or("no offer")?.id);
    Ok(task)
}

async fn cancel(
    author: &CoordinationHandle,
    server: &mut coordination_node::RawServer,
    task: &TaskView,
) -> TestResult {
    let (result, reply) = tokio::join!(author.cancel_task(task.key()), async {
        let Some(coordination_node::AgentEvent::Cancel {
            reply: request,
            author,
            id,
        }) = server.next().await
        else {
            return Err("no cancel".into());
        };
        assert_eq!((author, id), (task.author, task.id));
        request.accept().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    reply?;
    assert!(result?.cancel_requested);
    Ok(())
}
