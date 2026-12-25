//! Three coordination nodes in one process, A - B - C. A
//! subscribes to C's entity, creates a task for it through the relay B, and C's
//! agent follows it to DONE, ok, which A sees. Once A's subscription is dropped, A
//! forgets the entity before its next call and can no longer create a task for it.
//!
//! The nodes run on messaging-node's `start` and `Raw` over messaging-link-memory, with
//! `start_on`, under paused tokio time, so no socket is bound and waiting costs no
//! wall time. Only the test through `start` runs over QUIC on
//! loopback: two nodes started from a `MeshConfig` and a `QuicConfig` alone exchange an entity.

mod members;

use std::time::Duration;

use coordination_node::{
    CoordinationHandle, Discovery, EntityId, EntityKind, EntityType, Error, Event, Fault,
    NewEntity, Outcome, Pattern, ProtocolConfig, QuicConfig, Seen, StartedOn, Subscription,
    TaskKind, TaskState, TaskType, accepts, decode_body, encode_body,
};
use members::id as node_id;
use messaging_link_memory::Air;
use messaging_node::{MeshConfig, Raw, no_beacon};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(45);

#[derive(Clone, PartialEq, Eq, prost::Message)]
struct Pump {
    #[prost(bool, tag = "1")]
    on: bool,
}

impl EntityType for Pump {
    const NAME: &'static str = "test.Pump";
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
struct Start {
    #[prost(uint32, tag = "1")]
    litres: u32,
}

impl TaskType for Start {
    const NAME: &'static str = "test.Start";
    type Feedback = ();
    type Result = ();
}

accepts!(Pump: Start);

/// Publishes a pump that accepts `Start` through the raw entry, for the tests that
/// drive the agent by hand.
async fn publish_pump(
    at: &CoordinationHandle,
    id: &EntityId,
    lifetime: Duration,
) -> TestResult<(Seen<Pump>, coordination_node::RawServer)> {
    let server = at.serve_raw(id, vec![TaskKind::of::<Start>()]).await?;
    server
        .publish(
            EntityKind::of::<Pump>(),
            lifetime,
            encode_body(&Pump { on: true }),
        )
        .await?;
    let pattern = Pattern::topic(id.topic());
    let seen = at
        .entities::<Pump>(&pattern)
        .await?
        .into_iter()
        .find_map(Result::ok)
        .ok_or("the pump vanished")?;
    Ok((seen, server))
}

fn config(seed: [u8; 32], trust: &[[u8; 32]]) -> MeshConfig {
    members::mesh_config(seed, trust)
}

/// Starts a node on the station of `air` named by the first byte of its seed, dialing
/// the stations of `dial`, and returns the station's address for others to dial.
fn start(air: &Air, config: &MeshConfig, dial: Vec<usize>) -> TestResult<(StartedOn, usize)> {
    let station = usize::from(config.seed[0]);
    let (transport, _) = air.radio(station);
    let node = coordination_node::start_on(
        messaging_node::start(config, Raw(transport), dial, no_beacon)?.node,
    );
    Ok((node, station))
}

/// Subscribes to `id` at `at` until a publish of it by `owner` arrives; the
/// subscription keeps the record held.
async fn until_seen(
    at: &CoordinationHandle,
    owner: &CoordinationHandle,
    id: &EntityId,
) -> TestResult<(Seen<Pump>, Subscription, coordination_node::RawServer)> {
    let server = owner.serve_raw(id, vec![TaskKind::of::<Start>()]).await?;
    let pattern = Pattern::topic(id.topic());
    let (_, mut subscription) = at.subscribe(pattern.clone()).await?;
    loop {
        server
            .publish(
                EntityKind::of::<Pump>(),
                Duration::from_mins(1),
                encode_body(&Pump { on: true }),
            )
            .await?;
        let heard = tokio::time::timeout(PROBE, subscription.next()).await;
        let from_owner = matches!(
            heard,
            Ok(Some(Event::EntityChanged(ref r))) if &r.id == id && r.owner == owner.node_id()
        );
        if from_owner
            && at
                .messaging_status()
                .await?
                .reachable
                .contains(&owner.node_id())
        {
            break;
        }
    }
    let seen = at
        .entities::<Pump>(&pattern)
        .await?
        .into_iter()
        .find_map(|p| p.ok().filter(|p| &p.id == id))
        .ok_or("the entity vanished")?;
    Ok((seen, subscription, server))
}

#[tokio::test(start_paused = true)]
async fn a_task_through_a_relay_is_followed_to_done() -> TestResult {
    let air = Air::new();
    let (sa, sb, sc) = ([31; 32], [32; 32], [33; 32]);
    let (c, c_addr) = start(&air, &config(sc, &[sa, sb]), Vec::new())?;
    let (b, b_addr) = start(&air, &config(sb, &[sa, sc]), vec![c_addr])?;
    let (a, _) = start(&air, &config(sa, &[sb, sc]), vec![b_addr])?;

    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let keep_b = b.handle.clone();
    let runners = async {
        let (ra, rb, rc) = tokio::join!(a.runner.run(), b.runner.run(), c.runner.run());
        ra.and(rb).and(rc)
    };
    let driver = async {
        let id = EntityId::new("pump-c")?;
        let (pump, pump_subscription, mut server) = until_seen(&ma, &mc, &id).await?;
        assert_eq!(pump.owner, node_id(sc));
        assert_eq!(pump.accepts, vec![TaskKind::of::<Start>()]);

        let (_, mut watch) = ma.watch_tasks().await?;
        let (task, offered) = tokio::join!(
            ma.create_task(&pump, Duration::from_secs(30), &Start { litres: 5 }),
            accept(&mut server)
        );
        let (task, offered) = (task?, offered?);
        assert_eq!(offered.id, task.view.id);
        assert_eq!(decode_body::<Start>(&offered.spec)?, Start { litres: 5 });
        server
            .report(
                offered.author,
                offered.id,
                TaskState::Running,
                b"filling".to_vec(),
            )
            .await?;
        server
            .report(
                offered.author,
                offered.id,
                TaskState::Done(Outcome::Ok),
                b"5 l".to_vec(),
            )
            .await?;
        loop {
            match watch.next().await.ok_or("watch closed")? {
                Event::TaskChanged(v) if v.id == task.view.id && v.state.is_done() => {
                    assert_eq!(v.state, TaskState::Done(Outcome::Ok));
                    assert_eq!(v.detail, b"5 l");
                    break;
                }
                _ => {}
            }
        }
        let held: Vec<_> = keep_b.tasks().await?;
        assert!(held.is_empty(), "the relay held a task: {held:?}");
        assert!(
            keep_b.entities_raw().await?.is_empty(),
            "the relay holds an entity it does not subscribe to"
        );

        drop(pump_subscription);
        assert_eq!(
            ma.create_task(&pump, Duration::from_secs(30), &Start { litres: 1 })
                .await
                .map(|t| t.view.id),
            Err(Error::Task(Fault::UnknownAssignee))
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = driver => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

#[tokio::test(start_paused = true)]
async fn a_dropped_subscription_is_closed_before_the_next_call_of_its_caller() -> TestResult {
    let air = Air::new();
    let (sa, sb) = ([35; 32], [36; 32]);
    let (b, b_addr) = start(&air, &config(sb, &[sa]), Vec::new())?;
    let (a, _) = start(&air, &config(sa, &[sb]), vec![b_addr])?;
    let (ma, mb) = (a.handle.clone(), b.handle.clone());
    let runners = async {
        let (ra, rb) = tokio::join!(a.runner.run(), b.runner.run());
        ra.and(rb)
    };
    let driver = async {
        let ids = (0..32)
            .map(|i| EntityId::new(format!("pump-{i}")))
            .collect::<Result<Vec<_>, _>>()?;
        let mut subscriptions = Vec::new();
        for id in &ids {
            subscriptions.push(ma.subscribe(Pattern::topic(id.topic())).await?.1);
        }
        let mut pumps = Vec::new();
        while pumps.len() < ids.len() {
            for id in &ids {
                mb.publish_entity(id, Duration::from_mins(1), &Pump { on: true })
                    .await?;
            }
            let last = subscriptions.last_mut().ok_or("no subscription")?;
            drop(tokio::time::timeout(PROBE, last.next()).await);
            pumps = ma
                .entities::<Pump>(&"pump-**".parse()?)
                .await?
                .into_iter()
                .filter_map(Result::ok)
                .collect();
        }
        pumps.sort_by(|x, y| x.id.as_str().cmp(y.id.as_str()));
        let mut held_after_drop = Vec::new();
        for (i, subscription) in subscriptions.into_iter().enumerate() {
            let id = ids.get(i).ok_or("no id")?;
            let pump = pumps.iter().find(|p| &p.id == id).ok_or("no pump")?;
            drop(subscription);
            let held = if i % 2 == 0 {
                ma.entities_raw().await?.iter().any(|r| &r.id == id)
            } else {
                ma.create_task(pump, Duration::from_secs(30), &Start { litres: 1 })
                    .await
                    .map(|t| t.view.id)
                    != Err(Error::Task(Fault::UnknownAssignee))
            };
            if held {
                held_after_drop.push(id.as_str().to_owned());
            }
        }
        assert_eq!(
            held_after_drop,
            Vec::<String>::new(),
            "records still held by the call right after their last subscription was dropped"
        );
        assert_eq!(ma.messaging_status().await?.subscriptions, 0);
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = driver => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

#[tokio::test(start_paused = true)]
async fn a_subscribe_call_cancelled_before_its_reply_leaves_nothing_subscribed() -> TestResult {
    let air = Air::new();
    let (node, _) = start(&air, &config([37; 32], &[[38; 32]]), Vec::new())?;
    let m = node.handle.clone();
    let runner = node.runner.run();
    let body = async {
        let pattern: Pattern = "pump**".parse()?;
        let finished = tokio::select! {
            biased;
            _ = m.subscribe(pattern.clone()) => true,
            () = std::future::ready(()) => false,
        };
        assert!(!finished, "the call was answered before it was cancelled");
        let after_cancel = m.messaging_status().await?.subscriptions;
        let (_, subscription) = m.subscribe(pattern.clone()).await?;
        let while_open = m.messaging_status().await?.subscriptions;
        drop(subscription);
        let after_drop = m.messaging_status().await?.subscriptions;
        Ok::<_, Box<dyn std::error::Error>>((after_cancel, while_open, after_drop))
    };
    let held = tokio::select! {
        r = runner => return Err(format!("stopped: {r:?}").into()),
        r = body => r?,
    };
    assert_eq!(
        held,
        (0, 1, 0),
        "mesh subscriptions with no subscription open"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn two_starts_of_the_same_node_give_different_first_task_ids() -> TestResult {
    let air = Air::new();
    let seed = [34; 32];
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (node, _) = start(&air, &config(seed, &[]), Vec::new())?;
        let coordination = node.handle.clone();
        let runner = node.runner.run();
        let first = async {
            let id = EntityId::new("self")?;
            let (pump, mut server) =
                publish_pump(&coordination, &id, Duration::from_mins(1)).await?;
            let (task, offer) = tokio::join!(
                coordination.create_task(&pump, Duration::from_secs(1), &Start { litres: 1 }),
                accept(&mut server)
            );
            let task = task?;
            assert_eq!(task.id(), offer?.id);
            Ok::<_, Box<dyn std::error::Error>>(task.view.id)
        };
        let id = tokio::select! {
            r = runner => return Err(format!("stopped: {r:?}").into()),
            id = first => id?,
        };
        ids.push(id);
    }
    assert_ne!(ids.first(), ids.get(1));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_agent_that_falls_behind_is_still_handed_every_pending_task() -> TestResult {
    let air = Air::new();
    let (node, _) = start(&air, &config([51; 32], &[]), Vec::new())?;
    let m = node.handle.clone();
    let runner = node.runner.run();
    let body = async {
        let id = EntityId::new("pump")?;
        let (pump, mut server) = publish_pump(&m, &id, Duration::from_mins(10)).await?;

        let mut want = Vec::new();
        let mut got = Vec::new();
        let mut pending = Vec::new();
        for i in 0..1_101 {
            let mut request =
                Box::pin(m.create_task(&pump, Duration::from_mins(10), &Start { litres: 1 }));
            tokio::select! {
                result = &mut request => return Err(format!("answered before acceptance {result:?}").into()),
                _ = tokio::time::timeout(Duration::from_millis(1),std::future::pending::<()>()) => {}
            }
            for _ in 0..if i == 0 { 1_100 } else { 1 } {
                server
                    .publish(
                        EntityKind::of::<Pump>(),
                        Duration::from_mins(10),
                        encode_body(&Pump { on: true }),
                    )
                    .await?;
            }
            pending.push(request);
            if pending.len() == 64 || i == 1_100 {
                for mut request in pending.drain(..) {
                    let (task, offer) = tokio::join!(&mut request, accept(&mut server));
                    let offer = offer?;
                    want.push(task?.id());
                    got.push(offer.id);
                    server
                        .report(offer.author, offer.id, TaskState::Done(Outcome::Ok), vec![])
                        .await?;
                }
            }
        }
        Ok::<_, Box<dyn std::error::Error>>((want, got))
    };
    let (want, got) = tokio::select! {
        r = runner => return Err(format!("stopped: {r:?}").into()),
        r = body => r?,
    };
    assert_eq!(got, want);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_undecodable_record_is_returned_and_counted() -> TestResult {
    let air = Air::new();
    let (node, _) = start(&air, &config([53; 32], &[]), Vec::new())?;
    let m = node.handle.clone();
    let runner = node.runner.run();
    let body = async {
        m.publish_entity_raw(NewEntity {
            id: EntityId::new("bad")?,
            kind: EntityKind::of::<Pump>(),
            lifetime: Duration::from_mins(1),
            accepts: vec![],
            live: true,
            body: vec![9, 9],
        })
        .await?;
        let read = m.entities::<Pump>(&"**".parse()?).await?;
        let counters = m.counters().await?;
        Ok::<_, Box<dyn std::error::Error>>((read, counters))
    };
    let (read, counters) = tokio::select! {
        r = runner => return Err(format!("stopped: {r:?}").into()),
        r = body => r?,
    };
    assert!(matches!(read.as_slice(), [Err(u)] if u.id.as_str() == "bad"));
    assert_eq!(counters.bodies_undecodable, 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_runner_stops_with_the_last_handle() -> TestResult {
    let air = Air::new();
    let (transport, _) = air.radio(63);
    let mesh = messaging_node::start(
        &config([63; 32], &[]),
        Raw(transport),
        Vec::new(),
        no_beacon,
    )?;
    let node = coordination_node::start_on(mesh.node);
    drop(node.handle);
    tokio::time::timeout(Duration::from_secs(5), node.runner.run()).await??;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn two_nodes_started_from_config_alone_exchange_an_entity() -> TestResult {
    let (sa, sb) = ([65; 32], [66; 32]);
    let records = members::records(&[sa, sb]);
    let quic = QuicConfig::new("127.0.0.1:0".parse()?);
    let b = coordination_node::start(
        &MeshConfig::new(sb, members::MESH, members::issuer(), records.clone()),
        quic.clone(),
        Vec::new(),
        Discovery::None,
    )?;
    let a = coordination_node::start(
        &MeshConfig::new(sa, members::MESH, members::issuer(), records),
        quic,
        vec![b.local_addr],
        Discovery::None,
    )?;
    assert_eq!((a.node_id, b.node_id), (node_id(sa), node_id(sb)));

    let (ma, mb) = (a.handle.clone(), b.handle.clone());
    let runners = async {
        let (ra, rb) = tokio::join!(a.runner.run(), b.runner.run());
        ra.and(rb)
    };
    let driver = async {
        let id = EntityId::new("pump-b")?;
        let (pump, _subscription, _server) = until_seen(&ma, &mb, &id).await?;
        assert_eq!(pump.owner, node_id(sb));
        assert_eq!(pump.value, Pump { on: true });
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = driver => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

/// What the `MeshConfig` holds reaches the node `start` builds, so
/// tuning the protocol refuses is refused with the protocol's own message, and
/// `validate` on the protocol's and the peering config says so before anything is bound.
#[tokio::test(flavor = "current_thread")]
async fn start_passes_its_tuning_on_and_refuses_what_the_protocol_refuses() -> TestResult {
    let mut config = MeshConfig::new(
        [67; 32],
        members::MESH,
        members::issuer(),
        members::records(&[[67; 32]]),
    );
    let quic = QuicConfig::new("127.0.0.1:0".parse()?);
    config.protocol.lsa_refresh_ms = 200_000;
    let reason = "invalid config: lsa_refresh_ms must be shorter than lsa_lifetime_ms";
    assert_eq!(
        config.protocol.validate().map_err(|e| e.to_string()),
        Err(reason.to_owned())
    );
    let refused = coordination_node::start(&config, quic.clone(), Vec::new(), Discovery::None)
        .err()
        .ok_or("started")?;
    assert!(refused.to_string().ends_with(reason), "{refused}");

    config.protocol = ProtocolConfig::default();
    config.protocol.hello_interval_ms = 100;
    config.neighbours.max_neighbors = 0;
    assert_eq!(
        config.neighbours.validate().map_err(|e| e.to_string()),
        Err("invalid peering config: max_neighbors must be positive".to_owned())
    );
    config.neighbours.max_neighbors = 2;
    config.neighbours.backoff_min_ms = 0;
    assert_eq!(
        config.neighbours.validate().map_err(|e| e.to_string()),
        Err("invalid peering config: backoff_min_ms must be positive".to_owned())
    );
    config.neighbours.backoff_min_ms = 500;
    config.neighbours.backoff_max_ms = 499;
    assert_eq!(
        config.neighbours.validate().map_err(|e| e.to_string()),
        Err("invalid peering config: backoff_max_ms must be at least backoff_min_ms".to_owned())
    );
    config.neighbours.backoff_max_ms = 500;
    assert_eq!(
        config.neighbours.validate().map_err(|e| e.to_string()),
        Err(
            "invalid peering config: probe_max_ms must lie between backoff_min_ms and backoff_max_ms"
                .to_owned()
        )
    );
    config.neighbours.probe_max_ms = 500;
    config.protocol.validate()?;
    config.neighbours.validate()?;
    let started = coordination_node::start(&config, quic, Vec::new(), Discovery::None)?;
    assert_eq!(started.node_id, node_id([67; 32]));
    Ok(())
}

async fn accept(
    server: &mut coordination_node::RawServer,
) -> TestResult<coordination_node::TaskView> {
    let Some(coordination_node::AgentEvent::Start {
        task,
        reply: request,
    }) = tokio::time::timeout(DEADLINE, server.next()).await?
    else {
        return Err("missing offer".into());
    };
    request.accept().await?;
    Ok(task)
}
