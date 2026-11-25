//! ADR 0012: three SDK nodes in one process over QUIC on loopback, GCS - relay - drone.
//! The drone publishes a standard entity with its own component, the GCS reads it,
//! asks for a task of its own type through the relay and follows it to its end.

use std::time::Duration;

use messaging_sdk::{
    Cause, Change, Component, Discovery, Entity, EntityId, Error, Finished, Health, Location, Node,
    NodeConfig, Owned, Seen, Started, Task, TaskKind, TaskState, Template, node_id,
};
use serde::{Deserialize, Serialize};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(45);
const LIFETIME: Duration = Duration::from_mins(1);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct GoTo {
    lat: f64,
    lon: f64,
}

impl Task for GoTo {
    const KIND: TaskKind = TaskKind::from_raw(7);
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Land;

impl Task for Land {
    const KIND: TaskKind = TaskKind::from_raw(8);
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Arm;

impl Task for Arm {
    const KIND: TaskKind = TaskKind::from_raw(9);
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Flight {
    armed: bool,
}

impl Component for Flight {
    const NAME: &'static str = "flight";
}

fn config(seed: [u8; 32], trust: &[[u8; 32]]) -> TestResult<NodeConfig> {
    let mut config = NodeConfig::new(
        seed,
        "127.0.0.1:0".parse()?,
        trust.iter().map(|s| node_id(*s)).collect(),
    );
    config.discovery = Discovery::Off;
    Ok(config)
}

fn quadcopter(lat: f64) -> Result<Entity, messaging_sdk::BodyError> {
    Entity::new(Template::Asset, "Quadcopter")
        .described("drone-1")
        .at(Location::new(lat, 139.76).altitude_rel_m(10.0))
        .health(Health::ok().battery_pct(80.0))
        .with(&Flight { armed: true })
}

async fn until_seen(at: &Node, owner: &Node, mine: &Owned) -> TestResult<Seen<Entity>> {
    let (_, mut watch) = at.watch().await?;
    loop {
        mine.publish(&quadcopter(35.0)?).await?;
        let heard = tokio::time::timeout(PROBE, watch.next()).await;
        let from_owner = matches!(
            heard,
            Ok(Some(Change::Updated(ref seen))) if &seen.id == mine.id() && seen.owner == owner.id()
        );
        if from_owner && at.status().await?.reachable.contains(&owner.id()) {
            break;
        }
    }
    at.entity(mine.id())
        .await?
        .ok_or_else(|| "the entity vanished".into())
}

struct Line {
    gcs: Started,
    relay: Started,
    drone: Started,
}

fn line(seeds: [[u8; 32]; 3]) -> TestResult<Line> {
    let [sa, sb, sc] = seeds;
    let drone = messaging_sdk::start(config(sc, &[sa, sb])?)?;
    let mut relay_config = config(sb, &[sa, sc])?;
    relay_config.dial = vec![drone.local_addr.ok_or("no address")?];
    let relay = messaging_sdk::start(relay_config)?;
    let mut gcs_config = config(sa, &[sb, sc])?;
    gcs_config.dial = vec![relay.local_addr.ok_or("no address")?];
    let gcs = messaging_sdk::start(gcs_config)?;
    Ok(Line { gcs, relay, drone })
}

async fn on_a_line<F>(seeds: [[u8; 32]; 3], scenario: F) -> TestResult
where
    F: AsyncFnOnce(Node, Node, Node) -> TestResult,
{
    let Line { gcs, relay, drone } = line(seeds)?;
    let runners = async {
        let (a, b, c) = tokio::join!(gcs.runner.run(), relay.runner.run(), drone.runner.run());
        a.and(b).and(c)
    };
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = scenario(gcs.node, relay.node, drone.node) => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

#[tokio::test(flavor = "current_thread")]
async fn a_typed_task_for_a_standard_entity_is_followed_to_done_through_a_relay() -> TestResult {
    on_a_line([[61; 32], [62; 32], [63; 32]], async |gcs, relay, drone| {
        let owned = drone
            .own("drone-1", LIFETIME)?
            .accepting::<GoTo>()
            .accepting::<Land>();
        let seen = until_seen(&gcs, &drone, &owned).await?;
        assert_eq!(seen.owner, drone.id());
        assert_eq!(seen.accepts, vec![GoTo::KIND, Land::KIND]);
        assert_eq!(seen.value, quadcopter(35.0)?);
        assert_eq!(
            seen.value.component::<Flight>()?,
            Some(Flight { armed: true })
        );
        assert_eq!(
            relay.entity(owned.id()).await?.map(|s| s.value),
            Some(seen.value)
        );

        let mut inbox = owned.tasks().await?;
        let goto = GoTo {
            lat: 36.0,
            lon: 140.0,
        };
        let mut task = gcs
            .request(&seen.id, Duration::from_secs(30), &goto)
            .await?;
        assert_eq!(task.ending(), None);

        let offer = inbox.next().await.ok_or("inbox closed")?;
        assert_eq!(offer.id(), task.id());
        assert_eq!(offer.view().author, gcs.id());
        assert!(offer.spec::<Land>().is_none());
        assert_eq!(offer.spec::<GoTo>().transpose()?, Some(goto));
        let running = offer.start("climbing").await?;
        running.progress("halfway").await?;

        let mut details = Vec::new();
        while details.last().map(Vec::as_slice) != Some(b"halfway") {
            let view = task.changed().await?;
            assert_eq!(view.state, TaskState::Running);
            details.push(view.detail.clone());
        }
        running.succeed("arrived").await?;
        assert_eq!(
            task.finished().await?,
            Finished::Ok {
                detail: b"arrived".to_vec()
            }
        );
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_task_type_the_entity_does_not_accept_is_refused_at_the_requester() -> TestResult {
    on_a_line(
        [[64; 32], [65; 32], [66; 32]],
        async |gcs, _relay, drone| {
            let owned = drone.own("drone-1", LIFETIME)?.accepting::<GoTo>();
            let seen = until_seen(&gcs, &drone, &owned).await?;
            let refused = gcs.request(&seen.id, LIFETIME, &Arm).await;
            assert!(
                matches!(
                    refused,
                    Err(Error::Node(messaging_sdk::NodeError::Create(
                        messaging_sdk::CreateError::KindNotAccepted
                    )))
                ),
                "{refused:?}"
            );
            let unknown = gcs
                .request(
                    &EntityId::new("nobody")?,
                    LIFETIME,
                    &GoTo { lat: 0.0, lon: 0.0 },
                )
                .await;
            assert!(
                matches!(
                    unknown,
                    Err(Error::Node(messaging_sdk::NodeError::Create(
                        messaging_sdk::CreateError::UnknownAssignee
                    )))
                ),
                "{unknown:?}"
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_offer_and_a_failed_run_reach_the_requester_as_failed() -> TestResult {
    on_a_line(
        [[67; 32], [68; 32], [69; 32]],
        async |gcs, _relay, drone| {
            let owned = drone
                .own("drone-1", LIFETIME)?
                .accepting::<GoTo>()
                .accepting::<Land>();
            let seen = until_seen(&gcs, &drone, &owned).await?;
            let mut inbox = owned.tasks().await?;

            let land = gcs.request(&seen.id, LIFETIME, &Land).await?;
            let offer = inbox.next().await.ok_or("inbox closed")?;
            offer.refuse("not armed").await?;
            assert_eq!(
                land.finished().await?,
                Finished::Failed {
                    cause: Cause::Agent,
                    detail: b"not armed".to_vec()
                }
            );

            let goto = gcs
                .request(&seen.id, LIFETIME, &GoTo { lat: 1.0, lon: 2.0 })
                .await?;
            let offer = inbox.next().await.ok_or("inbox closed")?;
            offer.start("").await?.fail("geofence").await?;
            assert_eq!(
                goto.finished().await?,
                Finished::Failed {
                    cause: Cause::Agent,
                    detail: b"geofence".to_vec()
                }
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_watcher_sees_updates_then_the_deletion() -> TestResult {
    on_a_line(
        [[70; 32], [71; 32], [72; 32]],
        async |gcs, _relay, drone| {
            let owned = drone.own("drone-1", LIFETIME)?;
            until_seen(&gcs, &drone, &owned).await?;
            let (held, mut watch) = gcs.watch().await?;
            assert_eq!(held.len(), 1);

            owned.publish(&quadcopter(36.5)?).await?;
            loop {
                match watch.next().await.ok_or("watch closed")? {
                    Change::Updated(seen) if seen.value.location.map(|l| l.lat) == Some(36.5) => {
                        break;
                    }
                    Change::Updated(_) => {}
                    other => return Err(format!("unexpected {other:?}").into()),
                }
            }
            owned.delete().await?;
            loop {
                match watch.next().await.ok_or("watch closed")? {
                    Change::Deleted(seen) => {
                        assert_eq!(&seen.id, owned.id());
                        assert!(!seen.live);
                        break;
                    }
                    Change::Updated(_) => {}
                    other => return Err(format!("unexpected {other:?}").into()),
                }
            }
            let read = gcs.entity(owned.id()).await?.ok_or("forgotten at once")?;
            assert!(!read.live);
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "current_thread")]
async fn each_inbox_is_handed_only_the_tasks_of_its_own_entity() -> TestResult {
    let out = messaging_sdk::run(config([73; 32], &[])?, async |node| {
        let one = node.own("one", LIFETIME)?.accepting::<Land>();
        let two = node.own("two", LIFETIME)?.accepting::<Land>();
        one.publish(&Entity::default()).await?;
        two.publish(&Entity::default()).await?;
        let (mut inbox_one, mut inbox_two) = (one.tasks().await?, two.tasks().await?);
        let for_two = node.request(two.id(), LIFETIME, &Land).await?;
        let for_one = node.request(one.id(), LIFETIME, &Land).await?;
        let got_one = inbox_one.next().await.ok_or("closed")?;
        let got_two = inbox_two.next().await.ok_or("closed")?;
        assert_eq!(got_one.id(), for_one.id());
        assert_eq!(got_two.id(), for_two.id());
        got_one.start("").await?.succeed("down").await?;
        got_two.refuse("busy").await?;
        assert_eq!(
            for_one.finished().await?,
            Finished::Ok {
                detail: b"down".to_vec()
            }
        );
        assert!(matches!(for_two.finished().await?, Finished::Failed { .. }));
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    tokio::time::timeout(DEADLINE, out).await???;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_entity_of_another_kind_is_not_a_standard_entity() -> TestResult {
    let out = messaging_sdk::run(config([74; 32], &[])?, async |node| {
        let (_, mut watch) = node.watch().await?;
        let raw = |id: &str, kind: u16, body: &[u8]| -> TestResult<messaging_node::NewEntity> {
            Ok(messaging_node::NewEntity {
                id: EntityId::new(id)?,
                kind: messaging_node::EntityKind::from_raw(kind),
                lifetime_ms: 60_000,
                accepts: vec![],
                live: true,
                body: body.to_vec(),
            })
        };
        node.messaging()
            .publish_raw(raw("pump", 40, b"\x01")?)
            .await?;
        node.messaging()
            .publish_raw(raw("broken", 1, b"\x01")?)
            .await?;
        node.own("ok", LIFETIME)?
            .publish(&Entity::default())
            .await?;

        let first = watch.next().await.ok_or("closed")?;
        assert!(
            matches!(first, Change::Undecodable(ref u) if u.id.as_str() == "broken"),
            "{first:?}"
        );
        let second = watch.next().await.ok_or("closed")?;
        assert!(
            matches!(second, Change::Updated(ref s) if s.id.as_str() == "ok"),
            "{second:?}"
        );

        let read = node.entities().await?;
        assert_eq!(read.len(), 2);
        assert!(node.entity(&EntityId::new("pump")?).await?.is_none());
        assert!(matches!(
            node.entity(&EntityId::new("broken")?).await,
            Err(Error::Body(_))
        ));
        assert_eq!(node.messaging().counters().await?.bodies_undecodable, 3);
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    tokio::time::timeout(DEADLINE, out).await???;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finished_returns_after_its_reader_fell_behind() -> TestResult {
    let out = messaging_sdk::run(config([75; 32], &[])?, async |node| {
        let owned = node.own("one", LIFETIME)?.accepting::<Land>();
        owned.publish(&Entity::default()).await?;
        let mut inbox = owned.tasks().await?;
        let task = node.request(owned.id(), LIFETIME, &Land).await?;
        let mut finished = std::pin::pin!(task.finished());
        let early = tokio::time::timeout(PROBE, &mut finished).await;
        assert!(early.is_err(), "still pending, so finished() waits");

        let offer = inbox.next().await.ok_or("closed")?;
        offer.start("").await?.succeed("down").await?;
        for _ in 0..1_100 {
            owned.publish(&Entity::default()).await?;
        }
        let late = tokio::time::timeout(Duration::from_secs(5), &mut finished).await;
        assert!(
            matches!(late, Ok(Ok(Finished::Ok { .. }))),
            "the task is DONE at the node, but finished() gave {late:?}"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    tokio::time::timeout(DEADLINE, out).await???;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn changed_reports_each_detail_once_and_in_order() -> TestResult {
    let out = messaging_sdk::run(config([76; 32], &[])?, async |node| {
        let owned = node.own("one", LIFETIME)?.accepting::<Land>();
        owned.publish(&Entity::default()).await?;
        let mut inbox = owned.tasks().await?;
        let mut task = node.request(owned.id(), LIFETIME, &Land).await?;
        let running = inbox.next().await.ok_or("closed")?.start("a").await?;
        running.progress("b").await?;
        running.progress("c").await?;

        let mut seen = Vec::new();
        while let Ok(view) = tokio::time::timeout(PROBE, task.changed()).await {
            seen.push(String::from_utf8(view?.detail.clone())?);
        }
        assert_eq!(seen, ["a", "b", "c"]);
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    tokio::time::timeout(DEADLINE, out).await???;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_entity_that_no_node_could_read_is_refused_at_publish() -> TestResult {
    let out = messaging_sdk::run(config([77; 32], &[])?, async |node| {
        let owned = node.own("one", LIFETIME)?;
        let entity = Entity::default().at(Location::new(f64::NAN, 139.0));
        let published = owned.publish(&entity).await;
        assert!(matches!(published, Err(Error::Body(_))), "{published:?}");
        assert!(node.entities().await?.is_empty());
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    tokio::time::timeout(DEADLINE, out).await???;
    Ok(())
}
