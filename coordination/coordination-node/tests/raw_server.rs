//! A raw server in coordination-node: an entity served over kinds and
//! bytes, its offers and cancel requests, updates through the server, the release
//! when it is dropped, and the raw task client that waits for its assignee. Every
//! test runs one node over messaging-link-memory under paused tokio time.

mod members;

use std::future::Future;
use std::time::Duration;

use coordination_node::{
    AgentEvent, Cause, CoordinationHandle, EntityId, EntityKind, Error, Fault, NewTask, Outcome,
    RawServer, TaskKind, TaskState, TaskView,
};
use messaging_link_memory::Air;
use messaging_node::{Raw, no_beacon};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(45);
const LIFETIME: Duration = Duration::from_mins(1);
const PUMP: EntityKind = EntityKind::named("test.Pump");
const FILL: TaskKind = TaskKind::named("test.Fill");
const DRAIN: TaskKind = TaskKind::named("test.Drain");

async fn on_one_node<F, Fut>(seed: u8, body: F) -> TestResult
where
    F: FnOnce(CoordinationHandle) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let air = Air::new();
    let (transport, _) = air.radio(usize::from(seed));
    let config = members::mesh_config([seed; 32], &[]);
    let node = coordination_node::start_on(
        messaging_node::start(&config, Raw(transport), Vec::new(), no_beacon)?.node,
    );
    assert_eq!(node.node_id, members::id([seed; 32]));
    let handle = node.handle.clone();
    let runner = node.runner.run();
    let outcome = tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            r = runner => Err(format!("stopped: {r:?}").into()),
            r = body(handle) => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

async fn offered(server: &mut RawServer) -> TestResult<TaskView> {
    match server.next().await {
        Some(AgentEvent::Start {
            task,
            reply: request,
        }) => {
            request.accept().await?;
            Ok(task)
        }
        other => Err(format!("expected an offer, got {other:?}").into()),
    }
}

fn fill(assignee: &EntityId) -> NewTask {
    NewTask {
        assignee: assignee.clone(),
        kind: FILL,
        lifetime: LIFETIME,
        spec: b"two litres".to_vec(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_raw_server_is_offered_the_tasks_of_its_entity_only() -> TestResult {
    on_one_node(91, |m| async move {
        let pump = EntityId::new("pump")?;
        let other = EntityId::new("other")?;
        let mut server = m.serve_raw(&pump, vec![FILL, DRAIN, FILL]).await?;
        let mut kinds = vec![FILL, DRAIN];
        kinds.sort_unstable();
        assert_eq!(server.kinds(), kinds.as_slice());
        let record = server.publish(PUMP, LIFETIME, b"on".to_vec()).await?;
        assert_eq!(record.entity.accepts, server.kinds());
        assert_eq!(record.entity.kind, PUMP);
        let mut other_server = m.serve_raw(&other, vec![FILL]).await?;
        other_server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let ((for_other, to_agent), (for_pump, task)) = tokio::join!(
            async { tokio::join!(m.create_task_raw(fill(&other)), offered(&mut other_server)) },
            async { tokio::join!(m.create_task_raw(fill(&pump)), offered(&mut server)) }
        );
        let (task, to_agent) = (task?, to_agent?);
        assert_eq!(task.id, for_pump?.id);
        assert_eq!(task.spec, b"two litres");
        let none = tokio::time::timeout(PROBE, server.next()).await;
        assert!(none.is_err(), "the server was offered {none:?}");
        assert_eq!(to_agent.id, for_other?.id);
        assert_eq!(
            server
                .report(
                    to_agent.author,
                    to_agent.id,
                    TaskState::Done(Outcome::Ok),
                    vec![]
                )
                .await,
            Err(Error::Task(Fault::Forbidden))
        );
        server
            .report(
                task.author,
                task.id,
                TaskState::Running,
                b"one litre".to_vec(),
            )
            .await?;
        let running = loop {
            if let Some(view) = m
                .tasks()
                .await?
                .into_iter()
                .find(|v| v.id == task.id && v.state == TaskState::Running)
            {
                break view;
            }
        };
        assert_eq!(running.detail, b"one litre");
        let again = m.serve_raw(&pump, vec![FILL]).await.map(drop);
        assert_eq!(again, Err(Error::AlreadyServed));
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_raw_server_hears_a_cancel_request_and_ends_the_task_cancelled() -> TestResult {
    on_one_node(92, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let (created, task) = tokio::join!(
            m.run_and_follow(m.node_id(), None, fill(&pump)),
            offered(&mut server)
        );
        let (mut created, task) = (created?, task?);
        assert_eq!(created.id(), task.id);
        server
            .report(task.author, task.id, TaskState::Running, vec![])
            .await?;
        let (cancel, reply) = tokio::join!(created.cancel(), async {
            let Some(AgentEvent::Cancel {
                reply: request,
                author,
                id,
            }) = server.next().await
            else {
                return Err("cancel missing".into());
            };
            assert_eq!((author, id), (task.author, task.id));
            request.accept().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        });
        reply?;
        cancel?;
        server
            .report(
                task.author,
                task.id,
                TaskState::Done(Outcome::Cancelled),
                b"kept".to_vec(),
            )
            .await?;
        assert_eq!(
            created.try_next().await?.ok_or("no pending")?.state,
            TaskState::Pending
        );
        let ended = created.try_next().await?.ok_or("no done")?;
        assert_eq!(ended.state, TaskState::Done(Outcome::Cancelled));
        assert_eq!(ended.detail, b"kept");
        Ok(())
    })
    .await
}

/// Dropping Serve withdraws its kinds and revokes the old session. The call stays live.
#[tokio::test(start_paused = true)]
async fn dropping_a_raw_server_republishes_accepting_nothing_and_refuses_its_later_reports()
-> TestResult {
    on_one_node(93, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, b"on".to_vec()).await?;
        let mut client = m.task_client_raw(&pump).await?;
        client.ready(Some(PUMP), FILL).await?;
        let (task, offer) =
            tokio::join!(client.create(FILL, LIFETIME, vec![]), offered(&mut server));
        let (mut task, offer) = (task?, offer?);
        server
            .report(offer.author, offer.id, TaskState::Running, vec![])
            .await?;
        assert_eq!(
            task.next().await.ok_or("missing acceptance")?.state,
            TaskState::Pending
        );
        assert_eq!(
            task.next().await.ok_or("missing feedback")?.state,
            TaskState::Running
        );
        let stale = server.report(offer.author, offer.id, TaskState::Done(Outcome::Ok), vec![]);
        drop(server);
        assert_eq!(stale.await, Err(Error::Task(Fault::Forbidden)));
        assert_eq!(
            m.tasks()
                .await?
                .first()
                .ok_or("missing running task")?
                .state,
            TaskState::Running
        );
        let records = m.entities_raw().await?;
        let [record] = records.as_slice() else {
            return Err(format!("the node holds {records:?}").into());
        };
        assert!(
            record.entity.accepts.is_empty(),
            "the entity still lists a kind nothing serves: {record:?}"
        );
        assert_eq!(record.entity.body, b"on");

        let mut later = m.serve_raw(&pump, vec![FILL]).await?;
        assert!(tokio::time::timeout(PROBE, later.next()).await.is_err());
        let failed = TaskState::Done(Outcome::Failed(Cause::Application));
        assert!(tokio::time::timeout(PROBE, task.try_next()).await.is_err());
        assert_eq!(
            m.tasks().await?.first().ok_or("missing call")?.state,
            TaskState::Running
        );
        later.report(offer.author, offer.id, failed, vec![]).await?;
        let ended = task.try_next().await?.ok_or("missing completion")?;
        assert_eq!((ended.id, ended.state), (offer.id, failed));
        assert!(task.try_next().await?.is_none());
        assert!(m.tasks().await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_raw_task_client_waits_for_a_record_that_accepts_the_kind_then_follows_the_task()
-> TestResult {
    on_one_node(94, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut client = m.task_client_raw(&pump).await?;
        assert_eq!(client.assignee(), &pump);
        let early = tokio::time::timeout(PROBE, client.ready(None, FILL)).await;
        assert!(early.is_err(), "ready before any record: {early:?}");

        let server = m.serve_raw(&pump, vec![DRAIN]).await?;
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let wrong = tokio::time::timeout(PROBE, client.ready(None, FILL)).await;
        assert!(wrong.is_err(), "ready for a kind not accepted: {wrong:?}");
        drop(server);

        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        let other_kind = EntityKind::named("test.Tank");
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        let typed = tokio::time::timeout(PROBE, client.ready(Some(other_kind), FILL)).await;
        assert!(typed.is_err(), "ready for another entity kind: {typed:?}");
        let record = client.ready(Some(PUMP), FILL).await?;
        assert_eq!(record.entity.accepts, vec![FILL]);

        let (task, offer) = tokio::join!(
            client.create(FILL, LIFETIME, b"spec".to_vec()),
            offered(&mut server)
        );
        let (mut task, offer) = (task?, offer?);
        assert_eq!(task.view().spec, b"spec");
        let first = task.next().await.ok_or("no first view")?;
        assert_eq!(first.state, TaskState::Pending);

        assert_eq!(offer.id, task.id());
        server
            .report(offer.author, offer.id, TaskState::Running, b"half".to_vec())
            .await?;
        let running = task.next().await.ok_or("no RUNNING view")?;
        assert_eq!(
            (running.state, running.detail),
            (TaskState::Running, b"half".to_vec())
        );
        server
            .report(
                offer.author,
                offer.id,
                TaskState::Done(Outcome::Ok),
                b"full".to_vec(),
            )
            .await?;
        let done = task.next().await.ok_or("no DONE view")?;
        assert_eq!(
            (done.state, done.detail),
            (TaskState::Done(Outcome::Ok), b"full".to_vec())
        );
        assert_eq!(task.next().await, None);
        Ok(())
    })
    .await
}

/// An undecided Start fails with Unavailable. A replacement receives only a fresh Start.
#[tokio::test(start_paused = true)]
async fn closing_a_server_fails_an_undecided_start_and_the_next_server_gets_only_fresh_ones()
-> TestResult {
    on_one_node(95, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, Vec::new()).await?;
        assert!(matches!(
            m.serve_raw(&pump, vec![FILL]).await,
            Err(Error::AlreadyServed)
        ));
        let mut pending = Box::pin(m.create_task_raw(fill(&pump)));
        let task = tokio::select! {
            result = &mut pending => return Err(format!("premature acceptance {result:?}").into()),
            event = server.next() => match event {
                Some(AgentEvent::Start { task, .. }) => task,
                _ => return Err("missing start".into()),
            },
        };
        drop(server);
        assert_eq!(pending.await, Err(Error::Task(Fault::Unavailable)));
        assert!(m.tasks().await?.is_empty());
        let mut replacement = m.serve_raw(&pump, vec![FILL]).await?;
        assert!(
            tokio::time::timeout(PROBE, replacement.next())
                .await
                .is_err()
        );
        replacement.publish(PUMP, LIFETIME, vec![]).await?;
        let (retry, offer) =
            tokio::join!(m.create_task_raw(fill(&pump)), offered(&mut replacement));
        let offer = offer?;
        assert_eq!(retry?.id, offer.id);
        assert_ne!(task.id, offer.id);
        assert!(
            tokio::time::timeout(PROBE, replacement.next())
                .await
                .is_err()
        );
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn pending_start_allows_publish_and_only_the_current_agent_can_reply() -> TestResult {
    on_one_node(96,|m|async move{
        let pump=EntityId::new("pump")?;
        let other=EntityId::new("other")?;
        let mut server=m.serve_raw(&pump,vec![FILL]).await?;
        server.publish(PUMP,LIFETIME,vec![]).await?;
        let mut start=Box::pin(m.create_task_raw(fill(&pump)));
        let request=tokio::select!{
            result=&mut start=>return Err(format!("premature grant {result:?}").into()),
            offer=server.next()=>match offer{Some(AgentEvent::Start{reply: request,..})=>request,_=>return Err("missing request".into())}
        };
        let mut peer=m.serve_raw(&other,vec![FILL]).await?;
        let record=peer.publish(PUMP,LIFETIME,b"online".to_vec()).await?;
        assert!(m.entities_raw().await?.contains(&record));
        let (other_call,other_offer)=tokio::join!(m.create_task_raw(fill(&other)),offered(&mut peer));
        let other_task=other_call?;
        assert_eq!(other_task.id,other_offer?.id);
        peer.report(other_task.author,other_task.id,TaskState::Done(Outcome::Ok),vec![]).await?;
        assert!(tokio::time::timeout(PROBE,&mut start).await.is_err());
        request.reject().await?;
        assert_eq!(start.await,Err(Error::Task(Fault::Rejected)));
        assert!(m.tasks().await?.is_empty());
        drop(server);
        let mut replacement=m.serve_raw(&pump,vec![FILL]).await?;
        assert!(tokio::time::timeout(PROBE,replacement.next()).await.is_err());
        Ok(())
    }).await
}

#[tokio::test(start_paused = true)]
async fn dropping_an_unanswered_offer_releases_the_caller_without_closing_serve() -> TestResult {
    on_one_node(97, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, vec![]).await?;
        let mut start = Box::pin(m.create_task_raw(fill(&pump)));
        let offer = tokio::select! {
            r = &mut start => return Err(format!("premature result {r:?}").into()),
            event = server.next() => event.ok_or("missing start")?,
        };
        assert!(matches!(offer, AgentEvent::Start { .. }));
        drop(offer);
        assert_eq!(
            tokio::time::timeout(PROBE, start).await?,
            Err(Error::Task(Fault::Unavailable))
        );
        let (next, accepted) = tokio::join!(m.create_task_raw(fill(&pump)), offered(&mut server));
        assert_eq!(next?.id, accepted?.id);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn closing_serve_revokes_even_an_offer_held_by_another_future() -> TestResult {
    on_one_node(98, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, vec![]).await?;
        let mut start = Box::pin(m.create_task_raw(fill(&pump)));
        let offer = tokio::select! {
            r = &mut start => return Err(format!("premature result {r:?}").into()),
            event = server.next() => event.ok_or("missing start")?,
        };
        let AgentEvent::Start { reply, .. } = offer else {
            return Err("missing start".into());
        };
        drop(server);
        assert_eq!(
            tokio::time::timeout(PROBE, start).await?,
            Err(Error::Task(Fault::Unavailable))
        );
        let mut replacement = m.serve_raw(&pump, vec![FILL]).await?;
        replacement.publish(PUMP, LIFETIME, vec![]).await?;
        assert_eq!(reply.accept().await, Err(Error::Task(Fault::Unavailable)));
        let (next, accepted) =
            tokio::join!(m.create_task_raw(fill(&pump)), offered(&mut replacement));
        assert_eq!(next?.id, accepted?.id);
        Ok(())
    })
    .await
}

#[test]
fn an_agent_cannot_copy_a_responder() {
    trait Unique<Marker> {
        fn check() {}
    }
    impl<T> Unique<()> for T {}
    struct Duplicable;
    impl<T: Clone> Unique<Duplicable> for T {}
    <coordination_node::AgentResponder as Unique<_>>::check();
}

#[tokio::test(start_paused = true)]
async fn feedback_requires_local_submission() -> TestResult {
    on_one_node(11, |m| async move {
        let s = m.serve_raw(&EntityId::new("pump")?, vec![FILL]).await?;
        assert_eq!(
            s.report(
                members::id([12; 32]),
                coordination_node::TaskId::from_bytes([9; 16]),
                TaskState::Running,
                vec![]
            )
            .await,
            Err(Error::Task(Fault::Unavailable))
        );
        Ok(())
    })
    .await
}
#[tokio::test(start_paused = true)]
async fn closing_serve_before_commit_revokes_a_queued_decision() -> TestResult {
    on_one_node(98, |m| async move {
        let pump = EntityId::new("pump")?;
        let mut server = m.serve_raw(&pump, vec![FILL]).await?;
        server.publish(PUMP, LIFETIME, vec![]).await?;
        let mut start = Box::pin(m.create_task_raw(fill(&pump)));
        let offer = tokio::select! {
            r = &mut start => return Err(format!("premature result {r:?}").into()),
            event = server.next() => event.ok_or("missing start")?,
        };
        let AgentEvent::Start { reply, .. } = offer else {
            return Err("missing start".into());
        };
        let mut decision = Box::pin(reply.accept());
        tokio::select! {
            biased;
            result = &mut decision => return Err(format!("premature Ack {result:?}").into()),
            () = std::future::ready(()) => {}
        }
        drop(server);
        assert_eq!(
            tokio::time::timeout(PROBE, start).await?,
            Err(Error::Task(Fault::Unavailable))
        );
        let mut replacement = m.serve_raw(&pump, vec![FILL]).await?;
        replacement.publish(PUMP, LIFETIME, vec![]).await?;
        assert_eq!(decision.await, Err(Error::Task(Fault::Unavailable)));
        let (next, accepted) =
            tokio::join!(m.create_task_raw(fill(&pump)), offered(&mut replacement));
        assert_eq!(next?.id, accepted?.id);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn closing_one_entitys_server_leaves_the_offers_of_another() -> TestResult {
    on_one_node(97, |m| async move {
        let (pump, valve) = (EntityId::new("pump")?, EntityId::new("valve")?);
        let mut closing = m.serve_raw(&pump, vec![FILL]).await?;
        closing.publish(PUMP, LIFETIME, vec![]).await?;
        let mut staying = m.serve_raw(&valve, vec![FILL]).await?;
        staying.publish(PUMP, LIFETIME, vec![]).await?;
        let decide = async {
            let refused = closing.next().await.ok_or("no offer for the pump")?;
            let Some(AgentEvent::Start { reply, .. }) = staying.next().await else {
                return Err("no offer for the valve".into());
            };
            drop(closing);
            m.counters().await?;
            drop(refused);
            Ok::<_, Box<dyn std::error::Error>>(reply.accept().await)
        };
        let (gone, kept, decision) = tokio::join!(
            m.create_task_raw(fill(&pump)),
            m.create_task_raw(fill(&valve)),
            decide
        );
        assert_eq!(gone.map(|t| t.id), Err(Error::Task(Fault::Unavailable)));
        assert_eq!(decision?, Ok(()));
        assert_eq!(kept?.assignee, valve);
        Ok(())
    })
    .await
}
