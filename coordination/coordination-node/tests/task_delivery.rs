mod members;
use coordination_node::{
    AgentEvent, Cause, EntityId, EntityKind, EntityType, Error, Fault, NewTask, NodeId, Outcome,
    RawServer, Running, StartedOn, Step, TaskKind, TaskState, TaskType, TaskView, accepts,
    start_on,
};
use coordination_proto::protocol::{RUN, Request, Response};
use messaging_link_memory::Air;
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

async fn wait(time: Duration) {
    assert!(
        tokio::time::timeout(time, std::future::pending::<()>())
            .await
            .is_err()
    );
}
const TTL: Duration = Duration::from_mins(1);
const K: TaskKind = TaskKind::named("test.Job");
fn node(n: u16) -> NodeId {
    NodeId::from_raw(n)
}

#[tokio::test(start_paused = true)]
async fn driver_counts_an_undecodable_request() {
    let air = Air::new();
    let (a, _) = air.radio(1);
    let (b, _) = air.radio(2);
    let mut sender = messaging_node::start(
        &members::mesh_config([1; 32], &[[2; 32]]),
        messaging_node::Raw(a),
        vec![2],
        messaging_node::no_beacon,
    )
    .unwrap()
    .node;
    let receiver = messaging_node::start(
        &members::mesh_config([2; 32], &[[1; 32]]),
        messaging_node::Raw(b),
        vec![],
        messaging_node::no_beacon,
    )
    .unwrap()
    .node;
    let started = start_on(receiver);
    let drive = async {
        while !sender.status().reachable.contains(&node(2)) {
            sender.next().await.unwrap();
        }
        let q = sender.request(node(2), None, vec![255], TTL).unwrap();
        loop {
            if let model::Event::Answered { request, payload } = sender.next().await.unwrap() {
                assert_eq!(q, request);
                assert_eq!(
                    Response::decode(&payload.unwrap()[..]).unwrap().result(),
                    Err(Fault::Invalid)
                );
                break;
            }
        }
        let c = started.handle.counters().await.unwrap();
        assert_eq!(c.undecodable, 1);
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

fn new_node() -> Result<(Air, StartedOn), Box<dyn std::error::Error>> {
    let air = Air::new();
    let (a, _) = air.radio(1);
    let m = messaging_node::start(
        &members::mesh_config([1; 32], &[]),
        messaging_node::Raw(a),
        vec![],
        messaging_node::no_beacon,
    )?
    .node;
    Ok((air, start_on(m)))
}
fn new_task(assignee: EntityId, lifetime: Duration) -> NewTask {
    NewTask {
        assignee,
        kind: K,
        lifetime,
        spec: vec![],
    }
}
#[tokio::test(start_paused = true)]
async fn one_positive_sub_ms_lifetime_stays_pending() {
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::named("test.Entity"), TTL, vec![])
            .await
            .unwrap();
        let (view, offer) = tokio::join!(
            m.create_task_raw(new_task(e, Duration::from_micros(999))),
            accept(&mut s)
        );
        let offer = offer.unwrap();
        let view = view.unwrap();
        assert_eq!(view.id, offer.id);
        assert_eq!(view.state, TaskState::Pending);
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Object {}
impl EntityType for Object {
    const NAME: &'static str = "test.Entity";
}
#[derive(Clone, PartialEq, prost::Message)]
struct Job {}
impl TaskType for Job {
    const NAME: &'static str = "test.Job";
    type Feedback = ();
    type Result = ();
}
accepts!(Object: Job);

async fn accept(server: &mut RawServer) -> Result<TaskView, Error> {
    let Some(AgentEvent::Start {
        reply: request,
        task,
    }) = server.next().await
    else {
        return Err(Error::Stopped);
    };
    request.accept().await?;
    Ok(task)
}

#[tokio::test(start_paused = true)]
async fn typed_finished_task_does_not_silently_stay_running() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let (s, tasks) = m
            .serve::<Object>(&e)
            .on({
                let calls = calls.clone();
                move |job: Running<Job>| {
                    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    async move { job.succeed(&()) }
                }
            })
            .start()
            .await
            .unwrap();
        let client = async {
            let record = s.publish(TTL, &Object {}).await.unwrap();
            let mut job = m.create_task(&record, TTL, &Job {}).await.unwrap();
            assert_eq!(job.next().await, Some(Ok(Step::Pending)));
            let client = m.task_client::<Object, Job>(&e).await.unwrap();
            assert_eq!(client.call(TTL, &Job {}).await, Ok((Outcome::Ok, ())));
            assert_eq!(job.next().await, Some(Ok(Step::Done(Outcome::Ok, ()))));
            assert!(job.next().await.is_none());
            assert!(m.tasks().await.unwrap().is_empty());
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        };
        tokio::select! { () = tasks => panic!("tasks stopped"), () = client => () }
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        r = tokio::time::timeout(Duration::from_mins(3), drive) => r.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn raw_follower_keeps_done_after_lag_and_call_removal() {
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::of::<Object>(), TTL, vec![])
            .await
            .unwrap();
        let (job, offer) = tokio::join!(
            m.run_and_follow(m.node_id(), None, new_task(e, TTL)),
            accept(&mut s)
        );
        let offer = offer.unwrap();
        let mut job = job.unwrap();
        for n in 0..1_100u32 {
            s.report(
                offer.author,
                offer.id,
                TaskState::Running,
                n.to_le_bytes().to_vec(),
            )
            .await
            .unwrap();
        }
        let done = TaskState::Done(Outcome::Ok);
        s.report(offer.author, offer.id, done, vec![42])
            .await
            .unwrap();
        assert!(m.tasks().await.unwrap().is_empty());
        assert_eq!(
            job.try_next().await.unwrap().unwrap().state,
            TaskState::Pending
        );
        let last = job.try_next().await.unwrap().unwrap();
        assert_eq!((last.state, last.detail), (done, vec![42]));
        assert_eq!(job.try_next().await.unwrap(), None);
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn typed_done_survives_another_agents_full_queue() {
    with_pending_starts(64).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn typed_done_with_one_slot_free() {
    with_pending_starts(63).await.unwrap();
}

async fn with_pending_starts(count: usize) -> Result<(), Box<dyn std::error::Error>> {
    let (_air, started) = new_node()?;
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e")?;
        let ready = Arc::new(Notify::new());
        let go = Arc::new(Notify::new());
        let (started_signal, finish_signal) = (ready.clone(), go.clone());
        let (s, tasks) = m
            .serve::<Object>(&e)
            .on(move |job: Running<Job>| {
                let (started_signal, finish_signal) =
                    (started_signal.clone(), finish_signal.clone());
                async move {
                    started_signal.notify_one();
                    finish_signal.notified().await;
                    job.succeed(&())
                }
            })
            .start()
            .await?;
        let client = async {
            let record = s.publish(TTL, &Object {}).await?;
            let mut job = m.create_task(&record, TTL, &Job {}).await?;
            ready.notified().await;
            let blocked = EntityId::new("blocked")?;
            let mut other = m.serve_raw(&blocked, vec![K]).await?;
            other
                .publish(EntityKind::of::<Object>(), TTL, vec![])
                .await?;
            let mut pending = Vec::new();
            for _ in 0..count {
                let mut request = Box::pin(m.create_task_raw(new_task(blocked.clone(), TTL)));
                tokio::select! {
                    result=&mut request=>return Err(format!("premature answer {result:?}").into()),
                    ()=wait(Duration::from_millis(1))=>{}
                }
                pending.push(request);
            }
            if count == 64 {
                assert_eq!(
                    m.create_task_raw(new_task(blocked, TTL)).await,
                    Err(Error::Task(Fault::Busy))
                );
            }
            go.notify_one();
            assert_eq!(job.next().await, Some(Ok(Step::Pending)));
            assert_eq!(job.next().await, Some(Ok(Step::Done(Outcome::Ok, ()))));
            for pending in pending {
                let Some(AgentEvent::Start { reply: request, .. }) = other.next().await else {
                    return Err("missing offer".into());
                };
                request.reject().await?;
                assert_eq!(pending.await, Err(Error::Task(Fault::Rejected)));
            }
            assert!(m.tasks().await?.is_empty());
            Ok::<(), Box<dyn std::error::Error>>(())
        };
        tokio::select! { () = tasks => Err("tasks stopped".into()), r = client => r }
    };
    tokio::select! {
        r = started.runner.run() => Err(format!("stopped {r:?}").into()),
        r = tokio::time::timeout(Duration::from_mins(3), drive) => r?,
    }
}

#[tokio::test(start_paused = true)]
async fn expired_start_rejects_late_acceptance_and_keeps_other_entities_available() {
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::of::<Object>(), TTL, vec![])
            .await
            .unwrap();
        assert_eq!(
            m.create_task_raw(new_task(e.clone(), Duration::from_millis(100)))
                .await,
            Err(Error::Task(Fault::Timeout))
        );
        let Some(AgentEvent::Start { reply: request, .. }) = s.next().await else {
            panic!("missing offer")
        };
        assert_eq!(request.accept().await, Err(Error::Task(Fault::Timeout)));
        m.publish_entity(&EntityId::new("independent").unwrap(), TTL, &Object {})
            .await
            .unwrap();
        let (retry, offer) = tokio::join!(m.create_task_raw(new_task(e, TTL)), accept(&mut s));
        let offer = offer.unwrap();
        assert_eq!(retry.unwrap().id, offer.id);
        s.report(offer.author, offer.id, TaskState::Done(Outcome::Ok), vec![])
            .await
            .unwrap();
        assert!(m.tasks().await.unwrap().is_empty());
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped at expiry {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct PriorJob {
    #[prost(bytes, tag = "1")]
    bytes: Vec<u8>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct NewJob {
    #[prost(string, tag = "1")]
    label: String,
}
impl TaskType for NewJob {
    const NAME: &'static str = "test.Job";
    type Feedback = ();
    type Result = ();
}
impl TaskType for PriorJob {
    const NAME: &'static str = "test.Job";
    type Feedback = ();
    type Result = ();
}
accepts!(Object: NewJob, PriorJob);

#[tokio::test(start_paused = true)]
async fn replacing_an_agent_never_replays_or_reclassifies_running_work() {
    // The old schema accepts the bytes. The replacement expects UTF-8.
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::named("test.Entity"), TTL, vec![])
            .await
            .unwrap();
        let mut job = new_task(e.clone(), TTL);
        job.spec = PriorJob { bytes: vec![255] }.encode_to_vec();
        let (v, offer) = tokio::join!(m.create_task_raw(job), accept(&mut s));
        let offer = offer.unwrap();
        let v = v.unwrap();
        assert_eq!(
            PriorJob::decode(offer.spec.as_slice()).unwrap().bytes,
            [255]
        );
        s.report(v.author, v.id, TaskState::Running, vec![])
            .await
            .unwrap();
        wait(Duration::from_millis(10)).await;
        drop(s);
        let (_s, tasks) = m
            .serve::<Object>(&e)
            .on(|t: Running<NewJob>| async move { panic!("ran normal handler {}", t.id()) })
            .start()
            .await
            .unwrap();
        let probe = async {
            wait(Duration::from_secs(1)).await;
            let states = m.tasks().await.unwrap();
            assert_eq!(states.len(), 1);
            assert_eq!(states[0].id, v.id);
            assert_eq!(states[0].state, TaskState::Running);
        };
        tokio::select! { () = tasks => panic!("server ended"), () = probe => () }
        let (_, compatible) = m
            .serve::<Object>(&e)
            .on(|_: Running<PriorJob>| async move { panic!("repeated execution") })
            .start()
            .await
            .unwrap();
        let check = async {
            wait(Duration::from_secs(1)).await;
            assert_eq!(m.tasks().await.unwrap()[0].state, TaskState::Running);
        };
        tokio::select! { ()=compatible=>panic!("compatible session ended"),()=check=>() }
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn follower_receives_done_after_cancelled_waits() {
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut s = m.serve_raw(&e, vec![K]).await.unwrap();
        s.publish(EntityKind::of::<Object>(), TTL, vec![])
            .await
            .unwrap();
        let (task, offer) = tokio::join!(
            m.run_and_follow(m.node_id(), None, new_task(e, TTL)),
            accept(&mut s)
        );
        let offer = offer.unwrap();
        let mut task = task.unwrap();
        task.try_next().await.unwrap().unwrap();
        s.report(offer.author, offer.id, TaskState::Running, vec![])
            .await
            .unwrap();
        assert_eq!(
            task.try_next().await.unwrap().unwrap().state,
            TaskState::Running
        );
        for _ in 0..30 {
            assert!(
                tokio::time::timeout(Duration::from_secs(1), task.try_next())
                    .await
                    .is_err()
            );
        }
        s.report(offer.author, offer.id, TaskState::Done(Outcome::Ok), vec![])
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), task.try_next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .state,
            TaskState::Done(Outcome::Ok)
        );
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner stopped {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap(),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Large {}
impl TaskType for Large {
    const NAME: &'static str = "test.Large";
    type Feedback = ();
    type Result = Vec<u8>;
}
accepts!(Object: Large);

#[tokio::test(start_paused = true)]
async fn a_result_too_large_to_send_fails_the_call_at_once() {
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("large").unwrap();
        let (s, tasks) = m
            .serve::<Object>(&e)
            .on(|job: Running<Large>| async move { job.succeed(&vec![1; 70000]) })
            .start()
            .await
            .unwrap();
        let client = async {
            s.publish(TTL, &Object {}).await.unwrap();
            let c = m.task_client::<Object, Large>(&e).await.unwrap();
            let ended = tokio::time::timeout(Duration::from_secs(5), c.call(TTL, &Large {}));
            assert_eq!(
                ended.await.unwrap(),
                Ok((Outcome::Failed(Cause::Application), vec![]))
            );
        };
        tokio::select! { () = tasks => panic!("tasks stopped"), () = client => () }
    };
    tokio::select! {
        r = started.runner.run() => panic!("stopped {r:?}"),
        () = drive => ()
    }
}

fn connected_pair() -> Result<(Air, StartedOn, StartedOn), Box<dyn std::error::Error>> {
    let air = Air::new();
    let (a, _) = air.radio(1);
    let (b, _) = air.radio(2);
    let a = start_on(
        messaging_node::start(
            &members::mesh_config([1; 32], &[[2; 32]]),
            messaging_node::Raw(a),
            vec![2],
            messaging_node::no_beacon,
        )?
        .node,
    );
    let b = start_on(
        messaging_node::start(
            &members::mesh_config([2; 32], &[[1; 32]]),
            messaging_node::Raw(b),
            vec![],
            messaging_node::no_beacon,
        )?
        .node,
    );
    Ok((air, a, b))
}

#[tokio::test(start_paused = true)]
async fn held_remote_offers_leave_room_for_another_agent_and_reverse_done()
-> Result<(), Box<dyn std::error::Error>> {
    let (_air, a, b) = connected_pair()?;
    let drive = async {
        let a = a.handle;
        let b = b.handle;
        let blocked = EntityId::new("blocked")?;
        let other = EntityId::new("other")?;
        let reverse = EntityId::new("reverse")?;
        let mut busy = b.serve_raw(&blocked, vec![K]).await?;
        let mut ready = b.serve_raw(&other, vec![K]).await?;
        let mut peer = a.serve_raw(&reverse, vec![K]).await?;
        for server in [&busy, &ready, &peer] {
            server
                .publish(EntityKind::of::<Object>(), TTL, vec![])
                .await?;
        }
        let (job, task) = tokio::join!(
            b.run_and_follow(a.node_id(), None, new_task(reverse, TTL)),
            accept(&mut peer)
        );
        let mut job = job?;
        let task = task?;
        let mut held = Vec::new();
        for _ in 0..64 {
            let mut start =
                Box::pin(a.run_and_follow(b.node_id(), None, new_task(blocked.clone(), TTL)));
            tokio::select! {
                result=&mut start=>return Err(format!("unexpected {result:?}").into()),
                offer=busy.next()=>held.push((start,offer.ok_or("missing offer")?)),
            }
        }
        let (next, accepted, receipt) = tokio::join!(
            a.run_and_follow(b.node_id(), None, new_task(other, TTL)),
            accept(&mut ready),
            peer.report(task.author, task.id, TaskState::Done(Outcome::Ok), vec![]),
        );
        assert_eq!(next?.id(), accepted?.id);
        receipt?;
        assert_eq!(job.try_next().await?.unwrap().state, TaskState::Pending);
        assert_eq!(
            job.try_next().await?.unwrap().state,
            TaskState::Done(Outcome::Ok)
        );
        for (start, offer) in held {
            drop(offer);
            assert!(matches!(start.await, Err(Fault::Unavailable)));
        }
        let (again, accepted) = tokio::join!(
            a.run_and_follow(b.node_id(), None, new_task(blocked, TTL)),
            accept(&mut busy)
        );
        assert_eq!(again?.id(), accepted?.id);
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    tokio::select! {
        r=a.runner.run()=>Err(format!("A stopped {r:?}").into()),
        r=b.runner.run()=>Err(format!("B stopped {r:?}").into()),
        r=tokio::time::timeout(Duration::from_secs(30),drive)=>r?,
    }
}

#[tokio::test(start_paused = true)]
async fn unary_call_ignores_malformed_optional_feedback() {
    let (_air, started) = new_node().unwrap();
    let m = started.handle;
    let drive = async {
        let e = EntityId::new("e").unwrap();
        let mut server = m.serve_raw(&e, vec![K]).await.unwrap();
        server
            .publish(EntityKind::of::<Object>(), TTL, vec![])
            .await
            .unwrap();
        let client = m.task_client::<Object, Job>(&e).await.unwrap();
        let responder = async {
            let task = accept(&mut server).await.unwrap();
            server
                .report(task.author, task.id, TaskState::Running, vec![255])
                .await
                .unwrap();
            wait(Duration::from_millis(50)).await;
            server
                .report(task.author, task.id, TaskState::Done(Outcome::Ok), vec![])
                .await
                .unwrap();
        };
        let (actual, ()) = tokio::join!(client.call(TTL, &Job {}), responder);
        assert_eq!(actual, Ok((Outcome::Ok, ())));

        let bad_result = async {
            let task = accept(&mut server).await.unwrap();
            server
                .report(
                    task.author,
                    task.id,
                    TaskState::Done(Outcome::Ok),
                    vec![255],
                )
                .await
                .unwrap();
        };
        let (actual, ()) = tokio::join!(client.call(TTL, &Job {}), bad_result);
        assert!(matches!(actual, Err(Error::Body(_))));

        let (stream, offer) = tokio::join!(client.create(TTL, &Job {}), accept(&mut server));
        let mut stream = stream.unwrap();
        let task = offer.unwrap();
        assert_eq!(stream.next().await, Some(Ok(Step::Pending)));
        server
            .report(task.author, task.id, TaskState::Running, vec![255])
            .await
            .unwrap();
        assert!(matches!(stream.next().await, Some(Err(Error::Body(_)))));
        server
            .report(task.author, task.id, TaskState::Done(Outcome::Ok), vec![])
            .await
            .unwrap();
        assert_eq!(stream.next().await, Some(Ok(Step::Done(Outcome::Ok, ()))));
    };
    tokio::select! {
        r = started.runner.run() => panic!("runner {r:?}"),
        r = tokio::time::timeout(TTL, drive) => r.unwrap()
    }
}

#[tokio::test(start_paused = true)]
async fn large_sequential_results_release_the_incoming_request_budget()
-> Result<(), Box<dyn std::error::Error>> {
    let (air, a, b) = connected_pair()?;
    let drive = async {
        let e = EntityId::new("e")?;
        let mut s = b.handle.serve_raw(&e, vec![K]).await?;
        s.publish(EntityKind::of::<Object>(), Duration::from_mins(4), vec![])
            .await?;
        let start = air.elapsed();
        for i in 1..=65 {
            let (job, offer) = tokio::join!(
                a.handle
                    .run_and_follow(b.node_id, None, new_task(e.clone(), TTL)),
                accept(&mut s)
            );
            let mut job = job?;
            let task = offer?;
            let ack = s
                .report(
                    task.author,
                    task.id,
                    TaskState::Done(Outcome::Ok),
                    vec![42; 65_000],
                )
                .await;
            assert_eq!(
                ack,
                Ok(()),
                "report {i}, elapsed {:?}, author active {}, retransmissions {}",
                air.elapsed().saturating_sub(start),
                a.handle.tasks().await?.len(),
                b.handle
                    .messaging_status()
                    .await?
                    .counters
                    .request_retransmissions
            );
            assert_eq!(job.try_next().await?.unwrap().state, TaskState::Pending);
            assert_eq!(
                job.try_next().await?.unwrap().state,
                TaskState::Done(Outcome::Ok)
            );
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    tokio::select! {
        r=a.runner.run()=>Err(format!("A stopped {r:?}").into()),
        r=b.runner.run()=>Err(format!("B stopped {r:?}").into()),
        r=tokio::time::timeout(Duration::from_secs(250),drive)=>r?,
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_is_rejected_while_the_finished_handlers_result_is_in_transit()
-> Result<(), Box<dyn std::error::Error>> {
    let (air, a, b) = connected_pair()?;
    let drive = async {
        let e = EntityId::new("e")?;
        let go = Arc::new(Notify::new());
        let signal = go.clone();
        let (s, tasks) = b
            .handle
            .serve::<Object>(&e)
            .on(move |job: Running<Job>| {
                let go = signal.clone();
                async move {
                    go.notified().await;
                    job.succeed(&())
                }
            })
            .start()
            .await?;
        let client = async {
            s.publish(TTL, &Object {}).await?;
            let mut job = a
                .handle
                .run_and_follow(b.node_id, None, new_task(e.clone(), TTL))
                .await?;
            assert_eq!(job.try_next().await?.unwrap().state, TaskState::Pending);
            air.stall(2, 1, Duration::from_millis(500));
            go.notify_one();
            wait(Duration::from_millis(50)).await;
            assert_eq!(b.handle.messaging_status().await?.pending_requests, 1);
            let decision = job.cancel().await;
            assert_eq!(
                job.try_next().await?.unwrap().state,
                TaskState::Done(Outcome::Ok)
            );
            assert_eq!(decision, Err(Error::Task(Fault::Rejected)));
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! { ()=tasks=>panic!("server stopped"), result=client=>result }
    };
    tokio::select! {
        r=a.runner.run()=>Err(format!("A stopped {r:?}").into()),
        r=b.runner.run()=>Err(format!("B stopped {r:?}").into()),
        r=tokio::time::timeout(TTL,drive)=>r?,
    }
}

#[tokio::test(start_paused = true)]
async fn a_result_finished_out_of_contact_arrives_after_the_link_heals()
-> Result<(), Box<dyn std::error::Error>> {
    let (air, a, b) = connected_pair()?;
    let drive = async {
        let e = EntityId::new("e")?;
        let go = Arc::new(Notify::new());
        let signal = go.clone();
        let (s, tasks) = b
            .handle
            .serve::<Object>(&e)
            .on(move |job: Running<Job>| {
                let go = signal.clone();
                async move {
                    go.notified().await;
                    job.succeed(&())
                }
            })
            .start()
            .await?;
        let client = async {
            s.publish(TTL, &Object {}).await?;
            let mut job = a
                .handle
                .run_and_follow(b.node_id, None, new_task(e.clone(), TTL))
                .await?;
            assert_eq!(job.try_next().await?.unwrap().state, TaskState::Pending);
            air.set_range(1, 2, false);
            go.notify_one();
            wait(Duration::from_mins(2)).await;
            air.set_range(1, 2, true);
            let ended = tokio::time::timeout(Duration::from_mins(2), job.try_next());
            assert_eq!(
                ended.await??.map(|view| view.state),
                Some(TaskState::Done(Outcome::Ok))
            );
            wait(Duration::from_mins(3)).await;
            assert_eq!(b.handle.messaging_status().await?.pending_requests, 0);
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! { ()=tasks=>panic!("server stopped"), result=client=>result }
    };
    tokio::select! {
        r=a.runner.run()=>Err(format!("A stopped {r:?}").into()),
        r=b.runner.run()=>Err(format!("B stopped {r:?}").into()),
        r=tokio::time::timeout(Duration::from_mins(15),drive)=>r?,
    }
}

fn group(keys: &[u8]) -> Result<(Air, Vec<StartedOn>), Box<dyn std::error::Error>> {
    let air = Air::new();
    let seeds: Vec<[u8; 32]> = keys.iter().map(|k| [*k; 32]).collect();
    let mut nodes = Vec::new();
    for (i, seed) in seeds.iter().enumerate() {
        let others: Vec<_> = seeds.iter().filter(|s| *s != seed).copied().collect();
        let (radio, _) = air.radio(i + 1);
        let dial = (i + 2..=seeds.len()).collect();
        let config = members::mesh_config(*seed, &others);
        nodes.push(start_on(
            messaging_node::start(
                &config,
                messaging_node::Raw(radio),
                dial,
                messaging_node::no_beacon,
            )?
            .node,
        ));
    }
    Ok((air, nodes))
}

async fn results_out_of_contact(
    outage: Duration,
) -> Result<(usize, Result<TaskState, Fault>, usize, u64), Box<dyn std::error::Error>> {
    const CALLS: usize = 80;
    let (air, nodes) = group(&[1, 2, 3])?;
    let [author, owner, third] = <[StartedOn; 3]>::try_from(nodes).map_err(|_| "three nodes")?;
    let drive = async {
        let e = EntityId::new("e")?;
        let go = Arc::new(Semaphore::new(0));
        let signal = go.clone();
        let (s, tasks) = owner
            .handle
            .serve::<Object>(&e)
            .on(move |job: Running<Large>| {
                let go = signal.clone();
                async move {
                    let _turn = go.acquire().await;
                    job.succeed(&vec![1; 60_000])
                }
            })
            .start()
            .await?;
        let client = async {
            s.publish(Duration::from_hours(1), &Object {}).await?;
            let mut jobs = Vec::new();
            for _ in 0..CALLS {
                let mut task = new_task(e.clone(), TTL);
                task.kind = TaskKind::of::<Large>();
                jobs.push(
                    author
                        .handle
                        .run_and_follow(owner.node_id, None, task)
                        .await?,
                );
            }
            let slow = EntityId::new("slow")?;
            let mut agent = third.handle.serve_raw(&slow, vec![K]).await?;
            agent
                .publish(EntityKind::of::<Object>(), Duration::from_hours(1), vec![])
                .await?;
            air.set_range(1, 2, false);
            air.set_range(1, 3, false);
            go.add_permits(CALLS);
            wait(Duration::from_mins(5)).await;
            let pending = owner.handle.messaging_status().await?.pending_requests;
            let answer = async {
                let Some(AgentEvent::Start { reply, .. }) = agent.next().await else {
                    return;
                };
                wait(Duration::from_secs(10)).await;
                drop(reply.accept().await);
            };
            let (other, ()) = tokio::join!(
                owner
                    .handle
                    .run_and_follow(third.node_id, None, new_task(slow, TTL)),
                answer
            );
            wait(outage).await;
            air.set_range(1, 2, true);
            air.set_range(1, 3, true);
            wait(Duration::from_mins(2)).await;
            let mut done = 0;
            for job in &mut jobs {
                while let Ok(Ok(Some(view))) =
                    tokio::time::timeout(Duration::from_millis(1), job.try_next()).await
                {
                    done += usize::from(view.state == TaskState::Done(Outcome::Ok));
                }
            }
            let refused = author.handle.counters().await?.statuses_dropped;
            Ok::<_, Box<dyn std::error::Error>>((
                pending,
                other.map(|task| task.view().state),
                done,
                refused,
            ))
        };
        tokio::select! { ()=tasks=>panic!("server stopped"), result=client=>result }
    };
    tokio::select! {
        r=author.runner.run()=>Err(format!("A stopped {r:?}").into()),
        r=owner.runner.run()=>Err(format!("B stopped {r:?}").into()),
        r=third.runner.run()=>Err(format!("C stopped {r:?}").into()),
        r=drive=>r,
    }
}

#[tokio::test(start_paused = true)]
async fn results_waiting_for_an_author_out_of_reach_leave_other_calls_alone()
-> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(
        results_out_of_contact(Duration::from_mins(5)).await?,
        (0, Ok(TaskState::Pending), 80, 0)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn results_arrive_after_an_outage_of_almost_an_hour() -> Tested<()> {
    assert_eq!(
        results_out_of_contact(Duration::from_mins(50)).await?,
        (0, Ok(TaskState::Pending), 80, 0)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn results_are_given_up_after_an_hour() -> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(
        results_out_of_contact(Duration::from_hours(1)).await?,
        (0, Ok(TaskState::Pending), 0, 0)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_burst_of_results_for_one_author_is_sent_a_few_at_a_time()
-> Result<(), Box<dyn std::error::Error>> {
    let (air, a, b) = connected_pair()?;
    let drive = async {
        let e = EntityId::new("e")?;
        let go = Arc::new(Semaphore::new(0));
        let signal = go.clone();
        let (s, tasks) = b
            .handle
            .serve::<Object>(&e)
            .on(move |job: Running<Job>| {
                let go = signal.clone();
                async move {
                    let _turn = go.acquire().await;
                    job.succeed(&())
                }
            })
            .start()
            .await?;
        let client = async {
            s.publish(TTL, &Object {}).await?;
            let mut jobs = Vec::new();
            for _ in 0..40 {
                let task = new_task(e.clone(), TTL);
                jobs.push(a.handle.run_and_follow(b.node_id, None, task).await?);
            }
            air.stall(2, 1, Duration::from_millis(500));
            go.add_permits(40);
            wait(Duration::from_millis(50)).await;
            assert_eq!(b.handle.messaging_status().await?.pending_requests, 8);
            wait(Duration::from_secs(5)).await;
            assert_eq!(b.handle.messaging_status().await?.pending_requests, 0);
            assert!(a.handle.tasks().await?.is_empty());
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! { ()=tasks=>panic!("server stopped"), result=client=>result }
    };
    tokio::select! {
        r=a.runner.run()=>Err(format!("A stopped {r:?}").into()),
        r=b.runner.run()=>Err(format!("B stopped {r:?}").into()),
        r=tokio::time::timeout(TTL,drive)=>r?,
    }
}

type Tested<T> = Result<T, Box<dyn std::error::Error>>;

fn beside_an_unpublished_node() -> Tested<(Box<dyn model::Messaging>, StartedOn, StartedOn)> {
    let air = Air::new();
    let (first, _) = air.radio(1);
    let (second, _) = air.radio(2);
    let (third, _) = air.radio(3);
    let config =
        |me: u8, others: [u8; 2]| members::mesh_config([me; 32], &others.map(|other| [other; 32]));
    Ok((
        messaging_node::start(
            &config(1, [2, 3]),
            messaging_node::Raw(first),
            vec![2],
            messaging_node::no_beacon,
        )?
        .node,
        start_on(
            messaging_node::start(
                &config(2, [1, 3]),
                messaging_node::Raw(second),
                vec![3],
                messaging_node::no_beacon,
            )?
            .node,
        ),
        start_on(
            messaging_node::start(
                &config(3, [1, 2]),
                messaging_node::Raw(third),
                vec![],
                messaging_node::no_beacon,
            )?
            .node,
        ),
    ))
}

async fn start_by_hand(
    author: &mut dyn model::Messaging,
    owner: NodeId,
    n: u32,
    entity: &str,
    kind: TaskKind,
) -> Tested<Response> {
    while !author.status().reachable.contains(&owner) {
        author.next().await?;
    }
    let start = Request {
        op: RUN,
        id: n.to_be_bytes().repeat(4),
        entity: entity.into(),
        kind: kind.as_raw(),
        ..Request::default()
    };
    let packet = start.encode_packet().map_err(|e| e.to_string())?;
    author.request(owner, None, packet, TTL)?;
    loop {
        if let model::Event::Answered { payload, .. } = author.next().await? {
            return Ok(Response::decode(payload.unwrap_or_default().as_slice())?);
        }
    }
}

async fn hear_nothing_back(author: &mut dyn model::Messaging) -> Tested<()> {
    loop {
        author.next().await?;
    }
}

#[tokio::test(start_paused = true)]
async fn large_results_for_a_silent_author_push_out_no_other_call() -> Tested<()> {
    const SERVERS: u32 = 5;
    let (mut silent, owner, other) = beside_an_unpublished_node()?;
    let owner_id = owner.node_id;
    let (published, ready) = tokio::sync::oneshot::channel();
    let flood = async {
        ready.await?;
        for n in 0..SERVERS * 20 {
            start_by_hand(
                &mut *silent,
                owner_id,
                n,
                &format!("e{}", n % SERVERS),
                TaskKind::of::<Large>(),
            )
            .await?;
        }
        hear_nothing_back(&mut *silent).await
    };
    let drive = async {
        let mut servers = Vec::new();
        let mut tasks = Vec::new();
        for n in 0..SERVERS {
            let (server, task) = owner
                .handle
                .serve::<Object>(&EntityId::new(format!("e{n}"))?)
                .on(|job: Running<Large>| async move { job.succeed(&vec![1; 60_000]) })
                .start()
                .await?;
            server.publish(Duration::from_hours(1), &Object {}).await?;
            servers.push(server);
            tasks.push(task);
        }
        let client = async {
            let slow = EntityId::new("slow")?;
            let mut agent = other.handle.serve_raw(&slow, vec![K]).await?;
            agent
                .publish(EntityKind::of::<Object>(), Duration::from_hours(1), vec![])
                .await?;
            let _ = published.send(());
            wait(Duration::from_mins(5)).await;
            let answer = async {
                let Some(AgentEvent::Start { reply, .. }) = agent.next().await else {
                    return;
                };
                wait(Duration::from_secs(10)).await;
                drop(reply.accept().await);
            };
            let task = new_task(slow, TTL);
            let (started, _) = tokio::join!(
                owner.handle.run_and_follow(other.node_id, None, task),
                tokio::time::timeout(TTL, answer)
            );
            assert_eq!(started.map(|job| job.view().state), Ok(TaskState::Pending));
            Tested::Ok(())
        };
        tokio::select! {
            _=futures_util::future::join_all(tasks)=>panic!("servers stopped"),
            result=client=>result
        }
    };
    tokio::select! {
        r=flood=>Err(format!("silent author stopped {r:?}").into()),
        r=owner.runner.run()=>Err(format!("owner stopped {r:?}").into()),
        r=other.runner.run()=>Err(format!("other stopped {r:?}").into()),
        r=drive=>r,
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_stops_at_once_beside_a_silent_author() -> Tested<()> {
    let (mut silent, owner, _other) = beside_an_unpublished_node()?;
    let StartedOn {
        handle,
        runner,
        node_id,
        ..
    } = owner;
    let (published, ready) = tokio::sync::oneshot::channel();
    let (flooded, dropped) = tokio::sync::oneshot::channel();
    let (left, gone) = tokio::sync::oneshot::channel();
    let flood = async {
        ready.await?;
        for n in 0..40 {
            start_by_hand(&mut *silent, node_id, n, "e", K).await?;
            wait(Duration::from_millis(500)).await;
        }
        let _ = flooded.send(());
        hear_nothing_back(&mut *silent).await
    };
    let drive = async move {
        let (server, tasks) = handle
            .serve::<Object>(&EntityId::new("e")?)
            .on(|job: Running<Job>| async move { job.succeed(&()) })
            .start()
            .await?;
        server.publish(Duration::from_hours(1), &Object {}).await?;
        let _ = published.send(());
        let leave = async move {
            dropped.await?;
            wait(Duration::from_mins(3)).await;
            drop((server, handle));
            let _ = left.send(());
            Tested::Ok(())
        };
        tokio::join!(leave, tasks).0
    };
    let in_time = async {
        gone.await?;
        wait(Duration::from_secs(5)).await;
        Tested::Ok(())
    };
    tokio::select! {
        r=flood=>Err(format!("silent author stopped {r:?}").into()),
        r=in_time=>Err(format!("still running 5 s later {r:?}").into()),
        (stopped, driven)=async { tokio::join!(runner.run(), drive) }=>{
            stopped?;
            driven
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_author_that_takes_no_results_is_refused_more_starts() -> Tested<()> {
    let (mut silent, owner, _other) = beside_an_unpublished_node()?;
    let owner_id = owner.node_id;
    let (published, ready) = tokio::sync::oneshot::channel();
    let flood = async {
        ready.await?;
        let mut accepted = 0;
        for n in 0..800 {
            wait(Duration::from_millis(200)).await;
            let answer = start_by_hand(&mut *silent, owner_id, n, "e", K).await?;
            if !answer.success {
                assert_eq!(answer, Response::from(Err(Fault::Busy)));
                return Tested::Ok(accepted);
            }
            accepted += 1;
        }
        Ok(accepted)
    };
    let drive = async {
        let (server, tasks) = owner
            .handle
            .serve::<Object>(&EntityId::new("e")?)
            .on(|job: Running<Job>| async move { job.succeed(&()) })
            .start()
            .await?;
        server.publish(Duration::from_hours(1), &Object {}).await?;
        let _ = published.send(());
        tasks.await;
        Tested::Ok(())
    };
    let accepted = tokio::select! {
        r=flood=>r?,
        r=owner.runner.run()=>return Err(format!("owner stopped {r:?}").into()),
        r=drive=>return Err(format!("server stopped {r:?}").into()),
    };
    assert_eq!(accepted, 512);
    Ok(())
}

async fn results_heard_by_hand(
    calls: u32,
    probe: Duration,
    answer: impl Fn(usize) -> Option<Result<(), Fault>>,
) -> Tested<usize> {
    let (mut author, owner, _other) = beside_an_unpublished_node()?;
    let owner_id = owner.node_id;
    let go = Arc::new(Semaphore::new(0));
    let signal = go.clone();
    let (published, ready) = tokio::sync::oneshot::channel();
    let hear = async {
        ready.await?;
        for n in 0..calls {
            start_by_hand(&mut *author, owner_id, n, "e", K).await?;
        }
        go.add_permits(usize::try_from(calls)?);
        let mut heard = 0;
        let hear = async {
            loop {
                if let model::Event::Request { token, .. } = author.next().await? {
                    heard += 1;
                    if let Some(answer) = answer(heard) {
                        author.respond(token, Response::from(answer).encode_to_vec())?;
                    }
                }
            }
        };
        let ended: Result<Tested<()>, _> = tokio::time::timeout(probe, hear).await;
        assert!(ended.is_err(), "{ended:?}");
        Tested::Ok(heard)
    };
    let drive = async {
        let (server, tasks) = owner
            .handle
            .serve::<Object>(&EntityId::new("e")?)
            .on(move |job: Running<Job>| {
                let go = signal.clone();
                async move {
                    if let Ok(turn) = go.acquire().await {
                        turn.forget();
                    }
                    job.succeed(&())
                }
            })
            .start()
            .await?;
        server.publish(Duration::from_hours(1), &Object {}).await?;
        let _ = published.send(());
        tasks.await;
        Tested::Ok(())
    };
    tokio::select! {
        r=hear=>r,
        r=owner.runner.run()=>Err(format!("owner stopped {r:?}").into()),
        r=drive=>Err(format!("server stopped {r:?}").into()),
    }
}

#[tokio::test(start_paused = true)]
async fn a_result_is_sent_again_until_the_author_refuses_it() -> Tested<()> {
    let ten_minutes = Duration::from_mins(10);
    let heard = results_heard_by_hand(1, ten_minutes, |heard| match heard {
        1 => None,
        2 => Some(Err(Fault::Busy)),
        _ => Some(Err(Fault::Missing)),
    });
    assert_eq!(heard.await?, 3);
    Ok(())
}

async fn beside_a_silent_author(
    probe: Duration,
) -> Result<(TaskState, usize), Box<dyn std::error::Error>> {
    let air = Air::new();
    let (first, _) = air.radio(1);
    let (second, _) = air.radio(2);
    let (third, _) = air.radio(3);
    let mut silent = messaging_node::start(
        &members::mesh_config([1; 32], &[[2; 32], [3; 32]]),
        messaging_node::Raw(first),
        vec![2],
        messaging_node::no_beacon,
    )?
    .node;
    let owner = start_on(
        messaging_node::start(
            &members::mesh_config([2; 32], &[[1; 32], [3; 32]]),
            messaging_node::Raw(second),
            vec![3],
            messaging_node::no_beacon,
        )?
        .node,
    );
    let other = start_on(
        messaging_node::start(
            &members::mesh_config([3; 32], &[[1; 32], [2; 32]]),
            messaging_node::Raw(third),
            vec![],
            messaging_node::no_beacon,
        )?
        .node,
    );
    let owner_id = owner.node_id;
    let (served, ready) = tokio::sync::oneshot::channel();
    let flood = async {
        ready.await?;
        while !silent.status().reachable.contains(&owner_id) {
            silent.next().await?;
        }
        for n in 0..200_u8 {
            let start = Request {
                op: RUN,
                id: vec![n; 16],
                entity: "e".into(),
                kind: K.as_raw(),
                ..Request::default()
            };
            silent.request(
                owner_id,
                None,
                start.encode_packet().map_err(|e| e.to_string())?,
                TTL,
            )?;
            loop {
                if let model::Event::Answered { .. } = silent.next().await? {
                    break;
                }
            }
        }
        loop {
            if let Err(error) = silent.next().await {
                return Err::<(), Box<dyn std::error::Error>>(error.into());
            }
        }
    };
    let drive = async {
        let e = EntityId::new("e")?;
        let (s, tasks) = owner
            .handle
            .serve::<Object>(&e)
            .on(|job: Running<Job>| async move { job.succeed(&()) })
            .start()
            .await?;
        let client = async {
            s.publish(Duration::from_hours(1), &Object {}).await?;
            let _ = served.send(());
            wait(Duration::from_mins(1)).await;
            let mut job = other
                .handle
                .run_and_follow(owner_id, None, new_task(e.clone(), TTL))
                .await?;
            let mut state = TaskState::Pending;
            while let Ok(Ok(Some(view))) =
                tokio::time::timeout(Duration::from_secs(5), job.try_next()).await
            {
                state = view.state;
            }
            wait(probe).await;
            let pending = owner.handle.messaging_status().await?.pending_requests;
            Ok::<_, Box<dyn std::error::Error>>((state, pending))
        };
        tokio::select! { ()=tasks=>panic!("server stopped"), result=client=>result }
    };
    tokio::select! {
        r=flood=>Err(format!("silent author stopped {r:?}").into()),
        r=owner.runner.run()=>Err(format!("owner stopped {r:?}").into()),
        r=other.runner.run()=>Err(format!("other stopped {r:?}").into()),
        r=drive=>r,
    }
}

#[tokio::test(start_paused = true)]
async fn an_author_that_never_answers_delays_no_other_and_is_given_up_after_an_hour()
-> Result<(), Box<dyn std::error::Error>> {
    let done = TaskState::Done(Outcome::Ok);
    assert_eq!(
        beside_a_silent_author(Duration::from_mins(10)).await?,
        (done, 8)
    );
    assert_eq!(
        beside_a_silent_author(Duration::from_mins(62)).await?,
        (done, 0)
    );
    Ok(())
}
