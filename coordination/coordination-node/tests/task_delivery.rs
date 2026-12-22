mod members;
use coordination_node::{
    AgentEvent, EntityId, EntityKind, EntityType, Error, Fault, NewTask, NodeId, Outcome,
    RawServer, Running, StartedOn, Step, TaskKind, TaskState, TaskType, TaskView, accepts,
    start_on,
};
use coordination_proto::protocol::Response;
use messaging_link_memory::Air;
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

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
    let mut sender =
        messaging_node::start_with_static(&members::mesh_config([1; 32], &[[2; 32]]), vec![2], a)
            .unwrap()
            .node;
    let receiver =
        messaging_node::start_with_static(&members::mesh_config([2; 32], &[[1; 32]]), vec![], b)
            .unwrap()
            .node;
    let started = start_on(receiver).unwrap();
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
    let m = messaging_node::start_with_static(&members::mesh_config([1; 32], &[]), vec![], a)?.node;
    Ok((air, start_on(m)?))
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
async fn oversized_success_is_not_an_application_failure() {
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
            assert_eq!(
                c.call(TTL, &Large {}).await,
                Err(Error::Task(Fault::Timeout))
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
        messaging_node::start_with_static(&members::mesh_config([1; 32], &[[2; 32]]), vec![2], a)?
            .node,
    )?;
    let b = start_on(
        messaging_node::start_with_static(&members::mesh_config([2; 32], &[[1; 32]]), vec![], b)?
            .node,
    )?;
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
