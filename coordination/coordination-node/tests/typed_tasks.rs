//! Protobuf messages only, an entity served with
//! handlers, a task client, typed steps, an empty detail read as the default value,
//! cancel, and a dropped server. The relay test runs three nodes,
//! A - B - C; the out-of-range test two, A - C, with fast messaging timing (T7); the others run one node. Every node runs over messaging-link-memory under
//! paused tokio time.

mod members;
mod timing;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use coordination_node::{
    AgentEvent, Cause, CoordinationHandle, CreateError, EntityId, EntityKind, EntityType, Error,
    Fault, Finished, Handler, NewTask, Outcome, Pattern, Running, StartedOn, Step, TaskKind,
    TaskState, TaskStep, TaskType, TypedTask, accepts, encode_body,
};
use messaging_link_memory::Air;
use messaging_node::{MeshConfig, start_with_static};
use timing::fast;
use tokio::sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROBE: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(45);
const LIFETIME: Duration = Duration::from_mins(1);

#[derive(Clone, PartialEq, prost::Message)]
struct Pump {
    #[prost(bool, tag = "1")]
    on: bool,
}

impl EntityType for Pump {
    const NAME: &'static str = "test.Pump";
}

#[derive(Clone, PartialEq, prost::Message)]
struct Fill {
    #[prost(uint32, tag = "1")]
    litres: u32,
    #[prost(bool, tag = "2")]
    hold: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Level {
    #[prost(uint32, tag = "1")]
    litres: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Filled {
    #[prost(uint32, tag = "1")]
    litres: u32,
}

impl TaskType for Fill {
    const NAME: &'static str = "test.Fill";
    type Feedback = Level;
    type Result = Filled;
}

#[derive(Clone, PartialEq, prost::Message)]
struct Drain {}

impl TaskType for Drain {
    const NAME: &'static str = "test.Drain";
    type Feedback = ();
    type Result = ();
}

accepts!(Pump: Fill, Drain);

/// Reports one litre, then ends ok once `gate` opens, or, for a held task, ends
/// cancelled once its author asks.
fn filler(gate: Arc<Notify>, calls: Arc<AtomicUsize>) -> impl Handler<Fill> {
    move |task: Running<Fill>| {
        calls.fetch_add(1, Ordering::SeqCst);
        let gate = Arc::clone(&gate);
        async move {
            if task.feedback(&Level { litres: 1 }).await.is_err() {
                return task.fail(None);
            }
            if task.spec().hold {
                task.until_cancel_requested().await;
                return task.cancelled(None);
            }
            gate.notified().await;
            let litres = task.spec().litres;
            task.succeed(&Filled { litres })
        }
    }
}

fn config(seed: [u8; 32], trust: &[[u8; 32]]) -> MeshConfig {
    members::mesh_config(seed, trust)
}

/// Starts a node on the station of `air` named by the first byte of its seed, dialing
/// the stations of `dial`, and returns the station's address for others to dial.
fn start(air: &Air, config: &MeshConfig, dial: Vec<usize>) -> TestResult<(StartedOn, usize)> {
    let station = usize::from(config.seed[0]);
    let (transport, _) = air.radio(station);
    let node = coordination_node::start_on(start_with_static(config, dial, transport)?.node)?;
    Ok((node, station))
}

/// Reads steps until one `wanted` accepts, failing on a detail that does not decode.
async fn until(
    task: &mut TypedTask<Fill>,
    wanted: impl Fn(&TaskStep<Fill>) -> bool,
) -> TestResult<TaskStep<Fill>> {
    loop {
        let step = task.next().await.ok_or("the steps ended")??;
        if wanted(&step) {
            return Ok(step);
        }
    }
}

fn reported_level(step: &TaskStep<Fill>) -> bool {
    *step == Step::Running(Level { litres: 1 })
}

fn done(step: &TaskStep<Fill>) -> bool {
    matches!(step, Step::Done(..))
}

/// Runs `body` on one node beside its runner.
async fn on_one_node<F, Fut>(seed: u8, body: F) -> TestResult
where
    F: FnOnce(CoordinationHandle) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let air = Air::new();
    let (node, _) = start(&air, &config([seed; 32], &[]), Vec::new())?;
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

#[tokio::test(start_paused = true)]
async fn feedback_then_a_result_arrive_typed_through_a_relay_and_a_cancel_ends_a_task_cancelled()
-> TestResult {
    let air = Air::new();
    let (sa, sb, sc) = ([71; 32], [72; 32], [73; 32]);
    let (c, c_addr) = start(&air, &config(sc, &[sa, sb]), Vec::new())?;
    let (b, b_addr) = start(&air, &config(sb, &[sa, sc]), vec![c_addr])?;
    let (a, _) = start(&air, &config(sa, &[sb, sc]), vec![b_addr])?;

    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let keep_b = b.handle.clone();
    let runners = async {
        let (ra, rb, rc) = tokio::join!(a.runner.run(), b.runner.run(), c.runner.run());
        ra.and(rb).and(rc)
    };
    let gate = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let driver = async {
        let id = EntityId::new("pump-c")?;
        let (pump, tasks) = mc
            .serve::<Pump>(&id)
            .on::<Fill, _>(filler(Arc::clone(&gate), Arc::clone(&calls)))
            .start()
            .await?;
        let work = async {
            let seen = pump.publish(LIFETIME, &Pump { on: true }).await?;
            assert_eq!(seen.accepts, vec![TaskKind::of::<Fill>()]);

            let fill = ma.task_client::<Pump, Fill>(&id).await?;
            loop {
                pump.publish(LIFETIME, &Pump { on: true }).await?;
                if tokio::time::timeout(PROBE, fill.ready()).await.is_ok() {
                    break;
                }
            }
            let held = ma.entities::<Pump>(&Pattern::topic(id.topic())).await?;
            let [Ok(record)] = held.as_slice() else {
                return Err(format!("A holds {held:?}").into());
            };
            assert_eq!(record.accepts, vec![TaskKind::of::<Fill>()]);

            let drain = ma.task_client::<Pump, Drain>(&id).await?;
            assert_eq!(
                drain.create(LIFETIME, &Drain {}).await.map(|t| t.id()),
                Err(Error::Create(CreateError::KindNotAccepted)),
                "a declared type with no handler is accepted"
            );

            let mut task = fill
                .create(
                    LIFETIME,
                    &Fill {
                        litres: 5,
                        hold: false,
                    },
                )
                .await?;
            assert_eq!(task.next().await.ok_or("no first step")??, Step::Pending);
            assert_eq!(
                until(&mut task, reported_level).await?,
                Step::Running(Level { litres: 1 })
            );
            gate.notify_one();
            assert_eq!(
                until(&mut task, done).await?,
                Step::Done(Outcome::Ok, Filled { litres: 5 })
            );
            assert!(task.next().await.is_none(), "steps after DONE");

            let mut held = fill
                .create(
                    LIFETIME,
                    &Fill {
                        litres: 9,
                        hold: true,
                    },
                )
                .await?;
            until(&mut held, reported_level).await?;
            held.cancel().await?;
            assert_eq!(
                until(&mut held, done).await?,
                Step::Done(Outcome::Cancelled, Filled::default())
            );
            assert_eq!(held.cancel().await, Err(Error::Task(Fault::Missing)));
            assert_eq!(held.view.owner, mc.node_id());
            assert!(ma.tasks().await?.is_empty());
            assert!(mc.tasks().await?.is_empty());
            assert!(keep_b.tasks().await?.is_empty(), "the relay held a task");
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! {
            () = tasks => Err("the server stopped".into()),
            r = work => r,
        }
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
async fn dropping_a_server_fails_the_task_its_handler_held_and_frees_the_entity() -> TestResult {
    on_one_node(81, |m| async move {
        let id = EntityId::new("pump")?;
        let gate = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let (pump, tasks) = m
            .serve::<Pump>(&id)
            .on::<Fill, _>(filler(Arc::clone(&gate), Arc::clone(&calls)))
            .start()
            .await?;
        let again = m.serve::<Pump>(&id).start().await.map(drop);
        assert_eq!(again, Err(Error::AlreadyServed));

        let seen = pump.publish(LIFETIME, &Pump { on: true }).await?;
        let mut task = tokio::select! {
            ()=tasks=>return Err("the server stopped".into()),
            task=async{
                let mut task=m.create_task(&seen,LIFETIME,&Fill{litres:1,hold:true}).await?;
                until(&mut task,reported_level).await?;
                Ok::<_,Box<dyn std::error::Error>>(task)
            }=>task?
        };
        assert_eq!(task.view.state, TaskState::Running);
        assert_eq!(
            m.tasks().await?.first().ok_or("task missing")?.state,
            TaskState::Running
        );
        assert!(m.cancel_task(task.view.key()).await.is_err());
        let record = m.entities_raw().await?;
        assert!(
            record.iter().all(|r| r.entity.accepts.is_empty()),
            "the entity still lists a kind nothing runs: {record:?}"
        );
        let (_, tasks) = m
            .serve::<Pump>(&id)
            .on::<Fill, _>(filler(gate, Arc::clone(&calls)))
            .start()
            .await?;
        tokio::select! {
            () = tasks => return Err("the replacement server stopped".into()),
            result = tokio::time::timeout(PROBE,task.next()) =>assert!(result.is_err())
        }
        assert_eq!(
            m.tasks()
                .await?
                .first()
                .ok_or("missing active author")?
                .state,
            TaskState::Running
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_spec_that_does_not_decode_fails_without_calling_the_handler() -> TestResult {
    on_one_node(82, |m| async move {
        let id = EntityId::new("pump")?;
        let calls = Arc::new(AtomicUsize::new(0));
        let (pump, tasks) = m
            .serve::<Pump>(&id)
            .on::<Fill, _>(filler(Arc::new(Notify::new()), Arc::clone(&calls)))
            .start()
            .await?;
        pump.publish(LIFETIME, &Pump { on: true }).await?;
        let start = m.create_task_raw(NewTask {
            assignee: id.clone(),
            kind: TaskKind::of::<Fill>(),
            lifetime: LIFETIME,
            spec: vec![0xff],
        });
        let result = tokio::select! {
            () = tasks => return Err("the server stopped".into()),
            r = start => r,
        };
        assert_eq!(result, Err(Error::Task(Fault::InvalidSpec)));
        assert!(m.tasks().await?.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn tasks_of_a_served_entity_are_not_offered_to_the_agent() -> TestResult {
    on_one_node(83, |m| async move {
        let served = EntityId::new("served")?;
        let (pump, tasks) = m
            .serve::<Pump>(&served)
            .on::<Fill, _>(filler(
                Arc::new(Notify::new()),
                Arc::new(AtomicUsize::new(0)),
            ))
            .start()
            .await?;
        let seen = pump.publish(LIFETIME, &Pump { on: true }).await?;
        let mut other = m
            .serve_raw(&EntityId::new("other")?, vec![TaskKind::of::<Fill>()])
            .await?;
        let work = async {
            let mut task = m
                .create_task(
                    &seen,
                    LIFETIME,
                    &Fill {
                        litres: 1,
                        hold: true,
                    },
                )
                .await?;
            until(&mut task, reported_level).await?;
            let offered = tokio::time::timeout(PROBE, other.next()).await;
            assert!(offered.is_err(), "the agent was offered {offered:?}");
            task.cancel().await?;
            assert_eq!(
                until(&mut task, done).await?,
                Step::Done(Outcome::Cancelled, Filled::default())
            );
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! {
            () = tasks => Err("the server stopped".into()),
            r = work => r,
        }
    })
    .await
}

/// A result whose fields are all default is zero bytes, which the
/// author reads as the default result, the same as an end with none.
#[tokio::test(start_paused = true)]
async fn a_result_whose_fields_are_all_default_is_seen_as_the_default_result() -> TestResult {
    on_one_node(85, |m| async move {
        let id = EntityId::new("pump")?;
        let gate = Arc::new(Notify::new());
        let (pump, tasks) = m
            .serve::<Pump>(&id)
            .on::<Fill, _>(filler(Arc::clone(&gate), Arc::new(AtomicUsize::new(0))))
            .start()
            .await?;
        let work = async {
            let seen = pump.publish(LIFETIME, &Pump { on: true }).await?;
            let fill = Fill {
                litres: 0,
                hold: false,
            };
            let mut task = m.create_task(&seen, LIFETIME, &fill).await?;
            until(&mut task, reported_level).await?;
            gate.notify_one();
            assert_eq!(
                until(&mut task, done).await?,
                Step::Done(Outcome::Ok, Filled { litres: 0 })
            );
            assert!(task.view.detail.is_empty(), "{:?}", task.view.detail);
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! {
            () = tasks => Err("the server stopped".into()),
            r = work => r,
        }
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_done_the_engine_wrote_is_seen_with_the_default_result() -> TestResult {
    on_one_node(86, |m| async move {
        let id = EntityId::new("pump")?;
        let mut server = m.serve_raw(&id, vec![TaskKind::of::<Fill>()]).await?;
        server
            .publish(
                EntityKind::of::<Pump>(),
                LIFETIME,
                encode_body(&Pump { on: true }),
            )
            .await?;
        let seen = m
            .entities::<Pump>(&Pattern::topic(id.topic()))
            .await?
            .into_iter()
            .find_map(Result::ok)
            .ok_or("the pump vanished")?;
        let fill = Fill {
            litres: 3,
            hold: false,
        };
        let (task, reply) =
            tokio::join!(m.create_task(&seen, Duration::from_secs(2), &fill), async {
                let Some(AgentEvent::Start {
                    task,
                    reply: request,
                }) = server.next().await
                else {
                    return Err("no offer".into());
                };
                request.accept().await?;
                server
                    .report(
                        task.author,
                        task.id,
                        TaskState::Done(Outcome::Failed(Cause::Expired)),
                        vec![],
                    )
                    .await?;
                Ok::<_, Box<dyn std::error::Error>>(())
            });
        reply?;
        let mut task = task?;

        assert_eq!(
            until(&mut task, done).await?,
            Step::Done(Outcome::Failed(Cause::Expired), Filled::default())
        );
        assert!(task.view.detail.is_empty(), "{:?}", task.view.detail);
        Ok(())
    })
    .await
}

async fn hang(task: Running<Fill>) -> Finished<Fill> {
    std::future::pending::<()>().await;
    task.fail(None)
}

/// Found by adversarial review: the handler's RUNNING update was still queued when
/// the server was dropped, the release found the task PENDING, and the update then
/// left it RUNNING with no handler, forever.
#[tokio::test(start_paused = true)]
async fn a_server_dropped_with_its_running_update_queued_leaves_no_task_running() -> TestResult {
    on_one_node(84, |m| async move {
        let id = EntityId::new("pump")?;
        let (pump,tasks)=m.serve::<Pump>(&id).on::<Fill,_>(hang).start().await?;
        let short=Duration::from_secs(2);
        pump.publish(short,&Pump{on:true}).await?;
        let mut task=tokio::select!{
            ()=tasks=>return Err("server stopped".into()),
            result=m.run_with_timeout(m.node_id(),None,NewTask{assignee:id,kind:TaskKind::of::<Fill>(),spec:Vec::new(),lifetime:short},short)=>result?,
        };
        assert_eq!(task.try_next().await?.ok_or("missing acceptance")?.state,TaskState::Pending);
        assert_eq!(tokio::time::timeout(Duration::from_secs(10),task.try_next()).await?,Err(Fault::Timeout));
        assert_eq!(task.try_next().await?,None);
        assert!(m.tasks().await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn a_typed_task_whose_owner_goes_out_of_range_steps_to_lost_and_on_to_done() -> TestResult {
    let air = Air::new();
    let (sa, sc) = ([75; 32], [76; 32]);
    let mut c_config = config(sc, &[sa]);
    fast(&mut c_config);
    let (c, c_addr) = start(&air, &c_config, Vec::new())?;
    let mut a_config = config(sa, &[sc]);
    fast(&mut a_config);
    let (a, a_addr) = start(&air, &a_config, vec![c_addr])?;

    let (ma, mc) = (a.handle.clone(), c.handle.clone());
    let runners = async {
        let (ra, rc) = tokio::join!(a.runner.run(), c.runner.run());
        ra.and(rc)
    };
    let gate = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let long = Duration::from_mins(10);
    let driver = async {
        let id = EntityId::new("pump-c")?;
        let (pump, tasks) = mc
            .serve::<Pump>(&id)
            .on::<Fill, _>(filler(Arc::clone(&gate), Arc::clone(&calls)))
            .start()
            .await?;
        let work = async {
            let fill = ma.task_client::<Pump, Fill>(&id).await?;
            loop {
                pump.publish(long, &Pump { on: true }).await?;
                if tokio::time::timeout(PROBE, fill.ready()).await.is_ok() {
                    break;
                }
            }
            let mut task = fill
                .create(
                    long,
                    &Fill {
                        litres: 4,
                        hold: false,
                    },
                )
                .await?;
            assert_eq!(
                until(&mut task, reported_level).await?,
                Step::Running(Level { litres: 1 })
            );

            air.set_range(a_addr, c_addr, false);
            assert!(
                tokio::time::timeout(Duration::from_mins(2), task.next())
                    .await
                    .is_err()
            );
            assert_eq!(task.view.state, TaskState::Running);
            assert!(
                !ma.messaging_status()
                    .await?
                    .reachable
                    .contains(&mc.node_id())
            );
            gate.notify_one();
            assert!(
                tokio::time::timeout(Duration::from_secs(2), task.next())
                    .await
                    .is_err()
            );
            assert!(mc.tasks().await?.is_empty());
            assert_eq!(
                ma.tasks().await?.first().ok_or("task missing")?.state,
                TaskState::Running
            );
            air.set_range(a_addr, c_addr, true);
            assert_eq!(
                until(&mut task, done).await?,
                Step::Done(Outcome::Ok, Filled { litres: 4 })
            );
            assert!(task.next().await.is_none(), "steps after DONE");
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        tokio::select! {
            () = tasks => Err("the server stopped".into()),
            r = work => r,
        }
    };
    let outcome = tokio::time::timeout(Duration::from_mins(10), async {
        tokio::select! {
            r = runners => Err(format!("a node stopped: {r:?}").into()),
            r = driver => r,
        }
    })
    .await;
    outcome.map_err(|_| "timed out")?
}

#[tokio::test(start_paused = true)]
async fn old_publisher_cannot_publish_as_a_replacement() -> TestResult {
    on_one_node(104, |m| async move {
        let id = EntityId::new("session")?;
        let (old, runner) = m.serve::<Pump>(&id).start().await?;
        drop(runner);
        let (new, _runner) = m.serve::<Pump>(&id).start().await?;
        new.publish(LIFETIME, &Pump { on: true }).await?;
        assert!(old.publish(LIFETIME, &Pump { on: false }).await.is_err());
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn typed_handler_can_refuse_before_start_then_finish_without_feedback() -> TestResult {
    struct SmallFill;
    impl Handler<Fill> for SmallFill {
        type Future = std::future::Ready<Finished<Fill>>;
        fn accepts(&self, spec: &Fill) -> bool {
            spec.litres <= 10
        }
        fn call(&self, job: Running<Fill>) -> Self::Future {
            let litres = job.spec().litres;
            assert!(litres <= 10);
            std::future::ready(job.succeed(&Filled { litres }))
        }
    }
    on_one_node(97, |m| async move {
        let id = EntityId::new("pump")?;
        let (pump, tasks) = m.serve::<Pump>(&id).on(SmallFill).start().await?;
        pump.publish(LIFETIME, &Pump { on: true }).await?;
        let client = m.task_client::<Pump, Fill>(&id).await?;
        let drive = async {
            assert_eq!(
                client
                    .call(
                        LIFETIME,
                        &Fill {
                            litres: 11,
                            hold: false
                        }
                    )
                    .await,
                Err(Error::Task(Fault::Rejected))
            );
            assert!(m.tasks().await?.is_empty());
            assert_eq!(
                client
                    .call(
                        LIFETIME,
                        &Fill {
                            litres: 10,
                            hold: false
                        }
                    )
                    .await?,
                (Outcome::Ok, Filled { litres: 10 })
            );
            Ok(())
        };
        tokio::select! {()=tasks=>Err("server stopped".into()),result=drive=>result}
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn losing_the_driver_does_not_abort_an_accepted_handler() -> TestResult {
    let air = Air::new();
    let (node, _) = start(&air, &config([99; 32], &[]), Vec::new())?;
    let m = node.handle;
    let mut driver = Box::pin(node.runner.run());
    let gate = Arc::new(Notify::new());
    let started = Arc::new(Notify::new());
    let finished = Arc::new(AtomicUsize::new(0));
    let id = EntityId::new("pump")?;
    let run = {
        let started = Arc::clone(&started);
        let gate = Arc::clone(&gate);
        let finished = Arc::clone(&finished);
        move |task: Running<Fill>| {
            let started = Arc::clone(&started);
            let gate = Arc::clone(&gate);
            let finished = Arc::clone(&finished);
            async move {
                started.notify_one();
                gate.notified().await;
                assert!(!task.cancel_requested());
                finished.fetch_add(1, Ordering::SeqCst);
                task.succeed(&Filled::default())
            }
        }
    };
    let mut tasks = tokio::select! {
        result = &mut driver => return Err(format!("stopped: {result:?}").into()),
        result = async {
            let (pump, mut tasks) = m.serve::<Pump>(&id).on::<Fill,_>(run).start().await?;
            let seen = pump.publish(LIFETIME,&Pump {on:true}).await?;
            tokio::select! {
                () = &mut tasks => return Err("early exit".into()),
                result = async {
                    let _task = m.create_task(&seen,LIFETIME,&Fill::default()).await?;
                    started.notified().await;
                    Ok::<_,Box<dyn std::error::Error>>(())
                } => result?,
            };
            Ok::<_,Box<dyn std::error::Error>>(tasks)
        } => result?,
    };
    drop(driver);
    assert!(tokio::time::timeout(PROBE, &mut tasks).await.is_err());
    gate.notify_one();
    tokio::time::timeout(PROBE, tasks).await?;
    assert_eq!(finished.load(Ordering::SeqCst), 1);
    Ok(())
}
