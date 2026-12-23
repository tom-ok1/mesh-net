//! Retries and receipts as an application sees them: one call runs its handler once,
//! and quick calls do not wait for the receipts of earlier ones to be forgotten.

mod members;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use coordination_node::{
    CoordinationHandle, EntityId, EntityType, Outcome, Running, Served, TaskClient, TaskType,
    accepts, start_on,
};
use messaging_link_memory::Air;

type Tested<T> = Result<T, Box<dyn std::error::Error>>;

const LIFETIME: Duration = Duration::from_hours(1);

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

async fn wait(ms: u64) {
    let never = std::future::pending::<()>();
    assert!(
        tokio::time::timeout(Duration::from_millis(ms), never)
            .await
            .is_err()
    );
}

async fn ready(served: &Served<Object>, client: &TaskClient<Object, Job>) -> Tested<()> {
    loop {
        served.publish(LIFETIME, &Object {}).await?;
        let probe = Duration::from_millis(100);
        if let Ok(ready) = tokio::time::timeout(probe, client.ready()).await {
            return Ok(ready?);
        }
    }
}

/// Runs `body` with the client of an entity that node 2 serves, called from node 1.
/// Returns what `body` returned and how many times the handler ran.
async fn served_across<T, Fut>(
    body: impl FnOnce(Arc<Air>, TaskClient<Object, Job>) -> Fut,
) -> Tested<(T, usize)>
where
    Fut: Future<Output = Tested<T>>,
{
    let air = Arc::new(Air::new());
    let start = |seed: u8, other: u8, dials| {
        let config = members::mesh_config([seed; 32], &[[other; 32]]);
        let radio = air.radio(u16::from(seed).into()).0;
        messaging_node::start(
            &config,
            messaging_node::Raw(radio),
            dials,
            messaging_node::no_beacon,
        )
        .map(|s| start_on(s.node))
    };
    let (author, owner) = (start(1, 2, vec![2])?, start(2, 1, vec![])?);
    let (caller, at_owner): (CoordinationHandle, CoordinationHandle) =
        (author.handle, owner.handle);
    let ran = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&ran);
    let drive = async {
        let id = EntityId::new("e")?;
        let builder = at_owner.serve::<Object>(&id).on(move |job: Running<Job>| {
            count.fetch_add(1, Ordering::SeqCst);
            async move { job.succeed(&()) }
        });
        let (served, tasks) = builder.start().await?;
        let calls = async {
            let client = caller.task_client::<Object, Job>(&id).await?;
            ready(&served, &client).await?;
            body(Arc::clone(&air), client).await
        };
        tokio::select! {
            () = tasks => Err("the server stopped".into()),
            r = calls => r,
        }
    };
    let returned = tokio::select! {
        r = author.runner.run() => Err(format!("the author stopped: {r:?}").into()),
        r = owner.runner.run() => Err(format!("the owner stopped: {r:?}").into()),
        r = drive => r,
    }?;
    Ok((returned, ran.load(Ordering::SeqCst)))
}

#[tokio::test(start_paused = true)]
async fn one_call_runs_its_handler_once_when_a_retry_arrives_late() -> Tested<()> {
    for retry_held_ms in [0, 2_000, 2_200, 2_600] {
        let (outcome, ran) = served_across(|air, client| async move {
            wait(6_000).await;
            air.stall(2, 1, Duration::from_millis(1_500));
            let hold_the_retry = async {
                wait(900).await;
                air.stall(1, 2, Duration::from_millis(retry_held_ms));
            };
            let call = client.call(Duration::from_secs(3), &Job {});
            let (ended, ()) = tokio::join!(call, hold_the_retry);
            wait(20_000).await;
            Ok(ended?.0)
        })
        .await?;
        assert_eq!(
            (outcome, ran),
            (Outcome::Ok, 1),
            "retry held {retry_held_ms} ms"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn quick_calls_one_after_another_do_not_wait_for_receipts_to_be_forgotten() -> Tested<()> {
    const CALLS: usize = 700;
    let ((), ran) = served_across(|air, client| async move {
        for n in 1..=CALLS {
            let begun = air.elapsed();
            client.call(Duration::from_secs(5), &Job {}).await?;
            let took = air.elapsed().saturating_sub(begun);
            assert!(took < Duration::from_secs(5), "call {n} took {took:?}");
            wait(50).await;
        }
        Ok(())
    })
    .await?;
    assert_eq!(ran, CALLS);
    Ok(())
}
