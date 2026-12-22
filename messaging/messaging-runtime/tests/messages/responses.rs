use super::{Duration, Event, Mesh, QUIET_PROTO, TestResult, mesh_of};
use messaging_runtime::{ReplyScope, Responses};
use model::ReplyError;
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Action {
    Queue,
    Commit,
    Close,
    Reopen,
    Deadline,
}
use Action::{Close, Commit, Deadline, Queue, Reopen};
fn schedules(mut trace: Vec<Action>, check: &mut impl FnMut(&[Action])) {
    if trace.len() == 5 {
        check(&trace);
        return;
    }
    for step in [Queue, Commit, Close, Reopen, Deadline] {
        if trace.contains(&step)
            || step == Commit && !trace.contains(&Queue)
            || step == Reopen && !trace.contains(&Close)
        {
            continue;
        }
        trace.push(step);
        schedules(trace.clone(), check);
        trace.pop();
    }
}

#[tokio::test(start_paused = true)]
async fn response_commit_matches_first_terminal_action() -> TestResult {
    let mut traces = vec![];
    schedules(vec![], &mut |trace| traces.push(trace.to_vec()));
    assert_eq!(traces.len(), 30);
    for trace in traces {
        let Mesh {
            mut running, ids, ..
        } = mesh_of(1, &[], QUIET_PROTO)?;
        let node = running.nodes[0].as_mut();
        let id = node.request(ids[0], None, vec![1], Duration::from_secs(1))?;
        let Event::Request { token, .. } = node.next().await? else {
            return Err("missing request".into());
        };
        let (scope, lease) = ReplyScope::open();
        let mut current = Some((scope, lease));
        let mut responses = Responses::default();
        let res = responses.scoped(node, token, vec![0], &current.as_ref().unwrap().0)?;
        let mut send = Box::pin(res.send(vec![1]));
        let mut outcome = None;
        for step in &trace {
            match step {
                Queue => {
                    tokio::select! {
                        biased;
                        r = &mut send => return Err(format!("early Ack {r:?}").into()),
                        () = std::future::ready(()) => {}
                    }
                }
                Commit => {
                    let result = responses.recv().await.unwrap().commit(node);
                    assert_eq!(send.as_mut().await, result, "{trace:?}");
                    assert_eq!(result.is_ok(), outcome.is_none(), "{trace:?}");
                }
                Close => {
                    let (scope, lease) = current.take().unwrap();
                    drop(lease);
                    scope.close(node, vec![0])?;
                }
                Reopen => current = Some(ReplyScope::open()),
                Deadline => tokio::time::advance(Duration::from_secs(1)).await,
            }
            if outcome.is_none() && matches!(step, Commit | Close | Deadline) {
                outcome = Some(*step);
                let expected = if *step == Deadline {
                    Event::TimedOut { request: id }
                } else {
                    Event::Answered {
                        request: id,
                        payload: Some(vec![u8::from(*step == Commit)]),
                    }
                };
                assert_eq!(node.next().await?, expected, "{trace:?}");
            } else {
                assert!(
                    tokio::time::timeout(Duration::from_millis(1), node.next())
                        .await
                        .is_err(),
                    "{trace:?} after {step:?}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn queued_reply_is_revoked_before_driver_observes_disconnect() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh_of(1, &[], QUIET_PROTO)?;
    let node = running.nodes[0].as_mut();
    let id = node.request(ids[0], None, vec![1], Duration::from_secs(1))?;
    let Event::Request { token, .. } = node.next().await? else {
        return Err("missing request".into());
    };
    let (scope, lease) = ReplyScope::open();
    let mut responses = Responses::default();
    responses
        .scoped(node, token, vec![0], &scope)?
        .submit(vec![1]);
    drop(lease);
    assert_eq!(
        responses.recv().await.unwrap().commit(node),
        Err(ReplyError::Unavailable)
    );
    scope.close(node, vec![0])?;
    assert_eq!(
        node.next().await?,
        Event::Answered {
            request: id,
            payload: Some(vec![0])
        }
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn abandoning_a_local_request_before_poll_suppresses_the_offer() -> TestResult {
    let Mesh {
        mut running, ids, ..
    } = mesh_of(1, &[], QUIET_PROTO)?;
    let node = running.nodes[0].as_mut();
    let id = node.request(ids[0], None, b"self".to_vec(), Duration::from_millis(100))?;
    node.abandon(id);
    assert!(
        tokio::time::timeout(Duration::from_millis(1), node.next())
            .await
            .is_err()
    );
    Ok(())
}
