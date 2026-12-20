use crate::common::*;
use coordination_proto::{CallId, Fault, Output};

/// Replacing an agent revokes the old session and permits only the new session to submit.
#[test]
fn a_replacement_server_gets_pending_work_and_only_its_updates_count() -> TestResult {
    let mut e = owner()?;
    let mut task = active().unwrap();
    let id = eid("e")?;
    let first = e
        .agent_connected(at(0), id.clone(), vec![KIND])
        .ok_or("missing server")?;
    assert_eq!(e.agent_for(&id, KIND), Some(&first));
    assert!(e.agent_connected(at(1), id.clone(), vec![KIND]).is_none());
    assert!(e.agent_disconnected(at(2), &first).is_some());
    assert!(e.agent_for(&id, KIND).is_none());
    let mut author = engine(1);
    for (topic, bytes) in published(&mut e) {
        author.handle_published(at(2), node(2), &topic, &bytes);
    }
    assert!(author.entity(at(2), &id).unwrap().entity.accepts.is_empty());
    let second = e
        .agent_connected(at(3), id.clone(), vec![KIND])
        .ok_or("missing replacement")?;
    assert_ne!(first, second);
    assert!(e.agent_disconnected(at(4), &first).is_none());
    assert!(outputs(&mut e).is_empty());
    assert_eq!(e.agent_for(&id, KIND), Some(&second));
    assert!(
        e.agent_for(&id, coordination_proto::TaskKind::named("other"))
            .is_none()
    );

    assert_eq!(e.poll_output(), None);
    e.agent_report(at(5), CallId(1), &first, report(RUNNING));
    assert_eq!(
        e.poll_output(),
        Some(Output::Delivered {
            call: CallId(1),
            result: Err(Fault::Forbidden)
        })
    );
    e.agent_report(at(5), CallId(2), &second, report(RUNNING));
    assert!(matches!(
        e.poll_output(),
        Some(Output::Notify {
            call: CallId(2),
            ..
        })
    ));
    assert_eq!(e.poll_output(), None);
    e.feedback_sent(CallId(2), Ok(()));
    assert_eq!(
        e.poll_output(),
        Some(Output::Delivered {
            call: CallId(2),
            result: Ok(())
        })
    );
    notify(&mut task, 2, &update(1, 1)).unwrap();
    assert!(e.agent_disconnected(at(6), &second).is_some());
    assert!(e.agent_for(&id, KIND).is_none());
    assert_eq!(task.task(key()).unwrap().state, RUNNING);
    Ok(())
}
