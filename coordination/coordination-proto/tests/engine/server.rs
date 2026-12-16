use crate::common::*;

#[test]
fn a_replacement_server_gets_pending_work_and_only_its_updates_count() -> TestResult {
    let mut e = owner()?;
    let mut task = pending()?;
    let id = eid("e")?;
    let first = e
        .server_opened(at(0), id.clone(), vec![KIND])
        .ok_or("missing server")?;
    assert_eq!(e.task_server(&id, KIND), Some(&first));
    assert!(e.server_opened(at(1), id.clone(), vec![KIND]).is_none());
    e.server_closed(at(2), &first);
    assert!(e.task_server(&id, KIND).is_none());
    let mut author = engine(1)?;
    for (topic, bytes) in published(&mut e) {
        author.handle_published(at(2), node(2), &topic, &bytes);
    }
    assert!(author.entity(at(2), &id).unwrap().entity.accepts.is_empty());
    let second = e
        .server_opened(at(3), id.clone(), vec![KIND])
        .ok_or("missing replacement")?;
    assert_ne!(first, second);
    e.server_closed(at(4), &first);
    assert!(outputs(&mut e).is_empty());
    assert_eq!(e.task_server(&id, KIND), Some(&second));
    assert!(
        e.task_server(&id, coordination_proto::TaskKind::named("other"))
            .is_none()
    );
    assert_eq!(
        task.view().unwrap().state,
        coordination_proto::TaskState::Pending
    );
    task.update(RUNNING, vec![])?;
    e.server_closed(at(5), &second);
    assert!(e.task_server(&id, KIND).is_none());
    assert_eq!(read(&task)?.view().unwrap().state, RUNNING);
    Ok(())
}
