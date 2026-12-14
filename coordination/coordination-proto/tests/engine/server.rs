use coordination_proto::{
    Cause, Engine, Outcome, Output, ServerEvent, ServerId, TaskState, UpdateError,
};

use crate::common::*;

fn server_events(out: &[Output]) -> Vec<(ServerId, ServerEvent)> {
    out.iter()
        .filter_map(|o| match o {
            Output::Server { server, event } => Some((server.clone(), event.clone())),
            _ => None,
        })
        .collect()
}

fn relay_published(now: u64, from: &[Output], to: &mut Engine) {
    for o in from {
        if let Output::Publish { topic, payload } = o {
            to.handle_published(at(now), node(2), topic, payload);
        }
    }
}

#[test]
fn a_replacement_server_gets_pending_work_and_only_its_updates_count() -> TestResult {
    let mut p = Pair::new()?;
    let entity = eid("e")?;
    let old = p
        .owner
        .server_opened(at(0), entity.clone(), vec![KIND])
        .ok_or("first registration failed")?;
    assert!(server_events(&outputs(&mut p.owner)).is_empty());

    let (id, create) = p.create(0, 30_000)?;
    let (response, out) = p.deliver(1, &create, 29_999);
    p.answer(1, &create, &response);
    let pending = p.owner.task(&id).ok_or("task never arrived")?;
    assert_eq!(
        server_events(&out),
        vec![(old.clone(), ServerEvent::Offered(pending.clone()))]
    );
    assert!(offered(&out).is_empty());

    p.owner.server_closed(at(2), &old);
    let out = outputs(&mut p.owner);
    assert_eq!(offered(&out), vec![pending.clone()]);
    relay_published(2, &out, &mut p.author);
    let record = p.author.entity(at(2), &entity).ok_or("entity vanished")?;
    assert!(record.entity.accepts.is_empty());

    let new = p
        .owner
        .server_opened(at(3), entity, vec![KIND])
        .ok_or("replacement registration failed")?;
    assert_ne!(new, old);
    let out = outputs(&mut p.owner);
    assert_eq!(
        server_events(&out),
        vec![(new.clone(), ServerEvent::Offered(pending))]
    );

    p.owner.server_closed(at(4), &old);
    assert!(outputs(&mut p.owner).is_empty());
    assert_eq!(
        p.owner
            .server_update(at(4), &old, id, TaskState::Running, Vec::new()),
        Err(UpdateError::UnknownTask)
    );
    assert_eq!(p.owner.task(&id).map(|t| t.state), Some(TaskState::Pending));

    p.owner
        .server_update(at(5), &new, id, TaskState::Running, Vec::new())?;
    p.relay_from_owner(5);
    assert_eq!(
        p.author.task(&id).map(|t| t.state),
        Some(TaskState::Running)
    );

    p.owner.server_closed(at(6), &new);
    let out = outputs(&mut p.owner);
    assert!(offered(&out).is_empty());
    for (_, channel, payload) in notifications(&out) {
        p.author
            .handle_notification(at(6), node(2), Some(channel), &payload);
    }
    for req in requests(&out) {
        let response = p.author.handle_request(
            at(6),
            node(2),
            Some(req.channel),
            req.deadline,
            &req.payload,
        );
        p.owner.handle_answered(at(6), req.id(), Some(&response));
    }
    assert_eq!(
        p.author.task(&id).map(|t| t.state),
        Some(TaskState::Done(Outcome::Failed(Cause::Agent)))
    );
    Ok(())
}
