//! Rows judged from the logs of a run: T1 over the views a node reported, T10 over
//! what each engine handed its mesh node. A judge's error names what it saw; the
//! caller adds the seed and the topology.

use coordination_proto::wire::Message;
use coordination_proto::{Event, Purpose, TaskId, TaskState, TaskView};
use coordination_sim::{CoordinationSim, SentKind};

use crate::common::{R, requests_of};

fn ensure(ok: bool, what: &str) -> R {
    if ok { Ok(()) } else { Err(what.to_owned()) }
}

/// Every view of task `id` node `i`'s engine reported, in order.
pub(crate) fn views(sim: &CoordinationSim, i: usize, id: TaskId) -> Vec<TaskView> {
    sim.events(i)
        .iter()
        .filter_map(|e| match e {
            Event::TaskChanged(v) if v.id == id => Some(v.clone()),
            _ => None,
        })
        .collect()
}

/// How many notifications node `i`'s engine handed its mesh node for task `id`.
pub(crate) fn notifications_of(sim: &CoordinationSim, i: usize, id: TaskId) -> usize {
    sim.sent(i)
        .iter()
        .filter(|s| {
            s.kind == SentKind::Notification
                && s.message.as_ref().and_then(Message::task) == Some(id)
        })
        .count()
}

/// How many times the owner's agent changed task `id` into or within RUNNING: each
/// change of state or detail its engine reported, not the mark of a cancel.
fn running_changes(sim: &CoordinationSim, owner: usize, id: TaskId) -> usize {
    let mut last: Option<(TaskState, Vec<u8>)> = None;
    let mut changes = 0;
    for view in views(sim, owner, id) {
        let now = (view.state, view.detail.clone());
        if view.state == TaskState::Running && last.as_ref() != Some(&now) {
            changes += 1;
        }
        last = Some(now);
    }
    changes
}

/// T10: from the logs of what each engine handed its mesh node: the
/// author sent one Create request, at most one Cancel request and nothing else for
/// the task; the owner one notification per change while RUNNING, one DONE request
/// if it ended (none otherwise) and nothing else.
pub(crate) fn within_budget(
    sim: &CoordinationSim,
    author: usize,
    owner: usize,
    id: TaskId,
    ended: bool,
) -> R {
    let creates = requests_of(sim, author, id, Purpose::Create);
    let cancels = requests_of(sim, author, id, Purpose::Cancel);
    let dones = requests_of(sim, owner, id, Purpose::Done);
    let notified = notifications_of(sim, owner, id);
    let changes = running_changes(sim, owner, id);
    ensure(creates == 1, &format!("{creates} Create requests"))?;
    ensure(cancels <= 1, &format!("{cancels} Cancel requests"))?;
    ensure(
        dones == usize::from(ended),
        &format!("{dones} DONE requests, ended {ended}"),
    )?;
    ensure(
        notified == changes,
        &format!("{notified} notifications for {changes} changes"),
    )?;
    ensure(
        notifications_of(sim, author, id) == 0
            && requests_of(sim, author, id, Purpose::Done) == 0
            && requests_of(sim, owner, id, Purpose::Create) == 0
            && requests_of(sim, owner, id, Purpose::Cancel) == 0,
        "a node sent what its role does not send",
    )
}

/// T1: a state that never moves back and nothing after DONE.
pub(crate) fn never_backwards(views: &[TaskView]) -> R {
    let rank = |s: TaskState| match s {
        TaskState::Pending => 0,
        TaskState::Running => 1,
        TaskState::Done(_) => 2,
    };
    for pair in views.windows(2) {
        let [first, second] = pair else {
            continue;
        };
        ensure(
            rank(second.state) >= rank(first.state),
            &format!(
                "state moved back: {:?} then {:?}",
                first.state, second.state
            ),
        )?;
        ensure(
            !first.state.is_done(),
            &format!("changed after DONE: {first:?} then {second:?}"),
        )?;
    }
    Ok(())
}
