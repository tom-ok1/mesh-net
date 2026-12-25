use std::collections::BTreeMap;

use coordination_proto::{
    Cause, Delivery, Diagnostic, EntityDrop, EntityId, EntityRecord, Event, Outcome, RequestTrace,
    TaskId, TaskKey, TaskKind, TaskState, TaskView,
};
use model::{NodeId, RequestId};
use tracing::{Span, debug, info, info_span, warn};

use crate::TARGET;

struct Traced {
    span: Span,
    state: Option<TaskState>,
    cancel_requested: bool,
}

pub(crate) struct Traces {
    node: NodeId,
    coordination: Span,
    tasks: BTreeMap<TaskKey, Traced>,
}

impl Traces {
    pub(crate) fn new(node: NodeId) -> Self {
        Self {
            node,
            coordination: info_span!(target: TARGET, "coordination", node = %node),
            tasks: BTreeMap::new(),
        }
    }

    pub(crate) fn coordination(&self) -> Span {
        self.coordination.clone()
    }

    pub(crate) fn outgoing(&mut self, trace: &RequestTrace) -> (Span, &'static str) {
        match trace {
            RequestTrace::Create { key, kind, entity } => (
                self.request_span(key.id, *kind, self.node, key.owner, entity),
                "create",
            ),
            RequestTrace::Existing { key, purpose } => {
                let span = self.tasks.get(key).map_or_else(
                    || info_span!(target: TARGET, parent: &self.coordination, "delivery", task = %key.id),
                    |traced| traced.span.clone(),
                );
                (span, purpose)
            }
        }
    }

    fn task_span(
        &self,
        id: TaskId,
        kind: TaskKind,
        author: NodeId,
        owner: NodeId,
        assignee: &EntityId,
    ) -> Span {
        info_span!(
            target: TARGET,
            parent: &self.coordination,
            "task",
            task = %id,
            kind = kind.as_raw(),
            author = %author,
            owner = %owner,
            assignee = %assignee,
        )
    }

    fn request_span(
        &mut self,
        id: TaskId,
        kind: TaskKind,
        author: NodeId,
        owner: NodeId,
        assignee: &EntityId,
    ) -> Span {
        let span = self.task_span(id, kind, author, owner, assignee);
        self.tasks.insert(
            TaskKey { owner, id },
            Traced {
                span: span.clone(),
                state: None,
                cancel_requested: false,
            },
        );
        span
    }

    pub(crate) fn request_made(&self, span: &Span, purpose: &'static str, request: RequestId) {
        debug!(
            target: TARGET,
            parent: span,
            src = %self.node,
            request = request.as_raw(),
            purpose,
            "task request made"
        );
    }

    pub(crate) fn failed(&mut self, id: TaskKey) {
        if let Some(task) = self.tasks.remove(&id) {
            warn!(target: TARGET, parent: &task.span, "task request failed");
        }
    }

    pub(crate) fn status_dropped(&self, id: TaskKey, src: NodeId, reason: &'static str) {
        warn!(target: TARGET, parent: &self.open_span(&id), task = %id.id, src = %src, reason, "status dropped");
    }

    pub(crate) fn diagnostic(diagnostic: &Diagnostic) {
        match diagnostic {
            Diagnostic::EntityDropped {
                entity,
                origin,
                version,
                held,
                reason,
            } => warn!(
                target: TARGET,
                entity = %entity,
                origin = %origin,
                version,
                held_version = held,
                reason = entity_drop(*reason),
                "entity dropped"
            ),
            Diagnostic::Unsubscribed { entity, origin } => warn!(
                target: TARGET,
                entity = %entity,
                origin = %origin,
                reason = "unsubscribed",
                "entity dropped"
            ),
            Diagnostic::NoRoom { entity, origin } => warn!(
                target: TARGET,
                entity = %entity,
                origin = %origin,
                reason = "no-room",
                "entity dropped"
            ),
            Diagnostic::Undecodable {
                delivery: Delivery::Publish,
                src,
            } => warn!(
                target: TARGET,
                origin = %src,
                class = "publish",
                reason = "undecodable",
                "message dropped"
            ),
            Diagnostic::Undecodable {
                delivery: Delivery::Request,
                src,
            } => warn!(
                target: TARGET,
                src = %src,
                class = "request",
                reason = "undecodable",
                "message dropped"
            ),
            Diagnostic::Undecodable {
                delivery: Delivery::Notification,
                src,
            } => warn!(
                target: TARGET,
                src = %src,
                class = "notification",
                reason = "undecodable",
                "message dropped"
            ),
        }
    }

    fn open_span(&self, id: &TaskKey) -> Span {
        self.tasks
            .get(id)
            .map_or_else(Span::current, |traced| traced.span.clone())
    }

    pub(crate) fn undecodable(bodies: &[(EntityId, NodeId)]) {
        for (entity, origin) in bodies {
            warn!(target: TARGET, entity = %entity, origin = %origin, "entity body undecodable");
        }
    }

    pub(crate) fn offered(&self, view: &TaskView) {
        let span = if view.author == self.node {
            self.open_span(&view.key())
        } else {
            self.task_span(view.id, view.kind, view.author, view.owner, &view.assignee)
        };
        info!(target: TARGET, parent: &span, len = view.spec.len(), "task offered");
    }

    pub(crate) fn event(&mut self, event: &Event) {
        match event {
            Event::EntityChanged(record) => self.entity(record),
            Event::EntityExpired { id, owner } => {
                debug!(target: TARGET, entity = %id, origin = %owner, "entity expired");
            }
            Event::TaskChanged(view) | Event::TaskCancelRequested(view) => self.changed(view),
        }
    }

    fn entity(&self, record: &EntityRecord) {
        let entity = &record.entity;
        if record.owner == self.node {
            debug!(
                target: TARGET,
                entity = %record.id,
                version = entity.version,
                origin = %record.owner,
                live = entity.live,
                len = entity.body.len(),
                "entity published"
            );
        } else {
            debug!(
                target: TARGET,
                entity = %record.id,
                version = entity.version,
                origin = %record.owner,
                live = entity.live,
                len = entity.body.len(),
                "entity applied"
            );
        }
    }

    fn changed(&mut self, view: &TaskView) {
        let span = self.open_span(&view.key());
        let Some(traced) = self.tasks.get_mut(&view.key()) else {
            return;
        };
        let mut said = false;
        if traced.state != Some(view.state) {
            traced.state = Some(view.state);
            said = true;
            let (state, outcome, cause) = names(view.state);
            info!(
                target: TARGET,
                parent: &span,
                state,
                outcome,
                cause,
                len = view.detail.len(),
                "task state changed"
            );
        }
        if view.cancel_requested && !traced.cancel_requested {
            traced.cancel_requested = true;
            said = true;
            info!(target: TARGET, parent: &span, "task cancel requested");
        }
        if !said {
            debug!(target: TARGET, parent: &span, len = view.detail.len(), "task detail changed");
        }
        if view.state.is_done() {
            self.tasks.remove(&view.key());
        }
    }
}

fn entity_drop(reason: EntityDrop) -> &'static str {
    match reason {
        EntityDrop::NotNewer => "not-newer",
        EntityDrop::OwnedElsewhere => "owned-elsewhere",
    }
}

fn names(state: TaskState) -> (&'static str, Option<&'static str>, Option<&'static str>) {
    match state {
        TaskState::Pending => ("pending", None, None),
        TaskState::Running => ("running", None, None),
        TaskState::Done(Outcome::Ok) => ("done", Some("ok"), None),
        TaskState::Done(Outcome::Cancelled) => ("done", Some("cancelled"), None),
        TaskState::Done(Outcome::Failed(cause)) => (
            "done",
            Some("failed"),
            Some(match cause {
                Cause::Application => "application",
                Cause::Expired => "expired",
                Cause::KindNotAccepted => "kind-not-accepted",
                Cause::SpecUndecodable => "spec-undecodable",
            }),
        ),
    }
}
