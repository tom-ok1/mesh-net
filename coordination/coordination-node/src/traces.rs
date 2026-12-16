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
    offered: bool,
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
            RequestTrace::Existing { key, purpose } => (self.open_span(key), purpose),
            RequestTrace::List => (Span::current(), "list"),
        }
    }

    fn request_span(
        &mut self,
        id: TaskId,
        kind: TaskKind,
        author: NodeId,
        owner: NodeId,
        assignee: &EntityId,
    ) -> Span {
        self.tasks
            .entry(TaskKey { owner, id })
            .or_insert_with(|| Traced {
                span: info_span!(
                    target: TARGET,
                    parent: &self.coordination,
                    "task",
                    task = %id,
                    kind = kind.as_raw(),
                    author = %author,
                    owner = %owner,
                    assignee = %assignee,
                ),
                state: None,
                cancel_requested: false,
                offered: false,
            })
            .span
            .clone()
    }

    fn span_for(&mut self, view: &TaskView) -> Span {
        self.request_span(view.id, view.kind, view.author, view.owner, &view.assignee)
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
        if let Some(task) = self.tasks.get(&id) {
            warn!(target: TARGET, parent: &task.span, "task request failed");
            if task.state.is_none() {
                self.tasks.remove(&id);
            }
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

    pub(crate) fn offered(&mut self, view: &TaskView) {
        let span = self.span_for(view);
        if let Some(traced) = self.tasks.get_mut(&view.key())
            && !traced.offered
        {
            traced.offered = true;
            info!(target: TARGET, parent: &span, len = view.spec.len(), "task offered");
        }
    }

    pub(crate) fn event(&mut self, event: &Event) {
        match event {
            Event::EntityChanged(record) => self.entity(record),
            Event::EntityExpired { id, owner } => {
                debug!(target: TARGET, entity = %id, origin = %owner, "entity expired");
            }
            Event::TaskChanged(view) => self.changed(view),
            Event::TaskCancelRequested(_) => {}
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
        let span = self.span_for(view);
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
                Cause::RecoveryFailed => "recovery-failed",
                Cause::SpecUndecodable => "spec-undecodable",
            }),
        ),
    }
}
