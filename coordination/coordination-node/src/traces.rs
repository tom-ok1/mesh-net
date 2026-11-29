use std::collections::{BTreeMap, BTreeSet};

use coordination_proto::{
    Cause, Engine, EntityId, EntityRecord, Event, Outcome, Purpose, RequestTag, TaskId, TaskState,
    TaskView,
};
use model::{NodeId, RequestError, RequestId};
use tracing::{Span, debug, info, info_span, warn};

struct Traced {
    span: Option<Span>,
    state: Option<TaskState>,
    cancel_requested: bool,
    lost: bool,
}

pub(crate) struct Traces {
    node: NodeId,
    coordination: Span,
    tasks: BTreeMap<TaskId, Traced>,
    touched: BTreeSet<TaskId>,
}

impl Traces {
    pub(crate) fn new(node: NodeId) -> Self {
        Self {
            node,
            coordination: info_span!("coordination", node = %node),
            tasks: BTreeMap::new(),
            touched: BTreeSet::new(),
        }
    }

    pub(crate) fn coordination(&self) -> Span {
        self.coordination.clone()
    }

    pub(crate) fn span_of(&mut self, id: TaskId, engine: &Engine) -> Span {
        self.touched.insert(id);
        if let Some(Traced {
            span: Some(span), ..
        }) = self.tasks.get(&id)
        {
            return span.clone();
        }
        engine
            .task(&id)
            .map_or_else(Span::current, |view| self.span_for(&view))
    }

    fn span_for(&mut self, view: &TaskView) -> Span {
        self.touched.insert(view.id);
        let traced = self.tasks.entry(view.id).or_insert(Traced {
            span: None,
            state: None,
            cancel_requested: false,
            lost: false,
        });
        traced
            .span
            .get_or_insert_with(|| {
                info_span!(
                    parent: &self.coordination,
                    "task",
                    task = %view.id,
                    kind = view.kind.as_raw(),
                    author = %view.author,
                    owner = %view.owner,
                    assignee = %view.assignee,
                )
            })
            .clone()
    }

    pub(crate) fn request_made(&self, span: &Span, tag: RequestTag, request: RequestId) {
        debug!(
            parent: span,
            src = %self.node,
            request = request.as_raw(),
            purpose = purpose(tag.purpose),
            "task request made"
        );
    }

    pub(crate) fn request_refused(span: &Span, tag: RequestTag, error: &RequestError) {
        warn!(
            parent: span,
            purpose = purpose(tag.purpose),
            error = %error,
            "task request refused"
        );
    }

    pub(crate) fn closing(&mut self, id: TaskId) {
        self.touched.insert(id);
    }

    pub(crate) fn undecodable(bodies: &[(EntityId, NodeId)]) {
        for (entity, origin) in bodies {
            warn!(entity = %entity, origin = %origin, "entity body undecodable");
        }
    }

    pub(crate) fn event(&mut self, event: &Event) {
        match event {
            Event::EntityChanged(record) => self.entity(record),
            Event::EntityExpired { id, owner } => {
                debug!(entity = %id, origin = %owner, "entity expired");
            }
            Event::TaskChanged(view) => self.changed(view),
            Event::TaskOffered(view) => {
                let span = self.span_for(view);
                info!(parent: &span, len = view.spec.len(), "task offered");
            }
            Event::TaskCancelRequested(_) => {}
            Event::TaskLost(view) => {
                let span = self.span_for(view);
                if let Some(traced) = self.tasks.get_mut(&view.id) {
                    traced.lost = true;
                }
                warn!(parent: &span, "task lost");
            }
        }
    }

    pub(crate) fn settle(&mut self, engine: &Engine) {
        while let Some(id) = self.touched.pop_first() {
            match engine.task(&id) {
                Some(view) if !view.state.is_done() => {
                    if view.lost
                        && let Some(traced) = self.tasks.get_mut(&id)
                    {
                        traced.span = None;
                    }
                }
                _ => {
                    self.tasks.remove(&id);
                }
            }
        }
    }

    fn entity(&self, record: &EntityRecord) {
        let entity = &record.entity;
        if record.owner == self.node {
            debug!(
                entity = %record.id,
                version = entity.version,
                origin = %record.owner,
                live = entity.live,
                len = entity.body.len(),
                "entity published"
            );
        } else {
            debug!(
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
        let Some(traced) = self.tasks.get_mut(&view.id) else {
            return;
        };
        let mut said = false;
        if traced.lost && !view.lost {
            traced.lost = false;
            said = true;
            info!(parent: &span, "task found");
        }
        if traced.state != Some(view.state) {
            traced.state = Some(view.state);
            said = true;
            let (state, outcome, cause) = names(view.state);
            info!(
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
            info!(parent: &span, "task cancel requested");
        }
        if !said {
            debug!(parent: &span, len = view.detail.len(), "task detail changed");
        }
    }
}

fn purpose(purpose: Purpose) -> &'static str {
    match purpose {
        Purpose::Create => "create",
        Purpose::Cancel => "cancel",
        Purpose::Done => "done",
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
                Cause::Agent => "agent",
                Cause::Expired => "expired",
                Cause::KindNotAccepted => "kind-not-accepted",
                Cause::SpecUndecodable => "spec-undecodable",
            }),
        ),
    }
}
