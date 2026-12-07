use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_core::span::Current;

#[derive(Debug, Clone)]
pub struct SpanSeen {
    pub name: &'static str,
    pub target: &'static str,
    pub fields: BTreeMap<String, String>,
    pub parent: Option<usize>,
    pub closed: bool,
}

impl SpanSeen {
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

#[derive(Debug, Clone)]
pub struct EventSeen {
    pub level: Level,
    pub target: &'static str,
    pub fields: BTreeMap<String, String>,
    pub span: Option<usize>,
}

impl EventSeen {
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    #[must_use]
    pub fn message(&self) -> &str {
        self.field("message").unwrap_or("")
    }
}

#[derive(Debug, Clone, Default)]
pub struct Seen {
    pub spans: Vec<SpanSeen>,
    pub events: Vec<EventSeen>,
}

impl Seen {
    pub fn targets(&self) -> BTreeSet<&'static str> {
        self.spans
            .iter()
            .map(|span| span.target)
            .chain(self.events.iter().map(|event| event.target))
            .collect()
    }

    pub fn spans_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = (usize, &'a SpanSeen)> {
        self.spans
            .iter()
            .enumerate()
            .filter(move |(_, span)| span.name == name)
    }

    pub fn events_saying<'a>(&'a self, message: &'a str) -> impl Iterator<Item = &'a EventSeen> {
        self.events.iter().filter(move |e| e.message() == message)
    }

    #[must_use]
    pub fn ancestor_named(&self, mut at: Option<usize>, name: &str) -> Option<usize> {
        while let Some(i) = at {
            let span = self.spans.get(i)?;
            if span.name == name {
                return Some(i);
            }
            at = span.parent;
        }
        None
    }
}

#[derive(Debug, Clone, Default)]
pub struct Capture(Arc<Mutex<State>>);

#[derive(Debug, Default)]
struct State {
    seen: Seen,
    handles: Vec<Handles>,
    entered: Vec<(ThreadId, Vec<Entered>)>,
}

#[derive(Debug)]
struct Entered {
    at: usize,
    again: bool,
}

#[derive(Debug)]
struct Handles {
    metadata: &'static Metadata<'static>,
    count: usize,
}

impl Capture {
    #[must_use]
    pub fn install() -> (Self, DefaultGuard) {
        let capture = Self::default();
        let guard = tracing::subscriber::set_default(capture.clone());
        (capture, guard)
    }

    #[must_use]
    pub fn seen(&self) -> Seen {
        self.0
            .lock()
            .map(|state| state.seen.clone())
            .unwrap_or_default()
    }
}

fn id_of(at: usize) -> Id {
    let raw = u64::try_from(at)
        .ok()
        .and_then(|at| at.checked_add(1))
        .and_then(NonZeroU64::new)
        .unwrap_or(NonZeroU64::MAX);
    Id::from_non_zero_u64(raw)
}

fn at_of(id: &Id) -> Option<usize> {
    usize::try_from(id.into_u64().checked_sub(1)?).ok()
}

impl State {
    fn enter(&mut self, at: usize) {
        let here = thread::current().id();
        match self.entered.iter_mut().find(|(thread, _)| *thread == here) {
            Some((_, entered)) => {
                let again = entered.iter().any(|e| e.at == at);
                entered.push(Entered { at, again });
            }
            None => self
                .entered
                .push((here, vec![Entered { at, again: false }])),
        }
    }

    fn exit(&mut self, at: usize) {
        let here = thread::current().id();
        if let Some((_, entered)) = self.entered.iter_mut().find(|(thread, _)| *thread == here)
            && let Some(innermost) = entered.iter().rposition(|e| e.at == at)
        {
            entered.remove(innermost);
        }
    }

    fn current(&self) -> Option<usize> {
        let here = thread::current().id();
        self.entered
            .iter()
            .find(|(thread, _)| *thread == here)
            .and_then(|(_, entered)| entered.iter().rev().find(|e| !e.again))
            .map(|e| e.at)
    }

    fn within(&self, explicit: Option<&Id>, contextual: bool) -> Option<usize> {
        match explicit {
            Some(id) => at_of(id).filter(|at| *at < self.seen.spans.len()),
            None if contextual => self.current(),
            None => None,
        }
    }

    fn hold(&mut self, at: usize) {
        if let Some(handles) = self.handles.get_mut(at) {
            handles.count = handles.count.saturating_add(1);
        }
    }

    fn release(&mut self, at: usize) -> bool {
        let closed = self.drop_handle(at);
        let mut next = closed.then_some(at);
        while let Some(at) = next {
            next = self
                .parent_of(at)
                .filter(|parent| self.drop_handle(*parent));
        }
        closed
    }

    fn drop_handle(&mut self, at: usize) -> bool {
        let Some(handles) = self.handles.get_mut(at).filter(|h| h.count > 0) else {
            return false;
        };
        handles.count -= 1;
        if handles.count > 0 {
            return false;
        }
        if let Some(span) = self.seen.spans.get_mut(at) {
            span.closed = true;
        }
        true
    }

    fn parent_of(&self, at: usize) -> Option<usize> {
        self.seen.spans.get(at)?.parent
    }
}

struct Fields<'a>(&'a mut BTreeMap<String, String>);

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        let Ok(mut state) = self.0.lock() else {
            return id_of(usize::MAX);
        };
        let parent = state.within(attrs.parent(), attrs.is_contextual());
        if let Some(parent) = parent {
            state.hold(parent);
        }
        let at = state.seen.spans.len();
        state.seen.spans.push(SpanSeen {
            name: attrs.metadata().name(),
            target: attrs.metadata().target(),
            fields,
            parent,
            closed: false,
        });
        state.handles.push(Handles {
            metadata: attrs.metadata(),
            count: 1,
        });
        id_of(at)
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        if let Ok(mut state) = self.0.lock()
            && let Some(span) = at_of(span).and_then(|at| state.seen.spans.get_mut(at))
        {
            values.record(&mut Fields(&mut span.fields));
        }
    }

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        if let Ok(mut state) = self.0.lock() {
            let span = state.within(event.parent(), event.is_contextual());
            state.seen.events.push(EventSeen {
                level: *event.metadata().level(),
                target: event.metadata().target(),
                fields,
                span,
            });
        }
    }

    fn enter(&self, span: &Id) {
        if let (Ok(mut state), Some(at)) = (self.0.lock(), at_of(span)) {
            state.enter(at);
        }
    }

    fn exit(&self, span: &Id) {
        if let (Ok(mut state), Some(at)) = (self.0.lock(), at_of(span)) {
            state.exit(at);
        }
    }

    fn clone_span(&self, span: &Id) -> Id {
        if let (Ok(mut state), Some(at)) = (self.0.lock(), at_of(span)) {
            state.hold(at);
        }
        span.clone()
    }

    fn try_close(&self, span: Id) -> bool {
        match (self.0.lock(), at_of(&span)) {
            (Ok(mut state), Some(at)) => state.release(at),
            _ => false,
        }
    }

    fn current_span(&self) -> Current {
        let current = self.0.lock().ok().and_then(|state| {
            let at = state.current()?;
            Some((at, state.handles.get(at)?.metadata))
        });
        match current {
            Some((at, metadata)) => Current::new(id_of(at), metadata),
            None => Current::none(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Capture, Seen};
    use tracing::{info, info_span};

    fn span_of(seen: &Seen, message: &str) -> Option<&'static str> {
        let at = seen.events_saying(message).next()?.span?;
        Some(seen.spans.get(at)?.name)
    }

    #[test]
    fn a_span_entered_again_beneath_another_leaves_the_other_current() {
        let (capture, _guard) = Capture::install();
        let (a, b) = (info_span!("a"), info_span!("b"));
        a.in_scope(|| {
            b.in_scope(|| {
                a.in_scope(|| info!("inside again"));
                info!("back");
            });
            info!("out");
        });
        info!("outside");
        let seen = capture.seen();
        assert_eq!(span_of(&seen, "inside again"), Some("b"));
        assert_eq!(span_of(&seen, "back"), Some("b"));
        assert_eq!(span_of(&seen, "out"), Some("a"));
        assert_eq!(span_of(&seen, "outside"), None);
    }
}
