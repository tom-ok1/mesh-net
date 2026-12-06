//! A subscriber that captures what `tracing` emits: each span with
//! its name, target, fields, parent and whether it closed, and each event with its
//! level, target, fields and span. A test installs it as its thread's default. The
//! tests of messaging-runtime and of coordination-node share this module, the latter
//! by `#[path]`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Event as TraceEvent, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::{LookupSpan, Registry};

/// The place of a span in [`Seen::spans`], kept in the span's extensions: the
/// registry reuses the ids of closed spans.
#[derive(Debug, Clone, Copy)]
struct Seq(usize);

/// One span as the subscriber saw it.
#[derive(Debug, Clone)]
pub(crate) struct SpanSeen {
    pub(crate) name: &'static str,
    pub(crate) target: &'static str,
    pub(crate) fields: BTreeMap<String, String>,
    pub(crate) parent: Option<usize>,
    pub(crate) closed: bool,
}

impl SpanSeen {
    pub(crate) fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }
}

/// One event as the subscriber saw it, in the span it was in.
#[derive(Debug, Clone)]
pub(crate) struct EventSeen {
    pub(crate) level: Level,
    pub(crate) target: &'static str,
    pub(crate) fields: BTreeMap<String, String>,
    pub(crate) span: Option<usize>,
}

impl EventSeen {
    pub(crate) fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(String::as_str)
    }

    pub(crate) fn message(&self) -> &str {
        self.field("message").unwrap_or("")
    }
}

/// Everything captured so far, spans in the order they opened.
#[derive(Debug, Clone, Default)]
pub(crate) struct Seen {
    pub(crate) spans: Vec<SpanSeen>,
    pub(crate) events: Vec<EventSeen>,
}

impl Seen {
    /// The target of every span and event captured, each once.
    pub(crate) fn targets(&self) -> BTreeSet<&'static str> {
        self.spans
            .iter()
            .map(|span| span.target)
            .chain(self.events.iter().map(|event| event.target))
            .collect()
    }

    pub(crate) fn spans_named<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Iterator<Item = (usize, &'a SpanSeen)> {
        self.spans
            .iter()
            .enumerate()
            .filter(move |(_, span)| span.name == name)
    }

    pub(crate) fn events_saying<'a>(
        &'a self,
        message: &'a str,
    ) -> impl Iterator<Item = &'a EventSeen> {
        self.events.iter().filter(move |e| e.message() == message)
    }

    /// The nearest span named `name` among `at` and its ancestors.
    pub(crate) fn ancestor_named(&self, mut at: Option<usize>, name: &str) -> Option<usize> {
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
pub(crate) struct Capture(Arc<Mutex<Seen>>);

impl Capture {
    /// A new capture, the subscriber of this thread until the guard drops.
    pub(crate) fn install() -> (Self, DefaultGuard) {
        let capture = Self::default();
        let guard = tracing::subscriber::set_default(Registry::default().with(capture.clone()));
        (capture, guard)
    }

    pub(crate) fn seen(&self) -> Seen {
        self.0.lock().map(|seen| seen.clone()).unwrap_or_default()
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

impl<S> Layer<S> for Capture
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let parent = span
            .parent()
            .and_then(|p| p.extensions().get::<Seq>().map(|seq| seq.0));
        let mut fields = BTreeMap::new();
        attrs.record(&mut Fields(&mut fields));
        let Ok(mut seen) = self.0.lock() else {
            return;
        };
        let seq = Seq(seen.spans.len());
        seen.spans.push(SpanSeen {
            name: attrs.metadata().name(),
            target: attrs.metadata().target(),
            fields,
            parent,
            closed: false,
        });
        drop(seen);
        span.extensions_mut().insert(seq);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(Seq(at)) = ctx
            .span(id)
            .and_then(|span| span.extensions().get::<Seq>().copied())
        else {
            return;
        };
        if let Ok(mut seen) = self.0.lock()
            && let Some(span) = seen.spans.get_mut(at)
        {
            values.record(&mut Fields(&mut span.fields));
        }
    }

    fn on_event(&self, event: &TraceEvent<'_>, ctx: Context<'_, S>) {
        let span = ctx
            .event_span(event)
            .and_then(|span| span.extensions().get::<Seq>().map(|seq| seq.0));
        let mut fields = BTreeMap::new();
        event.record(&mut Fields(&mut fields));
        if let Ok(mut seen) = self.0.lock() {
            seen.events.push(EventSeen {
                level: *event.metadata().level(),
                target: event.metadata().target(),
                fields,
                span,
            });
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(Seq(at)) = ctx
            .span(&id)
            .and_then(|span| span.extensions().get::<Seq>().copied())
        else {
            return;
        };
        if let Ok(mut seen) = self.0.lock()
            && let Some(span) = seen.spans.get_mut(at)
        {
            span.closed = true;
        }
    }
}
