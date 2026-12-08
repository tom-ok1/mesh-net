use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use api_grpc::mesh::admin::v1 as pb;
use pb::log_event::Event as Logged;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_core::Interest;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime as _, SystemTime};
use tracing_subscriber::layer::{Context, Filter, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::Failure;

pub const KEPT: usize = 1024;

pub const QUEUED: usize = 1024;

const CARRIERS: [&str; 5] = ["h2", "hyper", "hyper_util", "tonic", "tower"];

#[derive(Debug, Clone, Default)]
pub struct Tap {
    shared: Arc<Shared>,
}

#[derive(Debug, Default)]
struct Shared {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    kept: VecDeque<Kept>,
    streams: Vec<Arc<Stream>>,
}

#[derive(Debug)]
struct Kept {
    level: Level,
    record: Arc<pb::LogRecord>,
}

#[derive(Debug)]
struct Stream {
    filter: Targets,
    most_detailed: LevelFilter,
    queue: mpsc::Sender<Queued>,
    missed: AtomicU64,
}

#[derive(Debug)]
struct Queued {
    missed: u64,
    record: Arc<pb::LogRecord>,
}

#[derive(Debug)]
pub struct Watch {
    shared: Arc<Shared>,
    stream: Arc<Stream>,
    receiver: mpsc::Receiver<Queued>,
    replay: Vec<Arc<pb::LogRecord>>,
    held: Option<Arc<pb::LogRecord>>,
}

impl Tap {
    #[must_use]
    pub fn layer<S>(&self) -> impl Layer<S> + use<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        Recorder {
            shared: Arc::clone(&self.shared),
        }
        .with_filter(Wanted {
            shared: Arc::clone(&self.shared),
        })
    }

    pub fn watch(&self, filter: &str, recent: usize) -> Result<Watch, Failure> {
        let filter = parse(filter)?;
        let most_detailed = filter
            .iter()
            .map(|(_, level)| level)
            .chain(filter.default_level())
            .max()
            .unwrap_or(LevelFilter::OFF);
        let (queue, receiver) = mpsc::channel(QUEUED);
        let stream = Arc::new(Stream {
            filter,
            most_detailed,
            queue,
            missed: AtomicU64::new(0),
        });
        let replay = {
            let mut state = self.shared.state();
            let newest_first = state
                .kept
                .iter()
                .rev()
                .filter(|kept| stream.matches(&kept.record.target, kept.level))
                .take(recent)
                .map(|kept| Arc::clone(&kept.record))
                .collect();
            state.streams.push(Arc::clone(&stream));
            newest_first
        };
        tracing_core::callsite::rebuild_interest_cache();
        Ok(Watch {
            shared: Arc::clone(&self.shared),
            stream,
            receiver,
            replay,
            held: None,
        })
    }
}

impl Watch {
    pub async fn next(&mut self) -> Option<pb::LogEvent> {
        if let Some(record) = self.replay.pop().or_else(|| self.held.take()) {
            return Some(logged(&record));
        }
        let queued = match self.receiver.try_recv() {
            Ok(queued) => queued,
            Err(TryRecvError::Empty) => {
                let missed = self.stream.missed.swap(0, Ordering::Relaxed);
                if missed > 0 {
                    return Some(skipped(missed));
                }
                self.receiver.recv().await?
            }
            Err(TryRecvError::Disconnected) => return None,
        };
        if queued.missed > 0 {
            self.held = Some(queued.record);
            return Some(skipped(queued.missed));
        }
        Some(logged(&queued.record))
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.shared
            .state()
            .streams
            .retain(|stream| !Arc::ptr_eq(stream, &self.stream));
        tracing_core::callsite::rebuild_interest_cache();
    }
}

fn logged(record: &pb::LogRecord) -> pb::LogEvent {
    pb::LogEvent {
        event: Some(Logged::Record(record.clone())),
    }
}

fn skipped(count: u64) -> pb::LogEvent {
    pb::LogEvent {
        event: Some(Logged::Skipped(pb::Skipped { count })),
    }
}

fn parse(text: &str) -> Result<Targets, Failure> {
    let directives: Vec<&str> = text
        .split(',')
        .map(str::trim)
        .filter(|directive| !directive.is_empty())
        .collect();
    if directives.is_empty() {
        return Ok(Targets::new().with_default(LevelFilter::INFO));
    }
    for directive in &directives {
        if directive.contains(['[', ']', '{', '}']) {
            return Err(Failure::new(format!(
                "the directive {directive:?} names a span or a field: WatchLog filters by target and level only"
            )));
        }
        if directive.starts_with('=') {
            return Err(Failure::new(format!(
                "the directive {directive:?} names no target before ="
            )));
        }
        let targets = directive.parse::<Targets>().map_err(|e| {
            Failure::new(format!(
                "the directive {directive:?} is not target=level, a level or a target: {e}"
            ))
        })?;
        if let Some((target, _)) = targets.iter().find(|(target, _)| carries(target)) {
            return Err(Failure::new(format!(
                "the directive {directive:?} names {target}, of the gRPC stack that carries the stream: \
                 no stream watches its own transport"
            )));
        }
    }
    directives
        .join(",")
        .parse()
        .map_err(|e| Failure::new(format!("the filter {text:?} does not parse: {e}")))
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wants(&self, metadata: &Metadata<'_>) -> bool {
        !carries(metadata.target())
            && (keeps(*metadata.level())
                || self
                    .state()
                    .streams
                    .iter()
                    .any(|stream| stream.matches(metadata.target(), *metadata.level())))
    }

    fn most_detailed(&self) -> LevelFilter {
        self.state()
            .streams
            .iter()
            .map(|stream| stream.most_detailed)
            .fold(LevelFilter::INFO, Ord::max)
    }

    fn deliver(&self, level: Level, record: pb::LogRecord) {
        let record = Arc::new(record);
        let mut state = self.state();
        if keeps(level) {
            if state.kept.len() >= KEPT {
                state.kept.pop_front();
            }
            state.kept.push_back(Kept {
                level,
                record: Arc::clone(&record),
            });
        }
        for stream in &state.streams {
            if stream.matches(&record.target, level) {
                stream.offer(&record);
            }
        }
    }
}

fn keeps(level: Level) -> bool {
    level <= Level::INFO
}

fn carries(target: &str) -> bool {
    CARRIERS.iter().any(|krate| {
        target
            .strip_prefix(krate)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
    })
}

impl Stream {
    fn matches(&self, target: &str, level: Level) -> bool {
        self.filter.would_enable(target, &level)
    }

    fn offer(&self, record: &Arc<pb::LogRecord>) {
        let missed = self.missed.swap(0, Ordering::Relaxed);
        let queued = Queued {
            missed,
            record: Arc::clone(record),
        };
        if let Err(TrySendError::Full(_)) = self.queue.try_send(queued) {
            self.missed
                .fetch_add(missed.saturating_add(1), Ordering::Relaxed);
        }
    }
}

struct Wanted {
    shared: Arc<Shared>,
}

impl<S> Filter<S> for Wanted {
    fn enabled(&self, metadata: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        self.shared.wants(metadata)
    }

    fn callsite_enabled(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.shared.wants(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(self.shared.most_detailed())
    }
}

struct Recorder {
    shared: Arc<Shared>,
}

impl<S> Layer<S> for Recorder
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, cx: Context<'_, S>) {
        let mut recorded = Recorded::default();
        attributes.record(&mut recorded);
        if let Some(span) = cx.span(id) {
            drop(span.extensions_mut().replace(recorded));
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, cx: Context<'_, S>) {
        if let Some(span) = cx.span(id)
            && let Some(recorded) = span.extensions_mut().get_mut::<Recorded>()
        {
            values.record(recorded);
        }
    }

    fn on_event(&self, event: &Event<'_>, cx: Context<'_, S>) {
        let metadata = event.metadata();
        let mut recorded = Recorded::default();
        event.record(&mut recorded);
        let spans = cx
            .event_scope(event)
            .map(|scope| {
                scope
                    .from_root()
                    .map(|span| pb::LogSpan {
                        target: span.metadata().target().to_owned(),
                        name: span.name().to_owned(),
                        fields: span
                            .extensions()
                            .get::<Recorded>()
                            .map(|recorded| recorded.fields.clone())
                            .unwrap_or_default(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let mut time = String::new();
        let _ = SystemTime.format_time(&mut Writer::new(&mut time));
        self.shared.deliver(
            *metadata.level(),
            pb::LogRecord {
                time,
                level: level(*metadata.level()).into(),
                target: metadata.target().to_owned(),
                name: recorded.message,
                fields: recorded.fields,
                spans,
            },
        );
    }
}

fn level(level: Level) -> pb::LogLevel {
    match level {
        Level::TRACE => pb::LogLevel::Trace,
        Level::DEBUG => pb::LogLevel::Debug,
        Level::INFO => pb::LogLevel::Info,
        Level::WARN => pb::LogLevel::Warn,
        _ => pb::LogLevel::Error,
    }
}

#[derive(Debug, Default)]
struct Recorded {
    message: String,
    fields: Vec<pb::LogField>,
}

impl Recorded {
    fn put(&mut self, field: &Field, value: String) {
        if field.name() == "message" {
            self.message = value;
            return;
        }
        match self
            .fields
            .iter_mut()
            .find(|held| held.name == field.name())
        {
            Some(held) => held.value = value,
            None => self.fields.push(pb::LogField {
                name: field.name().to_owned(),
                value,
            }),
        }
    }
}

impl Visit for Recorded {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.put(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, value.to_owned());
    }
}
