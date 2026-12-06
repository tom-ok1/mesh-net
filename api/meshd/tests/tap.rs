//! The tap: the layer of meshd's subscriber behind `WatchLog`. Each test installs,
//! on its own thread, a subscriber of the shape `meshd run` installs, a `fmt`
//! layer with a filter of its own (stderr's, here written to a buffer) and the
//! tap's layer, and emits under targets no other test names, so the tests of this
//! file may run side by side although tracing caches interest per callsite for the
//! whole process.

use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use api_grpc::mesh::v1 as pb;
use meshd::tap::{KEPT, QUEUED, Tap, Watch};
use pb::log_event::Event as Logged;
use tracing::Subscriber;
use tracing::level_filters::LevelFilter;
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt as _;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Captured {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap_or_else(PoisonError::into_inner)).into_owned()
    }
}

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Captured {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// A tap, what the stderr layer beside it wrote, and the subscriber, installed on
/// this thread until the guard drops.
struct Installed {
    tap: Tap,
    stderr: Captured,
    subscriber: Arc<dyn Subscriber + Send + Sync>,
    _guard: DefaultGuard,
}

fn installed() -> Installed {
    let tap = Tap::default();
    let stderr = Captured::default();
    let subscriber: Arc<dyn Subscriber + Send + Sync> = Arc::new(
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(stderr.clone())
                    .with_filter(EnvFilter::new("info")),
            )
            .with(tap.layer()),
    );
    let guard = tracing::subscriber::set_default(Arc::clone(&subscriber));
    Installed {
        tap,
        stderr,
        subscriber,
        _guard: guard,
    }
}

impl Installed {
    /// The most detailed level the subscriber may want: a callsite more detailed
    /// than the most any subscriber of the process wants is skipped at one
    /// comparison, before its interest is even read.
    fn most_detailed(&self) -> Option<LevelFilter> {
        self.subscriber.max_level_hint()
    }
}

/// A field value that counts how often the macro evaluated it.
fn counted(evaluations: &AtomicUsize) -> usize {
    evaluations.fetch_add(1, Ordering::SeqCst)
}

async fn next(watch: &mut Watch) -> TestResult<Option<pb::LogEvent>> {
    Ok(
        tokio::time::timeout(std::time::Duration::from_secs(5), watch.next())
            .await
            .map_err(|_| "no event within 5 s")?,
    )
}

async fn record(watch: &mut Watch) -> TestResult<pb::LogRecord> {
    match next(watch).await? {
        Some(pb::LogEvent {
            event: Some(Logged::Record(record)),
        }) => Ok(record),
        other => Err(format!("not a record: {other:?}").into()),
    }
}

async fn skipped(watch: &mut Watch) -> TestResult<u64> {
    match next(watch).await? {
        Some(pb::LogEvent {
            event: Some(Logged::Skipped(skipped)),
        }) => Ok(skipped.count),
        other => Err(format!("not a skip: {other:?}").into()),
    }
}

/// What `watch` holds now, without waiting for more.
async fn drained(watch: &mut Watch) -> Vec<pb::LogEvent> {
    let mut held = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(std::time::Duration::from_millis(50), watch.next()).await
    {
        held.push(event);
    }
    held
}

fn field<'a>(record: &'a pb::LogRecord, name: &str) -> Option<&'a str> {
    record
        .fields
        .iter()
        .find(|field| field.name == name)
        .map(|field| field.value.as_str())
}

#[tokio::test]
async fn with_no_stream_open_a_debug_callsite_is_not_evaluated_and_an_info_one_is() {
    let installed = installed();
    assert_eq!(installed.most_detailed(), Some(LevelFilter::INFO));
    let evaluations = AtomicUsize::new(0);
    for _ in 0..3 {
        tracing::debug!(target: "tap_idle", n = counted(&evaluations), "quiet");
    }
    assert_eq!(evaluations.load(Ordering::SeqCst), 0);
    assert!(!tracing::enabled!(target: "tap_idle", tracing::Level::DEBUG));
    tracing::info!(target: "tap_idle", n = counted(&evaluations), "heard");
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    let written = installed.stderr.text();
    assert!(written.contains("heard"), "{written}");
}

#[tokio::test]
async fn a_stream_gets_only_what_its_filter_matches_and_stderr_keeps_its_own_filter() {
    let Installed {
        tap,
        stderr,
        _guard,
        ..
    } = installed();
    let mut watch = tap.watch("tap_match=debug", 0).unwrap();
    let evaluations = AtomicUsize::new(0);
    tracing::debug!(target: "tap_match", n = counted(&evaluations), "wanted");
    tracing::trace!(target: "tap_match", n = counted(&evaluations), "too detailed");
    tracing::debug!(target: "tap_unmatched", n = counted(&evaluations), "elsewhere");
    tracing::debug!(target: "tap_match::inner", "inner");
    tracing::info!(target: "tap_unmatched", "other info");
    let got = record(&mut watch).await.unwrap();
    assert_eq!(
        (got.name.as_str(), got.target.as_str(), got.level()),
        ("wanted", "tap_match", pb::LogLevel::Debug)
    );
    assert_eq!(field(&got, "n"), Some("0"));
    assert_eq!(record(&mut watch).await.unwrap().name, "inner");
    assert!(drained(&mut watch).await.is_empty());
    assert_eq!(
        evaluations.load(Ordering::SeqCst),
        1,
        "a callsite no stream matches is not evaluated"
    );
    let written = stderr.text();
    assert!(
        !written.contains("wanted") && !written.contains("inner"),
        "{written}"
    );
    assert!(written.contains("other info"), "{written}");
}

fn emit_detach_probe(evaluations: &AtomicUsize) {
    tracing::debug!(target: "tap_detach", n = counted(evaluations), "probe");
}

#[tokio::test]
async fn dropping_the_stream_disables_its_callsites_again() {
    let installed = installed();
    let evaluations = AtomicUsize::new(0);
    emit_detach_probe(&evaluations);
    assert_eq!(evaluations.load(Ordering::SeqCst), 0);
    let mut watch = installed.tap.watch("tap_detach=debug", 0).unwrap();
    assert_eq!(installed.most_detailed(), Some(LevelFilter::DEBUG));
    emit_detach_probe(&evaluations);
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    assert_eq!(record(&mut watch).await.unwrap().name, "probe");
    drop(watch);
    assert_eq!(installed.most_detailed(), Some(LevelFilter::INFO));
    emit_detach_probe(&evaluations);
    emit_detach_probe(&evaluations);
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    assert!(!tracing::enabled!(target: "tap_detach", tracing::Level::DEBUG));
}

/// The test's thread both emits and reads, so an emitter that waited for room would
/// never return: every emit below returns while nothing reads.
#[tokio::test]
async fn a_stream_that_reads_too_slowly_is_told_where_and_how_many_events_it_missed() {
    let Installed { tap, _guard, .. } = installed();
    let mut watch = tap.watch("tap_slow=debug", 0).unwrap();
    let over = 100;
    for n in 0..QUEUED + over {
        tracing::debug!(target: "tap_slow", n, "burst");
    }
    assert_eq!(field(&record(&mut watch).await.unwrap(), "n"), Some("0"));
    tracing::debug!(target: "tap_slow", n = "after", "burst");
    for n in 1..QUEUED {
        assert_eq!(
            field(&record(&mut watch).await.unwrap(), "n"),
            Some(n.to_string().as_str())
        );
    }
    assert_eq!(
        skipped(&mut watch).await.unwrap(),
        u64::try_from(over).unwrap()
    );
    assert_eq!(
        field(&record(&mut watch).await.unwrap(), "n"),
        Some("after")
    );

    for n in 0..QUEUED + 3 {
        tracing::debug!(target: "tap_slow", n, "burst");
    }
    let held = drained(&mut watch).await;
    assert_eq!(held.len(), QUEUED + 1);
    assert_eq!(
        held.last(),
        Some(&pb::LogEvent {
            event: Some(Logged::Skipped(pb::Skipped { count: 3 }))
        }),
        "a skip at the end of what was queued is told without waiting for another event"
    );
}

#[tokio::test]
async fn the_node_keeps_its_last_events_at_info_and_above_and_recent_replays_those_the_filter_matches()
 {
    let Installed { tap, _guard, .. } = installed();
    let _debugging = tap.watch("tap_ring=debug", 0).unwrap();
    for n in 0..KEPT + 10 {
        tracing::info!(target: "tap_ring", n, "kept");
        tracing::debug!(target: "tap_ring", n, "not kept");
    }
    tracing::warn!(target: "tap_warned", "warned");

    let mut at_debug = tap.watch("tap_ring=debug", KEPT).unwrap();
    let below_info: Vec<_> = drained(&mut at_debug)
        .await
        .into_iter()
        .filter(|event| {
            !matches!(&event.event, Some(Logged::Record(record)) if record.level() == pb::LogLevel::Info)
        })
        .collect();
    assert!(
        below_info.is_empty(),
        "a stream at debug was open while they were emitted, and still the node keeps nothing below INFO: {} replayed, the first {:?}",
        below_info.len(),
        below_info.first()
    );

    let mut all = tap
        .watch("tap_ring=info,tap_warned=warn", KEPT * 2)
        .unwrap();
    let replayed = drained(&mut all).await;
    assert_eq!(replayed.len(), KEPT);
    let numbers: Vec<String> = replayed
        .iter()
        .filter_map(|event| match &event.event {
            Some(Logged::Record(record)) if record.name == "kept" => {
                field(record, "n").map(str::to_owned)
            }
            _ => None,
        })
        .collect();
    assert_eq!(numbers.len(), KEPT - 1);
    assert_eq!(numbers.first().map(String::as_str), Some("11"));
    assert_eq!(
        numbers.last().map(String::as_str),
        Some((KEPT + 9).to_string().as_str())
    );
    assert!(
        matches!(&replayed.last().unwrap().event, Some(Logged::Record(r)) if r.name == "warned")
    );

    let mut three = tap.watch("tap_ring=debug", 3).unwrap();
    let names: Vec<_> = drained(&mut three)
        .await
        .into_iter()
        .filter_map(|event| match event.event {
            Some(Logged::Record(record)) => field(&record, "n").map(str::to_owned),
            _ => None,
        })
        .collect();
    let last = KEPT + 9;
    assert_eq!(
        names,
        [last - 2, last - 1, last].map(|n| n.to_string()),
        "the last three it kept, oldest first; debug was never kept"
    );
}

#[tokio::test]
async fn an_event_carries_its_fields_as_text_and_the_spans_it_is_inside_with_theirs() {
    let Installed { tap, _guard, .. } = installed();
    let mut watch = tap.watch("tap_spans=trace", 0).unwrap();
    let node = tracing::info_span!(target: "tap_spans", "node", node = 1_u16);
    let link = tracing::info_span!(target: "tap_spans", parent: &node, "link", link = 3_u64, peer = %"two", reason = tracing::field::Empty);
    let turn = tracing::trace_span!(target: "tap_spans", parent: &link, "turn", input = "up");
    turn.in_scope(|| {
        tracing::info!(target: "tap_spans", up = true, ratio = 0.5_f64, error = ?"quoted", "link up");
    });
    link.record("reason", "dead");
    tracing::info!(target: "tap_spans", parent: &link, "link down");

    let up = record(&mut watch).await.unwrap();
    assert_eq!(up.name, "link up");
    assert!(up.time.ends_with('Z') && up.time.len() == 27, "{}", up.time);
    assert_eq!(
        up.fields,
        [("up", "true"), ("ratio", "0.5"), ("error", "\"quoted\"")].map(|(name, value)| {
            pb::LogField {
                name: name.into(),
                value: value.into(),
            }
        })
    );
    let shown: Vec<_> = up
        .spans
        .iter()
        .map(|span| {
            let fields: Vec<_> = span
                .fields
                .iter()
                .map(|f| format!("{}={}", f.name, f.value))
                .collect();
            format!("{}:{}{{{}}}", span.target, span.name, fields.join(" "))
        })
        .collect();
    assert_eq!(
        shown,
        [
            "tap_spans:node{node=1}",
            "tap_spans:link{link=3 peer=two}",
            "tap_spans:turn{input=up}"
        ]
    );
    let down = record(&mut watch).await.unwrap();
    assert_eq!(
        down.spans.last().map(|span| span.fields.clone()),
        Some(
            [("link", "3"), ("peer", "two"), ("reason", "dead")]
                .map(|(name, value)| pb::LogField {
                    name: name.into(),
                    value: value.into()
                })
                .to_vec()
        )
    );
}

#[tokio::test]
async fn a_filter_that_does_not_parse_or_names_a_span_is_refused_naming_the_directive() {
    let tap = Tap::default();
    for (filter, said) in [
        ("tap_bad=loud", "\"tap_bad=loud\""),
        ("info,tap_bad=debug=trace", "\"tap_bad=debug=trace\""),
        ("tap_bad[link]=debug", "names a span or a field"),
        ("tap_bad[{peer}]=debug", "names a span or a field"),
        ("=debug", "names no target"),
    ] {
        let refused = tap.watch(filter, 0).unwrap_err().to_string();
        assert!(refused.contains(said), "{filter}: {refused}");
    }
    for filter in ["", " ", "tap_ok", "warn", "tap_ok=trace, info ,"] {
        assert!(tap.watch(filter, 0).is_ok(), "{filter}");
    }
}

/// `h` and `to` match, by their start, every target of `h2`, `hyper`, `hyper_util`,
/// `tonic` and `tower`, the gRPC stack a stream is sent over, and no other test's
/// target: a bare level would match those too, and tracing caches interest per
/// callsite for the whole process.
#[tokio::test]
async fn no_stream_matches_the_grpc_stack_that_carries_it_and_a_filter_naming_it_is_refused() {
    let Installed { tap, _guard, .. } = installed();
    let mut watch = tap.watch("h=trace,to=trace,tap_carried=debug", 0).unwrap();
    let evaluations = AtomicUsize::new(0);
    tracing::debug!(target: "h2::codec::framed_write", n = counted(&evaluations), "send");
    tracing::trace!(target: "h2::proto::streams::prioritize", n = counted(&evaluations), "schedule_send");
    tracing::debug!(target: "hyper::proto::h2", n = counted(&evaluations), "frame");
    tracing::debug!(target: "hyper_util::server::conn::auto", n = counted(&evaluations), "conn");
    tracing::debug!(target: "tonic::transport::server", n = counted(&evaluations), "accepted");
    tracing::info!(target: "tonic::transport::server", "serving");
    tracing::warn!(target: "tower::buffer::worker", "closed");
    tracing::debug!(target: "tap_carried", "after");
    assert_eq!(record(&mut watch).await.unwrap().name, "after");
    assert!(drained(&mut watch).await.is_empty());
    assert_eq!(
        evaluations.load(Ordering::SeqCst),
        0,
        "a callsite of the stack stays disabled while a stream that would match it is open"
    );
    assert!(!tracing::enabled!(target: "h2::codec::framed_write", tracing::Level::DEBUG));
    let kept = drained(&mut tap.watch("h=trace,to=trace", KEPT).unwrap()).await;
    assert!(kept.is_empty(), "the node keeps none of them: {kept:?}");

    for (filter, said) in [
        ("h2=debug", "\"h2=debug\""),
        ("info,tonic::transport=trace", "\"tonic::transport=trace\""),
        ("tower", "\"tower\""),
        ("hyper=error", "\"hyper=error\""),
        ("tap_carried=debug, hyper_util=warn", "\"hyper_util=warn\""),
    ] {
        let refused = tap.watch(filter, 0).unwrap_err().to_string();
        assert!(
            refused.contains(said) && refused.contains("carries"),
            "{filter}: {refused}"
        );
    }
    for filter in ["h2x=debug", "h=trace", "towers", "tap_carried::h2=debug"] {
        assert!(tap.watch(filter, 0).is_ok(), "{filter}");
    }
}

#[tokio::test]
async fn an_empty_filter_is_info() {
    let Installed { tap, _guard, .. } = installed();
    let mut watch = tap.watch("", 0).unwrap();
    tracing::debug!(target: "tap_empty", "detail");
    tracing::info!(target: "tap_empty", "news");
    assert_eq!(record(&mut watch).await.unwrap().name, "news");
}
