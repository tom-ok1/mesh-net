//! What `capture` records of spans entered again beneath others.

use model_testkit::capture::{Capture, Seen};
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
