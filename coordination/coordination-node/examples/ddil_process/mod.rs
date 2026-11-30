//! The netns run of docs/adr/0023 over processes: the node process (`node`) and the
//! subscriber it installs (`trace`), the harness that plays a scenario over such
//! processes (`harness`), the `ip` and `tc` invocations it makes (`netns`), what
//! it does when (`plan`), and the record of the link layer of each cell played on
//! namespaces (`link_layer`) with its digest (`link_digest`). The scenario, the
//! scenarios and profiles by name, the transcript, the application, the checkers,
//! the report, the expectations and the in-process player are the in-process run's
//! own modules, included from the tests, not copied.

#[path = "../../tests/ddil/app.rs"]
mod app;
#[path = "../../tests/ddil/checkers.rs"]
mod checkers;
#[path = "../../tests/ddil/expectations.rs"]
mod expectations;
#[path = "../../tests/ddil/player.rs"]
mod player;
#[path = "../../tests/ddil/profiles.rs"]
mod profiles;
#[path = "../../tests/ddil/report.rs"]
mod report;
#[path = "../../tests/ddil/scenario.rs"]
mod scenario;
#[path = "../../tests/ddil/scenarios.rs"]
mod scenarios;
#[path = "../../tests/ddil/transcript.rs"]
mod transcript;

mod args;
mod harness;
mod link_digest;
mod link_layer;
mod netns;
mod node;
mod plan;
mod trace;
mod v2;

use std::io::Write as _;
use std::process::ExitCode;

use args::Mode;

/// How the program ends; each a distinct exit code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exit {
    /// Every verdict is as expected.
    Ok,
    /// A verdict differs from its expectation.
    Differs,
    /// The arguments are wrong.
    Usage,
    /// Not Linux, and neither `--local` nor `--in-process`.
    NotLinux,
    /// This system cannot make namespaces or shape links; the message says why.
    Environment,
    /// A scenario could not be played to its end.
    Unplayed,
    /// Ctrl-C.
    Interrupted,
    /// The node process failed to start or its node stopped under it.
    NodeFailed,
}

impl Exit {
    pub(crate) fn code(self) -> u8 {
        match self {
            Exit::Ok => 0,
            Exit::Differs => 1,
            Exit::Usage => 2,
            Exit::NotLinux => 3,
            Exit::Environment => 4,
            Exit::Unplayed => 5,
            Exit::NodeFailed => 6,
            Exit::Interrupted => 130,
        }
    }
}

/// Writes one line of diagnostics to stderr.
pub(crate) fn say(line: &str) {
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{line}");
}

/// Writes one line to stdout and flushes it.
pub(crate) fn out(line: &str) -> std::io::Result<()> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}")?;
    out.flush()
}

pub(crate) fn main() -> ExitCode {
    let exit = match args::parse(std::env::args().skip(1)) {
        Err(why) => {
            say(&format!("{why}\n\n{}", args::USAGE));
            Exit::Usage
        }
        Ok(Mode::Help) => {
            let _ = out(args::USAGE);
            Exit::Ok
        }
        Ok(Mode::Node(node)) => node::main(&node),
        Ok(Mode::List) => harness::list(),
        Ok(Mode::Cleanup) => harness::cleanup(),
        Ok(Mode::Play(options)) => harness::main(&options),
    };
    ExitCode::from(exit.code())
}
