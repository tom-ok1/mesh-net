mod args;
mod harness;
mod link_digest;
mod link_layer;
mod netns;
mod networks;
mod node;
mod plan;
#[path = "../../tests/ddil/radio.rs"]
mod radio;
mod trace;
mod v2;

use std::io::Write as _;
use std::process::ExitCode;

use args::Mode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exit {
    Ok,
    Differs,
    Usage,
    NotLinux,
    Environment,
    Unplayed,
    Interrupted,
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

pub(crate) fn say(line: &str) {
    let mut err = std::io::stderr().lock();
    let _ = writeln!(err, "{line}");
}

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
        Ok(Mode::Networks(options)) => networks::main(&options),
        Ok(Mode::Play(options)) => harness::main(&options),
    };
    ExitCode::from(exit.code())
}
