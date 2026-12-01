//! One node as a process. It starts a node with `coordination_node::start(Config)`
//! and prints `ready id=<hex> listen=<addr>`. Its first line on stdin is
//! `clock <ms>`: the time of the run when the harness wrote it, which starts the
//! node's clock, so the records of several processes line up. Every other line is a
//! [`Command`], carried out by the same [`App`] as the in-process run, which writes
//! each record as one line on stdout. `stop`, a final sample or the end of stdin
//! ends the process. The runtime is shut down without waiting for the read of stdin,
//! which tokio cannot cancel.
//!
//! stderr is the node's log: before the node starts, the process installs the
//! subscriber of [`super::trace`], which writes every event of this repository's
//! crates from `--log` up (default INFO), and quinn's from WARN up, as one line with
//! the spans it is inside, stamped with the time of the run, or `-` before the `clock`
//! line. The few diagnostics of the process itself are lines without a stamp.
//!
//! The clock reads no time (R-001): a tokio interval ticks every millisecond and the
//! time of the run is the clock line's plus the ticks' instants less the first's.

use std::rc::Rc;
use std::time::Duration;

use coordination_node::{Config, NodeId, NodeName, Started};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::Exit;
use super::app::{App, Ended, Recorder};
use super::args::{NodeArgs, Seed, bytes32};
use super::trace::{self, TimeOfRun};
use super::transcript::{Command, Millis, Record, What, hex};
use super::{out, say};

/// The first line on stdin.
pub(crate) const CLOCK: &str = "clock";
/// The first line on stdout.
pub(crate) const READY: &str = "ready";

/// The `ready` line of a node.
pub(crate) fn ready_line(id: NodeId, listen: std::net::SocketAddr) -> String {
    format!("{READY} id={} listen={listen}", hex(id.as_bytes()))
}

/// The node id of a `ready` line.
pub(crate) fn parse_ready(line: &str) -> Option<String> {
    let mut words = line.split_whitespace();
    (words.next()? == READY).then_some(())?;
    words.next()?.strip_prefix("id=").map(str::to_owned)
}

/// The time a `clock` line gives.
pub(crate) fn parse_clock(line: &str) -> Option<Millis> {
    line.trim().strip_prefix(CLOCK)?.trim().parse().ok()
}

struct Clock {
    /// Shared with the subscriber, which stamps each line with it.
    now: TimeOfRun,
    start: Instant,
    offset: Millis,
}

#[derive(Clone)]
struct Lines(Rc<Clock>);

impl Recorder for Lines {
    fn now(&self) -> Millis {
        self.0.now.get().unwrap_or(self.0.offset)
    }

    fn instant(&self, at: Millis) -> Instant {
        let clock = &self.0;
        match at.checked_sub(clock.offset) {
            Some(after) => clock.start + Duration::from_millis(after),
            None => clock
                .start
                .checked_sub(Duration::from_millis(clock.offset - at))
                .unwrap_or(clock.start),
        }
    }

    fn record(&self, node: usize, what: What) {
        let record = Record {
            at: self.now(),
            node,
            what,
        };
        if let Err(e) = out(&record.to_string()) {
            say(&format!("n{node}: cannot write a record: {e}"));
        }
    }

    fn peak_memory_kib(&self) -> Option<u64> {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .as_deref()
            .and_then(peak_kib)
    }
}

/// The peak resident set size, `VmHWM`, of a `/proc/<pid>/status`, in KiB.
pub(crate) fn peak_kib(status: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.trim().strip_suffix("kB"))
        .and_then(|kib| kib.trim().parse().ok())
}

fn seed(source: &Seed) -> Result<[u8; 32], String> {
    match source {
        Seed::Hex(text) => bytes32(text),
        Seed::File(path) => std::fs::read_to_string(path)
            .map_err(|e| format!("{}: {e}", path.display()))
            .and_then(|text| bytes32(&text)),
    }
}

pub(crate) fn main(args: &NodeArgs) -> Exit {
    let time = TimeOfRun::unknown();
    trace::install(args.log, time.clone());
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            say(&format!("n{}: no runtime: {e}", args.index));
            return Exit::NodeFailed;
        }
    };
    let exit = runtime.block_on(Box::pin(run(args, time)));
    runtime.shutdown_background();
    exit
}

/// Starts the node `args` describe, and checks that its seed gives its id.
fn start(args: &NodeArgs) -> Result<Started, String> {
    let seed = seed(&args.seed)?;
    let me = args.nodes.get(args.index).copied();
    let trust = args
        .nodes
        .iter()
        .copied()
        .filter(|&id| Some(id) != me)
        .collect();
    let mut config = Config::new(seed, args.listen, trust);
    config.names = (1..)
        .map(NodeName::from_raw)
        .zip(args.nodes.iter().copied())
        .collect();
    config.dial.clone_from(&args.dial);
    config.discover = args.discover;
    let started = coordination_node::start(config).map_err(|e| format!("did not start: {e}"))?;
    if me != Some(started.node_id) {
        return Err(format!(
            "the seed gives {}, and `--nodes` says n{} is {me:?}",
            started.node_id, args.index
        ));
    }
    Ok(started)
}

async fn run(args: &NodeArgs, time: TimeOfRun) -> Exit {
    let n = args.index;
    let failed = |why: String| {
        say(&format!("n{n}: {why}"));
        Exit::NodeFailed
    };
    let Started {
        node_id,
        local_addr,
        handle,
        mut notices,
        runner,
        ..
    } = match start(args) {
        Ok(started) => started,
        Err(why) => return failed(why),
    };
    if let Err(e) = out(&ready_line(node_id, local_addr)) {
        return failed(format!("cannot write: {e}"));
    }
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let offset = match lines.next_line().await {
        Ok(Some(line)) => match parse_clock(&line) {
            Some(offset) => offset,
            None => return failed(format!("the first line is `{line}`, not `{CLOCK} <ms>`")),
        },
        Ok(None) => return Exit::Ok,
        Err(e) => return failed(format!("cannot read stdin: {e}")),
    };
    let mut tick = tokio::time::interval(Duration::from_millis(1));
    let start = tick.tick().await;
    time.set(offset);
    let clock = Lines(Rc::new(Clock {
        now: time,
        start,
        offset,
    }));
    let (commands, inbox) = mpsc::unbounded_channel();
    let app = Box::pin(App::new(n, handle, args.nodes.clone(), clock.clone()).run(inbox));
    let ticking = async {
        loop {
            let at = tick.tick().await;
            let since = Millis::try_from((at - start).as_millis()).unwrap_or(Millis::MAX);
            clock.0.now.set(offset.saturating_add(since));
        }
    };
    let reading = async {
        loop {
            match lines.next_line().await {
                Ok(Some(line)) if line.trim().is_empty() => {}
                Ok(Some(line)) => match line.parse::<Command>() {
                    Ok(command) => {
                        if commands.send(command).is_err() {
                            break;
                        }
                    }
                    Err(e) => say(&format!("n{n}: `{line}`: {e}")),
                },
                Ok(None) => break,
                Err(e) => {
                    say(&format!("n{n}: cannot read stdin: {e}"));
                    break;
                }
            }
        }
        drop(commands);
        std::future::pending::<()>().await;
    };
    let noticing = async {
        while let Some(notice) = notices.next().await {
            say(&format!("n{n}: notice: {notice:?}"));
        }
        std::future::pending::<()>().await;
    };
    tokio::select! {
        biased;
        () = ticking => Exit::Ok,
        ended = app => match ended {
            Ended::Final | Ended::Stopped => Exit::Ok,
            Ended::Closed => failed("the node closed under its application".into()),
        },
        stopped = runner.run() => failed(format!("the runner stopped: {stopped:?}")),
        () = reading => Exit::Ok,
        () = noticing => Exit::Ok,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ready_and_clock_lines_read_back() {
        let id = NodeId::from_bytes([0xa5; 32]);
        let line = ready_line(id, "[::]:7300".parse().unwrap());
        assert_eq!(
            line,
            format!("ready id={} listen=[::]:7300", "a5".repeat(32))
        );
        assert_eq!(parse_ready(&line), Some("a5".repeat(32)));
        assert_eq!(parse_ready("12 n0 note ready"), None);
        assert_eq!(parse_clock("clock 1234"), Some(1234));
        assert_eq!(parse_clock(" clock  7 "), Some(7));
        assert_eq!(parse_clock("subscribe pattern=x"), None);
        assert_eq!(parse_clock("clock x"), None);
    }

    #[test]
    fn the_peak_memory_is_read_from_the_status_of_a_process() {
        let status =
            "Name:\tddil_node\nVmPeak:\t  812340 kB\nVmHWM:\t   23456 kB\nVmRSS:\t   20000 kB\n";
        assert_eq!(peak_kib(status), Some(23_456));
        assert_eq!(peak_kib("Name:\tx\n"), None);
        if cfg!(target_os = "linux") {
            let own = std::fs::read_to_string("/proc/self/status").unwrap();
            assert!(peak_kib(&own).is_some_and(|kib| kib > 0), "{own}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_clock_starts_at_the_offset_and_a_timer_before_it_fires_at_once() {
        let start = tokio::time::interval(Duration::from_millis(1)).tick().await;
        let now = TimeOfRun::unknown();
        now.set(5_000);
        let clock = Lines(Rc::new(Clock {
            now,
            start,
            offset: 5_000,
        }));
        assert_eq!(clock.now(), 5_000);
        assert_eq!(clock.instant(6_500), start + Duration::from_millis(1_500));
        assert!(clock.instant(4_000) <= start);
    }
}
