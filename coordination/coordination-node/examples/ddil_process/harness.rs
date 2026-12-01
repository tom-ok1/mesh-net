//! The harness: plays every scenario of the run with a [`Player`] (the process
//! player over namespaces or loopback, or the in-process player), judges each
//! transcript with the checkers, writes the files under `--report`, and exits with
//! the code of the worst outcome. After a run of processes it plays the same
//! scenario, profile and seed with the in-process player and fails when a verdict
//! differs between the two (V2, [`super::v2`]); a profile the in-process player
//! cannot give is not compared, and the summary says so.
//!
//! The process player keeps time as the in-process one does (R-001, R-002): a tokio
//! interval ticks every millisecond, and the time of the run is a tick's instant less
//! the first tick's. It writes `clock <ms>` to a node when the node is ready, so the
//! node's records are on the same time.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::{LocalBoxStream, SelectAll};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tracing::level_filters::LevelFilter;

use super::args::{Backend, Options};
use super::expectations::Expectations;
use super::link_layer::{self, Files, Recording};
use super::netns::{self, Names};
use super::node::{CLOCK, parse_ready};
use super::plan::{self, Act, Entry, Place, Timed};
use super::player::{InProcess, PlayError, Player, key_seed, members};
use super::profiles::{self, condition, named};
use super::report::{Report, file_name};
use super::scenario::{Profile, Scenario};
use super::transcript::{Command, Mark, Millis, Record, Transcript, What, hex};
use super::{Exit, out, say, v2};

/// How long after its end a run may take to finish before it counts as hung.
const FINISH: Millis = 60_000;

/// How long a node may take from its start to its `ready` line.
const READY_WITHIN: Millis = 20_000;

/// How long the links may take to have their link-local addresses.
const ADDRESSES_WITHIN: Duration = Duration::from_secs(10);

pub(crate) fn list() -> Exit {
    let mut lines = vec!["profile              netns run  scenarios".to_owned()];
    let every = profiles::PROFILES.iter().chain(&profiles::NETNS_ONLY);
    for name in every.chain(&profiles::MISSING) {
        let scenarios = match named(name) {
            Some(profile) => {
                let (entries, _) = plan::matrix(1, &[], &[(*name).to_owned()]);
                let played: Vec<String> = entries
                    .iter()
                    .map(|e| format!("{} ({} s)", e.scenario.name, e.scenario.duration / 1_000))
                    .collect();
                if played.is_empty() {
                    plan::scenario("nominal", &profile, 1).map_or_else(String::new, |e| {
                        format!("nominal ({} s)", e.scenario.duration / 1_000)
                    })
                } else {
                    played.join(", ")
                }
            }
            None => "given by no player yet".to_owned(),
        };
        let played = if plan::PROFILES.contains(name) {
            "yes"
        } else {
            "no "
        };
        lines.push(format!("{name:<21}{played}        {scenarios}"));
    }
    match out(&lines.join("\n")) {
        Ok(()) => Exit::Ok,
        Err(_) => Exit::Usage,
    }
}

fn not_linux() -> Exit {
    say(
        "the netns run needs Linux network namespaces: run it in a Linux container \
         (the command is in the header of examples/ddil_netns.rs) or use --local for \
         clear links on loopback",
    );
    Exit::NotLinux
}

pub(crate) fn cleanup() -> Exit {
    if !cfg!(target_os = "linux") {
        return not_linux();
    }
    let listed = match netns::execute(&netns::list()) {
        Ok(listed) => listed,
        Err(failed) => {
            say(&format!("cannot list the namespaces: {failed}"));
            return Exit::Environment;
        }
    };
    let ours = netns::ours(&listed);
    let failures = netns::remove(&ours);
    for failed in &failures {
        say(&format!("not removed: {failed}"));
    }
    say(&format!(
        "removed {} namespaces of earlier runs",
        ours.len() - failures.len().min(ours.len())
    ));
    if failures.is_empty() {
        Exit::Ok
    } else {
        Exit::Environment
    }
}

/// Tries what the run needs and says what is missing and how to get it: netem only
/// when a profile shapes a link with it, nftables only when one loses beacons.
fn check_environment(names: &Names, entries: &[Entry]) -> Result<(), String> {
    let needs = netns::Needs {
        netem: entries.iter().any(|e| netns::shapes(&e.profile)),
        nft: entries.iter().any(|e| netns::loses_beacons(&e.profile)),
    };
    let mut result = Ok(());
    for (call, hint) in netns::probe(names, needs) {
        if let Err(failed) = netns::execute(&call) {
            result = Err(format!("{hint}\n  ({failed})"));
            break;
        }
    }
    let _ = netns::execute(&netns::delete(&names.probe()));
    result
}

pub(crate) fn main(options: &Options) -> Exit {
    if options.backend == Backend::Netns && !cfg!(target_os = "linux") {
        return not_linux();
    }
    let (entries, missing) = plan::matrix(options.seed, &options.scenarios, &options.profiles);
    let mut summary = Vec::new();
    let entries = match options.partition {
        None => entries,
        Some(partition) => {
            let selected = entries.len();
            match plan::share(entries, partition) {
                Ok(share) => {
                    let cells: Vec<String> = share
                        .iter()
                        .map(|e| format!("{} on {}", e.scenario.name, e.profile.name))
                        .collect();
                    let line = format!(
                        "share {partition} of the {selected} cells selected: {}",
                        cells.join(", ")
                    );
                    say(&line);
                    summary.push(line);
                    share
                }
                Err(why) => {
                    say(&why);
                    return Exit::Usage;
                }
            }
        }
    };
    for name in &missing {
        say(&format!(
            "profile `{name}` is not defined by the shared scenario module yet: not played"
        ));
    }
    let node_program = match &options.node {
        Some(path) => path.clone(),
        None => match std::env::current_exe() {
            Ok(path) => path,
            Err(e) => {
                say(&format!("cannot find this program to start nodes: {e}"));
                return Exit::Usage;
            }
        },
    };
    let names = Names::of_process(std::process::id());
    if options.backend == Backend::Netns
        && let Err(why) = check_environment(&names, &entries)
    {
        say(&format!("this system cannot run the netns run: {why}"));
        return Exit::Environment;
    }
    let mut builder = tokio::runtime::Builder::new_current_thread();
    builder.enable_all();
    if options.backend == Backend::InProcess {
        builder.start_paused(true);
    }
    let runtime = match builder.build() {
        Ok(runtime) => runtime,
        Err(e) => {
            say(&format!("no runtime: {e}"));
            return Exit::Environment;
        }
    };
    let player = Processes {
        backend: options.backend,
        node_program: node_program.display().to_string(),
        names,
        base_port: options.base_port,
        report: options.report.clone(),
        log: options.log,
    };
    let mut exit = if missing.is_empty() {
        Exit::Ok
    } else {
        Exit::Unplayed
    };
    for entry in &entries {
        let outcome = runtime.block_on(Box::pin(play_one(&player, entry, &options.report)));
        summary.push(outcome.line);
        exit = worse(exit, outcome.exit);
        if outcome.exit == Exit::Interrupted {
            break;
        }
        if let (Some(judged), true) = (&outcome.judged, options.backend != Backend::InProcess) {
            let compared = side_by_side(entry, judged, &options.report);
            summary.push(compared.line);
            exit = worse(exit, compared.exit);
        }
    }
    summary.extend(
        missing
            .iter()
            .map(|name| format!("not played: profile `{name}` is not defined")),
    );
    let summary = summary.join("\n");
    let _ = out(&format!("\n{summary}"));
    let _ = std::fs::create_dir_all(&options.report)
        .and_then(|()| std::fs::write(options.report.join("summary.txt"), format!("{summary}\n")));
    exit
}

/// The worse of two outcomes: interrupted, then not played or a failed node, then a
/// differing verdict.
fn worse(a: Exit, b: Exit) -> Exit {
    let rank = |e: Exit| match e {
        Exit::Ok => 0,
        Exit::Differs => 1,
        Exit::Unplayed | Exit::NodeFailed => 2,
        Exit::Usage | Exit::NotLinux | Exit::Environment => 3,
        Exit::Interrupted => 4,
    };
    if rank(b) > rank(a) { b } else { a }
}

struct Outcome {
    exit: Exit,
    line: String,
    /// The verdicts, when the scenario was played to its end.
    judged: Option<Report>,
}

/// Plays `entry` with the in-process player on a paused runtime of its own, as the
/// matrix does, writes its files under `<report>/in-process`, and compares its
/// verdicts with `judged`, those of the run of processes (V2).
fn side_by_side(entry: &Entry, judged: &Report, report: &Path) -> Outcome {
    let name = judged.reproduce();
    let played = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .map_err(|e| PlayError::Unsupported(format!("no runtime: {e}")))
        .and_then(|runtime| {
            runtime.block_on(Box::pin(
                InProcess::default().play(&entry.scenario, &entry.profile),
            ))
        });
    let mut transcript = match played {
        Ok(transcript) => transcript,
        Err(PlayError::Unsupported(why)) => {
            return Outcome {
                exit: Exit::Ok,
                line: format!("V2 not compared: {name}: the in-process player {why}"),
                judged: None,
            };
        }
        Err(e) => {
            say(&format!("V2: {name}: the in-process player: {e}"));
            return Outcome {
                exit: Exit::Unplayed,
                line: format!("V2 not played: {name}: {e}"),
                judged: None,
            };
        }
    };
    transcript
        .records
        .insert(0, condition(&entry.scenario, &entry.profile, entry.load));
    let in_process = Report::judge(&entry.scenario, &entry.profile, &transcript);
    if let Err(e) = in_process.write_in(&report.join("in-process"), &transcript) {
        say(&format!(
            "V2: {name}: cannot write the in-process report: {e}"
        ));
    }
    let differences = v2::differences(judged, &in_process);
    for row in v2::unjudged(judged, &in_process) {
        say(&format!("V2 not compared: {name}: {row}"));
    }
    for difference in &differences {
        say(difference);
    }
    if differences.is_empty() {
        Outcome {
            exit: Exit::Ok,
            line: format!("V2 the same verdicts in-process: {name}"),
            judged: None,
        }
    } else {
        Outcome {
            exit: Exit::Differs,
            line: format!("V2 {} differ in-process: {name}", differences.len()),
            judged: None,
        }
    }
}

async fn play_one(player: &Processes, entry: &Entry, report: &Path) -> Outcome {
    let Entry {
        scenario,
        profile,
        load,
    } = entry;
    let name = format!(
        "scenario {} on profile {} with seed {}",
        scenario.name, profile.name, scenario.seed
    );
    say(&format!(
        "playing {name}: {} s on {:?}",
        scenario.duration / 1_000,
        player.backend
    ));
    let result = tokio::select! {
        result = Box::pin(player.play(scenario, profile)) => result,
        _ = tokio::signal::ctrl_c() => {
            say("interrupted: the namespaces and processes of this run are removed");
            return Outcome { exit: Exit::Interrupted, line: format!("interrupted: {name}"), judged: None };
        }
    };
    let mut transcript = match result {
        Ok(transcript) => transcript,
        Err(e) => {
            say(&format!("{name}: {e}"));
            return Outcome {
                exit: Exit::Unplayed,
                line: format!("not played: {name}: {e}"),
                judged: None,
            };
        }
    };
    let recorded = transcript
        .records
        .iter()
        .any(|r| matches!(r.what, What::Mark(Mark::Condition { .. })));
    if !recorded {
        transcript
            .records
            .insert(0, condition(scenario, profile, load));
    }
    let judged = Report::judge(scenario, profile, &transcript);
    let written = judged.write_in(report, &transcript);
    let _ = out(&format!("{}\n\n{}", judged.reproduce(), judged.table()));
    if let Err(e) = &written {
        say(&format!(
            "{name}: cannot write the report under {}: {e}",
            report.display()
        ));
    }
    let differences = match Expectations::load() {
        Ok(expectations) if player.backend == Backend::InProcess => {
            expectations.differences(&judged)
        }
        Ok(expectations) => expectations.netns().differences(&judged),
        Err(e) => vec![format!("{name}: no expectations to compare with: {e}")],
    };
    for difference in &differences {
        say(difference);
    }
    let table = written.map_or_else(|_| String::new(), |t| format!(" ({})", t.display()));
    if differences.is_empty() {
        Outcome {
            exit: Exit::Ok,
            line: format!("as expected: {name}{table}"),
            judged: Some(judged),
        }
    } else {
        Outcome {
            exit: Exit::Differs,
            line: format!("{} differ: {name}{table}", differences.len()),
            judged: Some(judged),
        }
    }
}

/// The process player, or with `Backend::InProcess` the in-process one.
struct Processes {
    backend: Backend,
    node_program: String,
    names: Names,
    base_port: u16,
    report: PathBuf,
    /// The level every node process logs from.
    log: LevelFilter,
}

impl Player for Processes {
    async fn play(&self, scenario: &Scenario, profile: &Profile) -> Result<Transcript, PlayError> {
        if self.backend == Backend::InProcess {
            return InProcess::default().play(scenario, profile).await;
        }
        let acts = plan::plan(scenario, profile, self.backend)?;
        let seeds: Vec<[u8; 32]> = (0..scenario.nodes)
            .map(|n| key_seed(scenario.seed, n))
            .collect();
        let members = members(&seeds).map_err(|why| PlayError::Start { node: 0, why })?;
        let (places, testbed) = match self.backend {
            Backend::Local => {
                let addresses = plan::local_addresses(scenario.nodes, self.base_port)
                    .map_err(PlayError::Unsupported)?;
                (vec![Place::Loopback(addresses); scenario.nodes], None)
            }
            Backend::Netns | Backend::InProcess => {
                let testbed = Testbed::make(&self.names, scenario, profile).await?;
                let places = (0..scenario.nodes)
                    .map(|n| Place::Namespace(self.names.namespace(n)))
                    .collect();
                (places, Some(testbed))
            }
        };
        let logs = self.report.join(file_name(&profile.name));
        std::fs::create_dir_all(&logs)
            .map_err(|e| PlayError::Unsupported(format!("{}: {e}", logs.display())))?;
        let recording = match &testbed {
            Some(_) => Some(
                Recording::start(
                    link_layer::commands(&self.names, scenario.nodes),
                    Files::new(&logs, &stem(scenario)),
                    format!("{} on {}", scenario.name, profile.name),
                )
                .await,
            ),
            None => None,
        };
        let mut stage = Stage {
            player: self,
            scenario,
            profile,
            recording,
            testbed,
            seeds,
            members,
            places,
            logs,
            now: 0,
            procs: (0..scenario.nodes).map(|_| None).collect(),
            stopped: Vec::new(),
            runs: vec![0; scenario.nodes],
            outputs: SelectAll::new(),
            records: Vec::new(),
        };
        let played = stage.run(acts).await;
        let mut records = std::mem::take(&mut stage.records);
        let ended = stage.now;
        let recording = stage.recording.take();
        let testbed = stage.testbed.take();
        drop(stage);
        if let Some(recording) = recording {
            recording.finish(ended).await;
        }
        if let Some(mut testbed) = testbed {
            for failed in testbed.remove() {
                say(&format!("not removed: {failed}"));
            }
        }
        records.sort_by_key(|r| r.at);
        let transcript = Transcript { records };
        if let Err(e) = played {
            let partial = self
                .report
                .join(file_name(&profile.name))
                .join(format!("{}.partial.transcript", stem(scenario)));
            let mut lines = transcript.lines().join("\n");
            lines.push('\n');
            if std::fs::write(&partial, lines).is_ok() {
                say(&format!("what was recorded is in {}", partial.display()));
            }
            return Err(e);
        }
        Ok(transcript)
    }
}

/// The start of the name of every file of a cell, but its transcript and table:
/// `<scenario>-<seed>`.
fn stem(scenario: &Scenario) -> String {
    format!("{}-{}", file_name(&scenario.name), scenario.seed)
}

/// The namespaces and links of one scenario; removed when dropped, so also when the
/// run fails or is interrupted.
struct Testbed {
    namespaces: Vec<String>,
}

impl Testbed {
    async fn make(
        names: &Names,
        scenario: &Scenario,
        profile: &Profile,
    ) -> Result<Self, PlayError> {
        let testbed = Testbed {
            namespaces: (0..scenario.nodes).map(|n| names.namespace(n)).collect(),
        };
        let fail = |failed: netns::Failed| PlayError::Unsupported(format!("the testbed: {failed}"));
        for call in netns::setup(names, scenario.nodes, &scenario.links) {
            netns::execute(&call).map_err(fail)?;
        }
        let mut filtered = std::collections::BTreeSet::new();
        for &(a, b) in &scenario.links {
            for (from, to, shape) in [(a, b, &profile.forward), (b, a, &profile.back)] {
                if let Some(call) = netns::shape(names, from, to, shape, false) {
                    netns::execute(&call).map_err(fail)?;
                }
                if shape.beacon_loss_permille > 0 {
                    if filtered.insert(to) {
                        for call in netns::beacon_filter(names, to) {
                            netns::execute(&call).map_err(fail)?;
                        }
                    }
                    let call = netns::beacon_drop(names, from, to, shape.beacon_loss_permille);
                    netns::execute(&call).map_err(fail)?;
                }
            }
        }
        let ends: Vec<(usize, usize)> = scenario
            .links
            .iter()
            .flat_map(|&(a, b)| [(a, b), (b, a)])
            .collect();
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        let first = tick.tick().await;
        loop {
            let waiting: Vec<&(usize, usize)> = ends
                .iter()
                .filter(|&&(node, peer)| {
                    !netns::execute(&netns::link_local(names, node, peer))
                        .is_ok_and(|listed| !listed.trim().is_empty())
                })
                .collect();
            if waiting.is_empty() {
                break;
            }
            if tick.tick().await - first > ADDRESSES_WITHIN {
                return Err(PlayError::Unsupported(format!(
                    "no IPv6 link-local address within {ADDRESSES_WITHIN:?} on {waiting:?} (node, peer)"
                )));
            }
        }
        Ok(testbed)
    }

    fn remove(&mut self) -> Vec<netns::Failed> {
        let failures = netns::remove(&self.namespaces);
        self.namespaces.clear();
        failures
    }
}

impl Drop for Testbed {
    fn drop(&mut self) {
        for failed in self.remove() {
            say(&format!("not removed: {failed}"));
        }
    }
}

/// A node's process of one run.
struct Proc {
    child: Child,
    stdin: ChildStdin,
    run: u32,
    started: Millis,
    ready: bool,
    /// Commands due before the node was ready.
    queued: Vec<Command>,
}

type Output = LocalBoxStream<'static, (usize, u32, Option<String>)>;

/// The lines of a node's stdout, then `None` when it closes.
fn lines_of(node: usize, run: u32, stdout: ChildStdout) -> Output {
    futures_util::stream::unfold(
        Some(BufReader::new(stdout).lines()),
        move |lines| async move {
            let mut lines = lines?;
            match lines.next_line().await {
                Ok(Some(line)) => Some(((node, run, Some(line)), Some(lines))),
                Ok(None) | Err(_) => Some(((node, run, None), None)),
            }
        },
    )
    .boxed_local()
}

struct Stage<'a> {
    player: &'a Processes,
    scenario: &'a Scenario,
    profile: &'a Profile,
    /// The record of the link layer, on namespaces; before the testbed, so that a
    /// stage dropped mid-cell stops it before the namespaces go.
    recording: Option<Recording>,
    testbed: Option<Testbed>,
    seeds: Vec<[u8; 32]>,
    members: Vec<coordination_node::MemberRecord>,
    places: Vec<Place>,
    logs: PathBuf,
    now: Millis,
    procs: Vec<Option<Proc>>,
    /// Processes killed by a stop, reaped at the end.
    stopped: Vec<Child>,
    runs: Vec<u32>,
    outputs: SelectAll<Output>,
    records: Vec<Record>,
}

impl Stage<'_> {
    fn record(&mut self, node: usize, what: What) {
        self.records.push(Record {
            at: self.now,
            node,
            what,
        });
    }

    async fn run(&mut self, acts: Vec<Timed>) -> Result<(), PlayError> {
        let mut tick = tokio::time::interval(Duration::from_millis(1));
        let start = tick.tick().await;
        if let Some(recording) = &mut self.recording {
            recording.mark(self.now);
        }
        let mut acts = acts.into_iter().peekable();
        loop {
            tokio::select! {
                biased;
                at = tick.tick() => {
                    self.now = Millis::try_from((at - start).as_millis()).unwrap_or(Millis::MAX);
                    while let Some(timed) = acts.next_if(|t| t.at <= self.now) {
                        self.act(timed.act).await?;
                    }
                    self.check_ready()?;
                    if self.now > self.scenario.duration + FINISH {
                        return Err(PlayError::Hung { at: self.now });
                    }
                }
                Some((node, run, line)) = self.outputs.next(), if !self.outputs.is_empty() => {
                    self.heard(node, run, line).await?;
                }
            }
            if acts.peek().is_none() && self.procs.iter().all(Option::is_none) {
                break;
            }
        }
        for mut child in self.stopped.drain(..) {
            let _ = child.wait().await;
        }
        Ok(())
    }

    fn check_ready(&self) -> Result<(), PlayError> {
        for (node, proc) in self.procs.iter().enumerate() {
            if let Some(proc) = proc
                && !proc.ready
                && self.now > proc.started + READY_WITHIN
            {
                return Err(PlayError::Start {
                    node,
                    why: format!(
                        "no `ready` line within {READY_WITHIN} ms; see {}",
                        self.log(node, proc.run).display()
                    ),
                });
            }
        }
        Ok(())
    }

    /// The file a run of a node writes its stderr to: its log, the lines of the
    /// subscriber of `trace.rs` and the process's own diagnostics.
    fn log(&self, node: usize, run: u32) -> PathBuf {
        self.logs
            .join(format!("{}.n{node}-r{run}.log", stem(self.scenario)))
    }

    fn testbed(&self, call: Option<netns::Invocation>) -> Result<(), PlayError> {
        if let Some(call) = call {
            netns::execute(&call).map_err(|failed| {
                PlayError::Unsupported(format!("at {} ms: {failed}", self.now))
            })?;
        }
        Ok(())
    }

    /// Shapes the direction from `from` to `to` as the profile has it, stalled or not.
    fn shape(&self, from: usize, to: usize, stalled: bool) -> Result<(), PlayError> {
        let shape = if self.scenario.links.contains(&(from, to)) {
            &self.profile.forward
        } else {
            &self.profile.back
        };
        self.testbed(netns::shape(&self.player.names, from, to, shape, stalled))
    }

    async fn act(&mut self, act: Act) -> Result<(), PlayError> {
        match act {
            Act::Start(node) => self.start(node)?,
            Act::Stop(node) => {
                if let Some(mut proc) = self.procs.get_mut(node).and_then(Option::take) {
                    let _ = proc.child.start_kill();
                    self.stopped.push(proc.child);
                    self.record(node, What::Mark(Mark::Stop));
                }
            }
            Act::Command { node, command } => {
                if let Some(Some(proc)) = self.procs.get_mut(node) {
                    if proc.ready {
                        send(node, proc, &command.to_string()).await;
                    } else {
                        proc.queued.push(command);
                    }
                }
            }
            Act::Unlinked { a, b } => self.record(a, What::Mark(Mark::OutOfRange { peer: b })),
            Act::Range { a, b, in_range } => {
                for call in netns::link(&self.player.names, a, b, in_range) {
                    self.testbed(Some(call))?;
                }
                let mark = if in_range {
                    Mark::InRange { peer: b }
                } else {
                    Mark::OutOfRange { peer: b }
                };
                self.record(a, What::Mark(mark));
            }
            Act::Stall { from, to, length } => {
                self.shape(from, to, true)?;
                self.record(from, What::Mark(Mark::Stall { peer: to, length }));
            }
            Act::Unstall { from, to } => self.shape(from, to, false)?,
        }
        Ok(())
    }

    fn start(&mut self, node: usize) -> Result<(), PlayError> {
        let failed = |why: String| PlayError::Start { node, why };
        let (Some(&seed), Some(place), Some(id)) = (
            self.seeds.get(node),
            self.places.get(node),
            self.members.get(node).map(|record| record.node),
        ) else {
            return Err(failed("no such node".into()));
        };
        let run = self.runs.get(node).copied().unwrap_or(0);
        if let Some(runs) = self.runs.get_mut(node) {
            *runs += 1;
        }
        let spawn = plan::spawn(
            &self.player.node_program,
            self.scenario,
            node,
            &self.members,
            seed,
            place,
            self.player.log,
        );
        let log_path = self.log(node, run);
        let log =
            File::create(&log_path).map_err(|e| failed(format!("{}: {e}", log_path.display())))?;
        let mut child = tokio::process::Command::new(&spawn.program)
            .args(&spawn.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| failed(format!("`{}`: {e}", spawn.program)))?;
        let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            return Err(failed("no pipes".into()));
        };
        self.outputs.push(lines_of(node, run, stdout));
        self.record(
            node,
            What::Mark(Mark::Start {
                run,
                id: hex(&id.to_be_bytes()),
            }),
        );
        if let Some(slot) = self.procs.get_mut(node) {
            if let Some(old) = slot.take() {
                self.stopped.push(old.child);
            }
            *slot = Some(Proc {
                child,
                stdin,
                run,
                started: self.now,
                ready: false,
                queued: Vec::new(),
            });
        }
        Ok(())
    }

    async fn heard(
        &mut self,
        node: usize,
        run: u32,
        line: Option<String>,
    ) -> Result<(), PlayError> {
        let now = self.now;
        let expected = self
            .members
            .get(node)
            .map(|record| hex(&record.node.to_be_bytes()));
        let Some(Some(proc)) = self.procs.get_mut(node) else {
            return Ok(());
        };
        if proc.run != run {
            return Ok(());
        }
        let Some(line) = line else {
            return self.ended(node).await;
        };
        if !proc.ready {
            match parse_ready(&line) {
                Some(id) if Some(&id) == expected.as_ref() => {
                    proc.ready = true;
                    send(node, proc, &format!("{CLOCK} {now}")).await;
                    for command in std::mem::take(&mut proc.queued) {
                        send(node, proc, &command.to_string()).await;
                    }
                }
                _ => self.record(node, What::Note(format!("run {run} before ready: {line}"))),
            }
            return Ok(());
        }
        match line.parse::<Record>() {
            Ok(record) if record.node == node => self.records.push(record),
            Ok(record) => self.record(
                node,
                What::Note(format!("run {run} wrote a record of n{}", record.node)),
            ),
            Err(e) => self.record(node, What::Note(format!("run {run}: `{line}`: {e}"))),
        }
        Ok(())
    }

    /// The node's process closed its stdout: it ended, after a final sample or not.
    /// One that ends before it was ready did not start.
    async fn ended(&mut self, node: usize) -> Result<(), PlayError> {
        let Some(mut proc) = self.procs.get_mut(node).and_then(Option::take) else {
            return Ok(());
        };
        let status = tokio::time::timeout(Duration::from_secs(5), proc.child.wait()).await;
        let why = match status {
            Ok(Ok(status)) if status.success() => None,
            Ok(Ok(status)) => Some(format!("exited with {status}")),
            Ok(Err(e)) => Some(format!("cannot be waited for: {e}")),
            Err(_) => {
                let _ = proc.child.start_kill();
                Some("closed its stdout and did not exit".to_owned())
            }
        };
        let log = self.log(node, proc.run);
        self.stopped.push(proc.child);
        if !proc.ready {
            return Err(PlayError::Start {
                node,
                why: format!(
                    "it ended before its `ready` line ({}); see {}",
                    why.as_deref().unwrap_or("exited with 0"),
                    log.display()
                ),
            });
        }
        if let Some(why) = why {
            self.record(
                node,
                What::Note(format!("run {}: {why}; see {}", proc.run, log.display())),
            );
        }
        Ok(())
    }
}

/// Writes one line to a node; a node that went away is noticed when its stdout
/// closes.
async fn send(node: usize, proc: &mut Proc, line: &str) {
    let mut bytes = line.as_bytes().to_vec();
    bytes.push(b'\n');
    if let Err(e) = proc.stdin.write_all(&bytes).await {
        say(&format!(
            "n{node} run {}: cannot write `{line}`: {e}",
            proc.run
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::super::plan::Partition;
    use super::super::scenario::{Creation, entity_of};
    use super::super::trace::CRATES;
    use super::super::transcript::TaskEvent;
    use super::*;

    /// The node program, which `cargo test` builds beside this test.
    fn ddil_node() -> PathBuf {
        let test = std::env::current_exe().unwrap();
        let node = test.with_file_name(format!("ddil_node{}", std::env::consts::EXE_SUFFIX));
        assert!(
            node.exists(),
            "{} is not built: cargo build -p coordination-node --example ddil_node",
            node.display()
        );
        node
    }

    /// A port free on loopback whose next port is free too, for two nodes.
    fn two_free_ports() -> u16 {
        (0..100)
            .find_map(|_| {
                let first = std::net::UdpSocket::bind("127.0.0.1:0").ok()?;
                let port = first.local_addr().ok()?.port();
                let next = std::net::UdpSocket::bind(("127.0.0.1", port.checked_add(1)?));
                next.ok().map(|_| port)
            })
            .unwrap()
    }

    /// Two node processes on loopback, logging from TRACE; n0 creates a task for n1's
    /// entity. stdout holds only `ready` and records, since the player notes any other
    /// line. n1's log, its stderr, holds the subscriber's lines: events inside the
    /// `node` and the `coordination` spans with their fields, inside a `turn` span,
    /// which is TRACE, nothing of quinn's below WARN, and the offer of the task
    /// stamped with the time of the run, no later than the record of it. The task is
    /// created at 6 s: a first dial that meets no listener yet is made again a second
    /// later, and n1's entity then reaches n0 with the publish of the fourth second.
    #[tokio::test]
    async fn a_node_process_logs_its_traces_on_stderr_and_only_records_on_stdout() {
        let mut scenario = Scenario::nominal("trace", 1, 8_000);
        scenario.nodes = 2;
        scenario.links = Scenario::line(2);
        scenario.plans.truncate(2);
        scenario.task_load = None;
        scenario.creations = vec![Creation {
            at: 6_000,
            node: 0,
            assignee: entity_of(1),
            size: 8,
            lifetime: 60_000,
            work: None,
            cancel_after: None,
        }];
        let report = std::env::temp_dir().join(format!("ddil-trace-{}", std::process::id()));
        let player = Processes {
            backend: Backend::Local,
            node_program: ddil_node().display().to_string(),
            names: Names::of_process(0),
            base_port: two_free_ports(),
            report: report.clone(),
            log: LevelFilter::TRACE,
        };
        let transcript = player.play(&scenario, &Profile::clear()).await.unwrap();
        let notes: Vec<&Record> = transcript
            .records
            .iter()
            .filter(|r| matches!(r.what, What::Note(_)))
            .collect();
        assert!(notes.is_empty(), "stdout held more than records: {notes:?}");
        let offered = transcript
            .records
            .iter()
            .find(|r| r.node == 1 && matches!(r.what, What::Task(TaskEvent::Offered, _)))
            .unwrap();
        let log = std::fs::read_to_string(report.join("clear").join("trace-1.n1-r0.log")).unwrap();
        let n1 =
            members(&[key_seed(scenario.seed, 0), key_seed(scenario.seed, 1)]).unwrap()[1].node;
        let line = |spans: &str, message: &str| {
            log.lines()
                .find(|l| l.contains(spans) && l.contains(message))
                .unwrap_or_else(|| panic!("no `{message}` inside `{spans}` in:\n{log}"))
        };
        line(&format!(" node{{node={n1} run="), ": link up");
        let task = line(
            &format!(" coordination{{node={n1}}}:task{{task="),
            ": task offered len=",
        );
        line(
            &format!(" coordination{{node={n1}}}:turn{{input="),
            ": entity published",
        );
        let below_warn = log
            .lines()
            .filter(|l| l.contains(" DEBUG ") || l.contains(" TRACE "));
        for l in below_warn {
            assert!(CRATES.iter().any(|c| l.contains(&format!(" {c}::"))), "{l}");
        }
        let stamp: Millis = task.split(' ').next().unwrap().parse().unwrap();
        assert!(stamp <= offered.at && offered.at - stamp < 1_000, "{task}");
        let link_layer: Vec<String> = std::fs::read_dir(report.join("clear"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| {
                [
                    ".neigh.log",
                    ".qdisc.log",
                    ".counters.log",
                    ".clock.log",
                    ".link-layer.txt",
                ]
                .iter()
                .any(|end| name.ends_with(end))
            })
            .collect();
        assert!(
            link_layer.is_empty(),
            "loopback has no link layer to record: {link_layer:?}"
        );
        std::fs::remove_dir_all(&report).unwrap();
    }

    #[test]
    fn a_share_that_holds_no_cell_is_a_usage_error_and_plays_nothing() {
        let report = std::env::temp_dir().join(format!("ddil-empty-share-{}", std::process::id()));
        let options = Options {
            backend: Backend::InProcess,
            node: None,
            report: report.clone(),
            scenarios: Vec::new(),
            profiles: vec!["clear".into()],
            partition: Partition::new(3, 4),
            seed: 1,
            base_port: 0,
            log: LevelFilter::INFO,
        };
        assert_eq!(main(&options), Exit::Usage);
        assert!(!report.exists(), "{} was written", report.display());
    }

    #[test]
    fn the_worst_outcome_decides_the_exit_code() {
        assert_eq!(worse(Exit::Ok, Exit::Differs), Exit::Differs);
        assert_eq!(worse(Exit::Unplayed, Exit::Differs), Exit::Unplayed);
        assert_eq!(worse(Exit::Differs, Exit::Interrupted), Exit::Interrupted);
        assert_eq!(worse(Exit::Ok, Exit::Ok), Exit::Ok);
    }

    #[tokio::test(start_paused = true)]
    async fn the_in_process_back_end_plays_the_clear_control_and_judges_it() {
        let player = Processes {
            backend: Backend::InProcess,
            node_program: String::new(),
            names: Names::of_process(0),
            base_port: 0,
            report: std::env::temp_dir().join(format!("ddil-harness-{}", std::process::id())),
            log: LevelFilter::INFO,
        };
        let profile = Profile::clear();
        let scenario = Scenario::nominal("clear-control", 1, 60_000);
        let transcript = player.play(&scenario, &profile).await.unwrap();
        let judged = Report::judge(&scenario, &profile, &transcript);
        let expectations = Expectations::load().unwrap();
        assert_eq!(expectations.differences(&judged), Vec::<String>::new());
    }

    #[test]
    fn an_unmet_row_differs_and_the_files_stay_inside_the_report() {
        let scenario = Scenario::nominal("../up", 3, 1_000);
        let mut profile = Profile::clear();
        profile.name = "..".into();
        let transcript = Transcript {
            records: vec!["0 n0 mark-start run=0 id=aa".parse().unwrap()],
        };
        let mut judged = Report::judge(&scenario, &profile, &transcript);
        let expectations = Expectations::parse(".. L1 met").unwrap();
        judged.rows.retain(|(row, _)| *row == "L1");
        assert!(expectations.differences(&judged).is_empty());
        judged.rows = vec![(
            "L1",
            super::super::checkers::Verdict::Unmet {
                why: "n0 at 5 ms".into(),
            },
        )];
        assert_eq!(
            expectations.differences(&judged),
            [
                "scenario ../up on profile .. with seed 3: .. L1: expected met over the matrix, and this run was unmet: n0 at 5 ms"
            ]
        );
        let root = std::env::temp_dir().join(format!("ddil-judge-{}", std::process::id()));
        let table = judged.write_in(&root, &transcript).unwrap();
        assert!(table.starts_with(&root));
        assert_eq!(
            table.file_name().and_then(|n| n.to_str()),
            Some(".._up-3.table")
        );
        let written = std::fs::read_to_string(judged.file(&root, "transcript")).unwrap();
        assert_eq!(written, "0 n0 mark-start run=0 id=aa\n");
        assert!(
            std::fs::read_to_string(&table)
                .unwrap()
                .contains("| L1 | unmet: n0 at 5 ms |")
        );
        std::fs::remove_dir_all(&root).unwrap();
    }
}
