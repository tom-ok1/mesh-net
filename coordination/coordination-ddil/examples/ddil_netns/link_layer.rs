use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use coordination_ddil::transcript::Millis;
use futures_util::future::{join, join_all};
use tokio::process::Child;

use super::link_digest::{self, NodeRecord};
use super::netns::{Invocation, Names};
use super::say;

const SNAPSHOT_WITHIN: Duration = Duration::from_secs(5);

const STOP_WITHIN: Duration = Duration::from_secs(2);

const STAMP: &str = "+[%Y-%m-%dT%H:%M:%S.%N]";

const ZONE: &str = "UTC0";

pub(crate) const NEIGHBOURS_AT_START: &str = "== neighbours at the start";
pub(crate) const TRANSITIONS: &str = "== transitions";
pub(crate) const NEIGHBOURS_AT_END: &str = "== neighbours at the end";
pub(crate) const NTABLE_AT_START: &str = "== ntable at the start";
pub(crate) const NTABLE_AT_END: &str = "== ntable at the end";
pub(crate) const NSTAT_AT_END: &str = "== nstat at the end";
pub(crate) const SAMPLES: &str = "== samples";
pub(crate) const CLOCK: &str = "== the cell's clock";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NodeCommands {
    pub(crate) monitor: Invocation,
    pub(crate) sampler: Invocation,
    pub(crate) neighbours: Invocation,
    pub(crate) ntable: Invocation,
    pub(crate) nstat: Invocation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Commands {
    pub(crate) nodes: Vec<NodeCommands>,
}

fn sample_loop() -> String {
    format!("while :; do date '{STAMP}'; tc -s qdisc show; sleep 1; done")
}

#[expect(
    clippy::disallowed_methods,
    reason = "R-001: the wall time only labels the clock file of a cell the netns harness plays in real time, to line the cell's clock up with the stamps of `ip -ts` and `date`; no cell's behaviour or verdict depends on it"
)]
fn wall_time() -> SystemTime {
    SystemTime::now()
}

fn stamp(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = since.as_secs();
    let (year, month, day) = civil_from_days(seconds / 86_400);
    let of_day = seconds % 86_400;
    format!(
        "[{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}]",
        of_day / 3_600,
        of_day / 60 % 60,
        of_day % 60,
        since.subsec_nanos()
    )
}

fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let days = days + 719_468;
    let era = days / 146_097;
    let day_of_era = days % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * from_march + 2) / 5 + 1;
    let month = if from_march < 10 {
        from_march + 3
    } else {
        from_march - 9
    };
    (era * 400 + year_of_era + u64::from(month <= 2), month, day)
}

pub(crate) fn commands(names: &Names, nodes: usize) -> Commands {
    let sample = sample_loop();
    let nodes = (0..nodes)
        .map(|node| {
            let ns = names.namespace(node);
            NodeCommands {
                monitor: Invocation::new(
                    "ip",
                    &[
                        "netns", "exec", &ns, "stdbuf", "-oL", "ip", "-ts", "-6", "monitor",
                        "neigh",
                    ],
                ),
                sampler: Invocation::new(
                    "ip",
                    &[
                        "netns", "exec", &ns, "nice", "-n", "19", "sh", "-c", &sample,
                    ],
                ),
                neighbours: Invocation::new("ip", &["-n", &ns, "-6", "-s", "neigh", "show"]),
                ntable: Invocation::new("ip", &["-n", &ns, "-6", "-s", "-s", "ntable", "show"]),
                nstat: Invocation::new("ip", &["netns", "exec", &ns, "nstat", "-asz"]),
            }
        })
        .collect();
    Commands { nodes }
}

pub(crate) fn signal(signal: &str, groups: &[u32]) -> Option<Invocation> {
    let groups = groups
        .iter()
        .filter(|&&group| group > 1)
        .map(|group| format!("-{group}"));
    let args: Vec<String> = ["-s", signal, "--"]
        .map(str::to_owned)
        .into_iter()
        .chain(groups)
        .collect();
    (args.len() > 3).then_some(Invocation {
        program: "kill",
        args,
    })
}

pub(crate) fn kept(name: &str) -> bool {
    const LOST: [&str; 6] = [
        "Discards",
        "NoRoutes",
        "Errors",
        "Fails",
        "Truncated",
        "NoPorts",
    ];
    name.starts_with("Icmp6")
        || ((name.starts_with("Ip6") || name.starts_with("Udp6"))
            && LOST.iter().any(|word| name.contains(word)))
}

pub(crate) fn kept_lines(nstat: &str) -> String {
    nstat
        .lines()
        .filter(|line| line.starts_with('#') || line.split_whitespace().next().is_some_and(kept))
        .flat_map(|line| [line, "\n"])
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Files {
    dir: PathBuf,
    stem: String,
}

impl Files {
    pub(crate) fn new(dir: &Path, stem: &str) -> Self {
        Self {
            dir: dir.to_path_buf(),
            stem: stem.to_owned(),
        }
    }

    fn named(&self, rest: &str) -> PathBuf {
        self.dir.join(format!("{}.{rest}", self.stem))
    }

    pub(crate) fn neighbours(&self, node: usize) -> PathBuf {
        self.named(&format!("n{node}.neigh.log"))
    }

    pub(crate) fn qdiscs(&self, node: usize) -> PathBuf {
        self.named(&format!("n{node}.qdisc.log"))
    }

    pub(crate) fn counters(&self, node: usize) -> PathBuf {
        self.named(&format!("n{node}.counters.log"))
    }

    pub(crate) fn clock(&self) -> PathBuf {
        self.named("clock.log")
    }

    pub(crate) fn digest(&self) -> PathBuf {
        self.named("link-layer.txt")
    }

    pub(crate) fn digest_of(&self, nodes: usize) -> String {
        let texts: Vec<[String; 3]> = (0..nodes)
            .map(|node| {
                [
                    text_of(&self.neighbours(node)),
                    text_of(&self.qdiscs(node)),
                    text_of(&self.counters(node)),
                ]
            })
            .collect();
        let records: Vec<NodeRecord<'_>> = texts
            .iter()
            .map(|[neighbours, qdiscs, counters]| NodeRecord {
                neighbours,
                qdiscs,
                counters,
            })
            .collect();
        link_digest::digest(&self.stem, &text_of(&self.clock()), &records)
    }
}

fn text_of(path: &Path) -> String {
    std::fs::read(path).map_or_else(
        |_| String::new(),
        |bytes| String::from_utf8_lossy(&bytes).into_owned(),
    )
}

#[derive(Debug, Default)]
struct Problems(BTreeMap<&'static str, (Vec<String>, String)>);

impl Problems {
    fn add(&mut self, what: &'static str, node: Option<usize>, why: String) {
        let (wheres, _) = self.0.entry(what).or_insert_with(|| (Vec::new(), why));
        wheres.push(node.map_or_else(|| "the cell".to_owned(), |node| format!("n{node}")));
    }

    fn lines(&self, cell: &str) -> Vec<String> {
        self.0
            .iter()
            .map(|(what, (wheres, why))| {
                format!(
                    "link layer of {cell}: {what} failed in {}: {why}",
                    wheres.join(", ")
                )
            })
            .collect()
    }
}

#[derive(Debug)]
struct Running {
    what: &'static str,
    node: Option<usize>,
    child: Child,
    group: u32,
    file: PathBuf,
}

impl Running {
    fn spawn(
        what: &'static str,
        node: Option<usize>,
        call: &Invocation,
        file: &Path,
    ) -> Result<Running, String> {
        let out = OpenOptions::new()
            .create(true)
            .append(true)
            .open(file)
            .map_err(|e| format!("{}: {e}", file.display()))?;
        let err = out
            .try_clone()
            .map_err(|e| format!("{}: {e}", file.display()))?;
        let child = tokio::process::Command::new(call.program)
            .args(&call.args)
            .env("TZ", ZONE)
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("`{call}`: {e}"))?;
        let group = child
            .id()
            .ok_or_else(|| format!("`{call}` has no process id"))?;
        Ok(Running {
            what,
            node,
            child,
            group,
            file: file.to_path_buf(),
        })
    }

    fn running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
}

async fn snapshot(call: &Invocation) -> Result<String, String> {
    let output = tokio::process::Command::new(call.program)
        .args(&call.args)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(SNAPSHOT_WITHIN, output).await {
        Err(_) => Err(format!(
            "`{call}` gave no answer within {} s",
            SNAPSHOT_WITHIN.as_secs()
        )),
        Ok(Err(e)) => Err(format!("`{call}`: {e}")),
        Ok(Ok(output)) if output.status.success() => {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        }
        Ok(Ok(output)) => Err(format!(
            "`{call}`: {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    }
}

async fn snapshots<'a>(calls: impl Iterator<Item = &'a Invocation>) -> Vec<Result<String, String>> {
    join_all(calls.map(snapshot)).await
}

fn part(heading: &str, call: &Invocation, result: Result<&str, &str>) -> String {
    let body = match result {
        Ok(out) if out.is_empty() || out.ends_with('\n') => out.to_owned(),
        Ok(out) => format!("{out}\n"),
        Err(why) => format!("failed: {why}\n"),
    };
    format!("{heading}\n$ {call}\n{body}")
}

fn append(path: &Path, text: &str) -> std::io::Result<()> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(text.as_bytes())
}

fn send(signal: &str, running: &mut [Running], problems: &mut Problems) {
    let groups: Vec<u32> = running.iter().map(|each| each.group).collect();
    let Some(call) = self::signal(signal, &groups) else {
        return;
    };
    let sent = std::process::Command::new(call.program)
        .args(&call.args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if let Err(e) = sent {
        problems.add("signalling", None, format!("`{call}`: {e}"));
        for each in running {
            let _ = each.child.start_kill();
        }
    }
}

async fn reap(running: &mut [Running]) {
    let waits = join_all(running.iter_mut().map(|each| each.child.wait()));
    let _ = tokio::time::timeout(STOP_WITHIN, waits).await;
}

async fn stop(running: &mut Vec<Running>, problems: &mut Problems) {
    let mut live = Vec::new();
    for mut each in running.drain(..) {
        match each.child.try_wait() {
            Ok(None) => live.push(each),
            Ok(Some(status)) => problems.add(
                each.what,
                each.node,
                format!(
                    "it ended by itself ({status}); what it wrote is in {}",
                    each.file.display()
                ),
            ),
            Err(e) => problems.add(each.what, each.node, format!("not waited for: {e}")),
        }
    }
    send("TERM", &mut live, problems);
    reap(&mut live).await;
    let mut stubborn: Vec<Running> = live.into_iter().filter_map(still).collect();
    if stubborn.is_empty() {
        return;
    }
    send("KILL", &mut stubborn, problems);
    for each in &mut stubborn {
        let _ = each.child.start_kill();
    }
    reap(&mut stubborn).await;
    for mut each in stubborn {
        if each.running() {
            problems.add(
                each.what,
                each.node,
                "still running after SIGKILL; the removal of the namespaces kills it".to_owned(),
            );
        }
    }
}

fn still(mut each: Running) -> Option<Running> {
    each.running().then_some(each)
}

#[derive(Debug)]
pub(crate) struct Recording {
    cell: String,
    commands: Commands,
    files: Files,
    running: Vec<Running>,
    clock: bool,
    problems: Problems,
}

impl Recording {
    pub(crate) async fn start(commands: Commands, files: Files, cell: String) -> Recording {
        let mut recording = Recording {
            cell,
            commands,
            files,
            running: Vec::new(),
            clock: false,
            problems: Problems::default(),
        };
        recording.begin().await;
        recording
    }

    async fn begin(&mut self) {
        let nodes = &self.commands.nodes;
        let (neighbours, ntables) = join(
            snapshots(nodes.iter().map(|each| &each.neighbours)),
            snapshots(nodes.iter().map(|each| &each.ntable)),
        )
        .await;
        let starts = neighbours.iter().zip(&ntables);
        for (node, (each, (neighbours, ntable))) in nodes.iter().zip(starts).enumerate() {
            if let Err(why) = neighbours {
                self.problems
                    .add("the neighbours at the start", Some(node), why.clone());
            }
            if let Err(why) = ntable {
                self.problems
                    .add("the ntable at the start", Some(node), why.clone());
            }
            let neigh = self.files.neighbours(node);
            let counters = self.files.counters(node);
            let qdiscs = self.files.qdiscs(node);
            let written = std::fs::write(
                &neigh,
                part(
                    NEIGHBOURS_AT_START,
                    &each.neighbours,
                    neighbours.as_deref().map_err(String::as_str),
                ) + &format!("{TRANSITIONS}\n$ {}\n", each.monitor),
            )
            .and_then(|()| {
                std::fs::write(
                    &counters,
                    part(
                        NTABLE_AT_START,
                        &each.ntable,
                        ntable.as_deref().map_err(String::as_str),
                    ),
                )
            })
            .and_then(|()| std::fs::write(&qdiscs, format!("{SAMPLES}\n$ {}\n", each.sampler)));
            if let Err(e) = written {
                self.problems
                    .add("the files of the record", Some(node), e.to_string());
                continue;
            }
            for (what, call, file) in [
                ("the neighbour monitor", &each.monitor, &neigh),
                ("the qdisc sampler", &each.sampler, &qdiscs),
            ] {
                match Running::spawn(what, Some(node), call, file) {
                    Ok(running) => self.running.push(running),
                    Err(why) => self.problems.add(what, Some(node), why),
                }
            }
        }
        let clock = self.files.clock();
        match std::fs::write(&clock, format!("{CLOCK}\n")) {
            Ok(()) => self.clock = true,
            Err(e) => {
                self.problems
                    .add("the clock file", None, format!("{}: {e}", clock.display()));
            }
        }
    }

    pub(crate) fn mark(&mut self, now: Millis) {
        if !self.clock {
            return;
        }
        let line = format!("{} cell {now} ms\n", stamp(wall_time()));
        if let Err(e) = append(&self.files.clock(), &line) {
            self.problems
                .add("the clock line", None, format!("cell {now} ms: {e}"));
            self.clock = false;
        }
    }

    pub(crate) async fn finish(mut self, now: Millis) -> Vec<String> {
        self.mark(now);
        let nodes = &self.commands.nodes;
        let (neighbours, (ntables, nstats)) = join(
            snapshots(nodes.iter().map(|each| &each.neighbours)),
            join(
                snapshots(nodes.iter().map(|each| &each.ntable)),
                snapshots(nodes.iter().map(|each| &each.nstat)),
            ),
        )
        .await;
        stop(&mut self.running, &mut self.problems).await;
        let ends = neighbours.iter().zip(ntables.iter().zip(&nstats));
        for (node, (each, (neighbours, (ntable, nstat)))) in nodes.iter().zip(ends).enumerate() {
            for (what, result) in [
                ("the neighbours at the end", neighbours),
                ("the ntable at the end", ntable),
                ("nstat at the end", nstat),
            ] {
                if let Err(why) = result {
                    self.problems.add(what, Some(node), why.clone());
                }
            }
            let nstat: Result<String, String> =
                nstat.as_deref().map(kept_lines).map_err(String::clone);
            let written = append(
                &self.files.neighbours(node),
                &part(
                    NEIGHBOURS_AT_END,
                    &each.neighbours,
                    neighbours.as_deref().map_err(String::as_str),
                ),
            )
            .and_then(|()| {
                append(
                    &self.files.counters(node),
                    &(part(
                        NTABLE_AT_END,
                        &each.ntable,
                        ntable.as_deref().map_err(String::as_str),
                    ) + &part(
                        NSTAT_AT_END,
                        &each.nstat,
                        nstat.as_deref().map_err(String::as_str),
                    )),
                )
            });
            if let Err(e) = written {
                self.problems
                    .add("the files of the record", Some(node), e.to_string());
            }
        }
        let digest = self.files.digest_of(nodes.len());
        if let Err(e) = std::fs::write(self.files.digest(), digest) {
            self.problems.add("the digest", None, e.to_string());
        }
        let lines = self.problems.lines(&self.cell);
        for line in &lines {
            say(line);
        }
        lines
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        let mut live: Vec<u32> = Vec::new();
        for each in &mut self.running {
            if each.running() {
                live.push(each.group);
            }
        }
        if let Some(call) = signal("KILL", &live) {
            let _ = std::process::Command::new(call.program)
                .args(&call.args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(script: &str) -> Invocation {
        Invocation::new("sh", &["-c", script])
    }

    fn report(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ddil-link-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path).unwrap_or_default()
    }

    fn has_line(path: &Path, start: &str) -> bool {
        read(path).lines().any(|line| line.starts_with(start))
    }

    fn gone(pid: &str) -> bool {
        let out = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", pid])
            .output()
            .unwrap();
        let state = String::from_utf8_lossy(&out.stdout);
        state.trim().is_empty() || state.trim().starts_with('Z')
    }

    async fn within_5_s(mut condition: impl FnMut() -> bool) -> bool {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for _ in 0..250 {
            tick.tick().await;
            if condition() {
                return true;
            }
        }
        false
    }

    fn after(text: &str, key: &str) -> String {
        text.lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap_or_else(|| panic!("no `{key}` in:\n{text}"))
            .trim()
            .to_owned()
    }

    #[test]
    fn the_record_runs_these_commands_in_each_namespace() {
        let commands = commands(&Names::of_process(7), 2);
        assert_eq!(commands.nodes.len(), 2);
        let n1 = &commands.nodes[1];
        assert_eq!(
            n1.monitor.to_string(),
            "ip netns exec mddil-7-n1 stdbuf -oL ip -ts -6 monitor neigh"
        );
        assert_eq!(
            n1.sampler.to_string(),
            "ip netns exec mddil-7-n1 nice -n 19 sh -c while :; do date \
             '+[%Y-%m-%dT%H:%M:%S.%N]'; tc -s qdisc show; sleep 1; done"
        );
        assert_eq!(
            n1.sampler.args.last().map(String::as_str),
            Some("while :; do date '+[%Y-%m-%dT%H:%M:%S.%N]'; tc -s qdisc show; sleep 1; done"),
            "the loop is one argument of sh"
        );
        assert_eq!(
            n1.neighbours.to_string(),
            "ip -n mddil-7-n1 -6 -s neigh show"
        );
        assert_eq!(
            n1.ntable.to_string(),
            "ip -n mddil-7-n1 -6 -s -s ntable show"
        );
        assert_eq!(n1.nstat.to_string(), "ip netns exec mddil-7-n1 nstat -asz");
        assert_eq!(
            signal("TERM", &[1_234, 77]).map(|c| c.to_string()),
            Some("kill -s TERM -- -1234 -77".into())
        );
        assert_eq!(signal("KILL", &[]), None);
        assert_eq!(
            signal("KILL", &[0, 1]),
            None,
            "kill -- -1 would reach every process"
        );
    }

    #[test]
    fn the_wall_time_is_written_in_utc_as_ip_ts_writes_it() {
        let at = |seconds, nanos| stamp(UNIX_EPOCH + Duration::new(seconds, nanos));
        assert_eq!(at(0, 0), "[1970-01-01T00:00:00.000000000]");
        assert_eq!(
            at(1_796_032_833, 1_207_000),
            "[2026-11-30T10:00:33.001207000]"
        );
        assert_eq!(
            at(1_709_251_199, 999_999_999),
            "[2024-02-29T23:59:59.999999999]"
        );
        assert_eq!(at(951_868_800, 0), "[2000-03-01T00:00:00.000000000]");
        let before_1970 = UNIX_EPOCH.checked_sub(Duration::from_secs(1)).unwrap();
        assert_eq!(stamp(before_1970), "[1970-01-01T00:00:00.000000000]");
    }

    #[test]
    fn date_in_the_zone_of_the_diagnostics_agrees_with_the_clock_file() {
        let minute = |stamp: String| stamp.get(1..17).unwrap().to_owned();
        let earlier = minute(stamp(wall_time()));
        let out = std::process::Command::new("date")
            .arg("+%Y-%m-%dT%H:%M")
            .env("TZ", ZONE)
            .output()
            .unwrap();
        let later = minute(stamp(wall_time()));
        let date = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        assert!(
            date == earlier || date == later,
            "{date}: {earlier}..{later}"
        );
    }

    #[test]
    fn the_files_of_a_cell_sort_with_its_node_logs() {
        let files = Files::new(Path::new("/r/limited-9k6"), "nominal-1");
        let names: Vec<String> = [
            files.neighbours(2),
            files.qdiscs(2),
            files.counters(2),
            files.clock(),
            files.digest(),
        ]
        .iter()
        .map(|p| p.display().to_string())
        .collect();
        assert_eq!(
            names,
            [
                "/r/limited-9k6/nominal-1.n2.neigh.log",
                "/r/limited-9k6/nominal-1.n2.qdisc.log",
                "/r/limited-9k6/nominal-1.n2.counters.log",
                "/r/limited-9k6/nominal-1.clock.log",
                "/r/limited-9k6/nominal-1.link-layer.txt",
            ]
        );
    }

    #[test]
    fn the_counters_kept_are_icmpv6_and_the_lost_packets_of_ipv6_and_udp() {
        let nstat = "\
#kernel
IpInReceives                    0                  0.0
Ip6InReceives                   1520               0.0
Ip6InDiscards                   0                  0.0
Ip6OutDiscards                  2                  0.0
Ip6OutNoRoutes                  0                  0.0
Ip6InDelivers                   1500               0.0
Icmp6InNeighborSolicits         6                  0.0
Icmp6OutNeighborAdvertisements  6                  0.0
Icmp6InType135                  6                  0.0
Udp6InDatagrams                 1400               0.0
Udp6RcvbufErrors                3                  0.0
Udp6NoPorts                     0                  0.0
TcpExtTCPHPHits                 0                  0.0
";
        assert_eq!(
            kept_lines(nstat),
            "\
#kernel
Ip6InDiscards                   0                  0.0
Ip6OutDiscards                  2                  0.0
Ip6OutNoRoutes                  0                  0.0
Icmp6InNeighborSolicits         6                  0.0
Icmp6OutNeighborAdvertisements  6                  0.0
Icmp6InType135                  6                  0.0
Udp6RcvbufErrors                3                  0.0
Udp6NoPorts                     0                  0.0
"
        );
        assert!(kept("Icmp6OutNeighborSolicits") && kept("Ip6InTruncatedPkts"));
        assert!(!kept("Ip6OutRequests") && !kept("UdpInErrors"));
    }

    const TRANSITION: &str =
        "[2026-11-30T10:00:33.001207] fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 PROBE";

    fn stand_ins() -> Commands {
        let node = |monitor: Invocation, ntable: Invocation, nstat: Invocation| NodeCommands {
            monitor,
            sampler: sh("echo \"sampler $$\"; while :; do \
                 echo '[2026-11-30T10:00:31.000000000]'; \
                 echo 'qdisc netem 8001: dev ddil1 root refcnt 2 limit 256 rate 9600bit'; \
                 echo ' Sent 100 bytes 2 pkt (dropped 0, overlimits 0 requeues 0)'; \
                 echo ' backlog 1500b 1p requeues 0'; sleep 0.05; done"),
            neighbours: sh(
                "echo 'fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 ref 1 used 0/0/0 probes 1 REACHABLE'",
            ),
            ntable,
            nstat,
        };
        Commands {
            nodes: vec![
                node(
                    sh(&format!(
                        "echo '{TRANSITION}'; echo \"zone $TZ\"; sleep 30 & echo \"child $!\"; \
                         echo \"leader $$\"; wait"
                    )),
                    sh("printf 'inet6 ndisc_cache \\n    stats allocs 1 res_failed 0 \\n'"),
                    sh(
                        "printf '#kernel\\nIcmp6OutNeighborSolicits        9                  0.0\\nTcpExtTCPHPHits 4 0.0\\n'",
                    ),
                ),
                node(
                    sh("echo 'exec of \"stdbuf\" failed: No such file or directory' >&2; exit 1"),
                    sh("echo 'Cannot open netlink socket' >&2; exit 3"),
                    Invocation::new("ddil-no-such-nstat", &[]),
                ),
            ],
        }
    }

    #[tokio::test]
    async fn a_recording_writes_its_files_and_leaves_nothing_running() {
        let dir = report("lifecycle");
        let files = Files::new(&dir, "nominal-1");
        let mut recording =
            Recording::start(stand_ins(), files.clone(), "nominal on test".into()).await;
        let neigh = files.neighbours(0);
        assert!(within_5_s(|| has_line(&neigh, "leader ")).await);
        assert!(within_5_s(|| has_line(&files.qdiscs(0), " backlog 1500b")).await);
        let n1_monitor_ended = within_5_s(|| {
            recording
                .running
                .iter_mut()
                .filter(|each| each.node == Some(1) && each.what == "the neighbour monitor")
                .all(|each| !each.running())
        });
        assert!(n1_monitor_ended.await);
        recording.mark(0);
        let said = tokio::time::timeout(Duration::from_secs(10), recording.finish(1_234))
            .await
            .expect("finish ends within its bounds");

        let n0 = read(&neigh);
        assert!(
            n0.starts_with(
                "== neighbours at the start\n$ sh -c echo 'fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 ref 1 used 0/0/0 probes 1 REACHABLE'\n\
                 fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 ref 1 used 0/0/0 probes 1 REACHABLE\n\
                 == transitions\n$ sh -c "
            ),
            "{n0}"
        );
        let end = n0.find("== neighbours at the end\n").expect(&n0);
        assert!(n0.find(TRANSITION).is_some_and(|at| at < end), "{n0}");
        assert_eq!(after(&n0, "zone "), ZONE, "{n0}");
        let (child, leader) = (after(&n0, "child "), after(&n0, "leader "));
        let sampler = after(&read(&files.qdiscs(0)), "sampler ");
        for pid in [&child, &leader, &sampler] {
            assert!(within_5_s(|| gone(pid)).await, "{pid} still runs");
        }
        let counters = read(&files.counters(0));
        assert!(
            counters.contains("== ntable at the start\n")
                && counters.contains("== ntable at the end\n")
                && counters.contains("== nstat at the end\n$ sh -c printf")
                && counters
                    .ends_with("#kernel\nIcmp6OutNeighborSolicits        9                  0.0\n"),
            "{counters}"
        );
        let n1 = read(&files.neighbours(1));
        assert!(
            n1.contains("\nexec of \"stdbuf\" failed: No such file or directory\n"),
            "{n1}"
        );
        let n1_counters = read(&files.counters(1));
        assert!(
            n1_counters.contains("failed: `sh -c echo 'Cannot open netlink socket' >&2; exit 3`: exit status: 3: Cannot open netlink socket")
                && n1_counters.contains("== nstat at the end\n$ ddil-no-such-nstat\nfailed: `ddil-no-such-nstat`: "),
            "{n1_counters}"
        );
        let clock = read(&files.clock());
        let ["== the cell's clock", start, end] = clock.lines().collect::<Vec<_>>()[..] else {
            panic!("{clock}");
        };
        let (start, end) = (
            start.strip_suffix(" cell 0 ms"),
            end.strip_suffix(" cell 1234 ms"),
        );
        let (start, end) = start.zip(end).expect(&clock);
        assert!(
            start.len() == 31 && start.starts_with("[20") && start <= end,
            "{clock}"
        );
        assert_eq!(
            said.iter()
                .map(|l| l.split(" failed in ").next().unwrap())
                .collect::<Vec<_>>(),
            [
                "link layer of nominal on test: nstat at the end",
                "link layer of nominal on test: the neighbour monitor",
                "link layer of nominal on test: the ntable at the end",
                "link layer of nominal on test: the ntable at the start",
            ],
            "{said:?}"
        );
        assert!(
            said[1].contains(" failed in n1: it ended by itself (exit status: 1)"),
            "{said:?}"
        );
        let digest = read(&files.digest());
        assert!(
            digest.contains(&format!("the cell's clock read 0 ms at {start}")),
            "the digest reads the clock file: {digest}"
        );
        assert!(
            digest.contains(" n0 fe80::1 dev ddil1 lladdr 02:00:00:00:00:01 PROBE"),
            "{digest}"
        );
        assert!(digest.contains("Icmp6OutNeighborSolicits 9"), "{digest}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_diagnostic_that_ignores_sigterm_is_killed() {
        let dir = report("stubborn");
        let files = Files::new(&dir, "nominal-1");
        let quiet = sh("true");
        let commands = Commands {
            nodes: vec![NodeCommands {
                monitor: sh("trap '' TERM; echo \"leader $$\"; while :; do sleep 0.05; done"),
                sampler: quiet.clone(),
                neighbours: quiet.clone(),
                ntable: quiet.clone(),
                nstat: quiet,
            }],
        };
        let recording = Recording::start(commands, files.clone(), "stubborn".into()).await;
        let neigh = files.neighbours(0);
        assert!(within_5_s(|| has_line(&neigh, "leader ")).await);
        let said = tokio::time::timeout(Duration::from_secs(15), recording.finish(5))
            .await
            .expect("finish ends within its bounds");
        let leader = after(&read(&neigh), "leader ");
        assert!(within_5_s(|| gone(&leader)).await, "{leader} still runs");
        assert_eq!(
            said.iter().filter(|l| l.contains("monitor")).count(),
            0,
            "{said:?}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_recording_dropped_mid_cell_kills_what_it_started() {
        let dir = report("dropped");
        let files = Files::new(&dir, "nominal-1");
        let quiet = sh("true");
        let commands = Commands {
            nodes: vec![NodeCommands {
                monitor: sh("sleep 30 & echo \"child $!\"; echo \"leader $$\"; wait"),
                sampler: quiet.clone(),
                neighbours: quiet.clone(),
                ntable: quiet.clone(),
                nstat: quiet,
            }],
        };
        let recording = Recording::start(commands, files.clone(), "dropped".into()).await;
        let neigh = files.neighbours(0);
        assert!(within_5_s(|| has_line(&neigh, "leader ")).await);
        drop(recording);
        let text = read(&neigh);
        for pid in [after(&text, "child "), after(&text, "leader ")] {
            assert!(within_5_s(|| gone(&pid)).await, "{pid} still runs");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
