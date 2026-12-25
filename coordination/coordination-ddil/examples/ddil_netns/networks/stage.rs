use std::fs::File;
use std::io::Write as _;
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use coordination_ddil::player::{MESH, issuer, key_seed, members};
use coordination_ddil::transcript::{Millis, hex};
use futures_util::StreamExt;
use futures_util::future::{LocalBoxFuture, join_all};
use futures_util::stream::{FuturesUnordered, LocalBoxStream, SelectAll};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{ChildStderr, Command};

use super::super::netns::{self, Names};
use super::super::plan::{NETNS_PORT, Spawn, local_addresses};
use super::layout::{Act, Delivery, Due, Run, invocations, timeline};
use super::observe::{self, Round, Seen};
use super::verdict::{Event, What};

const SEED: u64 = 1;
const LOCAL_PORT: u16 = 47_350;
const A_TASK_ENDS_WITHIN: Duration = Duration::from_secs(45);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Place {
    Namespace(String),
    Loopback {
        listen: SocketAddr,
        dial: Option<SocketAddr>,
    },
}

pub(crate) fn places(names: Option<&Names>, run: &Run) -> Result<Vec<Place>, String> {
    if let Some(names) = names {
        return Ok((0..run.nodes)
            .map(|node| Place::Namespace(names.namespace(node)))
            .collect());
    }
    let addresses = local_addresses(run.nodes, LOCAL_PORT)?;
    Ok(addresses
        .iter()
        .enumerate()
        .map(|(node, &listen)| Place::Loopback {
            listen,
            dial: addresses.get(node + 1).copied(),
        })
        .collect())
}

fn text(path: &Path) -> String {
    path.display().to_string()
}

fn configuration(dir: &Path) -> String {
    format!(
        "[node]\nlisten = \"[::]:{NETNS_PORT}\"\nmesh = \"{MESH}\"\nissuer = \"{}\"\nmembers_files = [\"{}\"]\n",
        hex(&issuer()),
        text(&dir.join("members"))
    )
}

fn socket(dir: &Path, node: usize) -> PathBuf {
    dir.join(format!("n{node}.sock"))
}

fn admin(dir: &Path, node: usize) -> PathBuf {
    dir.join(format!("n{node}.admin"))
}

fn seed_file(dir: &Path, node: usize) -> PathBuf {
    dir.join(format!("n{node}.seed"))
}

fn daemon(meshd: &str, dir: &Path, node: usize, place: &Place) -> Spawn {
    let mut args = vec![
        "run".to_owned(),
        "--config".to_owned(),
        text(&dir.join("meshd.toml")),
        "--seed-file".to_owned(),
        text(&seed_file(dir, node)),
        "--socket".to_owned(),
        text(&socket(dir, node)),
        "--admin-socket".to_owned(),
        text(&admin(dir, node)),
    ];
    match place {
        Place::Namespace(ns) => {
            let mut inside = ["netns", "exec", ns, meshd].map(str::to_owned).to_vec();
            inside.extend(args);
            Spawn {
                program: "ip".to_owned(),
                args: inside,
            }
        }
        Place::Loopback { listen, dial } => {
            args.extend(["--listen".to_owned(), listen.to_string()]);
            args.push("--no-discover".to_owned());
            if let Some(dial) = dial {
                args.extend(["--dial".to_owned(), dial.to_string()]);
            }
            Spawn {
                program: meshd.to_owned(),
                args,
            }
        }
    }
}

fn prepare(dir: &Path, nodes: usize) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let seeds: Vec<[u8; 32]> = (0..nodes).map(|node| key_seed(SEED, node)).collect();
    let records = members(&seeds).map_err(std::io::Error::other)?;
    let records: Vec<String> = records.iter().map(ToString::to_string).collect();
    std::fs::write(dir.join("members"), records.join("\n"))?;
    std::fs::write(dir.join("meshd.toml"), configuration(dir))?;
    for (node, seed) in seeds.iter().enumerate() {
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(seed_file(dir, node))?;
        file.write_all(hex(seed).as_bytes())?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Programs {
    pub(crate) meshd: String,
    pub(crate) app: String,
}

struct Work(PathBuf);

impl Drop for Work {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

enum Done {
    Round(Millis, Vec<(usize, Result<String, String>)>),
    Probe(Millis, Delivery, usize, Result<(), String>),
    Ended(String),
}

type Lines = LocalBoxStream<'static, (usize, String)>;

fn lines_of(node: usize, stderr: ChildStderr) -> Lines {
    futures_util::stream::unfold(
        BufReader::new(stderr).lines(),
        move |mut lines| async move {
            let line = lines.next_line().await.ok()??;
            Some(((node, line), lines))
        },
    )
    .boxed_local()
}

pub(crate) struct Stage<'a> {
    run: &'a Run,
    programs: &'a Programs,
    names: &'a Names,
    places: Vec<Place>,
    work: Work,
    report: &'a Path,
    now: Millis,
    log: File,
    dumps: File,
    lines: SelectAll<Lines>,
    doing: FuturesUnordered<LocalBoxFuture<'static, Done>>,
    asked: usize,
    started: Vec<usize>,
    events: Vec<Event>,
}

async fn said(program: String, args: Vec<String>, within: Duration) -> Result<String, String> {
    let output = Command::new(&program)
        .args(&args)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(within, output).await {
        Err(_) => Err(format!("no end within {within:?}")),
        Ok(Err(e)) => Err(format!("`{program}`: {e}")),
        Ok(Ok(output)) if output.status.success() => {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        }
        Ok(Ok(output)) => Err(format!(
            "{}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )),
    }
}

impl<'a> Stage<'a> {
    pub(crate) fn new(
        run: &'a Run,
        programs: &'a Programs,
        names: &'a Names,
        places: Vec<Place>,
        report: &'a Path,
    ) -> std::io::Result<Self> {
        let dir = std::env::temp_dir().join(format!("{}-{}", names.switch(), run.name));
        let work = Work(dir);
        prepare(&work.0, run.nodes)?;
        std::fs::create_dir_all(report)?;
        Ok(Self {
            run,
            programs,
            names,
            places,
            work,
            report,
            now: 0,
            log: File::create(report.join("nodes.log"))?,
            dumps: File::create(report.join("dumps.jsonl"))?,
            lines: SelectAll::new(),
            doing: FuturesUnordered::new(),
            asked: 0,
            started: Vec::new(),
            events: Vec::new(),
        })
    }

    pub(crate) async fn play(mut self) -> Result<Vec<Event>, String> {
        let mut tick = tokio::time::interval(Duration::from_millis(5));
        let start = tick.tick().await;
        let mut timeline = timeline(self.run).into_iter().peekable();
        while timeline.peek().is_some() || self.asked > 0 {
            tokio::select! {
                biased;
                at = tick.tick() => {
                    self.now = Millis::try_from((at - start).as_millis()).unwrap_or(Millis::MAX);
                    while let Some((_, due)) = timeline.next_if(|(at, _)| *at <= self.now) {
                        self.due(due)?;
                    }
                }
                Some((node, line)) = self.lines.next(), if !self.lines.is_empty() => {
                    self.heard(node, line).map_err(|e| format!("n{node}: {e}"))?;
                }
                Some(done) = self.doing.next(), if !self.doing.is_empty() => {
                    self.done(done).map_err(|e| format!("the dumps: {e}"))?;
                }
            }
        }
        self.events.sort_by_key(|event| event.at);
        Ok(self.events)
    }

    fn due(&mut self, due: Due) -> Result<(), String> {
        match due {
            Due::Phase(n) => {
                let acts = self.run.phases.get(n).map(|phase| phase.acts.clone());
                for act in acts.unwrap_or_default() {
                    for call in invocations(self.names, self.run, act) {
                        netns::execute(&call).map_err(|e| format!("at {} ms: {e}", self.now))?;
                    }
                    if let Act::Start(node) = act {
                        self.start(node).map_err(|e| format!("n{node}: {e}"))?;
                    }
                }
            }
            Due::Round => self.ask(),
            Due::Probe { delivery, number } => self.probe(delivery, number),
        }
        Ok(())
    }

    fn start(&mut self, node: usize) -> std::io::Result<()> {
        let place = self.places.get(node);
        let place = place.ok_or_else(|| std::io::Error::other("no such node"))?;
        let spawn = daemon(&self.programs.meshd, &self.work.0, node, place);
        let mut child = Command::new(&spawn.program)
            .args(&spawn.args)
            .env_remove("RUST_LOG")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        if let Some(stderr) = child.stderr.take() {
            self.lines.push(lines_of(node, stderr));
        }
        self.started.push(node);
        self.doing.push(Box::pin(async move {
            let status = child.wait().await;
            Done::Ended(format!("meshd of n{node} ({status:?})"))
        }));
        Ok(())
    }

    fn serve(&mut self, node: usize) -> std::io::Result<()> {
        let log = File::create(self.report.join(format!("n{node}.app.log")))?;
        let mut child = Command::new(&self.programs.app)
            .arg("serve")
            .arg(socket(&self.work.0, node))
            .arg(entity(node))
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log)
            .kill_on_drop(true)
            .spawn()?;
        self.doing.push(Box::pin(async move {
            let status = child.wait().await;
            Done::Ended(format!("the application of n{node} ({status:?})"))
        }));
        Ok(())
    }

    fn heard(&mut self, node: usize, line: String) -> std::io::Result<()> {
        writeln!(self.log, "{} n{node} {line}", self.now)?;
        if observe::serves(&line) {
            self.serve(node)?;
        }
        if observe::loses_a_route(&line) {
            self.events.push(Event {
                at: self.now,
                what: What::RouteLost { node, line },
            });
        }
        Ok(())
    }

    fn ask(&mut self) {
        let asked = self.now;
        let each: Vec<_> = self
            .started
            .iter()
            .map(|&node| {
                let args = ["dump", "--admin-socket", &text(&admin(&self.work.0, node))];
                let args = args.map(str::to_owned).to_vec();
                let answer = said(self.programs.meshd.clone(), args, Duration::from_secs(10));
                async move { (node, answer.await) }
            })
            .collect();
        self.asked += 1;
        self.doing.push(Box::pin(
            async move { Done::Round(asked, join_all(each).await) },
        ));
    }

    fn probe(&mut self, delivery: Delivery, number: usize) {
        let given = self.now;
        let args = vec![
            "run".to_owned(),
            text(&socket(&self.work.0, delivery.from)),
            entity(delivery.to),
            number.to_string(),
            "0".to_owned(),
        ];
        let answer = said(self.programs.app.clone(), args, A_TASK_ENDS_WITHIN);
        self.asked += 1;
        self.doing.push(Box::pin(async move {
            let outcome = answer.await;
            let outcome = outcome.and_then(|stdout| observe::delivered(&stdout, number));
            Done::Probe(given, delivery, number, outcome)
        }));
    }

    fn done(&mut self, done: Done) -> std::io::Result<()> {
        let (at, what) = match done {
            Done::Ended(process) => (self.now, What::Ended { process }),
            Done::Probe(at, delivery, number, outcome) => {
                self.asked = self.asked.saturating_sub(1);
                let ended = self.now;
                let what = What::Probe {
                    delivery,
                    number,
                    ended,
                    outcome,
                };
                (at, what)
            }
            Done::Round(at, answers) => {
                self.asked = self.asked.saturating_sub(1);
                let mut seen = Round::new();
                for (node, answer) in answers {
                    if let Ok(json) = &answer {
                        let line: String = json.lines().map(str::trim_start).collect();
                        writeln!(
                            self.dumps,
                            "{{\"at\":{at},\"node\":{node},\"dump\":{line}}}"
                        )?;
                    }
                    let read: Result<Seen, String> = answer.and_then(|json| observe::dump(&json));
                    seen.insert(node, read);
                }
                let answered = self.now;
                (at, What::Round { answered, seen })
            }
        };
        self.events.push(Event { at, what });
        Ok(())
    }
}

fn entity(node: usize) -> String {
    format!("drone/{node}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nodes_differ_in_their_key_and_their_sockets_alone_and_are_given_no_address() {
        let dir = Path::new("/w");
        let place = |node| Place::Namespace(format!("mddil-1-n{node}"));
        let line = |node| daemon("/t/meshd", dir, node, &place(node)).args.join(" ");
        assert_eq!(daemon("/t/meshd", dir, 0, &place(0)).program, "ip");
        assert_eq!(
            line(0),
            "netns exec mddil-1-n0 /t/meshd run --config /w/meshd.toml --seed-file /w/n0.seed --socket /w/n0.sock --admin-socket /w/n0.admin"
        );
        assert_eq!(line(0).replace("n0", "n1"), line(1));
        let configuration = configuration(dir);
        let keys: Vec<&str> = configuration
            .lines()
            .map(|line| line.split(" = ").next().unwrap())
            .collect();
        assert_eq!(
            keys,
            ["[node]", "listen", "mesh", "issuer", "members_files"],
            "no seed, no interface, and discovery as it is by default"
        );
    }

    #[test]
    fn the_control_run_dials_along_loopback() {
        let places = places(None, &super::super::layout::control()).unwrap();
        let line = |node: usize| {
            let spawn = daemon("m", Path::new("/w"), node, places.get(node).unwrap());
            spawn.args.get(9..).unwrap().join(" ")
        };
        assert_eq!(
            line(0),
            "--listen 127.0.0.1:47350 --no-discover --dial 127.0.0.1:47351"
        );
        assert_eq!(line(1), "--listen 127.0.0.1:47351 --no-discover");
    }
}
