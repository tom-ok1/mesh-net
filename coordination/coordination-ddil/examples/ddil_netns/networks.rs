mod layout;
mod observe;
mod stage;
mod verdict;

use std::path::{Path, PathBuf};

use super::args::NetworkOptions;
use super::harness::{Testbed, not_linux, probe, worse};
use super::netns::{self, Names, Needs};
use super::{Exit, out, say};
use layout::Run;
use stage::{Programs, Stage};

const BUILD: &str = "cargo build -p meshd --bin meshd --example drone";

fn beside(up: usize, name: &str) -> Option<PathBuf> {
    let program = std::env::current_exe().ok()?;
    let directory = program.ancestors().nth(up)?;
    Some(directory.join(name))
}

fn programs(options: &NetworkOptions) -> Result<Programs, String> {
    let found = |given: &Option<PathBuf>, default: Option<PathBuf>, what: &str| {
        given
            .clone()
            .or(default)
            .filter(|path| path.is_file())
            .and_then(|path| path.canonicalize().ok())
            .map(|path| path.display().to_string())
            .ok_or_else(|| format!("no {what}: build it (`{BUILD}`) or name it"))
    };
    Ok(Programs {
        meshd: found(&options.meshd, beside(2, "meshd"), "meshd")?,
        app: found(&options.app, beside(1, "drone"), "example `drone`")?,
    })
}

fn selected(options: &NetworkOptions) -> Result<Vec<Run>, String> {
    let every = if options.local {
        vec![layout::control()]
    } else {
        layout::runs()
    };
    if let Some(unknown) = options
        .runs
        .iter()
        .find(|name| !every.iter().any(|run| run.name == name.as_str()))
    {
        return Err(format!("no run `{unknown}` here: see `networks --list`"));
    }
    let wanted = |run: &Run| options.runs.is_empty() || options.runs.iter().any(|n| n == run.name);
    Ok(every.into_iter().filter(wanted).collect())
}

fn list() -> Exit {
    let runs = layout::runs().into_iter().chain([layout::control()]);
    let lines: Vec<String> = runs
        .map(|run| format!("{} ({} s)  {}", run.name, run.duration() / 1_000, run.about))
        .collect();
    out(&lines.join("\n")).map_or(Exit::Usage, |()| Exit::Ok)
}

pub(crate) fn main(options: &NetworkOptions) -> Exit {
    if options.list {
        return list();
    }
    let chosen = selected(options).and_then(|runs| Ok((runs, programs(options)?)));
    let (runs, programs) = match chosen {
        Ok(chosen) => chosen,
        Err(why) => {
            say(&why);
            return Exit::Usage;
        }
    };
    let names = Names::of_process(std::process::id());
    if !options.local {
        if !cfg!(target_os = "linux") {
            return not_linux();
        }
        let needs = Needs {
            netem: runs.iter().any(Run::shapes),
            nft: false,
        };
        let mut steps = netns::probe(&names, needs);
        steps.push(netns::probe_bridge(&names));
        if let Err(why) = probe(&names, steps) {
            say(&format!("this system cannot play the networks: {why}"));
            return Exit::Environment;
        }
    }
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            say(&format!("no runtime: {e}"));
            return Exit::Environment;
        }
    };
    let mut exit = Exit::Ok;
    let mut summary = Vec::new();
    for run in &runs {
        let report = options.report.join(run.name);
        say(&format!(
            "playing {}: {}: {} s",
            run.name,
            run.about,
            run.duration() / 1_000
        ));
        let (one, line) = runtime.block_on(Box::pin(async {
            tokio::select! {
                played = play(run, &programs, &names, options.local, &report) => played,
                _ = tokio::signal::ctrl_c() => {
                    (Exit::Interrupted, format!("{} interrupted", run.name))
                }
            }
        }));
        summary.push(line);
        exit = worse(exit, one);
        if one == Exit::Interrupted {
            break;
        }
    }
    let _ = out(&format!("\n{}", summary.join("\n")));
    exit
}

async fn play(
    run: &Run,
    programs: &Programs,
    names: &Names,
    local: bool,
    report: &Path,
) -> (Exit, String) {
    let unplayed = |why: String| {
        let line = format!("{} not played: {why}", run.name);
        say(&line);
        (Exit::Unplayed, line)
    };
    let testbed = Testbed::of(if local {
        Vec::new()
    } else {
        layout::namespaces(names, run)
    });
    if !local {
        for call in layout::setup(names, run) {
            if let Err(failed) = netns::execute(&call) {
                return unplayed(failed.to_string());
            }
        }
    }
    let staged = stage::places((!local).then_some(names), run).and_then(|places| {
        Stage::new(run, programs, names, places, report).map_err(|e| e.to_string())
    });
    let played = match staged {
        Ok(stage) => stage.play().await,
        Err(why) => Err(why),
    };
    drop(testbed);
    let events = match played {
        Ok(events) => events,
        Err(why) => return unplayed(why),
    };
    let judged = verdict::judge(run, &events);
    let mut lines = judged.measures;
    lines.extend(judged.failures.iter().map(|why| format!("FAILED {why}")));
    let text = lines.join("\n");
    let _ = out(&text);
    if let Err(e) = std::fs::write(report.join("verdict.txt"), format!("{text}\n")) {
        say(&format!("cannot write the verdict: {e}"));
    }
    let files = report.display();
    if judged.failures.is_empty() {
        (Exit::Ok, format!("{} as expected ({files})", run.name))
    } else {
        let count = judged.failures.len();
        let line = format!("{} FAILED in {count} ways ({files})", run.name);
        (Exit::Differs, line)
    }
}
