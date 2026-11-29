//! One node of the netns run of docs/adr/0023 as a process: it starts a node with
//! `coordination_node::start(Config)`, prints `ready`, reads one command a line on
//! stdin and writes one record a line on stdout, through the same application as the
//! in-process run. Run it as `ddil_node node --index …`; `ddil_netns` starts it.
//!
//! Its stderr is its log. Before the node starts it installs a `tracing` subscriber
//! that writes each event of docs/adr/0024 as one line there, stamped with the time
//! of the run (`ddil_process/trace.rs`): the worked example of what an application
//! does with the traces. `--log LEVEL` chooses how much (default info).
//!
//! It is the same program as `ddil_netns`, built under the name the harness and
//! `cargo xtask ddil-netns` expect: one module tree serves both, so that every shared
//! item of the scenario modules is used by the one binary that includes them.

#[path = "ddil_process/mod.rs"]
mod ddil_process;

fn main() -> std::process::ExitCode {
    ddil_process::main()
}
