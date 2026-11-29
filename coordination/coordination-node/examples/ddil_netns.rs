//! The netns run of docs/adr/0023: plays the DDIL scenarios with one `ddil_node`
//! process per node, in one Linux network namespace each, the links shaped by the
//! kernel, and judges the transcript with the same checkers as the in-process run.
//!
//! ```text
//! sudo -E ddil_netns --node target/debug/examples/ddil_node --report target/verify/ddil-netns
//! ddil_netns --local --node target/debug/examples/ddil_node --report target/verify/ddil-local
//! ddil_netns --cleanup
//! ```
//!
//! `ddil_netns --help` lists every option and exit code.
//!
//! On a Mac, the netns run needs Docker Desktop's Linux VM: a privileged container,
//! the repository mounted, and a target directory of its own so Linux builds do not
//! mix with macOS ones (clear control first, then a shaped profile):
//!
//! ```text
//! docker run --rm --privileged -v "$PWD":/src -w /src \
//!   -e CARGO_TARGET_DIR=/src/target/linux -v mesh-net-cargo:/usr/local/cargo/registry \
//!   rust:1-bookworm bash -c 'apt-get update -qq && apt-get install -y -qq iproute2 \
//!   && (rustup show active-toolchain || rustup toolchain install) \
//!   && cargo build -p coordination-node --example ddil_node --example ddil_netns \
//!   && target/linux/debug/examples/ddil_netns --node target/linux/debug/examples/ddil_node \
//!      --report target/linux/verify/ddil-netns --scenario nominal --profile clear --profile disrupted-250ms'
//! ```

#[path = "ddil_process/mod.rs"]
mod ddil_process;

fn main() -> std::process::ExitCode {
    ddil_process::main()
}
