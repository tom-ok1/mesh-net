//! Crate dependency rules. The configuration lives in `harness/arch.toml`; this
//! module only evaluates it against `cargo metadata`.

mod config;
mod eval;
mod graph;
#[cfg(test)]
mod tests;

use std::path::Path;

use config::load_config;
use eval::evaluate;
use graph::load_graph;

use crate::{Failure, Outcome};

pub(crate) fn run(root: &Path) -> Outcome {
    let config = load_config(&root.join("harness/arch.toml"))?;
    let graph = load_graph(root)?;
    let graph = graph.relative_to(root);
    let violations = evaluate(&config, &graph);
    if violations.is_empty() {
        return Ok(());
    }
    let report: Vec<String> = violations.iter().map(|v| format!("  - {v}")).collect();
    Err(Failure::Gate(format!(
        "architecture rules violated:\n{}\nSee docs/architecture.md. Fix the dependency, do not edit harness/arch.toml to make this pass.",
        report.join("\n")
    )))
}
