//! Crate dependency rules. The configuration lives in `harness/arch.toml`; this
//! module only evaluates it against `cargo metadata`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::{Failure, Outcome};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    #[serde(rename = "crate")]
    crates: BTreeMap<String, CrateRule>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct CrateRule {
    rule: String,
    why: String,
    #[serde(default)]
    workspace_deps: BTreeSet<String>,
    #[serde(default)]
    forbid_transitive: BTreeSet<String>,
}

#[derive(Debug, Default)]
pub(crate) struct Graph {
    names: BTreeMap<String, String>,
    members: BTreeSet<String>,
    edges: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Violation {
    Undeclared {
        krate: String,
    },
    Unknown {
        krate: String,
    },
    WorkspaceDep {
        krate: String,
        dep: String,
        rule: String,
        why: String,
    },
    Transitive {
        krate: String,
        path: Vec<String>,
        rule: String,
        why: String,
    },
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Violation::Undeclared { krate } => write!(
                f,
                "`{krate}` is a workspace member but has no [crate.{krate}] entry in harness/arch.toml. \
                 Declare which workspace crates it may depend on before adding code to it."
            ),
            Violation::Unknown { krate } => write!(
                f,
                "harness/arch.toml declares `{krate}`, which is not a workspace member. Remove or rename the entry."
            ),
            Violation::WorkspaceDep {
                krate,
                dep,
                rule,
                why,
            } => write!(
                f,
                "{rule}: `{krate}` must not depend on `{dep}`. {why} (allowed list: harness/arch.toml [crate.{krate}].workspace-deps)"
            ),
            Violation::Transitive {
                krate,
                path,
                rule,
                why,
            } => write!(
                f,
                "{rule}: `{krate}` reaches forbidden crate `{}` via {}. {why}",
                path.last().map_or("?", String::as_str),
                path.join(" -> ")
            ),
        }
    }
}

pub(crate) fn run(root: &Path) -> Outcome {
    let config = load_config(&root.join("harness/arch.toml"))?;
    let graph = load_graph(root)?;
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

pub(crate) fn load_config(path: &Path) -> Result<Config, Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::Gate(format!("cannot read {}: {e}", path.display())))?;
    toml::from_str(&text).map_err(|e| Failure::Gate(format!("invalid {}: {e}", path.display())))
}

fn load_graph(root: &Path) -> Result<Graph, Failure> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args(["metadata", "--format-version", "1"])
        .current_dir(root)
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run cargo metadata: {e}")))?;
    if !output.status.success() {
        return Err(Failure::Gate(format!(
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    let metadata: Metadata = serde_json::from_slice(&output.stdout)
        .map_err(|e| Failure::Gate(format!("cannot parse cargo metadata: {e}")))?;
    Ok(Graph::from_metadata(metadata))
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
    workspace_members: Vec<String>,
    resolve: Resolve,
}

#[derive(Deserialize)]
struct Package {
    id: String,
    name: String,
}

#[derive(Deserialize)]
struct Resolve {
    nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
    id: String,
    deps: Vec<NodeDep>,
}

#[derive(Deserialize)]
struct NodeDep {
    pkg: String,
    dep_kinds: Vec<DepKind>,
}

#[derive(Deserialize)]
struct DepKind {
    kind: Option<String>,
}

impl Graph {
    fn from_metadata(metadata: Metadata) -> Self {
        let mut graph = Graph::default();
        for package in metadata.packages {
            graph.names.insert(package.id, package.name);
        }
        graph.members = metadata.workspace_members.into_iter().collect();
        for node in metadata.resolve.nodes {
            let shipped: Vec<String> = node
                .deps
                .into_iter()
                .filter(|d| d.dep_kinds.iter().any(|k| k.kind.as_deref() != Some("dev")))
                .map(|d| d.pkg)
                .collect();
            graph.edges.insert(node.id, shipped);
        }
        graph
    }

    fn name(&self, id: &str) -> String {
        self.names.get(id).cloned().unwrap_or_else(|| id.to_owned())
    }

    fn deps(&self, id: &str) -> &[String] {
        self.edges.get(id).map_or(&[], Vec::as_slice)
    }

    fn path_to(&self, from: &str, target_name: &str) -> Option<Vec<String>> {
        let mut parent: BTreeMap<&str, &str> = BTreeMap::new();
        let mut seen: BTreeSet<&str> = BTreeSet::from([from]);
        let mut queue: VecDeque<&str> = VecDeque::from([from]);
        while let Some(id) = queue.pop_front() {
            for dep in self.deps(id) {
                if !seen.insert(dep.as_str()) {
                    continue;
                }
                parent.insert(dep.as_str(), id);
                if self.name(dep) == target_name {
                    let mut path = vec![self.name(dep)];
                    let mut cursor = dep.as_str();
                    while let Some(&p) = parent.get(cursor) {
                        path.push(self.name(p));
                        cursor = p;
                    }
                    path.reverse();
                    return Some(path);
                }
                queue.push_back(dep.as_str());
            }
        }
        None
    }
}

pub(crate) fn evaluate(config: &Config, graph: &Graph) -> Vec<Violation> {
    let mut violations = Vec::new();
    let member_names: BTreeMap<String, &str> = graph
        .members
        .iter()
        .map(|id| (graph.name(id), id.as_str()))
        .collect();

    for name in member_names.keys() {
        if !config.crates.contains_key(name) {
            violations.push(Violation::Undeclared {
                krate: name.clone(),
            });
        }
    }
    for name in config.crates.keys() {
        if !member_names.contains_key(name) {
            violations.push(Violation::Unknown {
                krate: name.clone(),
            });
        }
    }

    for (name, rule) in &config.crates {
        let Some(&id) = member_names.get(name) else {
            continue;
        };
        for dep in graph.deps(id) {
            let dep_name = graph.name(dep);
            if member_names.contains_key(&dep_name) && !rule.workspace_deps.contains(&dep_name) {
                violations.push(Violation::WorkspaceDep {
                    krate: name.clone(),
                    dep: dep_name,
                    rule: rule.rule.clone(),
                    why: rule.why.clone(),
                });
            }
        }
        for forbidden in &rule.forbid_transitive {
            if let Some(path) = graph.path_to(id, forbidden) {
                violations.push(Violation::Transitive {
                    krate: name.clone(),
                    path,
                    rule: rule.rule.clone(),
                    why: rule.why.clone(),
                });
            }
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::*;

    fn graph(members: &[&str], edges: &[(&str, &str)]) -> Graph {
        let mut g = Graph::default();
        for (a, b) in edges {
            g.names.insert((*a).into(), (*a).into());
            g.names.insert((*b).into(), (*b).into());
            g.edges.entry((*a).into()).or_default().push((*b).into());
        }
        for m in members {
            g.names.insert((*m).into(), (*m).into());
            g.members.insert((*m).into());
        }
        g
    }

    fn config(text: &str) -> Config {
        toml::from_str(text).unwrap()
    }

    const PROTO_RULES: &str = r#"
        [crate.proto]
        rule = "R-011"
        why = "proto is sans-IO"
        workspace-deps = ["wire"]
        forbid-transitive = ["tokio"]

        [crate.wire]
        rule = "R-010"
        why = "wire is pure"

        [crate.runtime]
        rule = "R-012"
        why = "runtime is generic over links"
        workspace-deps = ["proto", "wire"]
        forbid-transitive = ["quinn"]
    "#;

    #[test]
    fn clean_graph_passes() {
        let g = graph(
            &["proto", "wire", "runtime"],
            &[
                ("proto", "wire"),
                ("runtime", "proto"),
                ("runtime", "tokio"),
            ],
        );
        assert_eq!(evaluate(&config(PROTO_RULES), &g), vec![]);
    }

    #[test]
    fn forbidden_transitive_dependency_reports_full_path() {
        let g = graph(
            &["proto", "wire", "runtime"],
            &[("proto", "wire"), ("wire", "helper"), ("helper", "tokio")],
        );
        let violations = evaluate(&config(PROTO_RULES), &g);
        assert_eq!(
            violations,
            vec![Violation::Transitive {
                krate: "proto".into(),
                path: vec![
                    "proto".into(),
                    "wire".into(),
                    "helper".into(),
                    "tokio".into()
                ],
                rule: "R-011".into(),
                why: "proto is sans-IO".into(),
            }]
        );
    }

    #[test]
    fn undeclared_workspace_dependency_is_rejected() {
        let g = graph(&["proto", "wire", "runtime"], &[("proto", "runtime")]);
        let violations = evaluate(&config(PROTO_RULES), &g);
        assert!(violations.contains(&Violation::WorkspaceDep {
            krate: "proto".into(),
            dep: "runtime".into(),
            rule: "R-011".into(),
            why: "proto is sans-IO".into(),
        }));
    }

    #[test]
    fn concrete_link_leaking_into_runtime_is_rejected() {
        let g = graph(
            &["proto", "wire", "runtime"],
            &[("runtime", "quic-lib"), ("quic-lib", "quinn")],
        );
        let violations = evaluate(&config(PROTO_RULES), &g);
        assert!(matches!(
            violations.as_slice(),
            [Violation::Transitive { krate, rule, .. }] if krate == "runtime" && rule == "R-012"
        ));
    }

    #[test]
    fn every_member_must_be_declared_and_every_entry_must_exist() {
        let g = graph(&["proto", "wire", "runtime", "newcomer"], &[]);
        let mut cfg = config(PROTO_RULES);
        cfg.crates.insert(
            "ghost".into(),
            CrateRule {
                rule: "R-0".into(),
                why: String::new(),
                workspace_deps: BTreeSet::new(),
                forbid_transitive: BTreeSet::new(),
            },
        );
        let violations = evaluate(&cfg, &g);
        assert!(violations.contains(&Violation::Undeclared {
            krate: "newcomer".into()
        }));
        assert!(violations.contains(&Violation::Unknown {
            krate: "ghost".into()
        }));
    }

    #[test]
    fn repository_config_parses() {
        let root = crate::workspace_root();
        assert!(load_config(&root.join("harness/arch.toml")).is_ok());
    }
}
