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
    #[serde(default, rename = "forbid")]
    forbids: Vec<ForbidRule>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct ForbidRule {
    rule: String,
    why: String,
    crates: Option<BTreeSet<String>>,
    #[serde(default)]
    except: BTreeSet<String>,
    transitive: BTreeSet<String>,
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
    all_edges: BTreeMap<String, Vec<String>>,
    dirs: BTreeMap<String, Vec<String>>,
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
    OutsideLayers {
        krate: String,
        dir: String,
    },
    UpwardDependency {
        krate: String,
        layer: String,
        dep: String,
        dep_layer: String,
    },
    BelowContract {
        krate: String,
        layer: String,
        dep: String,
    },
    DevOnlyContract {
        krate: String,
        layer: String,
        dep: String,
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
            Violation::OutsideLayers { krate, dir } => write!(
                f,
                "R-017: `{krate}` lives in `{dir}`, which is not directly under a layer directory ({}). \
                 Move it to `<layer>/{krate}` (docs/adr/0010).",
                crate::LAYERS.join(", ")
            ),
            Violation::UpwardDependency {
                krate,
                layer,
                dep,
                dep_layer,
            } => write!(
                f,
                "R-017: `{krate}` ({layer} layer) depends on `{dep}` ({dep_layer} layer), dev dependencies included. \
                 Dependencies point downward only (docs/adr/0010): move the code that needs `{dep}` up a layer."
            ),
            Violation::BelowContract { krate, layer, dep } => write!(
                f,
                "R-017: `{krate}` ({layer} layer) depends on messaging crate `{dep}`, dev dependencies included. \
                 A crate above the messaging layer uses only the contract crates {}, and {} as a dev dependency; \
                 have one of them re-export what you need, or move what both layers share into the model layer \
                 (docs/adr/0010, docs/adr/0022).",
                crate::CONTRACT_CRATES.join(", "),
                crate::DEV_CONTRACT_CRATES.join(", ")
            ),
            Violation::DevOnlyContract { krate, layer, dep } => write!(
                f,
                "R-017: `{krate}` ({layer} layer) depends on messaging crate `{dep}` as a normal or build dependency. \
                 `{dep}` is for tests only above the messaging layer: move it to [dev-dependencies] (docs/adr/0015)."
            ),
        }
    }
}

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
    manifest_path: String,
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
            let dir: Vec<String> = Path::new(&package.manifest_path)
                .parent()
                .map(|d| {
                    d.components()
                        .map(|c| c.as_os_str().to_string_lossy().into_owned())
                        .collect()
                })
                .unwrap_or_default();
            graph.dirs.insert(package.id.clone(), dir);
            graph.names.insert(package.id, package.name);
        }
        graph.members = metadata.workspace_members.into_iter().collect();
        for node in metadata.resolve.nodes {
            let shipped: Vec<String> = node
                .deps
                .iter()
                .filter(|d| d.dep_kinds.iter().any(|k| k.kind.as_deref() != Some("dev")))
                .map(|d| d.pkg.clone())
                .collect();
            let all: Vec<String> = node.deps.into_iter().map(|d| d.pkg).collect();
            graph.edges.insert(node.id.clone(), shipped);
            graph.all_edges.insert(node.id, all);
        }
        graph
    }

    fn relative_to(mut self, root: &Path) -> Self {
        let root: Vec<String> = root
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect();
        for dir in self.dirs.values_mut() {
            if dir.starts_with(&root) {
                dir.drain(..root.len());
            }
        }
        self
    }

    fn layer(&self, id: &str) -> Option<usize> {
        match self.dirs.get(id).map(Vec::as_slice) {
            Some([layer, _crate_dir]) => crate::LAYERS.iter().position(|l| l == layer),
            _ => None,
        }
    }

    fn name(&self, id: &str) -> String {
        self.names.get(id).cloned().unwrap_or_else(|| id.to_owned())
    }

    fn deps(&self, id: &str) -> &[String] {
        self.edges.get(id).map_or(&[], Vec::as_slice)
    }

    fn path_to(&self, from: &str, forbidden: &str) -> Option<Vec<String>> {
        let mut parent: BTreeMap<&str, &str> = BTreeMap::new();
        let mut seen: BTreeSet<&str> = BTreeSet::from([from]);
        let mut queue: VecDeque<&str> = VecDeque::from([from]);
        while let Some(id) = queue.pop_front() {
            for dep in self.deps(id) {
                if !seen.insert(dep.as_str()) {
                    continue;
                }
                parent.insert(dep.as_str(), id);
                if names_match(forbidden, &self.name(dep)) {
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

fn names_match(forbidden: &str, name: &str) -> bool {
    match forbidden.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => name == forbidden,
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
    violations.extend(evaluate_forbids(config, graph, &member_names));
    violations.extend(evaluate_layers(graph, &member_names));
    violations
}

fn evaluate_forbids(
    config: &Config,
    graph: &Graph,
    member_names: &BTreeMap<String, &str>,
) -> Vec<Violation> {
    let mut violations = Vec::new();
    let products: BTreeSet<String> = member_names
        .keys()
        .filter(|name| !crate::TOOLING_CRATES.contains(&name.as_str()))
        .cloned()
        .collect();
    for forbid in &config.forbids {
        for name in &forbid.except {
            if !member_names.contains_key(name) {
                violations.push(Violation::Unknown {
                    krate: name.clone(),
                });
            }
        }
        let bound = forbid.crates.as_ref().unwrap_or(&products);
        for name in bound.difference(&forbid.except) {
            let Some(&id) = member_names.get(name) else {
                violations.push(Violation::Unknown {
                    krate: name.clone(),
                });
                continue;
            };
            for forbidden in &forbid.transitive {
                if let Some(path) = graph.path_to(id, forbidden) {
                    violations.push(Violation::Transitive {
                        krate: name.clone(),
                        path,
                        rule: forbid.rule.clone(),
                        why: forbid.why.clone(),
                    });
                }
            }
        }
    }
    violations
}

fn evaluate_layers(graph: &Graph, member_names: &BTreeMap<String, &str>) -> Vec<Violation> {
    let mut violations = Vec::new();
    let layer_name = |l: usize| crate::LAYERS.get(l).copied().unwrap_or("?").to_owned();
    for (name, &id) in member_names {
        if crate::TOOLING_CRATES.contains(&name.as_str()) {
            continue;
        }
        let Some(layer) = graph.layer(id) else {
            violations.push(Violation::OutsideLayers {
                krate: name.clone(),
                dir: graph.dirs.get(id).map(|d| d.join("/")).unwrap_or_default(),
            });
            continue;
        };
        let deps: BTreeSet<&str> = graph
            .all_edges
            .get(id)
            .map(|d| d.iter().map(String::as_str).collect())
            .unwrap_or_default();
        let shipped: BTreeSet<&str> = graph.deps(id).iter().map(String::as_str).collect();
        for dep in deps {
            let dep_name = graph.name(dep);
            if !member_names.contains_key(&dep_name) {
                continue;
            }
            let Some(dep_layer) = graph.layer(dep) else {
                continue;
            };
            if dep_layer > layer {
                violations.push(Violation::UpwardDependency {
                    krate: name.clone(),
                    layer: layer_name(layer),
                    dep: dep_name,
                    dep_layer: layer_name(dep_layer),
                });
            } else if dep_layer < layer
                && crate::LAYERS.get(dep_layer) == Some(&crate::CONTRACT_LAYER)
                && !crate::CONTRACT_CRATES.contains(&dep_name.as_str())
            {
                if !crate::DEV_CONTRACT_CRATES.contains(&dep_name.as_str()) {
                    violations.push(Violation::BelowContract {
                        krate: name.clone(),
                        layer: layer_name(layer),
                        dep: dep_name,
                    });
                } else if shipped.contains(dep) {
                    violations.push(Violation::DevOnlyContract {
                        krate: name.clone(),
                        layer: layer_name(layer),
                        dep: dep_name,
                    });
                }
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
            g.all_edges
                .entry((*a).into())
                .or_default()
                .push((*b).into());
        }
        for m in members {
            g.names.insert((*m).into(), (*m).into());
            g.members.insert((*m).into());
            g.dirs
                .insert((*m).into(), vec!["messaging".into(), (*m).into()]);
        }
        g
    }

    fn place(g: &mut Graph, krate: &str, dir: &[&str]) {
        g.dirs
            .insert(krate.into(), dir.iter().map(|d| (*d).to_owned()).collect());
    }

    fn dev_dep(g: &mut Graph, from: &str, to: &str) {
        g.all_edges.entry(from.into()).or_default().push(to.into());
    }

    const LAYERED_RULES: &str = r#"
        [crate.model]
        rule = "R-010"
        why = "pure"
        workspace-deps = ["model-extra", "messaging-wire"]

        [crate.model-extra]
        rule = "R-010"
        why = "pure"

        [crate.messaging-wire]
        rule = "R-010"
        why = "pure"
        workspace-deps = ["model"]

        [crate.messaging-proto]
        rule = "R-011"
        why = "sans-IO"
        workspace-deps = ["model", "messaging-wire"]

        [crate.messaging-node]
        rule = "R-012"
        why = "composition"
        workspace-deps = ["model", "messaging-proto", "messaging-wire", "coordination-proto"]

        [crate.messaging-link-memory]
        rule = "R-012"
        why = "link"

        [crate.coordination-proto]
        rule = "R-011"
        why = "sans-IO"
        workspace-deps = ["model", "messaging-wire"]

        [crate.coordination-node]
        rule = "R-012"
        why = "composition"
        workspace-deps = ["model", "coordination-proto", "messaging-node"]

        [crate.api-grpc]
        rule = "R-014"
        why = "contract"

        [crate.meshd]
        rule = "R-014"
        why = "daemon"
        workspace-deps = ["api-grpc", "coordination-node"]
    "#;

    fn layered(edges: &[(&str, &str)]) -> Graph {
        let mut g = graph(
            &[
                "model",
                "model-extra",
                "messaging-wire",
                "messaging-proto",
                "messaging-node",
                "messaging-link-memory",
                "coordination-proto",
                "coordination-node",
                "api-grpc",
                "meshd",
            ],
            edges,
        );
        place(&mut g, "model", &["model", "model"]);
        place(&mut g, "model-extra", &["model", "model-extra"]);
        place(
            &mut g,
            "coordination-proto",
            &["coordination", "coordination-proto"],
        );
        place(
            &mut g,
            "coordination-node",
            &["coordination", "coordination-node"],
        );
        place(&mut g, "api-grpc", &["api", "api-grpc"]);
        place(&mut g, "meshd", &["api", "meshd"]);
        g
    }

    #[test]
    fn layered_graph_with_contract_dependencies_passes() {
        let g = layered(&[
            ("messaging-wire", "model"),
            ("messaging-proto", "messaging-wire"),
            ("messaging-node", "messaging-proto"),
            ("coordination-proto", "model"),
            ("coordination-node", "coordination-proto"),
            ("coordination-node", "messaging-node"),
        ]);
        assert_eq!(evaluate(&config(LAYERED_RULES), &g), vec![]);
    }

    #[test]
    fn every_layer_may_depend_on_a_model_crate() {
        let mut g = layered(&[
            ("model", "model-extra"),
            ("messaging-wire", "model"),
            ("messaging-proto", "model"),
            ("messaging-node", "model"),
            ("coordination-proto", "model"),
            ("coordination-node", "model"),
        ]);
        dev_dep(&mut g, "messaging-link-memory", "model");
        dev_dep(&mut g, "coordination-node", "model-extra");
        assert_eq!(evaluate(&config(LAYERED_RULES), &g), vec![]);
    }

    #[test]
    fn model_crate_depending_on_a_messaging_or_coordination_crate_is_rejected() {
        let mut g = layered(&[("model", "messaging-wire")]);
        dev_dep(&mut g, "model-extra", "coordination-proto");
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![
                Violation::UpwardDependency {
                    krate: "model".into(),
                    layer: "model".into(),
                    dep: "messaging-wire".into(),
                    dep_layer: "messaging".into(),
                },
                Violation::UpwardDependency {
                    krate: "model-extra".into(),
                    layer: "model".into(),
                    dep: "coordination-proto".into(),
                    dep_layer: "coordination".into(),
                },
            ]
        );
    }

    #[test]
    fn crate_outside_the_layer_directories_is_rejected() {
        let mut g = layered(&[]);
        place(&mut g, "messaging-proto", &["crates", "messaging-proto"]);
        place(
            &mut g,
            "messaging-wire",
            &["messaging", "nested", "messaging-wire"],
        );
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert!(violations.contains(&Violation::OutsideLayers {
            krate: "messaging-proto".into(),
            dir: "crates/messaging-proto".into(),
        }));
        assert!(violations.contains(&Violation::OutsideLayers {
            krate: "messaging-wire".into(),
            dir: "messaging/nested/messaging-wire".into(),
        }));
    }

    #[test]
    fn mesh_crate_depending_on_coordination_is_rejected() {
        let g = layered(&[("messaging-node", "coordination-proto")]);
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![Violation::UpwardDependency {
                krate: "messaging-node".into(),
                layer: "messaging".into(),
                dep: "coordination-proto".into(),
                dep_layer: "coordination".into(),
            }]
        );
    }

    #[test]
    fn upward_dev_dependency_is_rejected() {
        let mut g = layered(&[]);
        dev_dep(&mut g, "messaging-proto", "coordination-proto");
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert!(matches!(
            violations.as_slice(),
            [Violation::UpwardDependency { krate, .. }] if krate == "messaging-proto"
        ));
    }

    #[test]
    fn coordination_dev_dependency_on_mesh_proto_is_rejected() {
        let mut g = layered(&[("coordination-proto", "model")]);
        dev_dep(&mut g, "coordination-proto", "messaging-proto");
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![Violation::BelowContract {
                krate: "coordination-proto".into(),
                layer: "coordination".into(),
                dep: "messaging-proto".into(),
            }]
        );
    }

    #[test]
    fn coordination_dependency_on_mesh_wire_is_rejected() {
        let g = layered(&[("coordination-proto", "messaging-wire")]);
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![Violation::BelowContract {
                krate: "coordination-proto".into(),
                layer: "coordination".into(),
                dep: "messaging-wire".into(),
            }]
        );
    }

    #[test]
    fn coordination_dev_dependency_on_mesh_link_memory_passes() {
        let mut g = layered(&[
            ("coordination-node", "coordination-proto"),
            ("coordination-node", "messaging-node"),
        ]);
        dev_dep(&mut g, "coordination-node", "messaging-link-memory");
        assert_eq!(evaluate(&config(LAYERED_RULES), &g), vec![]);
    }

    #[test]
    fn coordination_normal_dependency_on_mesh_link_memory_is_rejected() {
        let g = layered(&[("coordination-node", "messaging-link-memory")]);
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert!(
            violations.contains(&Violation::DevOnlyContract {
                krate: "coordination-node".into(),
                layer: "coordination".into(),
                dep: "messaging-link-memory".into(),
            }),
            "{violations:?}"
        );
    }

    #[test]
    fn api_crate_depending_on_coordination_node_passes() {
        let mut g = layered(&[
            ("coordination-node", "coordination-proto"),
            ("coordination-node", "messaging-node"),
            ("meshd", "api-grpc"),
            ("meshd", "coordination-node"),
        ]);
        dev_dep(&mut g, "meshd", "messaging-link-memory");
        assert_eq!(evaluate(&config(LAYERED_RULES), &g), vec![]);
    }

    #[test]
    fn coordination_crate_depending_on_an_api_crate_is_rejected() {
        let mut g = layered(&[]);
        dev_dep(&mut g, "coordination-node", "api-grpc");
        dev_dep(&mut g, "messaging-proto", "meshd");
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![
                Violation::UpwardDependency {
                    krate: "coordination-node".into(),
                    layer: "coordination".into(),
                    dep: "api-grpc".into(),
                    dep_layer: "api".into(),
                },
                Violation::UpwardDependency {
                    krate: "messaging-proto".into(),
                    layer: "messaging".into(),
                    dep: "meshd".into(),
                    dep_layer: "api".into(),
                },
            ]
        );
    }

    #[test]
    fn api_dependency_on_mesh_wire_is_rejected() {
        let mut g = layered(&[]);
        dev_dep(&mut g, "meshd", "messaging-wire");
        dev_dep(&mut g, "api-grpc", "messaging-proto");
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![
                Violation::BelowContract {
                    krate: "api-grpc".into(),
                    layer: "api".into(),
                    dep: "messaging-proto".into(),
                },
                Violation::BelowContract {
                    krate: "meshd".into(),
                    layer: "api".into(),
                    dep: "messaging-wire".into(),
                },
            ]
        );
    }

    #[test]
    fn api_normal_dependency_on_mesh_link_memory_is_rejected() {
        let g = layered(&[("meshd", "messaging-link-memory")]);
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert!(
            violations.contains(&Violation::DevOnlyContract {
                krate: "meshd".into(),
                layer: "api".into(),
                dep: "messaging-link-memory".into(),
            }),
            "{violations:?}"
        );
    }

    #[test]
    fn api_crate_naming_a_messaging_crate_it_does_not_declare_is_rejected() {
        let g = layered(&[
            ("meshd", "messaging-node"),
            ("api-grpc", "coordination-node"),
        ]);
        let violations = evaluate(&config(LAYERED_RULES), &g);
        assert_eq!(
            violations,
            vec![
                Violation::WorkspaceDep {
                    krate: "api-grpc".into(),
                    dep: "coordination-node".into(),
                    rule: "R-014".into(),
                    why: "contract".into(),
                },
                Violation::WorkspaceDep {
                    krate: "meshd".into(),
                    dep: "messaging-node".into(),
                    rule: "R-014".into(),
                    why: "daemon".into(),
                },
            ]
        );
    }

    #[test]
    fn tooling_crates_belong_to_no_layer() {
        let mut g = graph(&["xtask"], &[]);
        place(&mut g, "xtask", &["xtask"]);
        let cfg = config(
            r#"
            [crate.xtask]
            rule = "R-014"
            why = "tooling"
            "#,
        );
        assert_eq!(evaluate(&cfg, &g), vec![]);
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

    const FORBID_RULES: &str = r#"
        [[forbid]]
        rule = "R-018"
        why = "say it as a value"
        crates = ["proto", "wire"]
        transitive = ["tracing*", "log"]

        [[forbid]]
        rule = "R-019"
        why = "the application installs the subscriber"
        transitive = ["opentelemetry*"]

        [[forbid]]
        rule = "R-019"
        why = "the application installs the subscriber"
        except = ["daemon"]
        transitive = ["tracing-subscriber"]

        [crate.xtask]
        rule = "R-014"
        why = "tooling"

        [crate.daemon]
        rule = "R-014"
        why = "the process's entry point"
    "#;

    const FORBID_MEMBERS: [&str; 5] = ["proto", "wire", "runtime", "daemon", "xtask"];

    fn forbid_config() -> Config {
        config(&format!("{FORBID_RULES}{PROTO_RULES}"))
    }

    fn transitive(krate: &str, path: &[&str], rule: &str, why: &str) -> Violation {
        Violation::Transitive {
            krate: krate.into(),
            path: path.iter().map(|p| (*p).to_owned()).collect(),
            rule: rule.into(),
            why: why.into(),
        }
    }

    #[test]
    fn pure_crate_reaching_tracing_or_log_is_rejected_under_r018() {
        let g = graph(
            &FORBID_MEMBERS,
            &[
                ("proto", "wire"),
                ("proto", "tracing"),
                ("wire", "helper"),
                ("helper", "log"),
                ("runtime", "tracing"),
            ],
        );
        let violations = evaluate(&forbid_config(), &g);
        let why = "say it as a value";
        assert_eq!(
            violations,
            vec![
                transitive("proto", &["proto", "wire", "helper", "log"], "R-018", why),
                transitive("proto", &["proto", "tracing"], "R-018", why),
                transitive("wire", &["wire", "helper", "log"], "R-018", why),
            ]
        );
        assert!(
            violations
                .iter()
                .all(|v| v.to_string().starts_with("R-018: ") && v.to_string().ends_with(why)),
            "{violations:?}"
        );
    }

    #[test]
    fn product_crate_shipping_a_subscriber_or_an_exporter_is_rejected_under_r019() {
        let g = graph(
            &FORBID_MEMBERS,
            &[
                ("runtime", "tracing"),
                ("runtime", "tracing-subscriber"),
                ("runtime", "exporter"),
                ("exporter", "opentelemetry_sdk"),
                ("xtask", "tracing-subscriber"),
                ("xtask", "opentelemetry"),
            ],
        );
        let violations = evaluate(&forbid_config(), &g);
        let why = "the application installs the subscriber";
        assert_eq!(
            violations,
            vec![
                transitive(
                    "runtime",
                    &["runtime", "exporter", "opentelemetry_sdk"],
                    "R-019",
                    why
                ),
                transitive("runtime", &["runtime", "tracing-subscriber"], "R-019", why),
            ]
        );
        assert!(
            violations
                .iter()
                .all(|v| v.to_string().starts_with("R-019: ")),
            "{violations:?}"
        );
    }

    #[test]
    fn subscriber_as_a_dev_dependency_passes() {
        let mut g = graph(&FORBID_MEMBERS, &[("runtime", "tracing")]);
        dev_dep(&mut g, "runtime", "tracing-subscriber");
        dev_dep(&mut g, "proto", "tracing-subscriber");
        dev_dep(&mut g, "wire", "opentelemetry");
        dev_dep(&mut g, "daemon", "opentelemetry");
        assert_eq!(evaluate(&forbid_config(), &g), vec![]);
    }

    #[test]
    fn entry_point_excepted_from_r019_may_ship_a_subscriber_but_not_an_exporter() {
        let g = graph(
            &FORBID_MEMBERS,
            &[
                ("daemon", "tracing"),
                ("daemon", "tracing-subscriber"),
                ("daemon", "opentelemetry"),
                ("runtime", "tracing-subscriber"),
            ],
        );
        let violations = evaluate(&forbid_config(), &g);
        let why = "the application installs the subscriber";
        assert_eq!(
            violations,
            vec![
                transitive("daemon", &["daemon", "opentelemetry"], "R-019", why),
                transitive("runtime", &["runtime", "tracing-subscriber"], "R-019", why),
            ]
        );
        let subscriber_only = graph(&FORBID_MEMBERS, &[("daemon", "tracing-subscriber")]);
        assert_eq!(evaluate(&forbid_config(), &subscriber_only), vec![]);
    }

    #[test]
    fn forbid_rule_excepting_a_crate_that_is_not_a_member_is_rejected() {
        let g = graph(&["proto", "wire", "runtime", "xtask"], &[]);
        let cfg = config(&format!(
            "{PROTO_RULES}\n[[forbid]]\nrule = \"R-019\"\nwhy = \"\"\nexcept = [\"ghost\"]\ntransitive = [\"tracing-subscriber\"]\n[crate.xtask]\nrule = \"R-014\"\nwhy = \"\"\n"
        ));
        assert_eq!(
            evaluate(&cfg, &g),
            vec![Violation::Unknown {
                krate: "ghost".into()
            }]
        );
    }

    #[test]
    fn forbid_rule_naming_a_crate_that_is_not_a_member_is_rejected() {
        let g = graph(&["proto", "wire", "runtime", "xtask"], &[]);
        let cfg = config(&format!(
            "{PROTO_RULES}\n[[forbid]]\nrule = \"R-018\"\nwhy = \"\"\ncrates = [\"ghost\"]\ntransitive = [\"log\"]\n[crate.xtask]\nrule = \"R-014\"\nwhy = \"\"\n"
        ));
        assert_eq!(
            evaluate(&cfg, &g),
            vec![Violation::Unknown {
                krate: "ghost".into()
            }]
        );
    }

    fn repository_violations(target: &str) -> BTreeSet<(String, String)> {
        let root = crate::workspace_root();
        let cfg = load_config(&root.join("harness/arch.toml")).unwrap();
        let members: Vec<&str> = cfg.crates.keys().map(String::as_str).collect();
        let edges: Vec<(&str, &str)> = members.iter().map(|m| (*m, target)).collect();
        let violations = evaluate(&cfg, &graph(&members, &edges));
        violations
            .into_iter()
            .map(|v| match v {
                Violation::Transitive { krate, rule, .. } => (krate, rule),
                other => panic!("not a forbidden dependency: {other}"),
            })
            .collect()
    }

    fn pairs(crates: &[&str], rule: &str) -> BTreeSet<(String, String)> {
        crates
            .iter()
            .map(|c| ((*c).to_owned(), rule.to_owned()))
            .collect()
    }

    const PURE_AND_LINK_CONTRACT: [&str; 8] = [
        "model",
        "messaging-wire",
        "messaging-identity",
        "messaging-proto",
        "messaging-sim",
        "coordination-proto",
        "coordination-sim",
        "messaging-link",
    ];

    #[test]
    fn repository_config_keeps_tracing_and_log_out_of_the_pure_crates_and_the_link_contract() {
        let expected = pairs(&PURE_AND_LINK_CONTRACT, "R-018");
        assert_eq!(repository_violations("tracing"), expected);
        assert_eq!(repository_violations("tracing-core"), expected);
        assert_eq!(repository_violations("log"), expected);
    }

    #[test]
    fn repository_config_keeps_subscribers_out_of_every_product_crate_but_meshd_and_exporters_out_of_all()
     {
        let root = crate::workspace_root();
        let cfg = load_config(&root.join("harness/arch.toml")).unwrap();
        let products: Vec<&str> = cfg
            .crates
            .keys()
            .map(String::as_str)
            .filter(|name| !crate::TOOLING_CRATES.contains(name))
            .collect();
        assert!(
            products.contains(&"messaging-runtime")
                && products.contains(&"coordination-node")
                && products.contains(&"meshd")
        );
        let r019 = pairs(&products, "R-019");
        let r018 = pairs(&PURE_AND_LINK_CONTRACT, "R-018");
        assert_eq!(repository_violations("opentelemetry"), r019);
        assert_eq!(repository_violations("opentelemetry-otlp"), r019);
        let both: BTreeSet<_> = r019.union(&r018).cloned().collect();
        assert_eq!(repository_violations("tracing-opentelemetry"), both);
        let but_meshd: Vec<&str> = products.iter().copied().filter(|c| *c != "meshd").collect();
        let subscriber: BTreeSet<_> = pairs(&but_meshd, "R-019").union(&r018).cloned().collect();
        assert_eq!(repository_violations("tracing-subscriber"), subscriber);
    }
}
