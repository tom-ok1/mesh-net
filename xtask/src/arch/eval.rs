use std::collections::{BTreeMap, BTreeSet};

use super::config::Config;
use super::graph::Graph;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Violation {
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
                 Move it to `<layer>/{krate}`.",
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
                 Dependencies point downward only: move the code that needs `{dep}` up a layer."
            ),
            Violation::BelowContract { krate, layer, dep } => write!(
                f,
                "R-017: `{krate}` ({layer} layer) depends on messaging crate `{dep}`, dev dependencies included. \
                 A crate above the messaging layer uses only the contract crates {}, and {} as a dev dependency; \
                 have one of them re-export what you need, or move what both layers share into the model layer.",
                crate::CONTRACT_CRATES.join(", "),
                crate::DEV_CONTRACT_CRATES.join(", ")
            ),
            Violation::DevOnlyContract { krate, layer, dep } => write!(
                f,
                "R-017: `{krate}` ({layer} layer) depends on messaging crate `{dep}` as a normal or build dependency. \
                 `{dep}` is for tests only above the messaging layer: move it to [dev-dependencies]."
            ),
        }
    }
}

pub(super) fn evaluate(config: &Config, graph: &Graph) -> Vec<Violation> {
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
