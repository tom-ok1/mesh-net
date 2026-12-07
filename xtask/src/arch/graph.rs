use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

use serde::Deserialize;

use crate::{Failure, run};

#[derive(Debug, Default)]
pub(super) struct Graph {
    pub(super) names: BTreeMap<String, String>,
    pub(super) members: BTreeSet<String>,
    pub(super) edges: BTreeMap<String, Vec<String>>,
    pub(super) all_edges: BTreeMap<String, Vec<String>>,
    pub(super) dirs: BTreeMap<String, Vec<String>>,
}

pub(super) fn load_graph(root: &Path) -> Result<Graph, Failure> {
    let output = run::captured(
        run::cargo_command()
            .args(["metadata", "--format-version", "1"])
            .current_dir(root),
        "cargo metadata",
    )?;
    let metadata: Metadata = serde_json::from_str(&output)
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

    pub(super) fn relative_to(mut self, root: &Path) -> Self {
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

    pub(super) fn layer(&self, id: &str) -> Option<usize> {
        match self.dirs.get(id).map(Vec::as_slice) {
            Some([layer, _crate_dir]) => crate::LAYERS.iter().position(|l| l == layer),
            _ => None,
        }
    }

    pub(super) fn name(&self, id: &str) -> String {
        self.names.get(id).cloned().unwrap_or_else(|| id.to_owned())
    }

    pub(super) fn deps(&self, id: &str) -> &[String] {
        self.edges.get(id).map_or(&[], Vec::as_slice)
    }

    pub(super) fn path_to(&self, from: &str, forbidden: &str) -> Option<Vec<String>> {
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
