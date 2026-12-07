use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::Deserialize;

use crate::{Failure, run};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    #[serde(rename = "crate")]
    pub(super) crates: BTreeMap<String, CrateRule>,
    #[serde(default, rename = "forbid")]
    pub(super) forbids: Vec<ForbidRule>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub(super) struct ForbidRule {
    pub(super) rule: String,
    pub(super) why: String,
    pub(super) crates: Option<BTreeSet<String>>,
    #[serde(default)]
    pub(super) except: BTreeSet<String>,
    pub(super) transitive: BTreeSet<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub(super) struct CrateRule {
    pub(super) rule: String,
    pub(super) why: String,
    #[serde(default)]
    pub(super) workspace_deps: BTreeSet<String>,
    #[serde(default)]
    pub(super) forbid_transitive: BTreeSet<String>,
}

pub(super) fn load_config(path: &Path) -> Result<Config, Failure> {
    run::load_toml(path)
}
