//! The prose documents the repository keeps (R-104). Design rationale goes in the
//! commit message or the pull request, so a document nobody listed is refused.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::{Failure, Outcome};

const ALLOWLIST: &str = "harness/documents.toml";

const DOCUMENT_EXTENSIONS: [&str; 5] = ["md", "markdown", "mdx", "rst", "adoc"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct Allowlist {
    files: BTreeSet<String>,
    #[serde(default)]
    tool_dirs: Vec<String>,
}

pub(crate) fn run(root: &Path) -> Outcome {
    let text = std::fs::read_to_string(root.join(ALLOWLIST))
        .map_err(|e| Failure::Gate(format!("cannot read {ALLOWLIST}: {e}")))?;
    let allowlist: Allowlist =
        toml::from_str(&text).map_err(|e| Failure::Gate(format!("invalid {ALLOWLIST}: {e}")))?;
    let present = present_files(root)?;
    let problems = compare(&allowlist, &present);
    if problems.is_empty() {
        Ok(())
    } else {
        Err(Failure::Gate(format!(
            "documents:\n{}",
            problems.join("\n")
        )))
    }
}

/// Every file git tracks or would track (new and not ignored), deleted ones left out.
fn present_files(root: &Path) -> Result<Vec<String>, Failure> {
    let output = Command::new("git")
        .args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
        ])
        .current_dir(root)
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run git ls-files: {e}")))?;
    if !output.status.success() {
        return Err(Failure::Gate(format!(
            "git ls-files failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .split('\0')
        .filter(|path| !path.is_empty() && root.join(path).is_file())
        .map(str::to_owned)
        .collect())
}

fn is_document(path: &str) -> bool {
    Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| DOCUMENT_EXTENSIONS.contains(&e.to_ascii_lowercase().as_str()))
}

fn compare(allowlist: &Allowlist, present: &[String]) -> Vec<String> {
    let mut problems = Vec::new();
    for path in present {
        if is_document(path)
            && !allowlist.files.contains(path)
            && !allowlist.tool_dirs.iter().any(|dir| path.starts_with(dir))
        {
            problems.push(format!(
                "  - R-104: {path} is not a document the repository keeps. Design rationale goes in \
                 the commit message or the pull request; what is true now goes in docs/architecture.md, \
                 docs/rules.md or the code. Delete the file. If the repository needs a new document, \
                 a human must list it in {ALLOWLIST}."
            ));
        }
    }
    for file in &allowlist.files {
        if !present.contains(file) {
            problems.push(format!(
                "  - {file} is listed in {ALLOWLIST} but is gone. Delete its entry so the list stays tight."
            ));
        }
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowlist() -> Allowlist {
        Allowlist {
            files: BTreeSet::from(["README.md".to_owned(), "docs/rules.md".to_owned()]),
            tool_dirs: vec![".claude/skills/".to_owned()],
        }
    }

    fn paths(paths: &[&str]) -> Vec<String> {
        paths.iter().map(|&p| p.to_owned()).collect()
    }

    #[test]
    fn listed_documents_tool_instructions_and_other_files_pass() {
        let present = paths(&[
            "README.md",
            "docs/rules.md",
            ".claude/skills/correct/SKILL.md",
            "xtask/src/main.rs",
            "harness/ddil-expectations.txt",
        ]);
        assert!(compare(&allowlist(), &present).is_empty());
    }

    #[test]
    fn a_document_nobody_listed_is_rejected_under_r104() {
        let present = paths(&["README.md", "docs/rules.md", "docs/adr/0001-links.md"]);
        let problems = compare(&allowlist(), &present);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("R-104") && problems[0].contains("docs/adr/0001-links.md"));
    }

    #[test]
    fn the_extension_is_read_whatever_its_case_or_markup() {
        for path in [
            "docs/NOTES.MD",
            "docs/design.rst",
            "docs/why.adoc",
            "plan.markdown",
        ] {
            let present = paths(&["README.md", "docs/rules.md", path]);
            assert_eq!(compare(&allowlist(), &present).len(), 1, "{path}");
        }
    }

    #[test]
    fn a_listed_document_that_is_gone_must_leave_the_list() {
        let problems = compare(&allowlist(), &paths(&["README.md"]));
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("docs/rules.md") && problems[0].contains("Delete its entry"));
    }

    #[test]
    fn the_repository_allowlist_parses() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let text = std::fs::read_to_string(root.join(ALLOWLIST)).expect("allowlist is readable");
        let allowlist: Allowlist = toml::from_str(&text).expect("allowlist parses");
        assert!(allowlist.files.contains("docs/rules.md"));
    }
}
