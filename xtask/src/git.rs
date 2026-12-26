//! git on the repository at a path and no other, and the repositories the tests make.

use std::path::Path;
use std::process::Command;

/// The variables that point git at a repository, as `git rev-parse --local-env-vars` lists
/// them. git sets some for a hook, for `git bisect run` and for an alias.
const REPOSITORY_VARIABLES: [&str; 15] = [
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CONFIG",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_PARAMETERS",
    "GIT_DIR",
    "GIT_GRAFT_FILE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_OBJECT_DIRECTORY",
    "GIT_PREFIX",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_WORK_TREE",
];

/// A git command on the repository at `root`, whatever repository the environment names.
pub(crate) fn git_in(root: &Path) -> Command {
    let mut command = Command::new("git");
    for name in REPOSITORY_VARIABLES {
        command.env_remove(name);
    }
    command.current_dir(root);
    command
}

#[cfg(test)]
pub(crate) mod scratch {
    use std::ops::Deref;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::git_in;

    /// The settings of a scratch repository, over those of who runs the tests.
    const SETTINGS: &str = "
[user]
    name = xtask
    email = xtask@invalid
[commit]
    gpgSign = false
[core]
    hooksPath = /dev/null
    excludesFile = /dev/null
    attributesFile = /dev/null
    autocrlf = false
    fsmonitor = false
[color]
    grep = false
[diff]
    orderFile = /dev/null
[grep]
    lineNumber = false
    column = false
[submodule]
    recurse = false
";

    pub(crate) fn git(root: &Path, args: &[&str]) {
        let status = git_in(root).args(args).status().unwrap();
        assert!(status.success(), "git {args:?}");
    }

    /// Commits all that is in the tree at `root`.
    pub(crate) fn commit(root: &Path, message: &str) {
        git(root, &["add", "."]);
        git(
            root,
            &["commit", "--quiet", "--no-verify", "--message", message],
        );
    }

    /// A repository with no commit, removed when it is dropped.
    pub(crate) struct Scratch(PathBuf);

    impl Scratch {
        pub(crate) fn new(name: &str) -> Self {
            static MADE: AtomicUsize = AtomicUsize::new(0);
            let made = MADE.fetch_add(1, Ordering::Relaxed);
            let root =
                std::env::temp_dir().join(format!("xtask-{}-{made}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).unwrap();
            let scratch = Self(root);
            git(
                &scratch,
                &[
                    "-c",
                    "core.hooksPath=/dev/null",
                    "init",
                    "--quiet",
                    "--template=",
                    "--initial-branch=main",
                ],
            );
            let config = scratch.join(".git/config");
            let made = std::fs::read_to_string(&config).unwrap();
            std::fs::write(&config, made + SETTINGS).unwrap();
            scratch
        }
    }

    impl Deref for Scratch {
        type Target = Path;

        fn deref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::scratch::{Scratch, commit};
    use super::*;
    use crate::run;

    /// The tests that make a [`Scratch`], but those here.
    const TESTS: [&str; 5] = [
        "guard::tests::a_new_symbolic_link_is_reported",
        "guard::tests::git_attributes_hide_no_file_from_the_guard",
        "mutants::tests::a_change_that_is_not_committed_is_refused",
        "mutants::tests::a_changed_file_is_named_as_it_is_and_not_quoted",
        "mutants::tests::what_the_base_gained_since_it_was_left_is_not_a_change",
    ];

    /// Plays each of [`TESTS`] in a process of its own whose `variable` is `value`, and
    /// returns what those that did not pass printed.
    fn failed_under(variable: &str, value: &Path) -> Vec<String> {
        TESTS
            .into_iter()
            .filter_map(|test| {
                let output = Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", test])
                    .env(variable, value)
                    .output()
                    .unwrap();
                let printed = String::from_utf8_lossy(&output.stdout);
                (!printed.contains("1 passed")).then(|| format!("{variable}: {printed}"))
            })
            .collect()
    }

    #[test]
    fn a_repository_that_the_environment_names_is_neither_read_nor_written() {
        let named = Scratch::new("named");
        std::fs::write(named.join("first.rs"), "").unwrap();
        commit(&named, "first");
        let state = || {
            ["log --all --format=%s", "status --porcelain"]
                .map(|args| run::captured(git_in(&named).args(args.split(' ')), args).unwrap())
        };
        let before = state();
        for (variable, path) in [("GIT_DIR", ".git"), ("GIT_INDEX_FILE", ".git/index")] {
            let failed = failed_under(variable, &named.join(path));
            assert_eq!(state(), before, "{variable}");
            assert!(failed.is_empty(), "{}", failed.join("\n"));
        }
    }

    #[test]
    fn a_scratch_repository_is_gone_once_it_is_dropped_by_a_panic_too() {
        let made = std::sync::Mutex::new(None);
        let panicked = std::panic::catch_unwind(|| {
            let root = Scratch::new("dropped");
            assert!(root.join(".git").is_dir());
            *made.lock().unwrap() = Some(root.to_path_buf());
            std::panic::resume_unwind(Box::new(()));
        });
        assert!(panicked.is_err());
        assert!(!made.into_inner().unwrap().unwrap().exists());
    }

    #[test]
    fn every_variable_that_git_says_names_a_repository_is_removed() {
        let listed = run::captured(
            Command::new("git").args(["rev-parse", "--local-env-vars"]),
            "git rev-parse --local-env-vars",
        )
        .unwrap();
        let kept: Vec<&str> = listed
            .lines()
            .filter(|name| !REPOSITORY_VARIABLES.contains(name))
            .collect();
        assert!(listed.contains("GIT_DIR"), "{listed}");
        assert!(kept.is_empty(), "{kept:?}");
    }

    #[test]
    fn no_setting_of_who_runs_the_tests_reaches_a_scratch_repository() {
        let theirs = Scratch::new("settings");
        let hooks = theirs.join("hooks");
        let write = |file: &str, text: &str| std::fs::write(theirs.join(file), text).unwrap();
        std::fs::create_dir(&hooks).unwrap();
        for hook in ["prepare-commit-msg", "reference-transaction"] {
            let hook = hooks.join(hook);
            std::fs::write(&hook, "#!/bin/sh\nexit 1\n").unwrap();
            let executable = std::os::unix::fs::PermissionsExt::from_mode(0o755);
            std::fs::set_permissions(&hook, executable).unwrap();
        }
        write("ignored", "*.rs\n");
        write("attributes", "*.rs filter=refuses\n");
        write(
            "settings",
            &format!(
                "[core]\nhooksPath = {}\nexcludesFile = {}\nattributesFile = {}\n\
                 autocrlf = true\nsafecrlf = true\n\
                 [filter \"refuses\"]\nclean = false\nrequired = true\n\
                 [user]\nuseConfigOnly = true\n\
                 [diff]\norderFile = /nonexistent\n\
                 [commit]\ngpgSign = true\n[gpg]\nprogram = false\n\
                 [color]\nui = always\ngrep = always\n\
                 [grep]\nlineNumber = true\ncolumn = true\n\
                 [submodule]\nrecurse = true\n",
                hooks.display(),
                theirs.join("ignored").display(),
                theirs.join("attributes").display(),
            ),
        );
        let failed = failed_under("GIT_CONFIG_GLOBAL", &theirs.join("settings"));
        assert!(failed.is_empty(), "{}", failed.join("\n"));
    }
}
