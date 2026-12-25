//! `link-local`: the ignored tests that need an interface with the link-local address
//! `fe80::1` that carries multicast, named to them by `MESH_LINK_LOCAL_INTERFACE`, and a
//! loopback interface with a link-local address that carries multicast. It runs the
//! ignored tests of [`TARGETS`] with each test binary in a network namespace of its
//! own, made by `unshare --net` and gone when the binary exits: one end of a veth pair,
//! `v0`, gets `fe80::1`, and `lo` gets `fe80::1`, multicast and the route for it, which Linux gives
//! every interface but `lo`. Linux only, under
//! `sudo -E` when not root. On macOS `lo0` is both: `MESH_LINK_LOCAL_INTERFACE=lo0 cargo test -p
//! <package> --test <target> -- --ignored` runs them there.

use std::path::Path;

use crate::ddil::is_root;
use crate::run::cargo;
use crate::{Failure, Outcome};

/// Each package, and the test targets of it whose ignored tests need the interface.
const TARGETS: [(&str, &[&str]); 3] = [
    ("messaging-link-quinn", &["beacon", "loopback", "devices"]),
    ("messaging-node", &["networks"]),
    ("coordination-node", &["trace"]),
];

/// What runs in the fresh namespace before the test binary, whose path and arguments
/// follow it.
const SETUP: &str = "ip link set lo up multicast on \
    && ip -6 addr add fe80::1/64 dev lo \
    && ip -6 route add local ff00::/8 dev lo table local \
    && ip link add v0 type veth peer name v1 \
    && ip link set v0 addrgenmode none \
    && ip link set v1 addrgenmode none \
    && ip -6 addr add fe80::1/64 dev v0 nodad \
    && ip link set v0 up \
    && ip link set v1 up \
    && export MESH_LINK_LOCAL_INTERFACE=v0 \
    && exec \"$@\"";

/// The runner cargo starts each test binary with.
fn runner(sudo: bool) -> Vec<&'static str> {
    let mut runner = Vec::new();
    if sudo {
        runner.extend(["sudo", "-E"]);
    }
    runner.extend(["unshare", "--net", "--", "sh", "-c", SETUP, "sh"]);
    runner
}

/// The `--config` value that makes `runner` the runner of every target.
fn runner_config(runner: &[&str]) -> String {
    let elements: Vec<String> = runner.iter().map(|arg| format!("{arg:?}")).collect();
    format!("target.\"cfg(all())\".runner=[{}]", elements.join(","))
}

/// The arguments of the `cargo test` that runs the ignored tests of `targets` of
/// `package` through the runner `config`.
fn test_args<'a>(package: &'a str, targets: &[&'a str], config: &'a str) -> Vec<&'a str> {
    let mut args = vec!["test", "-p", package];
    for target in targets {
        args.extend(["--test", target]);
    }
    args.extend(["--config", config, "--", "--ignored"]);
    args
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    if !args.is_empty() {
        return Err(Failure::Gate(format!(
            "usage: cargo xtask link-local: unexpected `{}`",
            args.join(" ")
        )));
    }
    let config = runner_config(&runner(!is_root()));
    let mut failed = Vec::new();
    for (package, targets) in TARGETS {
        eprintln!("==> link-local: {package}");
        if let Err(failure) = cargo(root, &test_args(package, targets, &config)) {
            failed.push(failure.to_string());
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(Failure::Gate(failed.join("\n")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_runner_makes_a_namespace_under_sudo_when_asked_and_execs_the_binary_last() {
        assert_eq!(runner(true).get(..3), Some(&["sudo", "-E", "unshare"][..]));
        assert_eq!(runner(false).first(), Some(&"unshare"));
        assert_eq!(runner(false).last(), Some(&"sh"));
        assert!(SETUP.ends_with("exec \"$@\""));
    }

    #[test]
    fn the_runner_reaches_cargo_as_a_toml_array_of_strings() {
        assert_eq!(
            runner_config(&["sh", "-c", "exec \"$@\""]),
            r#"target."cfg(all())".runner=["sh","-c","exec \"$@\""]"#
        );
    }

    #[test]
    fn each_target_is_named_and_only_the_ignored_tests_run() {
        assert_eq!(
            test_args("p", &["a", "b"], "c"),
            [
                "test",
                "-p",
                "p",
                "--test",
                "a",
                "--test",
                "b",
                "--config",
                "c",
                "--",
                "--ignored"
            ]
        );
    }
}
