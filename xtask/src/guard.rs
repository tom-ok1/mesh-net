//! Tests are not removed, ignored or switched off to get green (R-101). Compares the
//! tests of the working tree with those of a base revision, test by test; CI runs it on
//! every pull request and push to main. Harness files, the other way to weaken a check,
//! have the owners CODEOWNERS names.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

use serde::Deserialize;

use crate::{Failure, Outcome};

const APPROVAL_LABEL: &str = "weakening-approved";

/// A test of a tree: a function under `#[test]`, `#[tokio::test]` or `#[rstest]` in a
/// file that a target `cargo test` tests compiles, once for each way from the root of a
/// target to its file. `module` names the inline modules of its file it is declared in.
/// A test declared in the tokens of a macro, the body of a `macro_rules!` or the input of
/// an invocation, is named after the macros it is in and its own name, `cell!$name` or
/// `proptest!holds`: what the macro makes of it is unknown, so it pairs only with tests
/// of the same macros. `cfgs` are the
/// `#[cfg]` predicates it is compiled under on that way but `test`: its own, its
/// modules', those of the declarations that load its file, and the `required-features`
/// of its target, each with the default features of its package decided (see
/// [`undecided`]).
#[derive(Clone, Debug)]
struct Test {
    file: String,
    module: String,
    name: String,
    ignored: bool,
    should_panic: bool,
    cfgs: BTreeSet<String>,
}

/// What the guard reads of a tree: its tests, and what in it hides tests from the guard,
/// one line each.
struct Tree {
    tests: Vec<Test>,
    blind: BTreeSet<String>,
}

pub(crate) fn run(root: &Path, args: &[&str]) -> Outcome {
    let ["--base", base] = args else {
        return Err(Failure::Gate(
            "usage: cargo xtask guard --base <rev>".into(),
        ));
    };
    if base.starts_with('-') {
        return Err(Failure::Gate(format!("guard: {base} is not a revision")));
    }
    let before = read(root, Some(base))?;
    let after = read(root, None)?;
    let problems = weakened(&before, &after);
    let ignored = |tree: &Tree| tree.tests.iter().filter(|t| t.ignored).count();
    if problems.is_empty() {
        eprintln!(
            "guard: {} tests, {} ignored (base {base}: {}, {})",
            after.tests.len(),
            ignored(&after),
            before.tests.len(),
            ignored(&before)
        );
        Ok(())
    } else {
        Err(Failure::Gate(format!(
            "guard (against {base}):\n{}\n\
             Never remove, ignore or switch off a test to get green: fix the code, or replace the \
             test with one that checks the same promise. A renamed test counts as gone. If it is \
             meant, open a pull request that says why, test by test; a human approves it with the \
             label `{APPROVAL_LABEL}`.",
            problems.join("\n")
        )))
    }
}

/// The tree of `rev`, or without one the working tree.
fn read(root: &Path, rev: Option<&str>) -> Result<Tree, Failure> {
    let mut tree = tests(&sources(root, rev)?)?;
    tree.blind.extend(symlinks(root, rev)?.into_iter().map(|path| {
        format!("{path} is a symbolic link: a module path through it loads a file the guard does not read")
    }));
    Ok(tree)
}

/// The symbolic links of `rev`, or without one of the working tree (ignored files aside).
fn symlinks(root: &Path, rev: Option<&str>) -> Result<Vec<String>, Failure> {
    let mut command = Command::new("git");
    match rev {
        Some(rev) => command.args(["ls-tree", "-r", "-z", "--full-tree", rev]),
        None => command.args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
        ]),
    };
    let output = command
        .current_dir(root)
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run git: {e}")))?;
    if !output.status.success() {
        return Err(Failure::Gate(format!(
            "git cannot list the files{}: {}",
            rev.map(|rev| format!(" of {rev}")).unwrap_or_default(),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let listing = String::from_utf8_lossy(&output.stdout);
    let link = |entry: &str| match rev {
        Some(_) => entry
            .strip_prefix("120000 ")
            .and_then(|entry| entry.split_once('\t'))
            .map(|(_, path)| path.to_owned()),
        None => root
            .join(entry)
            .symlink_metadata()
            .is_ok_and(|metadata| !entry.is_empty() && metadata.file_type().is_symlink())
            .then(|| entry.to_owned()),
    };
    Ok(listing.split('\0').filter_map(link).collect())
}

/// Every `.rs` file and `Cargo.toml` of `rev`, or without one of the working tree,
/// tracked or not (ignored files aside), by its path from the root. Read as text
/// whatever `.gitattributes` says: a file it marks binary still has its tests.
fn sources(root: &Path, rev: Option<&str>) -> Result<BTreeMap<String, String>, Failure> {
    let mut command = Command::new("git");
    command.args(["grep", "-z", "--text", "--full-name", "-e", ""]);
    match rev {
        Some(rev) => command.arg(rev),
        None => command.arg("--untracked"),
    };
    let output = command
        .args(["--", "*.rs", "Cargo.toml", "*/Cargo.toml"])
        .current_dir(root)
        .output()
        .map_err(|e| Failure::Gate(format!("cannot run git grep: {e}")))?;
    if !matches!(output.status.code(), Some(0 | 1)) {
        return Err(Failure::Gate(format!(
            "git grep failed{}: {}",
            rev.map(|rev| format!(" in {rev}")).unwrap_or_default(),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let prefix = rev.map(|rev| format!("{rev}:")).unwrap_or_default();
    let mut files: BTreeMap<String, String> = BTreeMap::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Some((path, text)) = line.split_once('\0') else {
            continue;
        };
        let file = files
            .entry(path.strip_prefix(&prefix).unwrap_or(path).to_owned())
            .or_default();
        file.push_str(text);
        file.push('\n');
    }
    Ok(files)
}

fn tests(sources: &BTreeMap<String, String>) -> Result<Tree, Failure> {
    let (manifests, rust): (Vec<_>, Vec<_>) = sources
        .iter()
        .partition(|(path, _)| *path == "Cargo.toml" || path.ends_with("/Cargo.toml"));
    let files: BTreeMap<&str, Parsed> = rust
        .into_iter()
        .map(|(file, text)| (file.as_str(), parse(file, text)))
        .collect();
    let mut packages = Vec::new();
    for (path, text) in manifests {
        let manifest: Manifest = toml::from_str(text)
            .map_err(|e| Failure::Gate(format!("guard: cannot read {path}: {e}")))?;
        packages.push((path.as_str(), manifest));
    }
    let workspace = packages
        .iter()
        .find(|(path, _)| *path == "Cargo.toml")
        .and_then(|(_, manifest)| manifest.workspace.as_ref());
    let mut tests = Vec::new();
    for (path, manifest) in &packages {
        let directory = path.strip_suffix("Cargo.toml").unwrap_or_default();
        if !workspace.is_none_or(|workspace| workspace.has(directory)) {
            continue;
        }
        let features = default_features(&manifest.features);
        for (file, cfgs) in compiled(&files, tested_roots(&files, path, manifest)) {
            let Some(parsed) = files.get(file) else {
                continue;
            };
            tests.extend(parsed.tests.iter().map(|test| {
                Test {
                    cfgs: test
                        .cfgs
                        .union(&cfgs)
                        .filter_map(|cfg| undecided(cfg, &features))
                        .collect(),
                    ..test.clone()
                }
            }));
        }
    }
    let blind = files
        .values()
        .flat_map(|parsed| parsed.blind.clone())
        .collect();
    Ok(Tree { tests, blind })
}

/// The features `cargo test` switches on in a package without flags: `default`, and
/// what each feature on switches on in turn in the package's own `[features]`. Not seen:
/// a dependency's feature (`dep:name`, `name/feature`) and a feature another workspace
/// member switches on through a dependency.
fn default_features(features: &BTreeMap<String, Vec<String>>) -> BTreeSet<&str> {
    let mut on = BTreeSet::new();
    let mut queue: Vec<&str> = features
        .get_key_value("default")
        .map(|(name, _)| name.as_str())
        .into_iter()
        .collect();
    while let Some(feature) = queue.pop() {
        if on.insert(feature) {
            let enabled = features.get(feature).into_iter().flatten();
            queue.extend(
                enabled
                    .map(String::as_str)
                    .filter(|name| !name.contains([':', '/'])),
            );
        }
    }
    on
}

/// What a cfg predicate of a test still asks once `features` are known to be the ones
/// on: nothing if they make it hold, all of it if they make it fail, else the part they
/// leave open.
fn undecided(predicate: &str, features: &BTreeSet<&str>) -> Option<String> {
    match truth(&lex(predicate, 0), features) {
        Truth::Holds => None,
        Truth::Fails => Some(predicate.to_owned()),
        Truth::Open(rest) => Some(rest),
    }
}

#[derive(PartialEq)]
enum Truth {
    Holds,
    Fails,
    Open(String),
}

/// Whether the predicate of `tokens` holds when the features on are `features` and
/// nothing else is known.
fn truth(tokens: &[Token<'_>], features: &BTreeSet<&str>) -> Truth {
    let [Token::Ident(operator @ ("all" | "any" | "not")), group @ ..] = tokens else {
        return match tokens {
            [
                Token::Ident("feature"),
                Token::Punct('='),
                Token::Literal(name),
            ] if features.contains(name.trim_matches('"')) => Truth::Holds,
            [
                Token::Ident("feature"),
                Token::Punct('='),
                Token::Literal(_),
            ] => Truth::Fails,
            _ => Truth::Open(text(tokens)),
        };
    };
    if group.first() != Some(&Token::Punct('(')) || matching(group, 0) + 1 != group.len() {
        return Truth::Open(text(tokens));
    }
    let parts: Vec<Truth> = split_commas(inside(group))
        .into_iter()
        .filter(|part| !part.is_empty())
        .map(|part| truth(part, features))
        .collect();
    if *operator == "not" {
        return match parts.as_slice() {
            [Truth::Holds] => Truth::Fails,
            [Truth::Fails] => Truth::Holds,
            [Truth::Open(part)] => Truth::Open(format!("not({part})")),
            _ => Truth::Open(text(tokens)),
        };
    }
    let (decides, otherwise) = match *operator {
        "all" => (Truth::Fails, Truth::Holds),
        _ => (Truth::Holds, Truth::Fails),
    };
    if parts.contains(&decides) {
        return decides;
    }
    let open: Vec<String> = parts
        .into_iter()
        .filter_map(|part| match part {
            Truth::Open(part) => Some(part),
            _ => None,
        })
        .collect();
    match open.as_slice() {
        [] => otherwise,
        [part] => Truth::Open(part.clone()),
        _ => Truth::Open(format!("{operator}({})", open.join(","))),
    }
}

/// The tests of the base the tree weakens, one line each: gone, ignored now, expecting
/// a panic now, or compiled now under a cfg the base did not have; then what hides tests
/// from the guard in the tree but not in the base. A test of the base is
/// paired with one of the tree of its name in its module while one is left there, so a
/// test that stays is compared with itself; then in its file, then in any file, so moving
/// a test passes. In each place it pairs first with one in the same state, then with one
/// it would not weaken, then with any.
fn weakened(before: &Tree, after: &Tree) -> Vec<String> {
    let same_module: fn(&Test, &Test) -> bool =
        |b, a| a.file == b.file && a.module == b.module && a.name == b.name;
    let same_file: fn(&Test, &Test) -> bool = |b, a| a.file == b.file && a.name == b.name;
    let same_name: fn(&Test, &Test) -> bool = |b, a| a.name == b.name;
    let same_state: fn(&Test, &Test) -> bool =
        |b, a| a.ignored == b.ignored && a.should_panic == b.should_panic && a.cfgs == b.cfgs;
    let not_weaker: fn(&Test, &Test) -> bool = |b, a| weakening(b, a).is_none();
    let any: fn(&Test, &Test) -> bool = |_, _| true;
    let mut left: Vec<&Test> = after.tests.iter().collect();
    let mut unmatched: Vec<&Test> = before.tests.iter().collect();
    let mut found: Vec<(&Test, String)> = Vec::new();
    for place in [same_module, same_file, same_name] {
        for state in [same_state, not_weaker, any] {
            unmatched.retain(|b| {
                let Some(k) = left.iter().position(|a| place(b, a) && state(b, a)) else {
                    return true;
                };
                if let Some(how) = weakening(b, left.swap_remove(k)) {
                    found.push((*b, how));
                }
                false
            });
        }
    }
    found.extend(unmatched.into_iter().map(|b| (b, "is gone".to_owned())));
    found.sort_by(|(x, _), (y, _)| {
        (&x.file, &x.module, &x.name).cmp(&(&y.file, &y.module, &y.name))
    });
    found
        .into_iter()
        .map(|(test, how)| {
            let path = match test.module.as_str() {
                "" => test.name.clone(),
                module => format!("{module}::{}", test.name),
            };
            format!("  - R-101: {}: test `{path}` {how}", test.file)
        })
        .chain(
            after
                .blind
                .difference(&before.blind)
                .map(|line| format!("  - R-101: {line}")),
        )
        .collect()
}

fn weakening(before: &Test, after: &Test) -> Option<String> {
    if after.ignored && !before.ignored {
        return Some("is ignored now".to_owned());
    }
    if after.should_panic && !before.should_panic {
        return Some("expects a panic now".to_owned());
    }
    let added: Vec<String> = after
        .cfgs
        .difference(&before.cfgs)
        .map(|cfg| format!("cfg({cfg})"))
        .collect();
    (!added.is_empty()).then(|| format!("is compiled now only under {}", added.join(" and ")))
}

/// The files the tested targets compile, once for each way from a root through each
/// `mod name;` and its `#[path]`, with the cfgs of that way: a file two targets compile
/// has its tests run twice, and one way gaining a cfg switches off one of the runs.
fn compiled<'a>(
    files: &BTreeMap<&'a str, Parsed>,
    roots: Vec<(String, BTreeSet<String>)>,
) -> Vec<(&'a str, BTreeSet<String>)> {
    let mut reached = Vec::new();
    let mut queue: Vec<(String, bool, BTreeSet<String>, Vec<&str>)> = roots
        .into_iter()
        .map(|(file, cfgs)| (file, true, cfgs, Vec::new()))
        .collect();
    while let Some((file, owns_directory, cfgs, mut way)) = queue.pop() {
        let Some((&file, parsed)) = files.get_key_value(file.as_str()) else {
            continue;
        };
        if way.contains(&file) {
            continue;
        }
        way.push(file);
        for module in &parsed.modules {
            if let Some(child) = module.file(file, owns_directory, files) {
                let owns = module.path.is_some() || child.ends_with("/mod.rs");
                let child_cfgs = cfgs.union(&module.cfgs).cloned().collect();
                queue.push((child, owns, child_cfgs, way.clone()));
            }
        }
        reached.push((file, cfgs));
    }
    reached
}

/// The part of a `Cargo.toml` that says which targets `cargo test` tests.
#[derive(Deserialize)]
struct Manifest {
    workspace: Option<Workspace>,
    package: Option<Package>,
    lib: Option<Target>,
    #[serde(default)]
    bin: Vec<Target>,
    #[serde(default)]
    test: Vec<Target>,
    #[serde(default)]
    example: Vec<Target>,
    #[serde(default)]
    bench: Vec<Target>,
    #[serde(default)]
    features: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
struct Workspace {
    #[serde(default)]
    members: Vec<String>,
    #[serde(default)]
    exclude: Vec<String>,
}

impl Workspace {
    /// Whether the package in `directory` (empty for the root, else ending in `/`) is a
    /// member: the root's own, or one a glob of `members` names and `exclude` does not.
    /// Path dependencies outside `members`, which Cargo adds, are not.
    fn has(&self, directory: &str) -> bool {
        let directory = normalize(directory).unwrap_or_default();
        let under = |path: &String| {
            let path = normalize(path).unwrap_or_default();
            directory == path || directory.starts_with(&format!("{path}/"))
        };
        directory.is_empty()
            || (self
                .members
                .iter()
                .any(|glob| globbed(&normalize(glob).unwrap_or_default(), &directory))
                && !self.exclude.iter().any(under))
    }
}

/// Whether `path` matches `glob`, whose `*` stand for any part of one path segment.
fn globbed(glob: &str, path: &str) -> bool {
    let globs: Vec<&str> = glob.split('/').collect();
    let parts: Vec<&str> = path.split('/').collect();
    globs.len() == parts.len()
        && globs
            .iter()
            .zip(&parts)
            .all(|(glob, part)| segment_globbed(glob, part))
}

fn segment_globbed(glob: &str, part: &str) -> bool {
    match glob.split_once('*') {
        None => glob == part,
        Some((head, tail)) => part.strip_prefix(head).is_some_and(|rest| {
            (0..=rest.len())
                .filter_map(|k| rest.get(k..))
                .any(|rest| segment_globbed(tail, rest))
        }),
    }
}

#[derive(Deserialize)]
struct Package {
    name: String,
    autolib: Option<bool>,
    autobins: Option<bool>,
    autotests: Option<bool>,
    autoexamples: Option<bool>,
    autobenches: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Target {
    name: Option<String>,
    path: Option<String>,
    test: Option<bool>,
    harness: Option<bool>,
    #[serde(default)]
    required_features: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Lib,
    Bin,
    Test,
    Example,
    Bench,
}

/// The root file of each target of the package of `manifest` that `cargo test` tests,
/// with the cfgs its `required-features` add: the targets Cargo finds by convention,
/// as the manifest turns their discovery off, adds to them, replaces those of a name or
/// file it declares, and sets their `test` and `harness`. Libraries, binaries and tests
/// are tested unless the manifest says otherwise; examples and benches only when it says
/// so; build scripts never.
fn tested_roots(
    files: &BTreeMap<&str, Parsed>,
    manifest_path: &str,
    manifest: &Manifest,
) -> Vec<(String, BTreeSet<String>)> {
    let Some(package) = &manifest.package else {
        return Vec::new();
    };
    let directory = manifest_path.strip_suffix("Cargo.toml").unwrap_or_default();
    let conventional: BTreeMap<(Kind, String), &str> = files
        .keys()
        .filter_map(|file| {
            Some((
                conventional(file.strip_prefix(directory)?, &package.name)?,
                *file,
            ))
        })
        .collect();
    let discovers = |kind: Kind| match kind {
        Kind::Lib => package.autolib,
        Kind::Bin => package.autobins,
        Kind::Test => package.autotests,
        Kind::Example => package.autoexamples,
        Kind::Bench => package.autobenches,
    } != Some(false);
    let tested_by_default = |kind: Kind| matches!(kind, Kind::Lib | Kind::Bin | Kind::Test);
    let mut targets: BTreeMap<(Kind, String), (String, bool, BTreeSet<String>)> = conventional
        .iter()
        .filter(|((kind, _), _)| discovers(*kind))
        .map(|(key, file)| {
            (
                key.clone(),
                (
                    (*file).to_owned(),
                    tested_by_default(key.0),
                    BTreeSet::new(),
                ),
            )
        })
        .collect();
    let declared = manifest
        .lib
        .iter()
        .map(|target| (Kind::Lib, target))
        .chain(manifest.bin.iter().map(|target| (Kind::Bin, target)))
        .chain(manifest.test.iter().map(|target| (Kind::Test, target)))
        .chain(
            manifest
                .example
                .iter()
                .map(|target| (Kind::Example, target)),
        )
        .chain(manifest.bench.iter().map(|target| (Kind::Bench, target)));
    for (kind, target) in declared {
        let name = match kind {
            Kind::Lib => String::new(),
            _ => target.name.clone().unwrap_or_default(),
        };
        let file = match &target.path {
            Some(path) => match normalize(&format!("{directory}{path}")) {
                Some(file) => file,
                None => continue,
            },
            None => match conventional.get(&(kind, name.clone())) {
                Some(file) => (*file).to_owned(),
                None => continue,
            },
        };
        let tested =
            target.test.unwrap_or(tested_by_default(kind)) && target.harness != Some(false);
        let cfgs = target
            .required_features
            .iter()
            .map(|feature| format!("feature=\"{feature}\""))
            .collect();
        targets.retain(|(other, _), (other_file, _, _)| *other != kind || *other_file != file);
        targets.insert((kind, name), (file, tested, cfgs));
    }
    targets
        .into_values()
        .filter(|(_, tested, _)| *tested)
        .map(|(file, _, cfgs)| (file, cfgs))
        .collect()
}

/// The target a file is the root of by Cargo's conventions, given its path in its
/// package: `src/lib.rs`, `src/main.rs`, and each file or `main.rs` directory under
/// `src/bin`, `tests`, `examples` and `benches`.
fn conventional(path: &str, package: &str) -> Option<(Kind, String)> {
    let parts: Vec<&str> = path.split('/').collect();
    let kind = |directory: &str| match directory {
        "tests" => Kind::Test,
        "examples" => Kind::Example,
        _ => Kind::Bench,
    };
    let stem = |file: &str| file.strip_suffix(".rs").map(str::to_owned);
    match parts.as_slice() {
        ["src", "lib.rs"] => Some((Kind::Lib, String::new())),
        ["src", "main.rs"] => Some((Kind::Bin, package.to_owned())),
        ["src", "bin", file] => Some((Kind::Bin, stem(file)?)),
        ["src", "bin", name, "main.rs"] => Some((Kind::Bin, (*name).to_owned())),
        [directory @ ("tests" | "examples" | "benches"), file] => {
            Some((kind(directory), stem(file)?))
        }
        [
            directory @ ("tests" | "examples" | "benches"),
            name,
            "main.rs",
        ] => Some((kind(directory), (*name).to_owned())),
        _ => None,
    }
}

/// What one file declares: its tests, with the cfgs of the file and of its inline modules,
/// the modules it loads from other files, and what in it hides tests from the guard.
#[derive(Default)]
struct Parsed {
    tests: Vec<Test>,
    modules: Vec<ModuleDeclaration>,
    blind: Vec<String>,
}

/// A `mod name;` on one way its `#[path]`s and those of its inline modules resolve:
/// `nesting` names the inline modules it is declared in with the `#[path]` each takes on
/// that way, `path` is its own, and `cfgs` are those it is compiled under on that way.
struct ModuleDeclaration {
    name: String,
    nesting: Nesting,
    path: Option<String>,
    cfgs: BTreeSet<String>,
}

/// Inline modules from the outermost in, each with the `#[path]` it takes.
type Nesting = Vec<(String, Option<String>)>;

impl ModuleDeclaration {
    /// The file it loads from `parent`, which owns its directory when it is a crate root,
    /// a `mod.rs` or loaded by `#[path]`, as rustc finds it: the `#[path]` of an inline
    /// module names the directory of the modules in it, from that of the module it is in,
    /// and a file that does not own its directory adds its name to the directory only for
    /// an inline module or a `mod name;` without `#[path]`.
    fn file(
        &self,
        parent: &str,
        owns_directory: bool,
        files: &BTreeMap<&str, Parsed>,
    ) -> Option<String> {
        let (directory, name) = parent.rsplit_once('/').unwrap_or(("", parent));
        let mut base = directory.to_owned();
        let mut own = (!owns_directory).then(|| name.trim_end_matches(".rs"));
        for (module, path) in &self.nesting {
            base = match (path, own.take()) {
                (Some(path), _) if path.starts_with('/') => return None,
                (Some(path), _) => format!("{base}/{path}"),
                (None, Some(own)) => format!("{base}/{own}/{module}"),
                (None, None) => format!("{base}/{module}"),
            };
        }
        match &self.path {
            Some(path) if path.starts_with('/') => None,
            Some(path) => normalize(&format!("{base}/{path}")),
            None => {
                let base = own.map_or(base.clone(), |own| format!("{base}/{own}"));
                [
                    format!("{base}/{}.rs", self.name),
                    format!("{base}/{}/mod.rs", self.name),
                ]
                .into_iter()
                .filter_map(|candidate| normalize(&candidate))
                .find(|candidate| files.contains_key(candidate.as_str()))
            }
        }
    }
}

/// `path` with its `.` and `..` resolved as text, or `None` if it climbs above the root.
fn normalize(path: &str) -> Option<String> {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            part => parts.push(part),
        }
    }
    Some(parts.join("/"))
}

/// A bracket open in a file being parsed: an inline module with the `#[path]`s it may
/// take (see [`paths`]), a function body, the body of the test at `test` in
/// [`Parsed::tests`], the tokens of the macro `macro_name`, or any other.
#[derive(Default)]
struct Scope {
    module: Option<String>,
    paths: Vec<(Option<String>, BTreeSet<String>)>,
    macro_name: Option<String>,
    cfgs: BTreeSet<String>,
    function: bool,
    test: Option<usize>,
}

/// The tests and module declarations of a file. Only an item of a module is a test or
/// loads a file (see [`Parser::module_level`]).
fn parse(file: &str, text: &str) -> Parsed {
    let tokens = tokens(text);
    let mut parser = Parser {
        file,
        tokens: &tokens,
        parsed: Parsed::default(),
        scopes: vec![Scope::default()],
        attributes: Vec::new(),
        next: None,
        body: None,
    };
    let mut i = 0;
    while let Some(&token) = tokens.get(i) {
        i = match token {
            Token::Punct('#') => parser.attribute(i),
            Token::Ident(_) | Token::Punct(':') => parser.item(i),
            Token::Punct(_) | Token::Literal(_) => {
                parser.punctuation(token);
                i + 1
            }
        };
    }
    parser.parsed
}

/// What [`parse`] knows between two tokens: the brackets open, the outer attributes read
/// for the next item, the scope the next bracket opens, and the depth at which the body
/// of the function read last opens, with the test it is the body of.
struct Parser<'t, 'a> {
    file: &'t str,
    tokens: &'t [Token<'a>],
    parsed: Parsed,
    scopes: Vec<Scope>,
    attributes: Vec<&'t [Token<'a>]>,
    next: Option<Scope>,
    body: Option<(usize, Option<usize>)>,
}

impl<'a> Parser<'_, 'a> {
    /// Reads the attribute that the `#` at `i` starts, if it starts one, and returns where
    /// reading goes on. An inner attribute in the body of a test is the test's.
    fn attribute(&mut self, i: usize) -> usize {
        let tokens = self.tokens;
        let inner = tokens.get(i + 1) == Some(&Token::Punct('!'));
        let open = i + 1 + usize::from(inner);
        if tokens.get(open) != Some(&Token::Punct('[')) {
            return i + 1;
        }
        let close = matching(tokens, open);
        let attribute = tokens.get(open + 1..close).unwrap_or_default();
        let own = [attribute];
        if inner && has(&own, &["no_main"]) {
            let file = self.file;
            self.parsed
                .blind
                .push(format!("{file}: `#![no_main]` leaves the test harness out"));
        }
        if !inner {
            self.attributes.push(attribute);
        } else if let Some(scope) = self.scopes.last_mut() {
            match scope.test.and_then(|k| self.parsed.tests.get_mut(k)) {
                Some(owner) => {
                    owner.ignored |= has(&own, &["ignore"]);
                    owner.should_panic |= has(&own, &["should_panic"]);
                    owner.cfgs.extend(predicates(&own));
                }
                None => scope.cfgs.extend(predicates(&own)),
            }
        }
        close + 1
    }

    /// Opens a scope at an opening bracket and closes one at a closing bracket; a `;` ends
    /// a function without a body. Ends the attributes read.
    fn punctuation(&mut self, token: Token<'a>) {
        let depth = self.scopes.len();
        match token {
            Token::Punct('(' | '[' | '{') => {
                let scope = match (self.next.take(), self.body) {
                    (Some(scope), _) => scope,
                    (None, Some((at, owner))) if token == Token::Punct('{') && at == depth => {
                        self.body = None;
                        Scope {
                            function: true,
                            test: owner,
                            ..Scope::default()
                        }
                    }
                    (None, _) => Scope::default(),
                };
                self.scopes.push(scope);
            }
            Token::Punct(')' | ']' | '}') => {
                if depth > 1 {
                    self.scopes.pop();
                }
                if self.body.is_some_and(|(at, _)| at > self.scopes.len()) {
                    self.body = None;
                }
            }
            Token::Punct(';') if self.body.is_some_and(|(at, _)| at == depth) => {
                self.body = None;
            }
            _ => {}
        }
        self.attributes.clear();
    }

    /// Reads the item that may start at `i` under the attributes read: a test or another
    /// function, a `macro_rules!`, an inline module, a `mod name;` or a macro invocation.
    /// Returns where reading goes on.
    fn item(&mut self, i: usize) -> usize {
        let tokens = self.tokens;
        let start = after_qualifiers(tokens, i);
        let module_level = self.module_level();
        let item = (
            tokens.get(start).copied(),
            tokens.get(start + 1).copied(),
            tokens.get(start + 2).copied(),
        );
        let attributes = std::mem::take(&mut self.attributes);
        match item {
            (Some(Token::Ident("fn")), Some(Token::Ident(name)), _) => {
                let macros: Vec<&str> = self
                    .scopes
                    .iter()
                    .filter_map(|scope| scope.macro_name.as_deref())
                    .collect();
                let name = match macros.as_slice() {
                    [] => name.to_owned(),
                    _ => format!("{}!{name}", macros.join("!")),
                };
                let owner = (module_level && has(&attributes, &["test", "rstest"])).then(|| {
                    self.parsed.tests.push(Test {
                        file: self.file.to_owned(),
                        module: nesting(&self.scopes).join("::"),
                        name,
                        ignored: has(&attributes, &["ignore"]),
                        should_panic: has(&attributes, &["should_panic"]),
                        cfgs: cfgs(&self.scopes, &attributes),
                    });
                    self.parsed.tests.len() - 1
                });
                self.body = Some((self.scopes.len(), owner));
                start + 2
            }
            (
                Some(Token::Ident("macro_rules")),
                Some(Token::Punct('!')),
                Some(Token::Ident(name)),
            ) if matches!(tokens.get(start + 3), Some(Token::Punct('(' | '[' | '{'))) => {
                self.next = Some(Scope {
                    macro_name: Some(name.to_owned()),
                    ..Scope::default()
                });
                start + 3
            }
            (Some(Token::Ident("use")), _, _) => {
                self.renaming(start);
                start + 1
            }
            (Some(Token::Ident("mod")), Some(Token::Ident(name)), Some(Token::Punct('{'))) => {
                self.next = Some(Scope {
                    module: Some(name.to_owned()),
                    paths: paths(&attributes),
                    cfgs: predicates(&attributes).into_iter().collect(),
                    ..Scope::default()
                });
                start + 2
            }
            (Some(Token::Ident("mod")), Some(Token::Ident(name)), Some(Token::Punct(';'))) => {
                if module_level {
                    for (nesting, cfgs) in ways(&self.scopes, cfgs(&self.scopes, &attributes)) {
                        for (path, condition) in paths(&attributes) {
                            self.parsed.modules.push(ModuleDeclaration {
                                name: name.to_owned(),
                                nesting: nesting.clone(),
                                path,
                                cfgs: cfgs.union(&condition).cloned().collect(),
                            });
                        }
                    }
                }
                start + 3
            }
            _ => match invocation(tokens, start) {
                Some((name, open)) => {
                    self.next = Some(Scope {
                        macro_name: Some(name.to_owned()),
                        cfgs: predicates(&attributes).into_iter().collect(),
                        ..Scope::default()
                    });
                    open
                }
                None => start.max(i + 1),
            },
        }
    }

    /// Notes a `use` at `start` that names an item `test` or `rstest`: a `#[test]` under
    /// it is that item, which the guard cannot tell from a test attribute.
    fn renaming(&mut self, start: usize) {
        let tokens = self.tokens;
        let end = tokens
            .iter()
            .skip(start)
            .position(|token| *token == Token::Punct(';'))
            .map_or(tokens.len(), |k| start + k);
        let renamed = tokens
            .get(start..end)
            .unwrap_or_default()
            .windows(2)
            .find_map(|pair| match pair {
                [Token::Ident("as"), Token::Ident(name @ ("test" | "rstest"))] => Some(*name),
                _ => None,
            });
        if let Some(name) = renamed {
            let file = self.file;
            self.parsed.blind.push(format!(
                "{file}: a `use` names an item `{name}`, which the guard takes for a test attribute"
            ));
        }
    }

    /// Whether an item read now is an item of a module, the only place rustc takes tests
    /// and module files from: in no function body, and in nothing but inline modules up
    /// to the first macro, whose expansion is unknown.
    fn module_level(&self) -> bool {
        !self.scopes.iter().any(|scope| scope.function)
            && self
                .scopes
                .iter()
                .skip(1)
                .take_while(|scope| scope.macro_name.is_none())
                .all(|scope| scope.module.is_some())
    }
}

/// The inline modules `scopes` are in, once for each way their `#[path]`s may resolve,
/// with `cfgs` and the conditions of that way.
fn ways(scopes: &[Scope], cfgs: BTreeSet<String>) -> Vec<(Nesting, BTreeSet<String>)> {
    let mut ways = vec![(Vec::new(), cfgs)];
    for scope in scopes {
        let Some(module) = &scope.module else {
            continue;
        };
        let mut longer = Vec::new();
        for (nesting, cfgs) in &ways {
            for (path, condition) in &scope.paths {
                let mut nesting = nesting.clone();
                nesting.push((module.clone(), path.clone()));
                longer.push((nesting, cfgs.union(condition).cloned().collect()));
            }
        }
        ways = longer;
    }
    ways
}

/// The names of the inline modules `scopes` are in.
fn nesting(scopes: &[Scope]) -> Vec<String> {
    scopes
        .iter()
        .filter_map(|scope| scope.module.clone())
        .collect()
}

/// The cfgs of an item under `attributes`, inside `scopes`.
fn cfgs(scopes: &[Scope], attributes: &[&[Token<'_>]]) -> BTreeSet<String> {
    let outer = scopes.iter().flat_map(|scope| scope.cfgs.iter().cloned());
    outer.chain(predicates(attributes)).collect()
}

/// The `#[path]` a module under `attributes` takes, each with the conditions it takes it
/// under: the first whose `cfg_attr` conditions hold, as rustc reads them, or none.
fn paths(attributes: &[&[Token<'_>]]) -> Vec<(Option<String>, BTreeSet<String>)> {
    let mut paths = Vec::new();
    let mut otherwise = BTreeSet::new();
    for (conditions, attribute) in attributes.iter().flat_map(|&a| expand(a)) {
        let Some(path) = path(attribute) else {
            continue;
        };
        if conditions.is_empty() {
            paths.push((Some(path), otherwise));
            return paths;
        }
        let condition = conjunction(conditions);
        let mut cfgs = otherwise.clone();
        if condition != "test" {
            cfgs.insert(condition.clone());
        }
        paths.push((Some(path), cfgs));
        otherwise.insert(format!("not({condition})"));
    }
    paths.push((None, otherwise));
    paths
}

/// The name of the macro a macro invocation, `path::name!`, at `start` invokes, and the
/// bracket that opens its input.
fn invocation<'a>(tokens: &[Token<'a>], start: usize) -> Option<(&'a str, usize)> {
    let colons = [Token::Punct(':'), Token::Punct(':')];
    let mut i = start;
    if tokens.get(i..i + 2) == Some(colons.as_slice()) {
        i += 2;
    }
    while matches!(tokens.get(i), Some(Token::Ident(_)))
        && tokens.get(i + 1..i + 3) == Some(colons.as_slice())
    {
        i += 3;
    }
    match (tokens.get(i), tokens.get(i + 1), tokens.get(i + 2)) {
        (
            Some(Token::Ident(name)),
            Some(Token::Punct('!')),
            Some(Token::Punct('(' | '[' | '{')),
        ) => Some((name, i + 2)),
        _ => None,
    }
}

/// The first token after the visibility and qualifiers of an item that starts at `i`.
fn after_qualifiers(tokens: &[Token<'_>], mut i: usize) -> usize {
    loop {
        match tokens.get(i) {
            Some(Token::Ident("pub")) => {
                i += 1;
                if tokens.get(i) == Some(&Token::Punct('(')) {
                    i = matching(tokens, i) + 1;
                }
            }
            Some(Token::Ident("const" | "async" | "unsafe" | "safe" | "default")) => i += 1,
            Some(Token::Ident("extern")) => {
                i += 1;
                if let Some(Token::Literal(_)) = tokens.get(i) {
                    i += 1;
                }
            }
            _ => return i,
        }
    }
}

/// The index of the bracket that closes the one at `open`, or the end.
fn matching(tokens: &[Token<'_>], open: usize) -> usize {
    let mut depth = 0usize;
    for (i, token) in tokens.iter().enumerate().skip(open) {
        match token {
            Token::Punct('(' | '[' | '{') => depth += 1,
            Token::Punct(')' | ']' | '}') => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return i;
                }
            }
            _ => {}
        }
    }
    tokens.len()
}

/// The last segment of an attribute's path and what follows the path.
fn split_attribute<'t, 'a>(attribute: &'t [Token<'a>]) -> (&'a str, &'t [Token<'a>]) {
    let mut name = "";
    let mut i = 0;
    while let Some(Token::Ident(segment)) = attribute.get(i) {
        name = segment;
        i += 1;
        if attribute.get(i..i + 2) == Some([Token::Punct(':'), Token::Punct(':')].as_slice()) {
            i += 2;
        } else {
            break;
        }
    }
    (name, attribute.get(i..).unwrap_or_default())
}

/// What `attribute` stands for, each with the `cfg_attr` conditions it is under: itself,
/// or each attribute a `cfg_attr` holds, at any depth.
fn expand<'t, 'a>(attribute: &'t [Token<'a>]) -> Vec<(Vec<String>, &'t [Token<'a>])> {
    let ("cfg_attr", rest) = split_attribute(attribute) else {
        return vec![(Vec::new(), attribute)];
    };
    let arguments = split_commas(inside(rest));
    let Some((condition, held)) = arguments.split_first() else {
        return Vec::new();
    };
    held.iter()
        .flat_map(|&a| expand(a))
        .map(|(mut conditions, a)| {
            conditions.insert(0, text(condition));
            (conditions, a)
        })
        .collect()
}

/// Whether one of `attributes`, under `cfg_attr` or not, is named one of `names`.
fn has(attributes: &[&[Token<'_>]], names: &[&str]) -> bool {
    attributes
        .iter()
        .flat_map(|&a| expand(a))
        .any(|(_, attribute)| names.contains(&split_attribute(attribute).0))
}

/// The cfg predicates of `attributes` as text, but `test`: each `#[cfg(P)]`, `all` of the
/// conditions of the `cfg_attr` it is under and `P`, and the conditions of a test
/// attribute under `cfg_attr`.
fn predicates(attributes: &[&[Token<'_>]]) -> Vec<String> {
    let mut predicates = Vec::new();
    for (mut conditions, attribute) in attributes.iter().flat_map(|&a| expand(a)) {
        match split_attribute(attribute) {
            ("cfg", rest) => conditions.push(text(inside(rest))),
            ("test" | "rstest", _) if !conditions.is_empty() => {}
            _ => continue,
        }
        let predicate = conjunction(conditions);
        if predicate != "test" {
            predicates.push(predicate);
        }
    }
    predicates
}

/// One predicate, or `all` of several.
fn conjunction(mut predicates: Vec<String>) -> String {
    match predicates.len() {
        1 => predicates.pop().unwrap_or_default(),
        _ => format!("all({})", predicates.join(",")),
    }
}

fn path(attribute: &[Token<'_>]) -> Option<String> {
    match split_attribute(attribute) {
        ("path", [Token::Punct('='), Token::Literal(path)]) => {
            Some(path.trim_matches('"').to_owned())
        }
        _ => None,
    }
}

/// The tokens between the brackets of a group.
fn inside<'t, 'a>(group: &'t [Token<'a>]) -> &'t [Token<'a>] {
    group
        .get(1..group.len().saturating_sub(1))
        .unwrap_or_default()
}

fn split_commas<'t, 'a>(tokens: &'t [Token<'a>]) -> Vec<&'t [Token<'a>]> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::Punct('(' | '[' | '{') => depth += 1,
            Token::Punct(')' | ']' | '}') => depth = depth.saturating_sub(1),
            Token::Punct(',') if depth == 0 => {
                parts.push(tokens.get(start..i).unwrap_or_default());
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(tokens.get(start..).unwrap_or_default());
    parts
}

fn text(tokens: &[Token<'_>]) -> String {
    let mut out = String::new();
    let mut after_word = false;
    for token in tokens {
        match token {
            Token::Ident(word) | Token::Literal(word) => {
                if after_word {
                    out.push(' ');
                }
                out.push_str(word);
                after_word = true;
            }
            Token::Punct(c) => {
                out.push(*c);
                after_word = false;
            }
        }
    }
    out
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Token<'a> {
    Ident(&'a str),
    Literal(&'a str),
    Punct(char),
}

/// The tokens of Rust source, a byte order mark, a shebang line and comments left out.
/// Enough of the lexer to find attributes, items and brackets: strings, raw strings,
/// characters and lifetimes are literals.
fn tokens(text: &str) -> Vec<Token<'_>> {
    lex(text, code_start(text))
}

/// Where the code of a file starts, as rustc reads it: after a byte order mark, then
/// after the first line if that is a shebang, a `#!` that the `[` of an inner attribute
/// does not follow past whitespace and comments. A doc comment there is not skipped: it
/// makes the line a shebang.
fn code_start(text: &str) -> usize {
    let code = text.strip_prefix('\u{feff}').unwrap_or(text);
    let bom = text.len() - code.len();
    match code.strip_prefix("#!") {
        Some(rest) if !past_plain_comments(rest).starts_with('[') => {
            bom + 2 + rest.lines().next().unwrap_or_default().len()
        }
        _ => bom,
    }
}

/// `text` past whitespace and the comments that are not doc comments: `///` and `//!`
/// are doc comments, `////` is not; `/**` and `/*!` are, `/***` and `/**/` are not.
fn past_plain_comments(mut text: &str) -> &str {
    loop {
        text = text.trim_start_matches(is_space);
        if let Some(comment) = text.strip_prefix("//") {
            if comment.starts_with('!') || (comment.starts_with('/') && !comment.starts_with("//"))
            {
                return text;
            }
            text = comment.find('\n').map_or("", |end| &comment[end..]);
        } else if let Some(comment) = text.strip_prefix("/*") {
            let outer = comment
                .strip_prefix('*')
                .is_some_and(|rest| !rest.starts_with(['*', '/']));
            if comment.starts_with('!') || outer {
                return text;
            }
            text = &text[block_comment_end(text.as_bytes(), 0)..];
        } else {
            return text;
        }
    }
}

/// Whether Rust skips `c` as whitespace (`Pattern_White_Space`).
fn is_space(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n'
            | '\u{b}'
            | '\u{c}'
            | '\r'
            | ' '
            | '\u{85}'
            | '\u{200e}'
            | '\u{200f}'
            | '\u{2028}'
            | '\u{2029}'
    )
}

/// Whether `c` can be part of an identifier, a keyword or a number.
fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || (!c.is_ascii() && !is_space(c))
}

fn lex(text: &str, mut i: usize) -> Vec<Token<'_>> {
    let bytes = text.as_bytes();
    let at = |i: usize| bytes.get(i).copied().unwrap_or(0);
    let char_at = |i: usize| text.get(i..).and_then(|rest| rest.chars().next());
    let ident = |i: usize| char_at(i).is_some_and(is_word);
    let word_end = |mut i: usize| {
        while let Some(c) = char_at(i).filter(|&c| is_word(c)) {
            i += c.len_utf8();
        }
        i
    };
    let mut tokens = Vec::new();
    while i < bytes.len() {
        let start = i;
        if let Some(c) = char_at(i).filter(|&c| is_space(c)) {
            i += c.len_utf8();
            continue;
        }
        match at(i) {
            b'/' if at(i + 1) == b'/' => {
                while i < bytes.len() && at(i) != b'\n' {
                    i += 1;
                }
            }
            b'/' if at(i + 1) == b'*' => i = block_comment_end(bytes, i),
            b'"' => {
                i = string_end(bytes, i + 1);
                tokens.push(Token::Literal(&text[start..i]));
            }
            b'\'' => {
                i = quote_end(text, i);
                tokens.push(Token::Literal(&text[start..i]));
            }
            b'$' if ident(i + 1) => {
                i = word_end(i + 1);
                tokens.push(Token::Ident(&text[start..i]));
            }
            c if c.is_ascii_digit() => {
                i = word_end(i);
                tokens.push(Token::Literal(&text[start..i]));
            }
            _ if ident(i) => {
                i = word_end(i);
                let word = &text[start..i];
                let hashes = bytes
                    .get(i..)
                    .unwrap_or_default()
                    .iter()
                    .take_while(|&&b| b == b'#')
                    .count();
                if matches!(word, "r" | "br" | "cr") && at(i + hashes) == b'"' {
                    i = raw_string_end(bytes, i + hashes + 1, hashes);
                    tokens.push(Token::Literal(&text[start..i]));
                } else if word == "r" && hashes == 1 && ident(i + 1) {
                    let raw = i + 1;
                    i = word_end(raw);
                    tokens.push(Token::Ident(&text[raw..i]));
                } else if matches!(word, "b" | "c") && at(i) == b'"' {
                    i = string_end(bytes, i + 1);
                    tokens.push(Token::Literal(&text[start..i]));
                } else if word == "b" && at(i) == b'\'' {
                    i = quote_end(text, i);
                    tokens.push(Token::Literal(&text[start..i]));
                } else {
                    tokens.push(Token::Ident(word));
                }
            }
            _ => {
                let c = text[i..].chars().next().unwrap_or(' ');
                i += c.len_utf8();
                tokens.push(Token::Punct(c));
            }
        }
    }
    tokens
}

/// The end of the block comment that opens at `i`, with the comments nested in it.
fn block_comment_end(bytes: &[u8], mut i: usize) -> usize {
    let mut depth = 0usize;
    while i < bytes.len() {
        match bytes.get(i..i + 2) {
            Some(b"/*") => {
                depth += 1;
                i += 2;
            }
            Some(b"*/") => {
                depth -= 1;
                i += 2;
                if depth == 0 {
                    return i;
                }
            }
            _ => i += 1,
        }
    }
    bytes.len()
}

/// The end of a string whose contents start at `i`.
fn string_end(bytes: &[u8], mut i: usize) -> usize {
    while let Some(&b) = bytes.get(i) {
        match b {
            b'\\' => i += 2,
            b'"' => return i + 1,
            _ => i += 1,
        }
    }
    bytes.len()
}

/// The end of a raw string whose contents start at `i` and that closes with `"` and
/// `hashes` times `#`.
fn raw_string_end(bytes: &[u8], mut i: usize, hashes: usize) -> usize {
    while i < bytes.len() {
        if bytes.get(i) == Some(&b'"') && (1..=hashes).all(|h| bytes.get(i + h) == Some(&b'#')) {
            return i + 1 + hashes;
        }
        i += 1;
    }
    bytes.len()
}

/// The end of the character literal or lifetime whose quote is at `i`.
fn quote_end(text: &str, i: usize) -> usize {
    let bytes = text.as_bytes();
    if bytes.get(i + 1) == Some(&b'\\') {
        let mut j = i + 3;
        while j < bytes.len() && bytes.get(j) != Some(&b'\'') {
            j += 1;
        }
        return (j + 1).min(bytes.len());
    }
    let next = text[i + 1..].chars().next().map_or(1, char::len_utf8);
    if bytes.get(i + 1 + next) == Some(&b'\'') {
        return i + 2 + next;
    }
    let mut j = i + 1;
    while let Some(c) = text
        .get(j..)
        .and_then(|rest| rest.chars().next())
        .filter(|&c| is_word(c))
    {
        j += c.len_utf8();
    }
    j
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tests of `files`, each top directory a package named after it unless `files`
    /// gives its `Cargo.toml`.
    fn tree(files: &[(&str, &str)]) -> Tree {
        let mut sources: BTreeMap<String, String> = files
            .iter()
            .map(|(file, text)| ((*file).to_owned(), (*text).to_owned()))
            .collect();
        for (file, _) in files {
            if let Some((package, _)) = file.split_once('/') {
                sources
                    .entry(format!("{package}/Cargo.toml"))
                    .or_insert_with(|| format!("[package]\nname = \"{package}\"\n"));
            }
        }
        tests(&sources).unwrap()
    }

    fn problems(base: &[(&str, &str)], head: &[(&str, &str)]) -> Vec<String> {
        weakened(&tree(base), &tree(head))
    }

    fn names(files: &[(&str, &str)]) -> Vec<(String, bool)> {
        tree(files)
            .tests
            .into_iter()
            .map(|t| (t.name, t.ignored))
            .collect()
    }

    fn files_with_tests(files: &[(&str, &str)]) -> BTreeSet<String> {
        tree(files).tests.into_iter().map(|t| t.file).collect()
    }

    #[test]
    fn a_test_replaced_by_another_is_reported_by_name() {
        let problems = problems(
            &[("a/src/lib.rs", "#[test]\nfn keeps_order() {}\n")],
            &[("a/src/lib.rs", "#[test]\nfn trivial() {}\n")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("keeps_order") && problems[0].contains("gone"));
    }

    #[test]
    fn a_test_ignored_on_the_line_of_its_test_attribute_is_reported() {
        let problems = problems(
            &[("a/src/lib.rs", "#[test]\nfn slow() {}\n")],
            &[("a/src/lib.rs", "#[test] #[ignore]\nfn slow() {}\n")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`slow`") && problems[0].contains("ignored"));
    }

    #[test]
    fn a_test_module_switched_off_by_cfg_is_reported() {
        let module = |cfg: &str| {
            format!("#[cfg({cfg})]\nmod tests {{\n    #[test]\n    fn holds() {{}}\n}}\n")
        };
        let problems = problems(
            &[("a/src/lib.rs", &module("test"))],
            &[("a/src/lib.rs", &module("any()"))],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`tests::holds`") && problems[0].contains("cfg(any())"));
    }

    #[test]
    fn a_test_file_switched_off_by_the_cfg_of_its_declaration_is_reported() {
        let tests_rs = ("a/src/peering/tests.rs", "#[test]\nfn holds() {}\n");
        let problems = problems(
            &[
                ("a/src/lib.rs", "mod peering;\n"),
                ("a/src/peering.rs", "#[cfg(test)]\nmod tests;\n"),
                tests_rs,
            ],
            &[
                ("a/src/lib.rs", "mod peering;\n"),
                (
                    "a/src/peering.rs",
                    "#[cfg(target_os = \"none\")]\nmod tests;\n",
                ),
                tests_rs,
            ],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("cfg(target_os=\"none\")"),
            "{problems:?}"
        );
    }

    #[test]
    fn a_test_file_no_module_declares_any_more_is_gone() {
        let tests_rs = ("a/src/tests.rs", "#[test]\nfn holds() {}\n");
        let problems = problems(
            &[("a/src/lib.rs", "#[cfg(test)]\nmod tests;\n"), tests_rs],
            &[("a/src/lib.rs", "pub fn f() {}\n"), tests_rs],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("a/src/tests.rs") && problems[0].contains("gone"));
    }

    #[test]
    fn a_test_file_switched_off_by_an_inner_cfg_is_reported() {
        let problems = problems(
            &[("a/tests/it.rs", "#[test]\nfn holds() {}\n")],
            &[("a/tests/it.rs", "#![cfg(any())]\n#[test]\nfn holds() {}\n")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
    }

    #[test]
    fn the_tests_of_a_macro_invocation_switched_off_by_cfg_are_reported() {
        let problems = problems(
            &[(
                "a/tests/it.rs",
                "proptest! {\n    #[test]\n    fn holds(x in 0..9u8) {}\n}\n",
            )],
            &[(
                "a/tests/it.rs",
                "#[cfg(any())]\nproptest! {\n    #[test]\n    fn holds(x in 0..9u8) {}\n}\n",
            )],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("cfg(any())"), "{problems:?}");
    }

    #[test]
    fn a_cfg_inside_cfg_attr_is_reported() {
        let problems = problems(
            &[(
                "a/src/lib.rs",
                "#[cfg(test)]\nmod tests {\n    #[test]\n    fn holds() {}\n}\n",
            )],
            &[(
                "a/src/lib.rs",
                "#[cfg_attr(test, cfg(any()))]\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn holds() {}\n}\n",
            )],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("cfg(all(test,any()))"), "{problems:?}");
    }

    #[test]
    fn a_test_that_expects_a_panic_now_is_reported() {
        let problems = problems(
            &[("a/src/lib.rs", "#[test]\nfn holds() {}\n")],
            &[("a/src/lib.rs", "#[test]\n#[should_panic]\nfn holds() {}\n")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`holds` expects a panic now"));
    }

    #[test]
    fn a_test_moved_to_another_file_passes() {
        assert!(
            problems(
                &[
                    ("a/tests/one.rs", "#[test]\nfn holds() {}\n"),
                    ("a/tests/two.rs", "")
                ],
                &[("a/tests/two.rs", "#[test]\nfn holds() {}\n")],
            )
            .is_empty()
        );
    }

    #[test]
    fn two_tests_of_one_name_moved_pair_with_the_one_in_the_same_state() {
        let ignored = "#[test]\n#[ignore]\nfn t() {}\n";
        let active = "#[test]\nfn t() {}\n";
        assert!(
            problems(
                &[("a/tests/a.rs", ignored), ("a/tests/b.rs", active)],
                &[("a/tests/c.rs", active), ("a/tests/d.rs", ignored)],
            )
            .is_empty()
        );
    }

    #[test]
    fn a_test_weakened_in_place_beside_a_new_namesake_is_reported() {
        let test = "#[test]\nfn keeps_order() {}\n";
        for weakened in [
            "#[test]\n#[ignore]\nfn keeps_order() {}\n",
            "#[cfg(any())]\n#[test]\nfn keeps_order() {}\n",
        ] {
            let found = problems(
                &[("a/src/lib.rs", test)],
                &[("a/src/lib.rs", weakened), ("a/tests/new.rs", test)],
            );
            assert_eq!(found.len(), 1, "{weakened}: {found:?}");
            assert!(found[0].contains("a/src/lib.rs"), "{found:?}");
        }
    }

    #[test]
    fn a_test_ignored_in_place_is_reported_though_its_namesake_is_not_any_more() {
        let module = |name: &str, ignore: &str| {
            format!("mod {name} {{\n    #[test]\n    {ignore}fn t() {{}}\n}}\n")
        };
        let base = module("m1", "") + &module("m2", "#[ignore]\n    ");
        let head = module("m1", "#[ignore]\n    ") + &module("m2", "");
        let found = problems(&[("a/src/lib.rs", &base)], &[("a/src/lib.rs", &head)]);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("`m1::t` is ignored now"), "{found:?}");
    }

    #[test]
    fn removing_an_ignored_test_is_rejected_too() {
        let problems = problems(
            &[(
                "a/tests/sim.rs",
                "#[test]\n#[ignore = \"long\"]\nfn hundred_nodes() {}\n",
            )],
            &[("a/tests/sim.rs", "")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`hundred_nodes` is gone"));
    }

    #[test]
    fn the_tests_of_one_macro_pair_with_themselves_whatever_their_order() {
        let part = "(part $name:ident) => { #[test] fn $name() {} };\n";
        let full = "(full $name:ident) => { #[ignore] #[test] fn $name() {} };\n";
        let base = format!("macro_rules! cell {{\n{part}{full}}}\n");
        let head = format!("macro_rules! cell {{\n{full}{part}}}\n");
        assert_eq!(
            names(&[("a/tests/ddil.rs", &base)]),
            [
                ("cell!$name".to_owned(), false),
                ("cell!$name".to_owned(), true)
            ]
        );
        assert!(problems(&[("a/tests/ddil.rs", &base)], &[("a/tests/ddil.rs", &head)]).is_empty());
    }

    #[test]
    fn tests_and_ignored_tests_are_counted_by_their_attributes() {
        let text = "#[test]\nfn a() {}\n\
                    #[tokio::test(start_paused = true)]\n#[ ignore = \"slow\" ]\npub async fn b() {}\n\
                    #[derive(Debug)]\nstruct S;\n\
                    #[rstest]\n#[cfg_attr(miri, ignore)]\nfn c() {}\n\
                    #[test] #[should_panic] fn d() {}\n\
                    fn not_a_test() {}";
        assert_eq!(
            names(&[("a/src/lib.rs", text)]),
            [
                ("a".to_owned(), false),
                ("b".to_owned(), true),
                ("c".to_owned(), true),
                ("d".to_owned(), false)
            ]
        );
    }

    #[test]
    fn attributes_in_strings_comments_and_characters_are_not_tests() {
        let text = "// #[test] fn line() {}\n/* #[test] /* nested */ fn block() {} */\n\
                    const S: &str = \"#[test] fn string() {}\";\n\
                    const R: &str = r##\"\"# #[test] fn raw() {}\"##;\n\
                    const C: char = '{';\nfn f<'a>(x: &'a str) {}\n\
                    #[test]\nfn real() {}\n";
        assert_eq!(
            names(&[("a/src/lib.rs", text)]),
            [("real".to_owned(), false)]
        );
    }

    #[test]
    fn files_no_crate_compiles_have_no_tests() {
        let test = "#[test]\nfn t() {}\n";
        let files = [
            "a/src/lib.rs",
            "a/src/main.rs",
            "a/src/bin/tool.rs",
            "a/src/bin/big/main.rs",
            "a/tests/it.rs",
            "a/tests/suite/main.rs",
            "a/src/orphan.rs",
            "a/examples/e.rs",
            "a/benches/b.rs",
            "a/build.rs",
            "a/tests/ddil/app.rs",
        ]
        .map(|file| (file, test));
        assert_eq!(
            files_with_tests(&files),
            BTreeSet::from(
                [
                    "a/src/lib.rs",
                    "a/src/main.rs",
                    "a/src/bin/tool.rs",
                    "a/src/bin/big/main.rs",
                    "a/tests/it.rs",
                    "a/tests/suite/main.rs",
                ]
                .map(str::to_owned)
            )
        );
    }

    #[test]
    fn the_manifest_says_which_targets_are_tested() {
        let test = "#[test]\nfn t() {}\n";
        let manifest = "[package]\nname = \"a\"\nautotests = false\n\
                        [lib]\ntest = false\n\
                        [[example]]\nname = \"e\"\ntest = true\n\
                        [[test]]\nname = \"kept\"\n\
                        [[test]]\nname = \"custom\"\npath = \"checks/custom.rs\"\n\
                        [[test]]\nname = \"plain\"\nharness = false\n\
                        [[bench]]\nname = \"b\"\ntest = true\nrequired-features = [\"slow\"]\n";
        let files = [
            ("a/Cargo.toml", manifest),
            ("a/src/lib.rs", test),
            ("a/examples/e.rs", test),
            ("a/tests/kept.rs", test),
            ("a/tests/dropped.rs", test),
            ("a/tests/plain.rs", test),
            ("a/checks/custom.rs", test),
            ("a/benches/b.rs", test),
        ];
        let found: BTreeMap<String, BTreeSet<String>> = tree(&files)
            .tests
            .into_iter()
            .map(|t| (t.file, t.cfgs))
            .collect();
        assert_eq!(
            found,
            BTreeMap::from(
                [
                    ("a/examples/e.rs", BTreeSet::new()),
                    ("a/tests/kept.rs", BTreeSet::new()),
                    ("a/checks/custom.rs", BTreeSet::new()),
                    (
                        "a/benches/b.rs",
                        BTreeSet::from(["feature=\"slow\"".to_owned()])
                    ),
                ]
                .map(|(file, cfgs)| (file.to_owned(), cfgs))
            )
        );
    }

    #[test]
    fn a_test_moved_into_an_example_cargo_does_not_test_is_gone() {
        let problems = problems(
            &[
                ("a/tests/it.rs", "#[test]\nfn holds() {}\n"),
                ("a/examples/e.rs", ""),
            ],
            &[
                ("a/tests/it.rs", ""),
                ("a/examples/e.rs", "#[test]\nfn holds() {}\n"),
            ],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`holds` is gone"));
    }

    #[test]
    fn a_shared_file_switched_off_on_one_way_to_it_is_reported() {
        let shared = ("a/tests/common/checks.rs", "#[test]\nfn holds() {}\n");
        let declare = |cfg: &str| format!("{cfg}#[path = \"common/checks.rs\"]\nmod checks;\n");
        let problems = problems(
            &[
                ("a/tests/one.rs", &declare("")),
                ("a/tests/two.rs", &declare("")),
                shared,
            ],
            &[
                ("a/tests/one.rs", &declare("")),
                ("a/tests/two.rs", &declare("#[cfg(any())]\n")),
                shared,
            ],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
    }

    #[test]
    fn module_files_are_found_by_name_and_by_path() {
        let found = files_with_tests(&[
            (
                "c/Cargo.toml",
                "[package]\nname = \"c\"\n[[example]]\nname = \"node\"\ntest = true\n",
            ),
            (
                "c/examples/node.rs",
                "#[path = \"proc/mod.rs\"]\nmod proc;\n",
            ),
            (
                "c/examples/proc/mod.rs",
                "#[path = \"../../tests/ddil/app.rs\"]\nmod app;\nmod plan;\n",
            ),
            ("c/examples/proc/plan.rs", "#[test]\nfn plan() {}\n"),
            ("c/tests/ddil/app.rs", "#[test]\nfn app() {}\n"),
            (
                "c/tests/it.rs",
                "#[path = \"support/helpers.rs\"]\nmod helpers;\n",
            ),
            ("c/tests/support/helpers.rs", "mod extra;\n"),
            ("c/tests/support/extra.rs", "#[test]\nfn extra() {}\n"),
            ("c/src/lib.rs", "mod outer {\n    mod inner;\n}\n"),
            ("c/src/outer/inner/mod.rs", "#[test]\nfn inner() {}\n"),
        ]);
        assert_eq!(
            found,
            BTreeSet::from(
                [
                    "c/examples/proc/plan.rs",
                    "c/tests/ddil/app.rs",
                    "c/tests/support/extra.rs",
                    "c/src/outer/inner/mod.rs",
                ]
                .map(str::to_owned)
            )
        );
    }

    #[test]
    fn the_same_or_more_tests_and_no_more_ignored_pass() {
        let base = [(
            "a/src/lib.rs",
            "#[test]\nfn a() {}\n#[test]\n#[ignore]\nfn b() {}\n",
        )];
        assert!(problems(&base, &base).is_empty());
        let head = [(
            "a/src/lib.rs",
            "#[test]\nfn a() {}\n#[test]\nfn b() {}\n#[test]\n#[ignore]\nfn new() {}\n",
        )];
        assert!(problems(&base, &head).is_empty());
    }

    #[test]
    fn fewer_tests_are_rejected_under_r101() {
        let problems = problems(
            &[("a/src/lib.rs", "#[test]\nfn a() {}\n#[test]\nfn b() {}\n")],
            &[("a/src/lib.rs", "#[test]\nfn a() {}\n")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("R-101") && problems[0].contains("`b` is gone"));
    }

    #[test]
    fn a_test_newly_ignored_is_rejected_although_none_was_removed() {
        let problems = problems(
            &[("a/src/lib.rs", "#[test]\nfn a() {}\n")],
            &[("a/src/lib.rs", "#[test]\n#[ignore]\nfn a() {}\n")],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`a` is ignored now"));
    }

    #[test]
    fn attributes_under_cfg_attr_count_at_any_depth() {
        let problems = problems(
            &[(
                "a/src/lib.rs",
                "#[test]\nfn a() {}\n#[test]\nfn b() {}\n#[test]\nfn c() {}\n",
            )],
            &[(
                "a/src/lib.rs",
                "#[test]\n#[cfg_attr(all(), should_panic)]\nfn a() {}\n\
                 #[test]\n#[cfg_attr(all(), cfg_attr(unix, cfg(any())))]\nfn b() {}\n\
                 #[test]\n#[cfg_attr(all(), cfg_attr(unix, ignore))]\nfn c() {}\n",
            )],
        );
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert!(
            problems[0].contains("`a` expects a panic now"),
            "{problems:?}"
        );
        assert!(
            problems[1].contains("`b` is compiled now only under cfg(all(all(),unix,any()))"),
            "{problems:?}"
        );
        assert!(problems[2].contains("`c` is ignored now"), "{problems:?}");
    }

    #[test]
    fn the_inner_attributes_of_a_test_body_are_its_own() {
        let problems = problems(
            &[(
                "a/src/lib.rs",
                "#[test]\nfn a() {}\n#[test]\nfn b() {}\n#[test]\nfn c() {}\n",
            )],
            &[(
                "a/src/lib.rs",
                "#[test]\nfn a() {\n    #![ignore]\n}\n\
                 #[test]\nfn b() {\n    #![should_panic]\n}\n\
                 #[test]\nfn c() {\n    #![cfg(any())]\n}\n",
            )],
        );
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert!(problems[0].contains("`a` is ignored now"), "{problems:?}");
        assert!(
            problems[1].contains("`b` expects a panic now"),
            "{problems:?}"
        );
        assert!(problems[2].contains("`c` is compiled now only under cfg(any())"));
    }

    #[test]
    fn nothing_declared_inside_a_function_body_is_a_test() {
        let text = "#[test]\nfn outer() {\n    #[test]\n    fn inner() {}\n    \
                    mod m {\n        #[test]\n        fn deeper() {}\n    }\n}\n\
                    fn helper() -> u8 {\n    #[test]\n    fn hidden() {}\n    0\n}\n\
                    #[test]\nfn after() {}\n";
        assert_eq!(
            names(&[("a/src/lib.rs", text)]),
            [("outer".to_owned(), false), ("after".to_owned(), false)]
        );
    }

    #[test]
    fn the_cfg_of_a_macro_invocation_applies_whatever_its_path_and_brackets() {
        let body = "    #[test]\n    fn holds(x in 0..9u8) {}\n";
        let base = format!("proptest! {{\n{body}}}\n");
        for head in [
            format!("#[cfg(any())]\nproptest::proptest! {{\n{body}}}\n"),
            format!("#[cfg(any())]\n::proptest::proptest! {{\n{body}}}\n"),
            format!("#[cfg(any())]\nproptest!(\n{body});\n"),
            format!("#[cfg(any())]\nproptest![\n{body}];\n"),
        ] {
            let problems = problems(&[("a/tests/it.rs", &base)], &[("a/tests/it.rs", &head)]);
            assert_eq!(problems.len(), 1, "{head}: {problems:?}");
            assert!(problems[0].contains("cfg(any())"), "{problems:?}");
        }
    }

    #[test]
    fn a_path_under_cfg_attr_loads_the_module_from_that_file_under_its_condition() {
        let tests_rs = ("a/src/tests.rs", "#[test]\nfn holds() {}\n");
        let problems = problems(
            &[("a/src/lib.rs", "#[cfg(test)]\nmod tests;\n"), tests_rs],
            &[
                (
                    "a/src/lib.rs",
                    "#[cfg(test)]\n#[cfg_attr(all(), path = \"empty.rs\")]\nmod tests;\n",
                ),
                ("a/src/empty.rs", ""),
                tests_rs,
            ],
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("cfg(not(all()))"), "{problems:?}");
    }

    #[test]
    fn the_lexer_skips_a_shebang_and_every_whitespace_rust_skips() {
        let test = "#[test]\nfn holds() {}\n";
        let shebang = format!("#!/usr/bin/env run /*\n#![cfg(any())] // */\n{test}");
        let problems = problems(&[("a/tests/it.rs", test)], &[("a/tests/it.rs", &shebang)]);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert_eq!(
            names(&[(
                "a/src/lib.rs",
                "#![allow(unused)]\n#[test]\nfn holds() {}\n"
            )]),
            [("holds".to_owned(), false)]
        );
        for space in [
            '\u{b}', '\u{85}', '\u{200e}', '\u{200f}', '\u{2028}', '\u{2029}',
        ] {
            let source = format!("#[test]\n#[{space}ignore]\nfn holds() {{}}\n");
            assert_eq!(
                names(&[("a/src/lib.rs", &source)]),
                [("holds".to_owned(), true)],
                "{space:?}"
            );
        }
    }

    #[test]
    fn each_way_to_a_shared_file_keeps_its_own_cfgs() {
        let shared = ("a/tests/common/checks.rs", "#[test]\nfn holds() {}\n");
        let declare = |cfg: &str| format!("{cfg}#[path = \"common/checks.rs\"]\nmod checks;\n");
        let off = declare("#[cfg(any())]\n");
        let problems_of = |base: [&str; 2], head: [&str; 2]| {
            problems(
                &[
                    ("a/tests/one.rs", base[0]),
                    ("a/tests/two.rs", base[1]),
                    shared,
                ],
                &[
                    ("a/tests/one.rs", head[0]),
                    ("a/tests/two.rs", head[1]),
                    shared,
                ],
            )
        };
        let problems = problems_of([&declare(""), &off], [&off, &off]);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems_of([&declare(""), ""], [&declare(""), &off]).is_empty());
    }

    #[test]
    fn a_target_cargo_no_longer_infers_is_not_tested() {
        let test = "#[test]\nfn holds() {}\n";
        let manifest = "[package]\nname = \"a\"\nautolib = false\n\
                        [[test]]\nname = \"renamed\"\npath = \"tests/it.rs\"\ntest = false\n";
        assert_eq!(
            files_with_tests(&[
                ("a/Cargo.toml", manifest),
                ("a/src/lib.rs", test),
                ("a/src/main.rs", test),
                ("a/tests/it.rs", test),
            ]),
            BTreeSet::from(["a/src/main.rs".to_owned()])
        );
    }

    #[test]
    fn only_the_members_of_the_workspace_are_tested() {
        let test = "#[test]\nfn holds() {}\n";
        let package = |name: &str| format!("[package]\nname = \"{name}\"\n");
        assert_eq!(
            files_with_tests(&[
                (
                    "Cargo.toml",
                    "[workspace]\nmembers = [\"crates/*\", \"tool\"]\nexclude = [\"crates/old\"]\n",
                ),
                ("crates/kept/Cargo.toml", &package("kept")),
                ("crates/kept/src/lib.rs", test),
                ("crates/old/Cargo.toml", &package("old")),
                ("crates/old/src/lib.rs", test),
                ("tool/src/main.rs", test),
                ("moved/Cargo.toml", &package("moved")),
                ("moved/src/lib.rs", test),
            ]),
            BTreeSet::from(["crates/kept/src/lib.rs", "tool/src/main.rs"].map(str::to_owned))
        );
    }

    #[test]
    fn two_tests_of_one_name_pair_with_the_one_of_their_module() {
        let base = "#[cfg(unix)]\nmod m1 {\n    #[test]\n    #[ignore]\n    fn t() {}\n}\n\
                    #[cfg(unix)]\nmod m2 {\n    #[test]\n    fn t() {}\n}\n";
        let head = "mod m2 {\n    #[test]\n    fn t() {}\n}\n\
                    mod m1 {\n    #[test]\n    #[ignore]\n    fn t() {}\n}\n";
        let problems = problems(&[("a/src/lib.rs", base)], &[("a/src/lib.rs", head)]);
        assert!(problems.is_empty(), "{problems:?}");
    }

    #[test]
    fn a_shebang_before_a_doc_comment_hides_nothing() {
        let test = "#[test]\nfn holds() {}\n";
        for doc in ["/**", "/*!"] {
            let ignored = format!("#! {doc}\n#[ignore]\n// */[allow(unused)]\n{test}");
            let found = problems(&[("a/src/lib.rs", test)], &[("a/src/lib.rs", &ignored)]);
            assert_eq!(found.len(), 1, "{doc}: {found:?}");
            assert!(found[0].contains("`holds` is ignored now"), "{found:?}");
            let off = format!("#! {doc}\n#![cfg(any())]\n// */[allow(unused)]\n{test}");
            let found = problems(&[("a/tests/it.rs", test)], &[("a/tests/it.rs", &off)]);
            assert_eq!(found.len(), 1, "{doc}: {found:?}");
            assert!(found[0].contains("cfg(any())"), "{found:?}");
        }
        for plain in ["/* */", "/**/", "/*** */", "////\n", "//\n"] {
            let attribute = format!("#! {plain} [cfg(any())]\n{test}");
            let found = problems(&[("a/tests/it.rs", test)], &[("a/tests/it.rs", &attribute)]);
            assert_eq!(found.len(), 1, "{plain}: {found:?}");
        }
    }

    #[test]
    fn a_byte_order_mark_before_a_shebang_hides_nothing() {
        let test = "#[test]\nfn holds() {}\n";
        let head = format!("\u{feff}#!/usr/bin/env run /*\n#[ignore]\n// */\n{test}");
        let found = problems(&[("a/src/lib.rs", test)], &[("a/src/lib.rs", &head)]);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("`holds` is ignored now"), "{found:?}");
    }

    #[test]
    fn a_test_moved_into_a_macro_definition_is_gone() {
        let head = "macro_rules! hidden {\n    (on) => {\n        #[test]\n        fn holds() {}\n    };\n    (off) => {};\n}\nhidden!(off);\n";
        let found = problems(
            &[("a/src/lib.rs", "#[test]\nfn holds() {}\n")],
            &[("a/src/lib.rs", head)],
        );
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("`holds` is gone"), "{found:?}");
    }

    #[test]
    fn the_tests_of_two_macros_do_not_pair_with_each_other() {
        let cell = |name: &str, ignore: &str| {
            format!(
                "macro_rules! {name} {{\n    ($name:ident) => {{ #[test] {ignore}fn $name() {{}} }};\n}}\n"
            )
        };
        let base = cell("a", "") + &cell("b", "#[ignore] ");
        let head = cell("a", "#[ignore] ") + &cell("b", "");
        let found = problems(&[("a/tests/it.rs", &base)], &[("a/tests/it.rs", &head)]);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("`a!$name` is ignored now"), "{found:?}");
    }

    fn manifest(default: &str) -> String {
        format!(
            "[package]\nname = \"a\"\n[features]\ndefault = [{default}]\nall = [\"slow\"]\nslow = []\n"
        )
    }

    #[test]
    fn a_test_a_default_feature_no_longer_switches_on_is_reported() {
        let gated = (
            "a/src/lib.rs",
            "#[cfg(feature = \"slow\")]\n#[test]\nfn holds() {}\n",
        );
        for on in ["\"slow\"", "\"all\""] {
            let found = problems(
                &[("a/Cargo.toml", &manifest(on)), gated],
                &[("a/Cargo.toml", &manifest("")), gated],
            );
            assert_eq!(found.len(), 1, "{on}: {found:?}");
            assert!(found[0].contains("cfg(feature=\"slow\")"), "{found:?}");
        }
        let required = "[[test]]\nname = \"it\"\nrequired-features = [\"slow\"]\n";
        let it = ("a/tests/it.rs", "#[test]\nfn holds() {}\n");
        let found = problems(
            &[("a/Cargo.toml", &(manifest("\"all\"") + required)), it],
            &[("a/Cargo.toml", &(manifest("") + required)), it],
        );
        assert_eq!(found.len(), 1, "{found:?}");
    }

    #[test]
    fn a_feature_on_by_default_weakens_only_the_tests_it_switches_off() {
        let test = |cfg: &str| format!("#[cfg({cfg})]\n#[test]\nfn holds() {{}}\n");
        let gated = test("feature = \"slow\"");
        let found = problems(
            &[("a/Cargo.toml", &manifest("")), ("a/src/lib.rs", &gated)],
            &[
                ("a/Cargo.toml", &manifest("\"slow\"")),
                ("a/src/lib.rs", &gated),
            ],
        );
        assert!(found.is_empty(), "{found:?}");
        let found = problems(
            &[
                ("a/Cargo.toml", &manifest("\"slow\"")),
                ("a/src/lib.rs", &test("all(unix, feature = \"slow\")")),
            ],
            &[
                ("a/Cargo.toml", &manifest("\"all\"")),
                ("a/src/lib.rs", &test("unix")),
            ],
        );
        assert!(found.is_empty(), "{found:?}");
        let negated = test("not(feature = \"slow\")");
        let found = problems(
            &[("a/Cargo.toml", &manifest("")), ("a/src/lib.rs", &negated)],
            &[
                ("a/Cargo.toml", &manifest("\"slow\"")),
                ("a/src/lib.rs", &negated),
            ],
        );
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("cfg(not(feature=\"slow\"))"), "{found:?}");
    }

    fn scratch_repository(name: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!("xtask-guard-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        git(&root, &["init", "--quiet"]);
        root
    }

    fn write(root: &Path, path: &str, text: &str) {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn git(root: &Path, args: &[&str]) {
        let status = Command::new("git")
            .args(["-c", "user.name=guard", "-c", "user.email=guard@invalid"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(root)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    fn commit(root: &Path) {
        git(root, &["add", "."]);
        git(
            root,
            &["commit", "--quiet", "--no-verify", "--message", "commit"],
        );
    }

    #[test]
    fn git_attributes_hide_no_file_from_the_guard() {
        let root = scratch_repository("attributes");
        write(&root, "a/src/lib.rs", "#[test]\nfn holds() {}\n");
        commit(&root);
        write(&root, ".gitattributes", "*.rs binary\n");
        for rev in [Some("HEAD"), None] {
            let files = sources(&root, rev).unwrap();
            assert!(files.contains_key("a/src/lib.rs"), "{rev:?}: {files:?}");
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_new_symbolic_link_is_reported() {
        let root = scratch_repository("links");
        write(&root, "a/src/lib.rs", "mod checks;\n");
        write(&root, "a/src/checks.rs", "#[test]\nfn holds() {}\n");
        write(&root, "a/src/deep/checks.rs", "");
        write(&root, "a/src/deep/dir/keep.txt", "");
        std::os::unix::fs::symlink("a/src", root.join("old")).unwrap();
        commit(&root);
        assert!(run(&root, &["--base", "HEAD"]).is_ok());
        write(
            &root,
            "a/src/lib.rs",
            "#[path = \"link/../checks.rs\"]\nmod checks;\n",
        );
        std::os::unix::fs::symlink("deep/dir", root.join("a/src/link")).unwrap();
        let outcome = run(&root, &["--base", "HEAD"]);
        let _ = std::fs::remove_dir_all(&root);
        let Err(Failure::Gate(report)) = outcome else {
            panic!("guard passed a new symbolic link");
        };
        assert!(
            report.contains("a/src/link") && !report.contains("old"),
            "{report}"
        );
    }

    #[test]
    fn an_inline_module_with_a_path_moves_the_files_of_its_modules() {
        let checks = ("a/src/m/n.rs", "#[test]\nfn holds() {}\n");
        for path in [
            "#[path = \"shadow\"]",
            "#[cfg_attr(all(), path = \"shadow\")]",
        ] {
            let head = format!("{path}\nmod m {{\n    mod n;\n}}\n");
            let found = problems(
                &[("a/src/lib.rs", "mod m {\n    mod n;\n}\n"), checks],
                &[("a/src/lib.rs", &head), checks, ("a/src/shadow/n.rs", "")],
            );
            assert_eq!(found.len(), 1, "{path}: {found:?}");
        }
        let test = "#[test]\nfn t() {}\n";
        assert_eq!(
            files_with_tests(&[
                (
                    "a/src/lib.rs",
                    "mod x;\n#[path = \"shadow\"]\nmod m {\n    mod n;\n    mod k {\n        mod n;\n    }\n}\n"
                ),
                ("a/src/x.rs", "#[path = \"p\"]\nmod m {\n    mod n;\n}\n"),
                ("a/src/shadow/n.rs", test),
                ("a/src/shadow/k/n.rs", test),
                ("a/src/p/n.rs", test),
                ("a/src/m/n.rs", test),
                ("a/src/x/p/n.rs", test),
            ]),
            BTreeSet::from(
                ["a/src/shadow/n.rs", "a/src/shadow/k/n.rs", "a/src/p/n.rs"].map(str::to_owned)
            )
        );
    }

    #[test]
    fn the_first_path_of_a_module_wins() {
        let checks = ("a/src/checks.rs", "#[test]\nfn holds() {}\n");
        let found = problems(
            &[("a/src/lib.rs", "mod checks;\n"), checks],
            &[
                (
                    "a/src/lib.rs",
                    "#[path = \"empty.rs\"]\n#[cfg_attr(all(), path = \"checks.rs\")]\nmod checks;\n",
                ),
                ("a/src/empty.rs", ""),
                checks,
            ],
        );
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("`holds` is gone"), "{found:?}");
    }

    #[test]
    fn a_path_above_the_root_loads_no_file() {
        let checks = ("a/src/checks.rs", "#[test]\nfn holds() {}\n");
        let found = problems(
            &[("a/src/lib.rs", "mod checks;\n"), checks],
            &[
                (
                    "a/src/lib.rs",
                    "#[path = \"../../../mesh-net/a/src/empty.rs\"]\nmod checks;\n",
                ),
                ("a/src/empty.rs", ""),
                ("mesh-net/a/src/empty.rs", checks.1),
            ],
        );
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("`holds` is gone"), "{found:?}");
    }

    #[test]
    fn a_test_moved_into_a_macro_invocation_is_gone() {
        let test = "#[test]\nfn holds() {}\n";
        for head in [
            format!(
                "macro_rules! discard {{\n    ($($t:tt)*) => {{}};\n}}\ndiscard! {{\n{test}}}\n"
            ),
            format!("const _: &str = stringify! {{\n{test}}};\n"),
        ] {
            let found = problems(&[("a/src/lib.rs", test)], &[("a/src/lib.rs", &head)]);
            assert_eq!(found.len(), 1, "{head}: {found:?}");
            assert!(found[0].contains("`holds` is gone"), "{found:?}");
        }
    }

    #[test]
    fn a_test_in_any_block_but_a_module_is_not_a_test() {
        let text = "pub struct Foo<const N: usize>;\n\
                    pub fn helper() -> Foo<{ 1 + 1 }> {\n    #[test]\n    fn in_body() {}\n    Foo\n}\n\
                    const _: () = {\n    #[test]\n    fn in_const() {}\n};\n\
                    mod m {\n    #[test]\n    fn in_module() {}\n}\n";
        assert_eq!(
            names(&[("a/src/lib.rs", text)]),
            [("in_module".to_owned(), false)]
        );
    }

    #[test]
    fn what_hides_the_tests_of_a_tree_from_the_guard_is_reported() {
        let test = "#[test]\nfn holds() {}\n";
        for head in [
            format!("use tokio::main as test;\n{test}"),
            "use tokio::{main as test};\n#[test(flavor = \"current_thread\")]\nasync fn holds() {}\n".to_owned(),
            format!("use other::attribute as rstest;\n{test}"),
            format!("#![no_main]\n{test}"),
        ] {
            let found = problems(&[("a/tests/it.rs", test)], &[("a/tests/it.rs", &head)]);
            assert_eq!(found.len(), 1, "{head}: {found:?}");
            assert!(found[0].contains("a/tests/it.rs"), "{found:?}");
        }
        let kept = format!("use tokio::main as test;\n{test}");
        assert!(problems(&[("a/tests/it.rs", &kept)], &[("a/tests/it.rs", &kept)]).is_empty());
    }
}
