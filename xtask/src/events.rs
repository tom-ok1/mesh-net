//! The targets of what the product crates emit through `tracing` (R-022). Each event
//! and span names its crate's target by the crate's constant `TARGET`, so moving a
//! module changes no filter.
//!
//! The code is read from the source, not from what tests capture, so a call no test
//! triggers is still checked. Every invocation of a `tracing` macro is read, inside the
//! arguments of other macros too. A call is found by the macro's own name, so a `use`
//! that renames a `tracing` macro and a macro named by a metavariable (`$m!`) fail the
//! check; a call names the one target its crate root declares, so a `TARGET` declared
//! anywhere else, or `pub`, fails it too.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Spacing, TokenStream, TokenTree};

use crate::{Failure, Outcome};

/// The layer directories whose crates the check covers: every layer that holds a
/// product crate.
const COVERED: [&str; 4] = ["model", "messaging", "coordination", "api"];

/// Whether the macro `name`, written plainly or raw (`r#info`), is a `tracing` macro
/// that names a target.
fn is_tracing(name: &str) -> bool {
    matches!(
        name.strip_prefix("r#").unwrap_or(name),
        "trace"
            | "debug"
            | "info"
            | "warn"
            | "error"
            | "trace_span"
            | "debug_span"
            | "info_span"
            | "warn_span"
            | "error_span"
            | "event"
            | "span"
            | "enabled"
    )
}

pub(crate) fn run(root: &Path) -> Outcome {
    let mut problems = Vec::new();
    for layer in COVERED {
        for krate in sorted_entries(&root.join(layer))? {
            if !krate.join("Cargo.toml").is_file() {
                continue;
            }
            let mut sources = Vec::new();
            for file in rust_files(&krate.join("src"))? {
                let text = std::fs::read_to_string(&file)
                    .map_err(|e| Failure::Gate(format!("cannot read {}: {e}", file.display())))?;
                let shown = file.strip_prefix(root).unwrap_or(&file);
                sources.push((shown.to_string_lossy().replace('\\', "/"), text));
            }
            let name = krate
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            read_crate(&name, &sources, &mut problems);
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(Failure::Gate(format!("events:\n{}", problems.join("\n"))))
    }
}

/// Reads the sources of one crate, each a shown path and its text.
fn read_crate(name: &str, sources: &[(String, String)], problems: &mut Vec<String>) {
    let mut targets = BTreeSet::new();
    let mut calls = 0;
    for (path, text) in sources {
        let tokens = match TokenStream::from_str(text) {
            Ok(tokens) => tokens,
            Err(e) => {
                problems.push(format!("  - R-022: cannot read {path} as Rust tokens: {e}"));
                continue;
            }
        };
        targets.extend(declared_target(&tokens, path, problems));
        renamed_macros(&tokens, path, problems);
        walk(tokens, path, &mut calls, problems);
    }
    if calls > 0 && targets.len() != 1 {
        problems.push(format!(
            "  - R-022: {name} emits through `tracing` but does not declare its target once. \
             Declare `const TARGET: &str = \"{}\";` in its src/lib.rs, one value for the crate.",
            name.replace('-', "_")
        ));
    }
}

/// One declaration of an item named `TARGET`.
struct Declared {
    line: usize,
    /// At the top of its file, not inside a module, a function or a block.
    top: bool,
    /// Declared `pub`, so that another crate may import it.
    public: bool,
    /// The value of `const TARGET: &str = "...";`; none for any other form.
    value: Option<String>,
}

/// The target a crate root declares: `const TARGET: &str = "...";` once at the top of
/// `src/lib.rs` or `src/main.rs`, not `pub`. Every other declaration of `TARGET` is
/// refused: a call that names one in a module, a block or another file emits under
/// another value than the crate's, and so would a call in another crate that imports a
/// public one.
fn declared_target(tokens: &TokenStream, path: &str, problems: &mut Vec<String>) -> Option<String> {
    let mut declared = Vec::new();
    declarations(tokens.clone(), true, &mut declared);
    let root = is_root(path);
    let mut target = None;
    for one in declared {
        let refuse = |why: &str| format!("  - R-022: {path}:{}: declares `TARGET` {why}", one.line);
        if !(root && one.top) {
            problems.push(refuse(
                "outside the top of a crate root, so a call that names it emits under its value, \
                 not the root's. Declare it once in src/lib.rs or src/main.rs \
                 and `use crate::TARGET;`.",
            ));
            continue;
        }
        if one.public {
            problems.push(refuse(
                "`pub`, so another crate may emit under it, not under its own. \
                 Drop the `pub`.",
            ));
        }
        match one.value {
            None => problems.push(refuse(
                "in a form this check cannot read. Write `const TARGET: &str = \"name\";`.",
            )),
            Some(_) if target.is_some() => {
                problems.push(refuse("a second time in one crate root. Keep one."));
            }
            Some(value) => target = Some(value),
        }
    }
    target
}

/// Every `const TARGET` or `static TARGET` in `tokens`, at any depth.
fn declarations(tokens: TokenStream, top: bool, found: &mut Vec<Declared>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (i, tree) in trees.iter().enumerate() {
        if let TokenTree::Group(group) = tree {
            declarations(group.stream(), false, found);
        }
        let (TokenTree::Ident(keyword), Some(TokenTree::Ident(name))) = (tree, trees.get(i + 1))
        else {
            continue;
        };
        if name != "TARGET" || (keyword != "const" && keyword != "static") {
            continue;
        }
        let public = matches!(
            i.checked_sub(1).and_then(|at| trees.get(at)),
            Some(TokenTree::Ident(word)) if word == "pub"
        );
        let value = match trees.get(i..i + 8) {
            Some(
                [
                    TokenTree::Ident(keyword),
                    _,
                    TokenTree::Punct(colon),
                    TokenTree::Punct(and),
                    TokenTree::Ident(str_type),
                    TokenTree::Punct(eq),
                    TokenTree::Literal(value),
                    TokenTree::Punct(semi),
                ],
            ) if keyword == "const"
                && colon.as_char() == ':'
                && and.as_char() == '&'
                && str_type == "str"
                && eq.as_char() == '='
                && semi.as_char() == ';' =>
            {
                plain_string(value).ok()
            }
            _ => None,
        };
        found.push(Declared {
            line: name.span().start().line,
            top,
            public,
            value,
        });
    }
}

/// Whether `path`, a file under a crate's `src/`, is a crate root: `src/lib.rs` or
/// `src/main.rs`.
fn is_root(path: &str) -> bool {
    path.split_once("/src/")
        .is_some_and(|(_, file)| file == "lib.rs" || file == "main.rs")
}

/// Refuses a `use` that renames a `tracing` macro, whatever path it names it by: a
/// call is found by the macro's own name, so after `use tracing::info as note;` the
/// calls of `note!` would go unread.
fn renamed_macros(tokens: &TokenStream, path: &str, problems: &mut Vec<String>) {
    for item in use_items(tokens.clone()) {
        for window in item.windows(3) {
            if let [TokenTree::Ident(name), TokenTree::Ident(keyword), alias] = window
                && keyword == "as"
                && is_tracing(&name.to_string())
            {
                problems.push(format!(
                    "  - R-022: {path}:{}: `use` renames the `tracing` macro `{name}` to `{alias}`, \
                     and this check finds a call by the macro's own name. Import it as `{name}`.",
                    name.span().start().line
                ));
            }
        }
    }
}

/// Every `use` declaration in `tokens`, at any depth, as its tokens after `use` up to
/// `;` with its braces flattened: `use tracing::{Span, info as note};` is
/// `tracing :: Span , info as note`.
fn use_items(tokens: TokenStream) -> Vec<Vec<TokenTree>> {
    let mut items = Vec::new();
    let mut trees = tokens.into_iter().peekable();
    while let Some(tree) = trees.next() {
        match tree {
            TokenTree::Group(group) => items.extend(use_items(group.stream())),
            TokenTree::Ident(keyword)
                if keyword == "use"
                    && !matches!(trees.peek(), Some(TokenTree::Punct(open)) if open.as_char() == '<') =>
            {
                let mut item = Vec::new();
                for tree in trees.by_ref() {
                    if matches!(&tree, TokenTree::Punct(semi) if semi.as_char() == ';') {
                        break;
                    }
                    flatten(tree, &mut item);
                }
                items.push(item);
            }
            _ => {}
        }
    }
    items
}

fn flatten(tree: TokenTree, into: &mut Vec<TokenTree>) {
    match tree {
        TokenTree::Group(group) => group
            .stream()
            .into_iter()
            .for_each(|tree| flatten(tree, into)),
        tree => into.push(tree),
    }
}

/// Finds every invocation of a `tracing` macro in `tokens`, at any depth, counts it in
/// `calls` and checks that it names `target: TARGET` first.
fn walk(tokens: TokenStream, path: &str, calls: &mut usize, problems: &mut Vec<String>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (i, tree) in trees.iter().enumerate() {
        if let TokenTree::Group(group) = tree {
            walk(group.stream(), path, calls, problems);
        }
        if let (
            TokenTree::Punct(dollar),
            Some(TokenTree::Ident(variable)),
            Some(TokenTree::Punct(bang)),
            Some(TokenTree::Group(_)),
        ) = (tree, trees.get(i + 1), trees.get(i + 2), trees.get(i + 3))
            && dollar.as_char() == '$'
            && bang.as_char() == '!'
        {
            problems.push(format!(
                "  - R-022: {path}:{}: `${variable}!` calls the macro a metavariable names, which \
                 may be a `tracing` macro this check cannot read. Call the macro by its own name.",
                variable.span().start().line
            ));
            continue;
        }
        let TokenTree::Ident(ident) = tree else {
            continue;
        };
        let (Some(TokenTree::Punct(bang)), Some(TokenTree::Group(args))) =
            (trees.get(i + 1), trees.get(i + 2))
        else {
            continue;
        };
        if bang.as_char() != '!' || !is_tracing(&ident.to_string()) {
            continue;
        }
        *calls += 1;
        if let Err(why) = names_target(args.stream()) {
            problems.push(format!(
                "  - R-022: {path}:{}: `{ident}!` {why}",
                ident.span().start().line
            ));
        }
    }
}

/// Whether the arguments of one invocation start with `target: TARGET`.
fn names_target(args: TokenStream) -> Result<(), String> {
    let args = split(args);
    match args.first().and_then(|first| keyword(first)) {
        Some((name, value)) if name == "target" && text(value) == "TARGET" => Ok(()),
        Some((name, value)) if name == "target" => Err(format!(
            "names its target `{}`, not the crate's constant. Write `target: TARGET`.",
            text(value)
        )),
        _ => Err(
            "names no target. Write `target: TARGET` first, the crate's constant, so that \
                  a filter matches it wherever its module goes."
                .into(),
        ),
    }
}

/// The arguments of a macro, split at the commas outside any group.
fn split(tokens: TokenStream) -> Vec<Vec<TokenTree>> {
    let mut args = vec![Vec::new()];
    for tree in tokens {
        match (&tree, args.last_mut()) {
            (TokenTree::Punct(comma), _) if comma.as_char() == ',' => args.push(Vec::new()),
            (_, Some(arg)) => arg.push(tree),
            (_, None) => {}
        }
    }
    if args.last().is_some_and(Vec::is_empty) {
        args.pop();
    }
    args
}

/// `name: value`, a keyword argument, as `name` and `value`.
fn keyword(arg: &[TokenTree]) -> Option<(String, &[TokenTree])> {
    match arg {
        [TokenTree::Ident(name), TokenTree::Punct(colon), value @ ..]
            if colon.as_char() == ':' && colon.spacing() == Spacing::Alone =>
        {
            Some((name.to_string(), value))
        }
        _ => None,
    }
}

/// The text of a plain string literal, one with no escape: `"link up"`.
fn plain_string(literal: &proc_macro2::Literal) -> Result<String, ()> {
    let shown = literal.to_string();
    let inner = shown
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .ok_or(())?;
    if inner.contains(['\\', '"']) {
        return Err(());
    }
    Ok(inner.to_owned())
}

fn text(trees: &[TokenTree]) -> String {
    trees.iter().cloned().collect::<TokenStream>().to_string()
}

fn sorted_entries(dir: &Path) -> Result<Vec<PathBuf>, Failure> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| Failure::Gate(format!("cannot read {}: {e}", dir.display())))?
        .flatten()
        .map(|entry| entry.path())
        .collect();
    entries.sort();
    Ok(entries)
}

/// The `.rs` files under `dir`, at any depth, in a fixed order; none if it is absent.
fn rust_files(dir: &Path) -> Result<Vec<PathBuf>, Failure> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    for path in sorted_entries(dir)? {
        if path.is_dir() {
            files.extend(rust_files(&path)?);
        } else if path.extension().is_some_and(|e| e == "rs") {
            files.push(path);
        }
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIB: &str = "const TARGET: &str = \"demo\";";

    const LINK_UP: &str =
        "fn up(span: &Span) { info!(target: TARGET, parent: span, reason, \"link up\"); }";

    fn code(source: &str) -> Vec<String> {
        refused(&[("lib.rs", LIB), ("node.rs", source)])
    }

    /// What reading `sources`, each a path under `demo/src/` and its text, refuses.
    fn refused(sources: &[(&str, &str)]) -> Vec<String> {
        let sources: Vec<(String, String)> = sources
            .iter()
            .map(|(path, text)| (format!("demo/src/{path}"), (*text).to_owned()))
            .collect();
        let mut problems = Vec::new();
        read_crate("demo", &sources, &mut problems);
        problems
    }

    fn one_naming(problems: &[String], said: &[&str]) {
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("R-022") && said.iter().all(|s| problems[0].contains(s)),
            "{said:?} in {problems:?}"
        );
    }

    #[test]
    fn a_call_that_names_its_crates_target_passes() {
        for source in [
            LINK_UP,
            "fn f() { let s = tracing::info_span!(target: TARGET, \"link\", peer = %peer); }",
            "fn f() { tracing::event!(target: TARGET, Level::INFO, \"link {}\", up); }",
            "fn f() { let on = tracing::enabled!(target: TARGET, tracing::Level::DEBUG); }",
        ] {
            let problems = code(source);
            assert!(problems.is_empty(), "{source}: {problems:?}");
        }
    }

    #[test]
    fn a_call_that_names_no_target_or_not_the_constant_is_rejected_under_r022() {
        for source in [
            "fn f() { info!(\"link up\"); }",
            "fn f() { info!(parent: &s, \"link up\"); }",
            "fn f() { info!(target: \"demo\", \"link up\"); }",
            "fn f() { info!(target: module_path!(), \"link up\"); }",
            "fn f() { let on = tracing::enabled!(tracing::Level::DEBUG); }",
        ] {
            one_naming(&code(source), &["target", "demo/src/node.rs:1"]);
        }
    }

    #[test]
    fn a_call_nested_in_another_macro_is_read() {
        let nested = |span: &str| {
            format!("async fn f() {{ tokio::select! {{ () = a => {span}.in_scope(|| {{}}), }} }}")
        };
        assert!(code(&nested("trace_span!(target: TARGET, \"turn\")")).is_empty());
        one_naming(&code(&nested("trace_span!(\"turn\")")), &["target"]);
    }

    #[test]
    fn a_tracing_macro_called_by_its_raw_name_is_read() {
        one_naming(
            &code("fn f() { tracing::r#info!(\"hidden\"); }"),
            &["target"],
        );
        assert!(code("fn f() { r#info!(target: TARGET, \"link up\"); }").is_empty());
    }

    #[test]
    fn a_tracing_macro_imported_plainly_or_by_glob_is_read() {
        for import in [
            "use tracing::info;",
            "use tracing::*;",
            "use tracing::{self, info};",
        ] {
            one_naming(
                &code(&format!("{import} fn f() {{ info!(\"hidden\"); }}")),
                &["target"],
            );
            let problems = code(&format!("{import} {LINK_UP}"));
            assert!(problems.is_empty(), "{import}: {problems:?}");
        }
    }

    #[test]
    fn a_tracing_macro_imported_under_another_name_is_rejected_under_r022() {
        let problems = code("use tracing::info as note; fn f() { note!(\"hidden {}\", x); }");
        one_naming(&problems, &["`info`", "`note`", "demo/src/node.rs:1"]);
    }

    #[test]
    fn a_tracing_macro_renamed_inside_braces_is_rejected_under_r022() {
        let problems = code("use tracing::{Span, debug_span as sp}; fn f() { sp!(\"hidden\"); }");
        one_naming(&problems, &["`debug_span`", "`sp`"]);
    }

    #[test]
    fn a_macro_named_by_a_metavariable_is_rejected_under_r022() {
        let problems = code(
            "macro_rules! emit { ($m:ident) => { tracing::$m!(\"hidden\") } } fn f() { emit!(warn); }",
        );
        one_naming(&problems, &["`$m!`"]);
    }

    #[test]
    fn a_target_declared_outside_the_top_of_a_crate_root_is_rejected_under_r022() {
        let moved = "mod inner { const TARGET: &str = \"elsewhere\"; fn f() { tracing::info!(target: TARGET, \"moved\"); } }";
        one_naming(
            &refused(&[("lib.rs", &format!("{LIB} {moved}"))]),
            &["demo/src/lib.rs:1", "`TARGET`"],
        );
        one_naming(
            &refused(&[("lib.rs", LIB), ("node.rs", moved)]),
            &["demo/src/node.rs:1", "`TARGET`"],
        );
        one_naming(
            &refused(&[
                ("lib.rs", LIB),
                ("node.rs", "const TARGET: &str = \"demo\";"),
            ]),
            &["demo/src/node.rs:1", "`TARGET`"],
        );
    }

    #[test]
    fn a_root_declares_its_target_once_privately_and_plainly() {
        for root in [
            format!("{LIB} {LIB}"),
            "pub const TARGET: &str = \"demo\";".to_owned(),
            "const TARGET: &'static str = \"demo\";".to_owned(),
            "static TARGET: &str = \"demo\";".to_owned(),
        ] {
            let problems = refused(&[("lib.rs", &root), ("node.rs", LINK_UP)]);
            assert!(
                problems.iter().any(|p| p.contains("declares `TARGET`")),
                "{root}: {problems:?}"
            );
        }
        for root in [LIB, "pub(crate) const TARGET: &str = \"demo\";"] {
            let problems = refused(&[("lib.rs", root), ("main.rs", LIB), ("node.rs", LINK_UP)]);
            assert!(problems.is_empty(), "{root}: {problems:?}");
        }
    }

    #[test]
    fn a_crate_that_emits_declares_its_target_once() {
        let mut problems = Vec::new();
        read_crate(
            "demo-crate",
            &[("demo-crate/src/lib.rs".to_owned(), LINK_UP.to_owned())],
            &mut problems,
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("const TARGET: &str = \"demo_crate\";"),
            "{problems:?}"
        );
        let problems = refused(&[
            ("lib.rs", LIB),
            (
                "node.rs",
                &format!("const TARGET: &str = \"demo::node\"; {LINK_UP}"),
            ),
        ]);
        assert_eq!(problems.len(), 1, "{problems:?}");
    }
}
