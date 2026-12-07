//! The catalog of what the product crates emit through `tracing` (R-022). Each event
//! and span names its crate's target by the crate's constant `TARGET`, so moving a
//! module changes no filter, and the table in docs/architecture.md lists each once:
//! its target, whether it is an event or a span, its name (an event's message), its
//! level and the fields it may carry.
//!
//! The code side is read from the source, not from what tests capture, so an event no
//! test triggers still needs its row. Every invocation of a `tracing` macro that makes
//! an event or a span is read, inside the arguments of other macros too, and one this
//! check cannot read fails it rather than being skipped. A call is found by the
//! macro's own name, so a `use` that renames a `tracing` macro and a macro named by a
//! metavariable (`$m!`) fail it too; a call is catalogued under the one target its
//! crate root declares, so a `TARGET` declared anywhere else, or `pub`, fails it. The
//! other ways to emit are a hand-built callsite and `#[instrument]`, which needs
//! tracing's `attributes` feature; the workspace enables neither.

use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use proc_macro2::{Spacing, TokenStream, TokenTree};

use crate::{Failure, Outcome};

const CATALOG: &str = "docs/architecture.md";

/// The layer directories whose crates the catalog covers: every layer that holds a
/// product crate.
const COVERED: [&str; 4] = ["model", "messaging", "coordination", "api"];

/// The header row of the catalog's table, which is how the check finds it.
const HEADER: &str = "| Target | Kind | Name | Level | Fields | Meaning |";

const NO_FIELDS: &str = "—";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Kind {
    Event,
    Span,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::Event => "event",
            Kind::Span => "span",
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Level::Trace => "TRACE",
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        })
    }
}

/// What a filter and a reader tell one entry of the catalog by.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Key {
    target: String,
    kind: Kind,
    name: String,
    level: Level,
}

/// What a key carries, and where it was first read: a call site of the code, or a row
/// of the table.
#[derive(Clone, PartialEq, Eq, Debug)]
struct Record {
    fields: BTreeSet<String>,
    at: String,
}

type Catalog = BTreeMap<Key, Record>;

/// What an invocation of a `tracing` macro is to the catalog.
#[derive(Clone, Copy, Debug)]
enum Call {
    Emits(Kind, Level),
    /// `enabled!`: emits nothing, but asks about a target, which must be the one the
    /// events it guards name.
    Asks,
    /// `event!` and `span!`, whose level is an expression this check does not read.
    Generic,
}

/// What the macro `name` is, written plainly or raw (`r#info`).
fn call(name: &str) -> Option<Call> {
    let emits = |kind, level| Some(Call::Emits(kind, level));
    match name.strip_prefix("r#").unwrap_or(name) {
        "trace" => emits(Kind::Event, Level::Trace),
        "debug" => emits(Kind::Event, Level::Debug),
        "info" => emits(Kind::Event, Level::Info),
        "warn" => emits(Kind::Event, Level::Warn),
        "error" => emits(Kind::Event, Level::Error),
        "trace_span" => emits(Kind::Span, Level::Trace),
        "debug_span" => emits(Kind::Span, Level::Debug),
        "info_span" => emits(Kind::Span, Level::Info),
        "warn_span" => emits(Kind::Span, Level::Warn),
        "error_span" => emits(Kind::Span, Level::Error),
        "enabled" => Some(Call::Asks),
        "event" | "span" => Some(Call::Generic),
        _ => None,
    }
}

/// One call site that emits, its target not yet resolved.
#[derive(Debug)]
struct Site {
    at: String,
    kind: Kind,
    level: Level,
    name: String,
    fields: BTreeSet<String>,
}

pub(crate) fn run(root: &Path) -> Outcome {
    let text = std::fs::read_to_string(root.join(CATALOG))
        .map_err(|e| Failure::Gate(format!("cannot read {CATALOG}: {e}")))?;
    let mut problems = Vec::new();
    let code = emitted(root, &mut problems)?;
    let table = documented(&text, &mut problems);
    problems.extend(compare(&code, &table));
    if problems.is_empty() {
        Ok(())
    } else {
        Err(Failure::Gate(format!("events:\n{}", problems.join("\n"))))
    }
}

/// Every event and span the crates under [`COVERED`] emit, read from their `src/`.
fn emitted(root: &Path, problems: &mut Vec<String>) -> Result<Catalog, Failure> {
    let mut catalog = Catalog::new();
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
            read_crate(&name, &sources, &mut catalog, problems);
        }
    }
    Ok(catalog)
}

/// Reads the sources of one crate, each a shown path and its text, into `catalog`.
fn read_crate(
    name: &str,
    sources: &[(String, String)],
    catalog: &mut Catalog,
    problems: &mut Vec<String>,
) {
    let mut targets = BTreeSet::new();
    let mut sites = Vec::new();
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
        walk(tokens, path, &mut sites, problems);
    }
    if sites.is_empty() {
        return;
    }
    let mut targets = targets.into_iter();
    let (Some(target), None) = (targets.next(), targets.next()) else {
        problems.push(format!(
            "  - R-022: {name} emits through `tracing` but does not declare its target once. \
             Declare `const TARGET: &str = \"{}\";` in its src/lib.rs, one value for the crate.",
            name.replace('-', "_")
        ));
        return;
    };
    for site in sites {
        let key = Key {
            target: target.clone(),
            kind: site.kind,
            name: site.name,
            level: site.level,
        };
        catalog
            .entry(key)
            .and_modify(|entry| entry.fields.extend(site.fields.iter().cloned()))
            .or_insert(Record {
                fields: site.fields,
                at: site.at,
            });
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
/// its value but would be catalogued under the root's, and so would a call in another
/// crate that imports a public one.
fn declared_target(tokens: &TokenStream, path: &str, problems: &mut Vec<String>) -> Option<String> {
    let mut declared = Vec::new();
    declarations(tokens.clone(), true, &mut declared);
    let root = is_root(path);
    let mut target = None;
    for one in declared {
        let refuse = |why: &str| format!("  - R-022: {path}:{}: declares `TARGET` {why}", one.line);
        if !(root && one.top) {
            problems.push(refuse(
                "outside the top of a crate root, so a call that names it emits under its value \
                 but is catalogued under the root's. Declare it once in src/lib.rs or src/main.rs \
                 and `use crate::TARGET;`.",
            ));
            continue;
        }
        if one.public {
            problems.push(refuse(
                "`pub`, so another crate may emit under it and be catalogued under its own. \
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
                && call(&name.to_string()).is_some()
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

/// Finds every invocation of a `tracing` macro in `tokens`, at any depth, and reads it.
fn walk(tokens: TokenStream, path: &str, sites: &mut Vec<Site>, problems: &mut Vec<String>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    for (i, tree) in trees.iter().enumerate() {
        if let TokenTree::Group(group) = tree {
            walk(group.stream(), path, sites, problems);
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
        let Some(call) = call(&ident.to_string()).filter(|_| bang.as_char() == '!') else {
            continue;
        };
        let at = format!("{path}:{}", ident.span().start().line);
        match read(call, args.stream()) {
            Ok(Some((kind, level, name, fields))) => sites.push(Site {
                at,
                kind,
                level,
                name,
                fields,
            }),
            Ok(None) => {}
            Err(why) => problems.push(format!("  - R-022: {at}: `{ident}!` {why}")),
        }
    }
}

type Read = (Kind, Level, String, BTreeSet<String>);

/// Reads the arguments of one invocation: `target: TARGET` first, then an optional
/// `parent:`, then a span's name and its fields, or an event's fields and its message.
fn read(call: Call, args: TokenStream) -> Result<Option<Read>, String> {
    let args = split(args);
    let Some((first, rest)) = args.split_first() else {
        return Err(no_target());
    };
    match keyword(first) {
        Some((name, value)) if name == "target" && text(value) == "TARGET" => {}
        Some((name, value)) if name == "target" => {
            return Err(format!(
                "names its target `{}`, not the crate's constant. Write `target: TARGET`.",
                text(value)
            ));
        }
        _ => return Err(no_target()),
    }
    let (kind, level) = match call {
        Call::Emits(kind, level) => (kind, level),
        Call::Asks => return Ok(None),
        Call::Generic => {
            return Err(
                "takes its level as an argument, which this check does not read. \
                 Call the macro of the level, such as `info!` or `info_span!`."
                    .into(),
            );
        }
    };
    let rest = match rest.split_first() {
        Some((parent, after)) if keyword(parent).is_some_and(|(name, _)| name == "parent") => after,
        Some((other, _)) if keyword(other).is_some() => {
            return Err(format!(
                "takes `{}`, which this check cannot read. Write only `target:` and `parent:`.",
                text(other)
            ));
        }
        _ => rest,
    };
    let (name, fields) = match kind {
        Kind::Span => {
            let Some((name, fields)) = rest.split_first() else {
                return Err("has no name. A span's name is a string literal.".into());
            };
            (
                lone_string(name)
                    .ok_or("names its span by an expression, not a string literal.")?,
                fields,
            )
        }
        Kind::Event => {
            let Some(at) = rest.iter().position(|arg| lone_string(arg).is_some()) else {
                return Err(
                    "has no message. An event's message is its name: a string literal.".into(),
                );
            };
            let (fields, message) = rest.split_at(at);
            if message.len() > 1 {
                return Err(
                    "formats its message. The message is the event's name; carry values in fields."
                        .into(),
                );
            }
            let name = message
                .first()
                .and_then(|arg| lone_string(arg))
                .unwrap_or_default();
            if name.contains(['{', '}']) {
                return Err(
                    "formats its message. The message is the event's name; carry values in fields."
                        .into(),
                );
            }
            (name, fields)
        }
    };
    let fields = fields
        .iter()
        .map(|arg| field(arg))
        .collect::<Result<_, _>>()?;
    Ok(Some((kind, level, name, fields)))
}

fn no_target() -> String {
    "names no target. Write `target: TARGET` first, the crate's constant, so that a filter \
     matches it wherever its module goes."
        .into()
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

/// The name of the field one argument records: `name`, `a.b`, `%name`, `?name`,
/// `name = value` or `"name" = value`.
fn field(arg: &[TokenTree]) -> Result<String, String> {
    let unread = || {
        format!(
            "has an argument this check cannot read as a field: `{}`",
            text(arg)
        )
    };
    let bare = match arg {
        [TokenTree::Punct(sigil), rest @ ..] if matches!(sigil.as_char(), '%' | '?') => rest,
        _ => arg,
    };
    let (name, mut rest) = match bare {
        [TokenTree::Literal(literal), rest @ ..] => {
            (plain_string(literal).map_err(|()| unread())?, rest)
        }
        [TokenTree::Ident(first), rest @ ..] => (first.to_string(), rest),
        _ => return Err(unread()),
    };
    let mut name = name;
    while let [TokenTree::Punct(dot), TokenTree::Ident(next), tail @ ..] = rest
        && dot.as_char() == '.'
    {
        name.push('.');
        name.push_str(&next.to_string());
        rest = tail;
    }
    match rest {
        [] => Ok(name),
        [TokenTree::Punct(eq), _, ..] if eq.as_char() == '=' && eq.spacing() == Spacing::Alone => {
            Ok(name)
        }
        _ => Err(unread()),
    }
}

fn lone_string(arg: &[TokenTree]) -> Option<String> {
    match arg {
        [TokenTree::Literal(literal)] => plain_string(literal).ok(),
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

/// The rows of the catalog's table in `text`, the document.
fn documented(text: &str, problems: &mut Vec<String>) -> Catalog {
    let mut catalog = Catalog::new();
    let mut lines = text
        .lines()
        .enumerate()
        .skip_while(|(_, line)| line.trim() != HEADER);
    if lines.next().is_none() {
        problems.push(format!(
            "  - R-022: {CATALOG} has no event catalog: no table whose header is `{HEADER}`."
        ));
        return catalog;
    }
    lines.next();
    for (i, line) in lines.take_while(|(_, line)| line.trim_start().starts_with('|')) {
        let at = format!("{CATALOG}:{}", i + 1);
        match row(line) {
            Ok((key, fields)) => match catalog.entry(key) {
                btree_map::Entry::Occupied(held) => problems.push(format!(
                    "  - R-022: {at}: a second row for {}. Keep one.",
                    shown(held.key())
                )),
                btree_map::Entry::Vacant(free) => {
                    free.insert(Record { fields, at });
                }
            },
            Err(why) => problems.push(format!("  - R-022: {at}: {why}")),
        }
    }
    catalog
}

fn row(line: &str) -> Result<(Key, BTreeSet<String>), String> {
    let inner = line
        .trim()
        .strip_prefix('|')
        .and_then(|s| s.strip_suffix('|'))
        .ok_or("a row starts and ends with `|`.")?;
    let cells: Vec<&str> = inner.split('|').map(str::trim).collect();
    let [target, kind, name, level, fields, meaning] = cells.as_slice() else {
        return Err(format!("{} cells, not the 6 of `{HEADER}`.", cells.len()));
    };
    let kind = match *kind {
        "event" => Kind::Event,
        "span" => Kind::Span,
        other => return Err(format!("kind `{other}` is neither `event` nor `span`.")),
    };
    let level = match *level {
        "TRACE" => Level::Trace,
        "DEBUG" => Level::Debug,
        "INFO" => Level::Info,
        "WARN" => Level::Warn,
        "ERROR" => Level::Error,
        other => {
            return Err(format!(
                "level `{other}` is not one of TRACE, DEBUG, INFO, WARN, ERROR."
            ));
        }
    };
    if meaning.is_empty() {
        return Err("says nothing in Meaning.".into());
    }
    let fields = if *fields == NO_FIELDS {
        BTreeSet::new()
    } else {
        fields.split(',').map(|f| unquoted(f).to_owned()).collect()
    };
    let key = Key {
        target: unquoted(target).to_owned(),
        kind,
        name: unquoted(name).to_owned(),
        level,
    };
    Ok((key, fields))
}

fn unquoted(cell: &str) -> &str {
    cell.trim().trim_matches('`')
}

fn shown(key: &Key) -> String {
    format!(
        "the {} `{}` of `{}` at {}",
        key.kind, key.name, key.target, key.level
    )
}

fn listed(fields: &BTreeSet<String>) -> String {
    if fields.is_empty() {
        return NO_FIELDS.to_owned();
    }
    fields
        .iter()
        .map(|f| format!("`{f}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn compare(code: &Catalog, table: &Catalog) -> Vec<String> {
    let mut problems = Vec::new();
    for (key, emitted) in code {
        match table.get(key) {
            None => problems.push(format!(
                "  - R-022: {}: {} has no row in {CATALOG}'s event catalog. Add \
                 `| `{}` | {} | `{}` | {} | {} |` and say in Meaning what it means.",
                emitted.at,
                shown(key),
                key.target,
                key.kind,
                key.name,
                key.level,
                listed(&emitted.fields)
            )),
            Some(row) if row.fields != emitted.fields => problems.push(format!(
                "  - R-022: {}: {} carries {}, but its row lists {}. Make the row list what it carries.",
                row.at,
                shown(key),
                listed(&emitted.fields),
                listed(&row.fields)
            )),
            Some(_) => {}
        }
    }
    for (key, row) in table {
        if !code.contains_key(key) {
            problems.push(format!(
                "  - R-022: {}: no crate emits {}. Delete the row, or fix its target, kind, name or level.",
                row.at,
                shown(key)
            ));
        }
    }
    problems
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

    fn code(source: &str) -> (Catalog, Vec<String>) {
        let mut catalog = Catalog::new();
        let mut problems = Vec::new();
        let sources = [
            ("demo/src/lib.rs".to_owned(), LIB.to_owned()),
            ("demo/src/node.rs".to_owned(), source.to_owned()),
        ];
        read_crate("demo", &sources, &mut catalog, &mut problems);
        (catalog, problems)
    }

    fn table(rows: &[&str]) -> (Catalog, Vec<String>) {
        let mut problems = Vec::new();
        let text = format!(
            "# Doc\n\n{HEADER}\n|---|---|---|---|---|---|\n{}\n\nAfter.\n",
            rows.join("\n")
        );
        let catalog = documented(&text, &mut problems);
        (catalog, problems)
    }

    const LINK_UP: &str =
        "fn up(span: &Span) { info!(target: TARGET, parent: span, reason, \"link up\"); }";
    const LINK_UP_ROW: &str = "| `demo` | event | `link up` | INFO | `reason` | A link came up. |";

    #[test]
    fn an_event_with_its_row_passes() {
        let (code, problems) = code(LINK_UP);
        assert!(problems.is_empty(), "{problems:?}");
        let (table, problems) = table(&[LINK_UP_ROW]);
        assert!(problems.is_empty(), "{problems:?}");
        assert!(compare(&code, &table).is_empty());
    }

    #[test]
    fn an_event_without_a_row_is_rejected_under_r022() {
        let (code, _) = code(LINK_UP);
        let (table, _) = table(&[]);
        let problems = compare(&code, &table);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("R-022") && problems[0].contains("`link up`"));
        assert!(problems[0].contains("demo/src/node.rs:1"), "{problems:?}");
    }

    #[test]
    fn a_row_without_an_event_is_rejected_under_r022() {
        let (code, _) = code("fn quiet() {}");
        let (table, _) = table(&[LINK_UP_ROW]);
        let problems = compare(&code, &table);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("R-022") && problems[0].contains("no crate emits"));
    }

    #[test]
    fn a_row_at_another_level_than_the_call_is_no_row_for_it() {
        let (code, _) = code(LINK_UP);
        let (table, _) =
            table(&["| `demo` | event | `link up` | DEBUG | `reason` | A link came up. |"]);
        assert_eq!(compare(&code, &table).len(), 2);
    }

    #[test]
    fn a_field_the_row_does_not_list_is_rejected() {
        let (code, _) =
            code("fn f() { warn!(target: TARGET, peer = %p, ?error, \"dial failed\"); }");
        let (table, _) =
            table(&["| `demo` | event | `dial failed` | WARN | `peer` | A dial failed. |"]);
        let problems = compare(&code, &table);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("`error`, `peer`"), "{problems:?}");
    }

    #[test]
    fn the_fields_of_every_call_with_one_name_and_level_are_listed_together() {
        let (code, problems) = code(
            "fn f() { info!(target: TARGET, reason, \"link down\"); info!(target: TARGET, reason, error, \"link down\"); }",
        );
        assert!(problems.is_empty(), "{problems:?}");
        let fields: Vec<_> = code
            .values()
            .flat_map(|e| e.fields.iter().cloned())
            .collect();
        assert_eq!(fields, ["error", "reason"]);
    }

    #[test]
    fn a_span_is_read_with_its_name_and_fields() {
        let (code, problems) = code(
            "fn f() { let s = tracing::info_span!(target: TARGET, parent: &p, \"link\", link = l.as_raw(), peer = %peer, attachment = Empty); }",
        );
        assert!(problems.is_empty(), "{problems:?}");
        let (key, entry) = code.iter().next().expect("one span");
        assert_eq!(
            (key.kind, key.name.as_str(), key.level),
            (Kind::Span, "link", Level::Info)
        );
        assert_eq!(listed(&entry.fields), "`attachment`, `link`, `peer`");
    }

    #[test]
    fn a_call_nested_in_another_macro_is_read() {
        let (code, problems) = code(
            "async fn f() { tokio::select! { () = a => trace_span!(target: TARGET, \"turn\", input = \"timer\").in_scope(|| {}), } }",
        );
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(
            code.keys().map(|k| k.name.as_str()).collect::<Vec<_>>(),
            ["turn"]
        );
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
            let (_, problems) = code(source);
            assert_eq!(problems.len(), 1, "{source}: {problems:?}");
            assert!(
                problems[0].contains("R-022") && problems[0].contains("target"),
                "{problems:?}"
            );
        }
    }

    #[test]
    fn a_call_this_check_cannot_read_is_rejected_not_skipped() {
        for source in [
            "fn f() { info!(target: TARGET, \"link {}\", up); }",
            "fn f() { info!(target: TARGET, \"link {up}\"); }",
            "fn f() { info!(target: TARGET, MESSAGE); }",
            "fn f() { info!(target: TARGET, peer = %p); }",
            "fn f() { info_span!(target: TARGET, NAME, peer = %p); }",
            "fn f() { tracing::event!(target: TARGET, Level::INFO, \"link up\"); }",
            "fn f() { info!(target: TARGET, name: \"x\", \"link up\"); }",
            "fn f() { info!(target: TARGET, a + b, \"link up\"); }",
            "macro_rules! say { ($($t:tt)*) => { warn!(target: TARGET, $($t)*) } }",
        ] {
            let (_, problems) = code(source);
            assert_eq!(problems.len(), 1, "{source}: {problems:?}");
        }
    }

    /// What reading `sources`, each a path under `demo/src/` and its text, refuses.
    fn refused(sources: &[(&str, &str)]) -> Vec<String> {
        let sources: Vec<(String, String)> = sources
            .iter()
            .map(|(path, text)| (format!("demo/src/{path}"), (*text).to_owned()))
            .collect();
        let mut problems = Vec::new();
        read_crate("demo", &sources, &mut Catalog::new(), &mut problems);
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
    fn a_tracing_macro_imported_under_another_name_is_rejected_under_r022() {
        let (_, problems) = code("use tracing::info as note; fn f() { note!(\"hidden {}\", x); }");
        one_naming(&problems, &["`info`", "`note`", "demo/src/node.rs:1"]);
    }

    #[test]
    fn a_tracing_macro_renamed_inside_braces_is_rejected_under_r022() {
        let (_, problems) =
            code("use tracing::{Span, debug_span as sp}; fn f() { sp!(\"hidden\"); }");
        one_naming(&problems, &["`debug_span`", "`sp`"]);
    }

    #[test]
    fn a_macro_named_by_a_metavariable_is_rejected_under_r022() {
        let (_, problems) = code(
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
    fn a_tracing_macro_called_by_its_raw_name_is_read() {
        let (_, problems) = code("fn f() { tracing::r#info!(\"hidden\"); }");
        one_naming(&problems, &["target"]);
        let (code, problems) = code("fn f() { r#info!(target: TARGET, \"link up\"); }");
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(
            code.keys().map(|k| k.level).collect::<Vec<_>>(),
            [Level::Info]
        );
    }

    #[test]
    fn a_tracing_macro_imported_plainly_or_by_glob_is_read() {
        for import in [
            "use tracing::info;",
            "use tracing::*;",
            "use tracing::{self, info};",
        ] {
            let (catalog, problems) = code(&format!("{import} fn f() {{ info!(\"hidden\"); }}"));
            one_naming(&problems, &["target"]);
            assert!(catalog.is_empty());
            let (catalog, problems) = code(&format!("{import} {LINK_UP}"));
            assert!(problems.is_empty(), "{import}: {problems:?}");
            assert_eq!(
                catalog.keys().map(|k| k.name.as_str()).collect::<Vec<_>>(),
                ["link up"]
            );
        }
    }

    #[test]
    fn a_crate_that_emits_declares_its_target_once() {
        let mut problems = Vec::new();
        read_crate(
            "demo-crate",
            &[("demo-crate/src/lib.rs".to_owned(), LINK_UP.to_owned())],
            &mut Catalog::new(),
            &mut problems,
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("const TARGET: &str = \"demo_crate\";"),
            "{problems:?}"
        );
        let mut problems = Vec::new();
        read_crate(
            "demo",
            &[
                ("demo/src/lib.rs".to_owned(), LIB.to_owned()),
                (
                    "demo/src/node.rs".to_owned(),
                    format!("const TARGET: &str = \"demo::node\"; {LINK_UP}"),
                ),
            ],
            &mut Catalog::new(),
            &mut problems,
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
    }

    #[test]
    fn a_malformed_or_doubled_row_is_rejected() {
        let (_, problems) = table(&[
            LINK_UP_ROW,
            LINK_UP_ROW,
            "| `demo` | event | `x` | LOUD | — | Loud. |",
            "| `demo` | thing | `x` | INFO | — | A thing. |",
            "| `demo` | event | `x` | INFO | — | |",
            "| `demo` | event | `x` | INFO | — |",
        ]);
        assert_eq!(problems.len(), 5, "{problems:?}");
    }

    #[test]
    fn a_document_without_the_table_is_rejected() {
        let mut problems = Vec::new();
        documented("# Architecture\n", &mut problems);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains(HEADER));
    }
}
