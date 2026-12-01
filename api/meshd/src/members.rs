//! Member records as text (docs/adr/0044): one in hex, as `meshd issue` prints it,
//! and a file of them, one a line.

use std::path::Path;

use coordination_node::MemberRecord;

use crate::Failure;

/// Reads a member record written in hex, as `meshd issue` prints it.
///
/// # Errors
///
/// A [`Failure`] if the text is not a record.
pub fn record(text: &str) -> Result<MemberRecord, Failure> {
    text.parse()
        .map_err(|e| Failure::new(format!("{text:?}: {e}")))
}

/// Reads member records, one a line; blank lines are skipped.
///
/// ```
/// let records = meshd::members::parse_members("\n  \n")?;
/// assert!(records.is_empty());
/// # Ok::<(), meshd::Failure>(())
/// ```
///
/// # Errors
///
/// A [`Failure`] that names the first line that is not a record.
pub fn parse_members(text: &str) -> Result<Vec<MemberRecord>, Failure> {
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(n, line)| {
            record(line.trim()).map_err(|e| Failure::new(format!("line {}: {e}", n + 1)))
        })
        .collect()
}

/// Reads the member records in the file at `path`.
///
/// # Errors
///
/// A [`Failure`] if the file cannot be read or a line is not a record.
pub fn read_members(path: &Path) -> Result<Vec<MemberRecord>, Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::new(format!("cannot read {}: {e}", path.display())))?;
    parse_members(&text).map_err(|e| Failure::new(format!("{}: {e}", path.display())))
}
