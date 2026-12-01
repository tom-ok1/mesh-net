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

#[cfg(test)]
mod tests {
    use coordination_node::{Issuer, MeshId, NodeId, public_key};

    use super::*;

    fn issued(node: u16, seed: u8) -> MemberRecord {
        Issuer::from_seed([0xee; 32])
            .issue(
                MeshId::from_bytes([0x4d; 16]),
                NodeId::from_raw(node),
                public_key([seed; 32]),
                1,
            )
            .unwrap()
    }

    #[test]
    fn members_are_read_one_a_line_and_a_bad_line_is_named() {
        let (a, b) = (issued(1, 1), issued(2, 2));
        assert_eq!(parse_members(&format!("{a}\n\n  {b}  \n")), Ok(vec![a, b]));
        let failure = parse_members(&format!("{a}\n{}\n", "00".repeat(5))).unwrap_err();
        assert!(failure.to_string().starts_with("line 2"), "{failure}");
    }
}
