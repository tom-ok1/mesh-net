use std::path::Path;

use coordination_node::MemberRecord;

use crate::Failure;

pub fn record(text: &str) -> Result<MemberRecord, Failure> {
    text.parse()
        .map_err(|e| Failure::new(format!("{text:?}: {e}")))
}

pub fn parse_members(text: &str) -> Result<Vec<MemberRecord>, Failure> {
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(n, line)| {
            record(line.trim()).map_err(|e| Failure::new(format!("line {}: {e}", n + 1)))
        })
        .collect()
}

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
