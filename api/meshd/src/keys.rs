//! The seed file of a node (docs/adr/0045): `meshd keygen` creates it, readable by
//! its owner only, and `meshd run` says when others can read the one it is given.

use std::fmt::Write as _;
use std::fs::OpenOptions;
use std::io::Write as _;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::Path;

use coordination_node::{generate_seed, public_key};

use crate::Failure;
use crate::text::bytes32;

const OWNER_ONLY: u32 = 0o600;
const GROUP_AND_OTHERS: u32 = 0o077;

/// Writes a fresh seed in a new file at `path`, as 64 hex digits and a newline,
/// with mode 0600, and returns its public key, which an issuer writes in the
/// node's member record (docs/adr/0044). A file that exists is left as it is, and
/// a seed that cannot be written leaves no file.
///
/// # Errors
///
/// A [`Failure`] that names the path: the file exists or cannot be created, or
/// the OS random source failed.
pub fn generate(path: &Path) -> Result<[u8; 32], Failure> {
    let seed = generate_seed().map_err(|e| Failure::new(e.to_string()))?;
    write_new(path, seed)?;
    Ok(public_key(seed))
}

/// Writes the seed in a file of its own beside `path`, then gives that file the
/// name `path` with a hard link, which fails when the name is taken: a seed that
/// could not be written whole leaves nothing at `path`, and a file that is there
/// is never written to.
fn write_new(path: &Path, seed: [u8; 32]) -> Result<(), Failure> {
    let cannot = |e: std::io::Error| Failure::new(format!("cannot create {}: {e}", path.display()));
    let mut text = seed.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    });
    text.push('\n');
    let mut name = path
        .file_name()
        .ok_or_else(|| cannot(std::io::ErrorKind::InvalidInput.into()))?
        .to_os_string();
    name.push(format!(".{}.new", std::process::id()));
    let written = path.with_file_name(name);
    let placed = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(OWNER_ONLY)
        .open(&written)
        .and_then(|mut file| {
            file.write_all(text.as_bytes())?;
            file.sync_all()
        })
        .and_then(|()| std::fs::hard_link(&written, path));
    drop(std::fs::remove_file(&written));
    placed.map_err(cannot)
}

/// The permission bits of the file at `path` if its group or others can read,
/// write or execute it; `None` if only its owner can, or if the file cannot be
/// looked at, which reading it then reports.
///
/// ```
/// assert_eq!(meshd::keys::exposed("/nonexistent/seed".as_ref()), None);
/// ```
#[must_use]
pub fn exposed(path: &Path) -> Option<u32> {
    let mode = std::fs::metadata(path).ok()?.mode() & 0o777;
    (mode & GROUP_AND_OTHERS != 0).then_some(mode)
}

/// Reads 32 bytes written as 64 hex digits, with any whitespace around them.
///
/// ```
/// let seed = meshd::keys::parse_seed(&format!("  {}\n", "0a".repeat(32)))?;
/// assert_eq!(seed, [10; 32]);
/// # Ok::<(), meshd::Failure>(())
/// ```
///
/// # Errors
///
/// A [`Failure`] if the text is not 64 hex digits.
pub fn parse_seed(text: &str) -> Result<[u8; 32], Failure> {
    bytes32(text.trim())
        .ok_or_else(|| Failure::new("a seed is 64 hex digits (32 bytes)".to_owned()))
}

/// Reads the seed in the file at `path`.
///
/// # Errors
///
/// A [`Failure`] if the file cannot be read or does not hold a seed.
pub fn read_seed(path: &Path) -> Result<[u8; 32], Failure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| Failure::new(format!("cannot read {}: {e}", path.display())))?;
    parse_seed(&text).map_err(|e| Failure::new(format!("{}: {e}", path.display())))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("meshd-keys-{}-{name}", std::process::id()));
        drop(std::fs::remove_dir_all(&dir));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn entries(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_generated_seed_file_is_its_owners_only_and_holds_the_seed_of_the_key_returned() {
        let dir = scratch("generate");
        let file = dir.join("seed");
        let key = generate(&file).unwrap();
        let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        let seed = read_seed(&file).unwrap();
        let unexposed = exposed(&file);
        let other = generate(&dir.join("other")).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(mode, 0o600);
        assert_eq!(public_key(seed), key);
        assert_eq!(unexposed, None);
        assert_ne!(key, other, "two seeds from the OS random source");
    }

    #[test]
    fn a_file_that_exists_is_not_overwritten() {
        let dir = scratch("exists");
        let file = dir.join("seed");
        std::fs::write(&file, "kept").unwrap();
        let refused = generate(&file);
        let kept = std::fs::read_to_string(&file).unwrap();
        let left = entries(&dir);
        std::fs::remove_dir_all(&dir).unwrap();

        let reason = refused.unwrap_err().to_string();
        assert!(reason.starts_with("cannot create"), "{reason}");
        assert!(reason.contains("exists"), "{reason}");
        assert_eq!(kept, "kept");
        assert_eq!(left, ["seed"], "nothing beside the file that was there");
    }

    #[test]
    fn a_seed_is_the_only_file_its_making_leaves() {
        let dir = scratch("alone");
        generate(&dir.join("seed")).unwrap();
        let left = entries(&dir);
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(left, ["seed"]);
    }

    #[test]
    fn a_dangling_link_is_not_written_through() {
        let dir = scratch("dangling");
        std::os::unix::fs::symlink(dir.join("elsewhere"), dir.join("seed")).unwrap();
        let refused = generate(&dir.join("seed"));
        let left = entries(&dir);
        std::fs::remove_dir_all(&dir).unwrap();

        assert!(refused.is_err());
        assert_eq!(left, ["seed"]);
    }

    #[test]
    fn a_seed_file_its_group_or_others_can_read_is_exposed() {
        let dir = scratch("exposed");
        let file = dir.join("seed");
        std::fs::write(&file, "").unwrap();
        let mut seen = Vec::new();
        for mode in [0o644, 0o640, 0o604, 0o600, 0o400] {
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
            seen.push(exposed(&file));
        }
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(seen, [Some(0o644), Some(0o640), Some(0o604), None, None]);
    }

    #[test]
    fn a_seed_is_sixty_four_hex_digits_with_whitespace_around() {
        assert_eq!(
            parse_seed(&format!("\n {}\t\n", "01".repeat(32))),
            Ok([1; 32])
        );
        assert_eq!(parse_seed(&"Ff".repeat(32)), Ok([0xff; 32]));
        for bad in [
            "01".repeat(31),
            "01".repeat(33),
            format!("+1{}", "01".repeat(31)),
            format!("0g{}", "01".repeat(31)),
            format!("01 {}", "01".repeat(31)),
            String::new(),
        ] {
            assert!(parse_seed(&bad).is_err(), "{bad:?}");
        }
    }
}
