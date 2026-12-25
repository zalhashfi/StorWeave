//! Path validation and name disambiguation shared by every backend.
//!
//! Rules (ADR 6): Unicode NFC, reject `..`, `\0`, symlink escapes, trailing
//! dot/space, Windows reserved names; duplicate remote names are disambiguated
//! deterministically as `<name> [<id6>].<ext>`.

use crate::error::StorWeaveError;

/// Windows device names that are illegal as a file name stem.
const RESERVED: [&str; 22] = [
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// Normalize one path component (a file or directory name, not a path).
pub fn normalize_component(name: &str) -> Result<String, StorWeaveError> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(StorWeaveError::InvalidInput(format!("invalid component {name:?}")));
    }
    if name.contains('\0') || name.contains('/') || name.contains('\\') {
        return Err(StorWeaveError::InvalidInput(format!("illegal character in {name:?}")));
    }
    let nfc: String = unicode_normalization::UnicodeNormalization::nfc(name).collect();
    if nfc.ends_with('.') || nfc.ends_with(' ') {
        return Err(StorWeaveError::InvalidInput(format!(
            "trailing dot or space in {nfc:?}"
        )));
    }
    let stem = nfc.split('.').next().unwrap_or(&nfc);
    if RESERVED.iter().any(|r| stem.eq_ignore_ascii_case(r)) {
        return Err(StorWeaveError::InvalidInput(format!(
            "reserved windows name {nfc:?}"
        )));
    }
    Ok(nfc)
}

/// Normalize a whole relative path, rejecting traversal components.
pub fn normalize_path(path: &str) -> Result<String, StorWeaveError> {
    if path.starts_with('/') {
        return Err(StorWeaveError::InvalidInput(format!("absolute path {path:?}")));
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        if part.is_empty() {
            continue;
        }
        if part == ".." {
            return Err(StorWeaveError::InvalidInput(format!(
                "path traversal in {path:?}"
            )));
        }
        parts.push(normalize_component(part)?);
    }
    if parts.is_empty() {
        return Err(StorWeaveError::InvalidInput("empty path".into()));
    }
    Ok(parts.join("/"))
}

/// Disambiguate a duplicate remote name with a short id suffix.
/// `disambiguate("a.txt", "abcdef123")` -> `"a [abcdef].txt"`.
pub fn disambiguate(name: &str, id: &str) -> String {
    let short: String = id.chars().take(6).collect();
    match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && !ext.is_empty() => {
            format!("{stem} [{short}].{ext}")
        }
        _ => format!("{name} [{short}]"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nfc_normalization() {
        // "e" + combining acute (NFD) becomes the precomposed NFC form.
        let nfd = "e\u{0301}";
        assert_eq!(normalize_component(nfd).unwrap(), "\u{00e9}");
    }

    #[test]
    fn rejects_traversal_nul_and_reserved() {
        assert!(normalize_path("../etc/passwd").is_err());
        assert!(normalize_path("a/../b").is_err());
        assert!(normalize_component("a\0b").is_err());
        assert!(normalize_component("CON.txt").is_err());
        assert!(normalize_component("con").is_err());
        assert!(normalize_component("NUL").is_err());
        assert!(normalize_component("COM1").is_err());
        assert!(normalize_component("lpt9.log").is_err());
        assert!(normalize_component("trailing.").is_err());
        assert!(normalize_component("trailing ").is_err());
        assert!(normalize_component("ok name.txt").is_ok());
    }

    #[test]
    fn normalize_path_joins_and_drops_empty() {
        assert_eq!(normalize_path("a//b/c.txt").unwrap(), "a/b/c.txt");
        assert!(normalize_path("/abs").is_err());
        assert!(normalize_path("").is_err());
    }

    #[test]
    fn disambiguate_duplicates() {
        assert_eq!(disambiguate("a.txt", "abcdef123"), "a [abcdef].txt");
        assert_eq!(disambiguate("noext", "0123456789"), "noext [012345]");
        assert_eq!(disambiguate("a.tar.gz", "f00ba4"), "a.tar [f00ba4].gz");
    }
}
