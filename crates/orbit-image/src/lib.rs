#![deny(warnings)]
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LayerError {
    #[error("layer path is absolute or escapes its root")]
    UnsafePath,
    #[error("layer path is empty")]
    EmptyPath,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Whiteout {
    None,
    Remove(PathBuf),
    OpaqueDirectory(PathBuf),
}

pub fn normalize_layer_path(path: &Path) -> Result<PathBuf, LayerError> {
    if path.as_os_str().is_empty() { return Err(LayerError::EmptyPath); }
    if path.is_absolute() { return Err(LayerError::UnsafePath); }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return Err(LayerError::UnsafePath),
        }
    }
    if normalized.as_os_str().is_empty() { Err(LayerError::EmptyPath) } else { Ok(normalized) }
}

pub fn classify_whiteout(path: &Path) -> Result<(PathBuf, Whiteout), LayerError> {
    let normalized = normalize_layer_path(path)?;
    let Some(name) = normalized.file_name().and_then(|name| name.to_str()).map(str::to_owned) else {
        return Ok((normalized, Whiteout::None));
    };
    let parent = normalized.parent().unwrap_or_else(|| Path::new(""));
    if name == ".wh..wh..opq" {
        return Ok((parent.to_path_buf(), Whiteout::OpaqueDirectory(parent.to_path_buf())));
    }
    if let Some(target) = name.strip_prefix(".wh.") {
        if target.is_empty() || target == "." || target == ".." { return Err(LayerError::UnsafePath); }
        return Ok((normalized, Whiteout::Remove(parent.join(target))));
    }
    Ok((normalized, Whiteout::None))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn rejects_parent_traversal_and_absolute_paths() {
        assert_eq!(normalize_layer_path(Path::new("../etc/passwd")), Err(LayerError::UnsafePath));
        assert_eq!(normalize_layer_path(Path::new("/etc/passwd")), Err(LayerError::UnsafePath));
    }
    #[test] fn decodes_oci_whiteouts() {
        assert_eq!(classify_whiteout(Path::new("etc/.wh.passwd")).expect("whiteout").1, Whiteout::Remove(PathBuf::from("etc/passwd")));
        assert_eq!(classify_whiteout(Path::new("etc/.wh..wh..opq")).expect("opaque marker").1, Whiteout::OpaqueDirectory(PathBuf::from("etc")));
    }
}
