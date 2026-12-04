#![deny(warnings)]
use flate2::read::GzDecoder;
use reqwest::blocking::{Client, Response};
use reqwest::header::{ACCEPT, AUTHORIZATION};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Cursor, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use tar::{Archive, EntryType};

#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("invalid image reference: {0}")]
    InvalidReference(String),
    #[error("registry request failed: {0}")]
    Registry(#[from] reqwest::Error),
    #[error("image layer I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("manifest is invalid: {0}")]
    Manifest(String),
    #[error("layer digest mismatch: expected {expected}, got {actual}")]
    Digest { expected: String, actual: String },
    #[error("unsupported layer compression: {0}")]
    Compression(String),
    #[error("unsafe archive path or link: {0}")]
    UnsafeArchive(String),
}


#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Whiteout {
    None,
    Remove(PathBuf),
    OpaqueDirectory(PathBuf),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum LayerError {
    #[error("archive path is absolute or escapes its extraction root")]
    UnsafePath,
    #[error("archive path is empty")]
    EmptyPath,
}

pub fn normalize_layer_path(path: &Path) -> Result<PathBuf, LayerError> {
    if path.as_os_str().is_empty() {
        return Err(LayerError::EmptyPath);
    }
    if path.is_absolute() {
        return Err(LayerError::UnsafePath);
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(LayerError::UnsafePath);
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        Err(LayerError::EmptyPath)
    } else {
        Ok(normalized)
    }
}

pub fn classify_whiteout(path: &Path) -> Result<(PathBuf, Whiteout), LayerError> {
    let normalized = normalize_layer_path(path)?;
    let Some(name) = normalized.file_name().and_then(|name| name.to_str()).map(str::to_owned) else {
        return Ok((normalized, Whiteout::None));
    };
    let parent = normalized.parent().unwrap_or_else(|| Path::new("")).to_path_buf();
    if name == ".wh..wh..opq" {
        return Ok((parent.clone(), Whiteout::OpaqueDirectory(parent)));
    }
    if let Some(target) = name.strip_prefix(".wh.") {
        if target.is_empty() || target == "." || target == ".." {
            return Err(LayerError::UnsafePath);
        }
        return Ok((normalized, Whiteout::Remove(parent.join(target))));
    }
    Ok((normalized, Whiteout::None))
}

#[derive(Clone, Debug)]
struct ImageReference {
    repository: String,
    tag: String,
}

impl ImageReference {
    fn parse(input: &str) -> Result<Self, ImageError> {
        if input.is_empty() || input.contains('@') {
            return Err(ImageError::InvalidReference(input.to_owned()));
        }
        let last_slash = input.rfind('/').unwrap_or(0);
        let tag_sep = input.rfind(':').filter(|index| *index > last_slash);
        let (name, tag) = match tag_sep {
            Some(index) => (&input[..index], &input[index + 1..]),
            None => (input, "latest"),
        };
        if name.is_empty() || tag.is_empty() {
            return Err(ImageError::InvalidReference(input.to_owned()));
        }
        let repository = if !name.contains('/') {
            format!("library/{name}")
        } else {
            name.to_owned()
        };
        if !repository.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'/' | b'.' | b'_' | b'-')) {
            return Err(ImageError::InvalidReference(input.to_owned()));
        }
        if !tag.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')) {
            return Err(ImageError::InvalidReference(input.to_owned()));
        }
        Ok(Self { repository, tag: tag.to_owned() })
    }
}

fn response_bytes(response: Response) -> Result<Vec<u8>, ImageError> {
    Ok(response.error_for_status()?.bytes()?.to_vec())
}

fn digest_hex(bytes: &[u8]) -> String {
    let hash = Sha256::digest(bytes);
    let mut text = String::with_capacity(hash.len() * 2);
    for byte in hash {
        use std::fmt::Write as _;
        let _ = write!(&mut text, "{byte:02x}");
    }
    text
}

fn request_token(client: &Client, repository: &str) -> Result<String, ImageError> {
    let url = format!(
        "https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repository}:pull"
    );
    let value: serde_json::Value = client.get(url).send()?.error_for_status()?.json()?;
    value
        .get("token")
        .or_else(|| value.get("access_token"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| ImageError::Manifest("Docker Hub token response has no token".to_owned()))
}

fn authenticated_get(client: &Client, url: &str, token: &str) -> Result<Response, ImageError> {
    Ok(client
        .get(url)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .send()?
        .error_for_status()?)
}

fn architecture_name() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
}

fn select_platform_manifest(
    client: &Client,
    reference: &ImageReference,
    token: &str,
    mut document: serde_json::Value,
) -> Result<serde_json::Value, ImageError> {
    if let Some(manifests) = document.get("manifests").and_then(serde_json::Value::as_array) {
        let desired = architecture_name();
        let selected = manifests
            .iter()
            .find(|manifest| {
                manifest.pointer("/platform/os").and_then(serde_json::Value::as_str) == Some("linux")
                    && manifest.pointer("/platform/architecture").and_then(serde_json::Value::as_str) == Some(desired)
            })
            .ok_or_else(|| ImageError::Manifest(format!("image has no linux/{desired} manifest")))?;
        let digest = selected
            .get("digest")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| ImageError::Manifest("platform manifest has no digest".to_owned()))?;
        let url = format!(
            "https://registry-1.docker.io/v2/{}/manifests/{digest}",
            reference.repository
        );
        let bytes = response_bytes(authenticated_get(client, &url, token)?)?;
        document = serde_json::from_slice(&bytes)
            .map_err(|error| ImageError::Manifest(error.to_string()))?;
    }
    Ok(document)
}

/// Pulls a real Docker Hub OCI/Docker image and atomically installs its rootfs cache.
/// The cache is private to the current user; no host runtime or container engine is invoked.
pub fn pull_image(reference: &str, cache_root: &Path) -> Result<PathBuf, ImageError> {
    let reference = ImageReference::parse(reference)?;
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(180))
        .user_agent("orbit-runtime/0.1")
        .build()?;
    let token = request_token(&client, &reference.repository)?;
    let manifest_url = format!(
        "https://registry-1.docker.io/v2/{}/manifests/{}",
        reference.repository, reference.tag
    );
    let accept = [
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    ].join(", ");
    let manifest_response = client
        .get(manifest_url)
        .header(ACCEPT, accept)
        .header(AUTHORIZATION, format!("Bearer {token}"))
        .send()?
        .error_for_status()?;
    let raw_manifest = manifest_response.bytes()?.to_vec();
    let manifest: serde_json::Value = serde_json::from_slice(&raw_manifest)
        .map_err(|error| ImageError::Manifest(error.to_string()))?;
    let manifest = select_platform_manifest(&client, &reference, &token, manifest)?;
    let layers = manifest
        .get("layers")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| ImageError::Manifest("selected manifest has no layers array".to_owned()))?;

    let safe_name = format!(
        "{}_{}",
        reference.repository.replace('/', "_"),
        reference.tag.replace('/', "_")
    );
    let image_dir = cache_root.join("images").join(safe_name);
    let rootfs = image_dir.join("rootfs");
    let marker = image_dir.join("manifest.sha256");
    let manifest_digest = digest_hex(&raw_manifest);
    if rootfs.is_dir() && fs::read_to_string(&marker).is_ok_and(|stored| stored.trim() == manifest_digest) {
        return Ok(rootfs);
    }

    fs::create_dir_all(&image_dir)?;
    let staging = image_dir.join(format!("rootfs.tmp.{}", std::process::id()));
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }
    fs::create_dir(&staging)?;

    let result = (|| {
        for layer in layers {
            let digest = layer
                .get("digest")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| ImageError::Manifest("layer is missing digest".to_owned()))?;
            let media_type = layer
                .get("mediaType")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("application/vnd.oci.image.layer.v1.tar");
            if media_type.contains("zstd") {
                return Err(ImageError::Compression(media_type.to_owned()));
            }
            let url = format!(
                "https://registry-1.docker.io/v2/{}/blobs/{digest}",
                reference.repository
            );
            let blob = response_bytes(authenticated_get(&client, &url, &token)?)?;
            let actual = format!("sha256:{}", digest_hex(&blob));
            if actual != digest {
                return Err(ImageError::Digest { expected: digest.to_owned(), actual });
            }
            unpack_layer_bytes(&staging, &blob, media_type.contains("gzip"))?;
        }
        Ok::<(), ImageError>(())
    })();

    if let Err(error) = result {
        let _ = fs::remove_dir_all(&staging);
        return Err(error);
    }

    if rootfs.exists() {
        fs::remove_dir_all(&rootfs)?;
    }
    fs::rename(&staging, &rootfs)?;
    let mut marker_file = File::create(&marker)?;
    marker_file.write_all(manifest_digest.as_bytes())?;
    marker_file.sync_all()?;
    Ok(rootfs)
}

fn safe_parent(root: &Path, relative: &Path) -> Result<PathBuf, ImageError> {
    let root = root.canonicalize()?;
    if relative.as_os_str().is_empty() {
        return Ok(root);
    }
    let normalized = normalize_layer_path(relative)
        .map_err(|_| ImageError::UnsafeArchive(relative.display().to_string()))?;
    let mut current = root.clone();
    for component in normalized.components() {
        let Component::Normal(part) = component else {
            return Err(ImageError::UnsafeArchive(relative.display().to_string()));
        };
        let candidate = current.join(part);
        match fs::symlink_metadata(&candidate) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                let resolved = candidate.canonicalize().map_err(|_| ImageError::UnsafeArchive(candidate.display().to_string()))?;
                if !resolved.starts_with(&root) || !resolved.is_dir() {
                    return Err(ImageError::UnsafeArchive(candidate.display().to_string()));
                }
                current = resolved;
            }
            Ok(metadata) if metadata.is_dir() => {
                current = candidate.canonicalize()?;
                if !current.starts_with(&root) {
                    return Err(ImageError::UnsafeArchive(candidate.display().to_string()));
                }
            }
            Ok(_) => return Err(ImageError::UnsafeArchive(candidate.display().to_string())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&candidate)?;
                current = candidate.canonicalize()?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    if !current.starts_with(&root) {
        return Err(ImageError::UnsafeArchive(relative.display().to_string()));
    }
    Ok(current)
}

fn normalized_link_target(link_path: &Path, target: &Path) -> Result<PathBuf, ImageError> {
    let mut resolved = if target.is_absolute() {
        PathBuf::new()
    } else {
        link_path.parent().unwrap_or_else(|| Path::new("")).to_path_buf()
    };
    for component in target.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(part) => resolved.push(part),
            Component::ParentDir => {
                if !resolved.pop() {
                    return Err(ImageError::UnsafeArchive(target.display().to_string()));
                }
            }
            Component::Prefix(_) => return Err(ImageError::UnsafeArchive(target.display().to_string())),
        }
    }
    Ok(resolved)
}

fn relative_link_from(parent: &Path, target: &Path) -> PathBuf {
    let parent_parts: Vec<_> = parent.components().collect();
    let target_parts: Vec<_> = target.components().collect();
    let common = parent_parts
        .iter()
        .zip(target_parts.iter())
        .take_while(|(left, right)| left == right)
        .count();
    let mut relative = PathBuf::new();
    for _ in common..parent_parts.len() {
        relative.push("..");
    }
    for component in target_parts.iter().skip(common) {
        relative.push(component.as_os_str());
    }
    if relative.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        relative
    }
}

fn remove_existing(path: &Path) -> Result<(), ImageError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() || metadata.is_file() => fs::remove_file(path)?,
        Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(path)?,
        Ok(_) => fs::remove_file(path)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn unpack_entries<R: Read>(root: &Path, mut archive: Archive<R>) -> Result<(), ImageError> {
    for entry_result in archive.entries()? {
        let mut entry = entry_result?;
        let original_path = entry.path()?.into_owned();
        let relative = match normalize_layer_path(&original_path) {
            Ok(path) => path,
            Err(_) if original_path == Path::new(".") => continue,
            Err(_) => return Err(ImageError::UnsafeArchive(original_path.display().to_string())),
        };
        let (_, whiteout) = classify_whiteout(&relative)
            .map_err(|_| ImageError::UnsafeArchive(relative.display().to_string()))?;
        match whiteout {
            crate::Whiteout::Remove(target) => {
                let parent = safe_parent(root, target.parent().unwrap_or_else(|| Path::new("")))?;
                remove_existing(&parent.join(target.file_name().ok_or_else(|| ImageError::UnsafeArchive(target.display().to_string()))?))?;
                continue;
            }
            crate::Whiteout::OpaqueDirectory(directory) => {
                let target_dir = if directory.as_os_str().is_empty() {
                    root.to_path_buf()
                } else {
                    safe_parent(root, &directory)?
                };
                for child in fs::read_dir(target_dir)? {
                    remove_existing(&child?.path())?;
                }
                continue;
            }
            crate::Whiteout::None => {}
        }

        let parent_rel = relative.parent().unwrap_or_else(|| Path::new(""));
        let parent = if parent_rel.as_os_str().is_empty() {
            root.canonicalize()?
        } else {
            safe_parent(root, parent_rel)?
        };
        let name = relative.file_name().ok_or_else(|| ImageError::UnsafeArchive(relative.display().to_string()))?;
        let destination = parent.join(name);
        let kind = entry.header().entry_type();

        if kind == EntryType::Directory {
            match fs::symlink_metadata(&destination) {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    let resolved = destination.canonicalize();
                    if !resolved.as_ref().is_ok_and(|path| path.starts_with(root) && path.is_dir()) {
                        remove_existing(&destination)?;
                    }
                }
                Ok(metadata) if !metadata.is_dir() => remove_existing(&destination)?,
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            fs::create_dir_all(&destination)?;
            let canonical_destination = destination.canonicalize()?;
            if !canonical_destination.starts_with(root) {
                return Err(ImageError::UnsafeArchive(destination.display().to_string()));
            }
            let mode = entry.header().mode().unwrap_or(0o755) & 0o777;
            fs::set_permissions(&destination, fs::Permissions::from_mode(mode))?;
        } else if kind == EntryType::Regular || kind == EntryType::Continuous {
            remove_existing(&destination)?;
            let mode = entry.header().mode().unwrap_or(0o644) & 0o777;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(mode)
                .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
                .open(&destination)?;
            io::copy(&mut entry, &mut file)?;
            file.sync_data()?;
        } else if kind == EntryType::Symlink {
            let target = entry
                .link_name()?
                .ok_or_else(|| ImageError::UnsafeArchive("symlink has no target".to_owned()))?
                .into_owned();
            let normalized_target = normalized_link_target(&relative, &target)?;
            let link_target = if target.is_absolute() {
                relative_link_from(parent_rel, &normalized_target)
            } else {
                target.clone()
            };
            remove_existing(&destination)?;
            std::os::unix::fs::symlink(link_target, &destination)?;
        } else if kind == EntryType::Link {
            let target = entry
                .link_name()?
                .ok_or_else(|| ImageError::UnsafeArchive("hardlink has no target".to_owned()))?
                .into_owned();
            let normalized_target = normalize_layer_path(&target)
                .map_err(|_| ImageError::UnsafeArchive(target.display().to_string()))?;
            let source_parent_rel = normalized_target.parent().unwrap_or_else(|| Path::new(""));
            let source_parent = if source_parent_rel.as_os_str().is_empty() {
                root.canonicalize()?
            } else {
                safe_parent(root, source_parent_rel)?
            };
            let source = source_parent.join(normalized_target.file_name().ok_or_else(|| ImageError::UnsafeArchive(target.display().to_string()))?);
            if !source.exists() || !source.canonicalize()?.starts_with(root.canonicalize()?) {
                return Err(ImageError::UnsafeArchive(target.display().to_string()));
            }
            remove_existing(&destination)?;
            fs::hard_link(source, destination)?;
        } else {
            // Device nodes, FIFOs and sockets are intentionally not materialized from images.
        }
    }
    Ok(())
}

/// Unpacks a tar or gzip-compressed OCI layer under root, rejecting path and symlink escapes.
pub fn unpack_layer_bytes(root: &Path, bytes: &[u8], gzip: bool) -> Result<(), ImageError> {
    fs::create_dir_all(root)?;
    let canonical_root = root.canonicalize()?;
    if gzip {
        let decoder = GzDecoder::new(Cursor::new(bytes));
        unpack_entries(&canonical_root, Archive::new(decoder))
    } else {
        unpack_entries(&canonical_root, Archive::new(Cursor::new(bytes)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn temporary_root(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("orbit-image-{name}-{}", std::process::id()))
    }

    #[test]
    fn dockerhub_reference_defaults_to_latest_and_library_namespace() {
        let reference = ImageReference::parse("alpine").expect("reference");
        assert_eq!(reference.repository, "library/alpine");
        assert_eq!(reference.tag, "latest");
    }

    fn raw_tar_with_member(path: &[u8], payload: &[u8]) -> Vec<u8> {
        assert!(!path.is_empty() && path.len() <= 100);
        let mut header = [0_u8; 512];
        header[..path.len()].copy_from_slice(path);
        fn write_octal(field: &mut [u8], value: u64) {
            let text = format!("{:0width$o}", value, width = field.len() - 1);
            field[..text.len()].copy_from_slice(text.as_bytes());
            field[field.len() - 1] = 0;
        }
        write_octal(&mut header[100..108], 0o644);
        write_octal(&mut header[108..116], 0);
        write_octal(&mut header[116..124], 0);
        write_octal(&mut header[124..136], payload.len() as u64);
        write_octal(&mut header[136..148], 0);
        header[148..156].fill(b' ');
        header[156] = b'0';
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");
        let checksum: u64 = header.iter().map(|byte| u64::from(*byte)).sum();
        let checksum_text = format!("{checksum:06o}\0 ");
        header[148..156].copy_from_slice(checksum_text.as_bytes());

        let mut bytes = Vec::with_capacity(512 + payload.len() + 1024);
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(payload);
        let padding = (512 - payload.len() % 512) % 512;
        bytes.resize(bytes.len() + padding, 0);
        bytes.resize(bytes.len() + 1024, 0);
        bytes
    }

    #[test]
    fn rejects_archive_parent_traversal() {
        let root = temporary_root("traversal");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("root");
        let bytes = raw_tar_with_member(b"../escape", b"evil");
        assert!(unpack_layer_bytes(&root, &bytes, false).is_err());
        assert!(!root.parent().expect("parent").join("escape").exists());
        fs::remove_dir_all(root).expect("cleanup");
    }

    #[test]
    fn rejects_symlink_parent_escape_before_writing_payload() {
        let root = temporary_root("symlink-escape");
        let outside = temporary_root("outside");
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&outside);
        fs::create_dir_all(&root).expect("root");
        fs::create_dir_all(&outside).expect("outside");
        symlink("../../", root.join("escape")).expect("escape link");
        let mut bytes = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut bytes);
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(EntryType::Regular);
            header.set_size(4);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, "escape/orbit-pwned", &b"evil"[..]).expect("append");
            builder.finish().expect("finish");
        }
        assert!(unpack_layer_bytes(&root, &bytes, false).is_err());
        assert!(!outside.join("orbit-pwned").exists());
        fs::remove_dir_all(root).expect("cleanup root");
        fs::remove_dir_all(outside).expect("cleanup outside");
    }
}
