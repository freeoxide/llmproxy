//! Placeholders derived under a key: one value becomes the same placeholder
//! under one key, and nothing keeps the value, so nothing can turn a
//! placeholder back.

use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use hmac::{Hmac, KeyInit, Mac};
use secrecy::{ExposeSecret, ExposeSecretMut, SecretSlice};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

const KEY_BYTES: usize = 32;
const TAG_BYTES: usize = 8;
const PREFIX: &str = "[REDACTED:";
const SUFFIX: char = ']';

/// Why a [`DigestKey`] could not be loaded or created.
#[derive(Debug, thiserror::Error)]
pub enum DigestError {
    /// The key file could not be read.
    #[error("cannot read the guardrails key file {path}: {source}")]
    Read {
        /// The file that was being read.
        path: PathBuf,
        /// What went wrong.
        source: std::io::Error,
    },
    /// The key file was missing and could not be created.
    #[error("cannot create the guardrails key file {path}: {source}")]
    Create {
        /// The file or directory that was being created.
        path: PathBuf,
        /// What went wrong.
        source: std::io::Error,
    },
    /// The key file holds a key of the wrong length.
    #[error(
        "the guardrails key file {path} holds {found} bytes, not {KEY_BYTES}; it is left as it \
         is, because a new key would change every placeholder"
    )]
    WrongLength {
        /// The file that was read.
        path: PathBuf,
        /// How many bytes it holds.
        found: usize,
    },
    /// The key file was missing and the operating system's random source
    /// failed.
    #[error("cannot create the guardrails key file {path}: {source}")]
    Random {
        /// The file that was being created.
        path: PathBuf,
        /// The random source's error.
        source: getrandom::Error,
    },
    /// The keyed hash refused a key of the right length.
    #[error("the keyed hash refused the key read from {path}: {source}")]
    KeyRejected {
        /// The file the key came from.
        path: PathBuf,
        /// The keyed hash's error.
        source: hmac::digest::InvalidLength,
    },
}

/// The key every digest placeholder of one deployment is derived under.
pub struct DigestKey {
    key: SecretSlice<u8>,
    mac: HmacSha256,
}

impl std::fmt::Debug for DigestKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The keyed hash state holds the key inside it, so only the key is
        // named, and it prints redacted.
        f.debug_struct("DigestKey")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl PartialEq for DigestKey {
    fn eq(&self, other: &Self) -> bool {
        self.key.expose_secret() == other.key.expose_secret()
    }
}

impl Eq for DigestKey {}

impl DigestKey {
    /// The key at `path`: read when the file holds 32 bytes, created with
    /// mode 0600 (and a missing parent with 0700) when the file is missing.
    /// A file of any other length is an error and is left as it is: a new
    /// key would change every placeholder, so a key is never replaced.
    ///
    /// # Errors
    ///
    /// [`DigestError`] when the file cannot be read or created, or holds
    /// something other than 32 bytes.
    pub fn load_or_create(path: &Path) -> Result<Self, DigestError> {
        match std::fs::read(path) {
            Ok(bytes) => Self::over(bytes, path),
            Err(error) if error.kind() == ErrorKind::NotFound => Self::create(path),
            Err(source) => Err(DigestError::Read {
                path: path.to_path_buf(),
                source,
            }),
        }
    }

    /// The placeholder `value` becomes under this key: the first 8 bytes of
    /// its HMAC-SHA256, as 16 lowercase hex digits, inside `[REDACTED:]`.
    #[must_use]
    pub fn placeholder(&self, value: &[u8]) -> String {
        let mut mac = self.mac.clone();
        mac.update(value);
        let tag = mac.finalize();
        let mut placeholder = String::with_capacity(PREFIX.len() + 2 * TAG_BYTES + 1);
        placeholder.push_str(PREFIX);
        push_lower_hex(&mut placeholder, tag.as_bytes().iter().take(TAG_BYTES));
        placeholder.push(SUFFIX);
        placeholder
    }

    fn over(bytes: Vec<u8>, path: &Path) -> Result<Self, DigestError> {
        let found = bytes.len();
        if found != KEY_BYTES {
            return Err(DigestError::WrongLength {
                path: path.to_path_buf(),
                found,
            });
        }
        Self::with_key(SecretSlice::from(bytes), path)
    }

    fn with_key(key: SecretSlice<u8>, path: &Path) -> Result<Self, DigestError> {
        let mac = HmacSha256::new_from_slice(key.expose_secret()).map_err(|source| {
            DigestError::KeyRejected {
                path: path.to_path_buf(),
                source,
            }
        })?;
        Ok(Self { key, mac })
    }

    fn load(path: &Path) -> Result<Self, DigestError> {
        let bytes = std::fs::read(path).map_err(|source| DigestError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::over(bytes, path)
    }

    fn create(path: &Path) -> Result<Self, DigestError> {
        let mut key = SecretSlice::from(vec![0; KEY_BYTES]);
        getrandom::fill(key.expose_secret_mut()).map_err(|source| DigestError::Random {
            path: path.to_path_buf(),
            source,
        })?;
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            create_private_dir(parent).map_err(|source| DigestError::Create {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        let written = open_new_private(path).and_then(|mut file| {
            file.write_all(key.expose_secret())?;
            file.sync_all()
        });
        match written {
            Ok(()) => {}
            // Another process created the file first: every placeholder must
            // come from the one key on disk.
            Err(error) if error.kind() == ErrorKind::AlreadyExists => return Self::load(path),
            Err(source) => {
                return Err(DigestError::Create {
                    path: path.to_path_buf(),
                    source,
                });
            }
        }
        Self::with_key(key, path)
    }
}

fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder.create(dir)
}

fn open_new_private(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    options.open(path)
}

fn push_lower_hex<'a>(out: &mut String, bytes: impl Iterator<Item = &'a u8>) {
    use std::fmt::Write as _;
    for byte in bytes {
        if write!(out, "{byte:02x}").is_err() {
            // Writing to a String cannot fail; if it did, the placeholder
            // would be shorter, never wrong.
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_names_the_key_without_printing_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        std::fs::write(&path, (1u8..=32).collect::<Vec<u8>>()).unwrap();
        let key = DigestKey::load_or_create(&path).unwrap();
        assert_eq!(
            format!("{key:?}"),
            "DigestKey { key: SecretBox<[u8]>([REDACTED]), .. }"
        );
    }
}
