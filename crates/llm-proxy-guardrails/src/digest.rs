//! Placeholders derived under a key: one value becomes the same placeholder
//! under one key, and nothing keeps the value, so nothing can turn a
//! placeholder back.

use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use hmac::{Hmac, Mac};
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
    /// A new key is written beside `path` and linked into place, so `path`
    /// only ever exists whole and a key already there is never replaced. A
    /// file of any other length is an error and is left as it is: a new key
    /// would change every placeholder.
    ///
    /// # Errors
    ///
    /// [`DigestError`] when the file cannot be read or created, or holds
    /// something other than 32 bytes.
    pub fn load_or_create(path: &Path) -> Result<Self, DigestError> {
        match std::fs::File::open(path) {
            Ok(file) => Self::read_from(&file, path),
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
        let tag = mac.finalize().into_bytes();
        let mut placeholder = String::with_capacity(PREFIX.len() + 2 * TAG_BYTES + 1);
        placeholder.push_str(PREFIX);
        push_lower_hex(&mut placeholder, tag.iter().take(TAG_BYTES));
        placeholder.push(SUFFIX);
        placeholder
    }

    fn read_from(file: &std::fs::File, path: &Path) -> Result<Self, DigestError> {
        let mut bytes = Vec::with_capacity(KEY_BYTES + 1);
        file.take((KEY_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|source| DigestError::Read {
                path: path.to_path_buf(),
                source,
            })?;
        let found = bytes.len();
        if found != KEY_BYTES {
            return Err(DigestError::WrongLength {
                path: path.to_path_buf(),
                found,
            });
        }
        warn_if_open_to_others(file, path);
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
        let file = std::fs::File::open(path).map_err(|source| DigestError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::read_from(&file, path)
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
        let nonce = getrandom::u64().map_err(|source| DigestError::Random {
            path: path.to_path_buf(),
            source,
        })?;
        let staged = staged_path(path, nonce);
        let written = open_new_private(&staged).and_then(|mut file| {
            file.write_all(key.expose_secret())?;
            file.sync_all()
        });
        if let Err(source) = written {
            discard(&staged);
            return Err(DigestError::Create {
                path: path.to_path_buf(),
                source,
            });
        }
        // A hard link fails when the target exists and never replaces it.
        let installed = std::fs::hard_link(&staged, path);
        discard(&staged);
        match installed {
            Ok(()) => Self::with_key(key, path),
            // Another process put its key there first. It is whole, since it
            // was linked into place and not written in place.
            Err(error) if error.kind() == ErrorKind::AlreadyExists => Self::load(path),
            Err(source) => Err(DigestError::Create {
                path: path.to_path_buf(),
                source,
            }),
        }
    }
}

fn staged_path(path: &Path, nonce: u64) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".{nonce:016x}.tmp"));
    PathBuf::from(name)
}

fn discard(path: &Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != ErrorKind::NotFound
    {
        tracing::debug!(path = %path.display(), %error, "a staged key file was left behind");
    }
}

/// An existing key file that group or others can read lets them confirm
/// guessed secrets from the placeholders, so the operator is told.
fn warn_if_open_to_others(file: &std::fs::File, path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        match file.metadata() {
            Ok(metadata) => {
                let mode = metadata.permissions().mode() & 0o777;
                if mode & 0o077 != 0 {
                    tracing::warn!(
                        path = %path.display(),
                        mode = format!("{mode:o}"),
                        "the guardrails key file is open to group or others; make it mode 600, \
                         since anyone who can read it can confirm guessed secrets from the \
                         placeholders"
                    );
                }
            }
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "cannot inspect permissions on the guardrails key file"
                );
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (file, path);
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

    /// The losing side of two creators: a key already in place is read
    /// back as it is, and the staged copy does not stay.
    #[test]
    fn a_creator_that_finds_a_key_already_there_reads_it_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("guardrails.key");
        let existing = [7u8; KEY_BYTES];
        std::fs::write(&path, existing).unwrap();

        let key = DigestKey::create(&path).unwrap();

        assert_eq!(key, DigestKey::load(&path).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), existing);
        let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(left.len(), 1, "only the key file is left behind");
    }
}
