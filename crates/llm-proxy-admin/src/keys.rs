//! Managed client keys (plan 09 step 2): create, list, revoke — persisted
//! in the admin surface's own SQLite store, issued as
//! `<key-id>.<secret>` tokens (the plan 05 lookup shape: one argon2 run
//! per presented token), and exportable as
//! [`ClientKeySpec`](llm_proxy_core::ClientKeySpec)s so the daemon's
//! `ClientAuth` accepts them alongside the `[auth.clients]` file keys.
//!
//! The plaintext secret is shown exactly once, at creation; only the
//! argon2id verifier is stored.

use std::path::Path;

use argon2::password_hash::try_generate_salt;
use argon2::{Algorithm, Argon2, Params, PasswordHasher, Version};
use llm_proxy_core::{ClientKeySpec, KeyBudgetConfig, KeyWindowLimits, UnestimatableCostPolicy};
use rusqlite::Connection;
use secrecy::SecretString;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

/// Errors from the managed-key store.
#[derive(Debug, thiserror::Error)]
pub enum ManagedKeyError {
    /// The store's database could not be opened or initialized.
    #[error("opening the managed-key store: {0}")]
    Open(#[from] rusqlite::Error),
    /// The issued token could not be hashed (parameters or OS entropy).
    #[error("hashing the issued token: {0}")]
    Hash(String),
    /// A key id does not exist.
    #[error("no managed key with id {0}")]
    UnknownKey(String),
    /// A key is already revoked.
    #[error("key {0} is already revoked")]
    AlreadyRevoked(String),
    /// The policy pinned on the key is invalid (a `usd_per_day` that is
    /// not a fixed-point decimal, or is negative); creation refuses it, and startup
    /// refuses a stored one, rather than issuing a silent 0 USD/day
    /// budget.
    #[error("invalid key policy: {0}")]
    InvalidPolicy(String),
}

/// What the operator may pin on a key at creation (the plan 05 policy
/// fields; everything is optional).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPolicyInput {
    /// Model globs this key may run; empty allows all.
    #[serde(default)]
    pub allow_models: Vec<String>,
    /// Provider or pool globs this key may address; empty allows all.
    #[serde(default)]
    pub allow_providers: Vec<String>,
    /// Requests per minute.
    #[serde(default)]
    pub rpm: Option<u32>,
    /// Tokens per minute.
    #[serde(default)]
    pub tpm: Option<u64>,
    /// Requests per day.
    #[serde(default)]
    pub rpd: Option<u64>,
    /// Daily spend budget in USD (fixed-point string, e.g. `"5.00"`).
    #[serde(default)]
    pub usd_per_day: Option<String>,
}

/// A key record as listed by the admin API: never the verifier, never a
/// secret.
#[derive(Debug, Clone, Serialize)]
#[serde(deny_unknown_fields)]
pub struct KeyRecord {
    /// The key id tokens are prefixed with.
    pub id: String,
    /// When the key was created (RFC 3339).
    pub created_at: String,
    /// When the key was revoked (RFC 3339), if it was.
    pub revoked_at: Option<String>,
    /// The policy pinned at creation.
    pub policy: KeyPolicyInput,
}

/// The one-time answer to key creation: the plaintext token, shown once.
#[derive(Clone)]
pub struct IssuedKey {
    /// The key id (also the token prefix).
    pub key_id: String,
    /// The full `<key-id>.<secret>` token. Shown once; only the verifier
    /// is stored.
    pub token: SecretString,
    /// When the key was created (RFC 3339).
    pub created_at: String,
}

impl std::fmt::Debug for IssuedKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IssuedKey")
            .field("key_id", &self.key_id)
            .field("token", &"[REDACTED]")
            .field("created_at", &self.created_at)
            .finish()
    }
}

/// The managed-key store: one SQLite table.
#[derive(Debug)]
pub struct ManagedKeys {
    conn: std::sync::Mutex<Connection>,
}

/// Puts the store in WAL mode, as the ledger does. A connection that
/// finds the file already in WAL changes nothing; the switch itself
/// takes a RESERVED lock without the busy timeout, so two connections
/// opening one new file together retry until one of them has switched it.
fn enter_wal_mode(conn: &Connection) -> Result<(), ManagedKeyError> {
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    if mode.eq_ignore_ascii_case("wal") {
        return Ok(());
    }
    let give_up = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Ok(()) => return Ok(()),
            Err(error)
                if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && std::time::Instant::now() < give_up =>
            {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            Err(error) => return Err(ManagedKeyError::Open(error)),
        }
    }
}

/// Parses a `usd_per_day` budget: a fixed-point decimal, never negative
/// (a negative budget is a typo, not a policy).
fn parse_usd_per_day(raw: &str) -> Result<rust_decimal::Decimal, ManagedKeyError> {
    let parsed: rust_decimal::Decimal = raw.parse().map_err(|error| {
        ManagedKeyError::InvalidPolicy(format!(
            "usd_per_day must be a fixed-point decimal like \"5.00\", got {raw:?} ({error})"
        ))
    })?;
    if parsed < rust_decimal::Decimal::ZERO {
        return Err(ManagedKeyError::InvalidPolicy(format!(
            "usd_per_day must not be negative, got {raw:?}"
        )));
    }
    Ok(parsed)
}
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS managed_keys (
    id TEXT PRIMARY KEY,
    phc TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    revoked_ms INTEGER,
    policy TEXT NOT NULL
);";

impl ManagedKeys {
    /// Open (or create) the store at `path`. Call at startup.
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::Open`] when the database cannot be opened.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ManagedKeyError> {
        let conn = Connection::open(path)?;
        // The daemon holds other connections to this file (polling it for
        // managed keys alongside its own ledger work), so writers must
        // wait out a held write lock instead of failing SQLITE_BUSY: a
        // 5 s busy timeout, in WAL mode with synchronous=NORMAL: the
        // ledger's own values.
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        enter_wal_mode(&conn)?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: std::sync::Mutex::new(conn),
        })
    }

    /// An in-memory store (tests).
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::Open`] — never for `:memory:`.
    pub fn in_memory() -> Result<Self, ManagedKeyError> {
        Self::open(":memory:")
    }

    /// Issues one key under `policy`, returning the plaintext token once.
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::Hash`] when the verifier cannot be produced,
    /// [`ManagedKeyError::InvalidPolicy`] when `usd_per_day` is not a
    /// fixed-point decimal or is negative — the value is parsed once,
    /// here, so a typo cannot become a key with a silent 0 USD/day budget.
    pub fn create(&self, policy: &KeyPolicyInput) -> Result<IssuedKey, ManagedKeyError> {
        if let Some(usd) = policy.usd_per_day.as_deref() {
            parse_usd_per_day(usd)?;
        }
        let key_id = format!("k{}", hex(&random_bytes(6)?));
        let secret = hex(&random_bytes(32)?);
        let token = format!("{key_id}.{secret}");
        // The verifier covers only the secret — the part after the first
        // `.` — because that is what `ClientAuth` verifies for a prefixed
        // token: it looks the key id up and runs argon2 on the remainder.
        // Hashing the whole token here made every issued key a 401.
        let phc = hash_token(&secret)?;
        let created = OffsetDateTime::now_utc();
        let conn = self
            .conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        conn.execute(
            "INSERT INTO managed_keys (id, phc, created_ms, revoked_ms, policy) \
             VALUES (?1, ?2, ?3, NULL, ?4)",
            rusqlite::params![
                key_id,
                phc,
                created.unix_timestamp().saturating_mul(1000),
                serde_json::to_string(policy).map_err(|error| {
                    ManagedKeyError::Hash(format!("serializing the policy: {error}"))
                })?,
            ],
        )?;
        Ok(IssuedKey {
            key_id,
            token: SecretString::from(token),
            created_at: rfc3339(created),
        })
    }

    /// Lists every key, newest first. No verifiers, no secrets.
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::Open`] on a query failure.
    pub fn list(&self) -> Result<Vec<KeyRecord>, ManagedKeyError> {
        let conn = self
            .conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut statement = conn.prepare(
            "SELECT id, created_ms, revoked_ms, policy FROM managed_keys \
             ORDER BY created_ms DESC, id",
        )?;
        let rows = statement.query_map([], |row| {
            let id: String = row.get(0)?;
            let created_ms: i64 = row.get(1)?;
            let revoked_ms: Option<i64> = row.get(2)?;
            let policy: String = row.get(3)?;
            Ok((id, created_ms, revoked_ms, policy))
        })?;
        let mut records = Vec::new();
        for row in rows {
            let (id, created_ms, revoked_ms, policy) = row?;
            let policy: KeyPolicyInput = serde_json::from_str(&policy).map_err(|error| {
                ManagedKeyError::Hash(format!("stored policy is corrupt: {error}"))
            })?;
            records.push(KeyRecord {
                id,
                created_at: rfc3339(from_unix_millis(created_ms)),
                revoked_at: revoked_ms.map(|ms| rfc3339(from_unix_millis(ms))),
                policy,
            });
        }
        Ok(records)
    }

    /// Revokes `key_id`; revoked keys stop authenticating once the daemon
    /// rebuilds its client auth from this store.
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::UnknownKey`] when the id does not exist,
    /// [`ManagedKeyError::AlreadyRevoked`] when it is revoked already.
    pub fn revoke(&self, key_id: &str) -> Result<(), ManagedKeyError> {
        let conn = self
            .conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let revoked_ms: Option<i64> = conn
            .query_row(
                "SELECT revoked_ms FROM managed_keys WHERE id = ?1",
                rusqlite::params![key_id],
                |row| row.get(0),
            )
            .map_err(|error| {
                if error == rusqlite::Error::QueryReturnedNoRows {
                    ManagedKeyError::UnknownKey(key_id.to_owned())
                } else {
                    ManagedKeyError::Open(error)
                }
            })?;
        if revoked_ms.is_some() {
            return Err(ManagedKeyError::AlreadyRevoked(key_id.to_owned()));
        }
        conn.execute(
            "UPDATE managed_keys SET revoked_ms = ?1 WHERE id = ?2",
            rusqlite::params![
                OffsetDateTime::now_utc()
                    .unix_timestamp()
                    .saturating_mul(1000),
                key_id
            ],
        )?;
        Ok(())
    }

    /// The live (unrevoked) keys as `[auth.clients]`-shaped specs: what
    /// the daemon merges into `ClientAuth` at startup.
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::Open`] on a query failure.
    pub fn client_specs(&self) -> Result<Vec<(String, ClientKeySpec)>, ManagedKeyError> {
        let conn = self
            .conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut statement =
            conn.prepare("SELECT id, phc, policy FROM managed_keys WHERE revoked_ms IS NULL")?;
        let rows = statement.query_map([], |row| {
            let id: String = row.get(0)?;
            let phc: String = row.get(1)?;
            let policy: String = row.get(2)?;
            Ok((id, phc, policy))
        })?;
        let mut specs = Vec::new();
        for row in rows {
            let (id, phc, policy) = row?;
            let policy: KeyPolicyInput = serde_json::from_str(&policy).map_err(|error| {
                ManagedKeyError::Hash(format!("stored policy is corrupt: {error}"))
            })?;
            specs.push((id, policy.into_spec(SecretString::from(phc))?));
        }
        Ok(specs)
    }
}

impl KeyPolicyInput {
    /// Converts the wire policy to the engine's client-key spec.
    ///
    /// # Errors
    ///
    /// [`ManagedKeyError::InvalidPolicy`] when `usd_per_day` does not
    /// parse as a fixed-point decimal. Creation validates it, so a stored
    /// value that fails here means the store was changed outside the API —
    /// surfacing the error refuses the key loudly instead of issuing a
    /// 0 USD/day budget that would block every request.
    pub fn into_spec(self, verifier: SecretString) -> Result<ClientKeySpec, ManagedKeyError> {
        let budget = match self.usd_per_day.as_deref() {
            Some(usd) => Some(KeyBudgetConfig {
                usd_per_day: parse_usd_per_day(usd)?,
                unestimatable: UnestimatableCostPolicy::Reject,
                assumed_max_output_tokens: 4096,
            }),
            None => None,
        };
        let restricted = budget.is_some()
            || self.rpm.is_some()
            || self.tpm.is_some()
            || self.rpd.is_some()
            || !self.allow_models.is_empty()
            || !self.allow_providers.is_empty();
        if restricted {
            Ok(ClientKeySpec::Policy {
                verifier,
                allow_models: self.allow_models,
                allow_providers: self.allow_providers,
                limits: Some(KeyWindowLimits {
                    rpm: self.rpm,
                    tpm: self.tpm,
                    rpd: self.rpd,
                }),
                budget,
                windows: Vec::new(),
            })
        } else {
            Ok(ClientKeySpec::Verifier(verifier))
        }
    }
}

fn hash_token(token: &str) -> Result<String, ManagedKeyError> {
    let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, argon2_params());
    argon
        .hash_password(token.as_bytes())
        .map(|hash| hash.to_string())
        .map_err(|error| ManagedKeyError::Hash(error.to_string()))
}

/// Argon2 parameters for issued verifiers: the OWASP-recommended 19 MiB /
/// t=2 / p=1; creation is rare, so the cost is paid once per key.
fn argon2_params() -> Params {
    Params::new(19_456, 2, 1, None).unwrap_or_default()
}

fn random_bytes(count: usize) -> Result<Vec<u8>, ManagedKeyError> {
    // try_generate_salt yields 16 fresh OS-random bytes; stack calls for
    // longer needs (the token secret).
    let mut bytes = Vec::with_capacity(count);
    while bytes.len() < count {
        bytes.extend_from_slice(
            &try_generate_salt().map_err(|error| {
                ManagedKeyError::Hash(format!("OS entropy unavailable: {error}"))
            })?,
        );
    }
    bytes.truncate(count);
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    use std::fmt::Write as _;
    for byte in bytes {
        if write!(out, "{byte:02x}").is_err() {
            // A String's fmt writer cannot fail; if it ever did, the id is
            // truncated rather than wrong.
            break;
        }
    }
    out
}

fn from_unix_millis(ms: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .unwrap_or_else(|_| OffsetDateTime::now_utc())
}

fn rfc3339(at: OffsetDateTime) -> String {
    at.format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| at.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::ExposeSecret;

    #[test]
    fn create_lists_and_rejects_double_revoke() {
        let store = ManagedKeys::in_memory().expect("store");
        let issued = store.create(&KeyPolicyInput::default()).expect("issued");
        assert!(
            issued.token.expose_secret().starts_with(&issued.key_id),
            "the token is key-id-prefixed (the plan 05 lookup shape)"
        );
        let listed = store.list().expect("listed");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, issued.key_id);
        assert!(listed[0].revoked_at.is_none());

        store.revoke(&issued.key_id).expect("revoked");
        assert!(
            matches!(
                store.revoke(&issued.key_id),
                Err(ManagedKeyError::AlreadyRevoked(_))
            ),
            "a revoked key cannot be revoked twice"
        );
        let listed = store.list().expect("listed");
        assert!(
            listed[0].revoked_at.is_some(),
            "the record shows the revoke"
        );
    }

    #[test]
    fn revoked_keys_leave_client_specs_live_keys_stay() {
        let store = ManagedKeys::in_memory().expect("store");
        let live = store.create(&KeyPolicyInput::default()).expect("live");
        let dead = store.create(&KeyPolicyInput::default()).expect("dead");
        store.revoke(&dead.key_id).expect("revoked");

        let specs = store.client_specs().expect("specs");
        assert_eq!(specs.len(), 1, "only the live key authenticates");
        assert_eq!(specs[0].0, live.key_id);
    }

    #[test]
    fn restricted_policies_become_policy_specs() {
        let store = ManagedKeys::in_memory().expect("store");
        store
            .create(&KeyPolicyInput {
                allow_models: vec!["claude-*".to_owned()],
                allow_providers: vec![],
                rpm: Some(60),
                tpm: None,
                rpd: None,
                usd_per_day: Some("5.00".to_owned()),
            })
            .expect("issued");
        let specs = store.client_specs().expect("specs");
        match &specs[0].1 {
            ClientKeySpec::Policy {
                allow_models,
                limits,
                budget,
                ..
            } => {
                assert_eq!(allow_models, &["claude-*".to_owned()]);
                assert_eq!(limits.as_ref().and_then(|l| l.rpm), Some(60));
                assert_eq!(
                    budget
                        .as_ref()
                        .map(|b| b.usd_per_day.normalize().to_string()),
                    Some("5".to_owned())
                );
            }
            other => panic!("a restricted policy must stay a Policy spec, got {other:?}"),
        }
    }

    #[test]
    fn a_malformed_usd_per_day_is_refused_at_creation_and_never_stored() {
        // `unwrap_or_default()` used to turn "five" into a 0 USD/day
        // budget: after a restart the key refused every request with no
        // error anywhere. Creation must reject the typo outright.
        let store = ManagedKeys::in_memory().expect("store");
        let result = store.create(&KeyPolicyInput {
            usd_per_day: Some("five".to_owned()),
            ..KeyPolicyInput::default()
        });
        match result {
            Err(ManagedKeyError::InvalidPolicy(message)) => {
                assert!(message.contains("usd_per_day"), "got {message}");
            }
            other => panic!("a malformed budget must be refused, got {other:?}"),
        }
        assert!(
            store.list().expect("listed").is_empty(),
            "nothing was stored for the refused policy"
        );
    }

    #[test]
    fn a_negative_usd_per_day_is_refused_at_creation_and_never_stored() {
        let store = ManagedKeys::in_memory().expect("store");
        let result = store.create(&KeyPolicyInput {
            usd_per_day: Some("-5.00".to_owned()),
            ..KeyPolicyInput::default()
        });
        match result {
            Err(ManagedKeyError::InvalidPolicy(message)) => {
                assert!(message.contains("usd_per_day"), "got {message}");
            }
            other => panic!("a negative budget must be refused, got {other:?}"),
        }
        assert!(
            store.list().expect("listed").is_empty(),
            "nothing was stored for the refused policy"
        );
    }

    #[test]
    fn open_enables_wal_and_waits_out_a_contending_writer() {
        // The daemon holds other connections to this file polling every
        // second, so a key write that meets a held write lock must wait
        // (busy timeout) in WAL instead of failing SQLITE_BUSY at once.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("keys.db");
        let store = ManagedKeys::open(&path).expect("store opens");
        {
            let conn = store
                .conn
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mode: String = conn
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .expect("journal mode");
            assert_eq!(
                mode.to_ascii_lowercase(),
                "wal",
                "the store runs in WAL mode"
            );
            let synchronous: i64 = conn
                .query_row("PRAGMA synchronous", [], |row| row.get(0))
                .expect("synchronous mode");
            assert_eq!(
                synchronous, 1,
                "the store runs in WAL with synchronous=NORMAL, as the ledger does"
            );
        }
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let conn = Connection::open(&path).expect("writer opens");
            conn.execute_batch("BEGIN IMMEDIATE")
                .expect("writer takes the write lock");
            ready_tx.send(()).expect("signal the lock is held");
            std::thread::sleep(std::time::Duration::from_millis(1_500));
            conn.execute_batch("ROLLBACK")
                .expect("writer releases the write lock");
        });
        ready_rx.recv().expect("writer holds the lock");
        let issued = store.create(&KeyPolicyInput::default());
        writer.join().expect("writer finishes");
        assert!(
            issued.is_ok(),
            "an insert meeting a held write lock must wait it out, got {issued:?}"
        );
    }

    #[test]
    fn a_windows_field_on_a_managed_key_is_refused_as_unknown() {
        // Budget windows are a config-file key's feature: the managed-key
        // policy does not carry them, and saying so beats dropping them.
        let refused =
            serde_json::from_str::<KeyPolicyInput>(r#"{"windows": [{"period": "week"}]}"#);
        let error = refused.expect_err("windows is not a managed-key field");
        assert!(
            error.to_string().contains("unknown field `windows`"),
            "got {error}"
        );
    }

    #[test]
    fn an_issued_token_verifies_with_one_argon2_run() {
        // The store only persists the verifier. `ClientAuth` splits a
        // prefixed token at the first `.` and verifies only the secret
        // part against that key id's PHC — so the stored verifier must
        // cover the secret, never the whole token.
        let store = ManagedKeys::in_memory().expect("store");
        let issued = store.create(&KeyPolicyInput::default()).expect("issued");
        let conn = store
            .conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let phc: String = conn
            .query_row(
                "SELECT phc FROM managed_keys WHERE id = ?1",
                rusqlite::params![issued.key_id],
                |row| row.get(0),
            )
            .expect("stored verifier");
        let secret = issued
            .token
            .expose_secret()
            .split_once('.')
            .map(|(_, secret)| secret)
            .expect("tokens are key-id-prefixed");
        use argon2::PasswordVerifier;
        assert!(
            Argon2::default()
                .verify_password(secret.as_bytes(), phc.as_str())
                .is_ok(),
            "the once-shown token's secret verifies against the stored verifier"
        );
        assert!(
            Argon2::default()
                .verify_password(issued.token.expose_secret().as_bytes(), phc.as_str())
                .is_err(),
            "the whole token is not what the verifier covers"
        );
    }

    #[test]
    fn issued_tokens_are_unique() {
        let store = ManagedKeys::in_memory().expect("store");
        let first = store.create(&KeyPolicyInput::default()).expect("first");
        let second = store.create(&KeyPolicyInput::default()).expect("second");
        assert_ne!(
            first.token.expose_secret(),
            second.token.expose_secret(),
            "two issuances never share a token"
        );
        assert_ne!(first.key_id, second.key_id);
    }
}
