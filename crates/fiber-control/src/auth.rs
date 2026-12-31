//! Local control-plane users, API keys, and audit records.
//!
//! All operations are synchronous and use short-lived SQLite connections so
//! callers can run them on blocking workers.

use std::{
    fmt,
    fs::{self, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

const OPEN_FLAGS: OpenFlags =
    OpenFlags::SQLITE_OPEN_READ_WRITE.union(OpenFlags::SQLITE_OPEN_NOFOLLOW);
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_LABEL_BYTES: usize = 128;
const MAX_TOKEN_BYTES: usize = 512;
const MAX_BOOTSTRAP_FILE_BYTES: u64 = 1024;
const BOOTSTRAP_USER_NAME: &str = "admin";
const BOOTSTRAP_KEY_NAME: &str = "bootstrap";

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS auth_users (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('admin', 'deployer')),
    namespace TEXT,
    disabled INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0, 1)),
    CHECK (
        (role = 'admin' AND namespace IS NULL)
        OR (role = 'deployer' AND namespace IS NOT NULL)
    )
);
CREATE TABLE IF NOT EXISTS auth_keys (
    id TEXT PRIMARY KEY NOT NULL,
    user_id TEXT NOT NULL REFERENCES auth_users(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1))
);
CREATE INDEX IF NOT EXISTS auth_keys_user_id ON auth_keys(user_id);
CREATE TABLE IF NOT EXISTS auth_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    actor_id TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER))
);
"#;

/// A control-plane user and their role scope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct User {
    /// Stable UUID v4 identifier.
    pub(crate) id: String,
    /// Human-readable display name.
    pub(crate) name: String,
    /// Role name, either `admin` or `deployer`.
    pub(crate) role: String,
    /// Namespace scope for deployers; absent for administrators.
    pub(crate) namespace: Option<String>,
    /// Whether the user can no longer authenticate.
    pub(crate) disabled: bool,
}

/// An API key record without its token or token digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Key {
    /// Stable UUID v4 identifier.
    pub(crate) id: String,
    /// Owner of the key.
    pub(crate) user_id: String,
    /// Human-readable key label.
    pub(crate) name: String,
    /// Whether the key has been revoked.
    pub(crate) revoked: bool,
}

/// A newly created API key. Its token is returned once and never persisted.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CreatedKey {
    /// Stable UUID v4 identifier.
    pub(crate) id: String,
    /// Owner of the key.
    pub(crate) user_id: String,
    /// Human-readable key label.
    pub(crate) name: String,
    /// Bearer token. Store it securely; it cannot be recovered later.
    pub(crate) token: String,
}

impl fmt::Debug for CreatedKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CreatedKey")
            .field("id", &self.id)
            .field("user_id", &self.user_id)
            .field("name", &self.name)
            .field("token", &"[REDACTED]")
            .finish()
    }
}

/// Synchronous handle to the control-plane authentication database.
#[derive(Clone)]
pub(crate) struct Auth {
    database: PathBuf,
}

impl Auth {
    /// Open the authentication database, initialize its schema, and bootstrap
    /// an administrator and initial API key on an empty database.
    ///
    /// The bootstrap key file is created before the database transaction
    /// commits. An interrupted first start therefore reuses the existing
    /// file instead of generating a different token.
    ///
    /// # Errors
    ///
    /// Returns an error if either path is unsafe, the bootstrap directory is
    /// accessible by other users, or the database cannot be initialized.
    pub(crate) fn open(database: &Path, bootstrap_key_path: &Path) -> Result<Self> {
        validate_paths(database, bootstrap_key_path)?;
        let mut connection =
            open_database(database, true).context("Could not open authentication database")?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .context("Could not enable WAL for authentication database")?;
        connection
            .execute_batch(SCHEMA)
            .context("Could not initialize authentication schema")?;
        bootstrap(&mut connection, bootstrap_key_path)?;
        Ok(Self {
            database: database.to_path_buf(),
        })
    }

    /// Resolve a bearer token to an enabled user.
    ///
    /// Revoked keys, disabled users, unknown tokens, and malformed token
    /// lengths return `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns an error if the authentication database cannot be read.
    pub(crate) fn authenticate(&self, token: &str) -> Result<Option<User>> {
        if token.is_empty() || token.len() > MAX_TOKEN_BYTES {
            return Ok(None);
        }
        let digest = token_digest(token);
        let connection = self.connect()?;
        let user = connection
            .query_row(
                "SELECT u.id, u.name, u.role, u.namespace, u.disabled
                 FROM auth_keys k
                 JOIN auth_users u ON u.id = k.user_id
                 WHERE k.token_hash = ?1 AND k.revoked = 0 AND u.disabled = 0",
                params![digest],
                read_user,
            )
            .optional()
            .context("Could not authenticate API key")?;
        Ok(user)
    }

    /// List all users, including disabled users, in creation order.
    ///
    /// # Errors
    ///
    /// Returns an error if the authentication database cannot be read.
    pub(crate) fn users(&self) -> Result<Vec<User>> {
        let connection = self.connect()?;
        let mut statement = connection
            .prepare(
                "SELECT id, name, role, namespace, disabled
                 FROM auth_users ORDER BY rowid",
            )
            .context("Could not list users")?;
        let rows = statement
            .query_map([], read_user)
            .context("Could not list users")?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("Could not read users")
    }

    /// Create an administrator or a namespace-scoped deployer.
    ///
    /// # Errors
    ///
    /// Returns an error unless `actor` is an active administrator, the labels
    /// are valid, and the role and namespace combination is allowed.
    pub(crate) fn create_user(
        &self,
        actor: &User,
        name: &str,
        role: &str,
        namespace: Option<&str>,
    ) -> Result<User> {
        let mut connection = self.connect()?;
        let transaction = immediate(&mut connection)?;
        require_admin(&transaction, actor)?;

        let name = validate_label(name, "User name")?;
        let role = role.trim();
        ensure!(
            matches!(role, "admin" | "deployer"),
            "Role must be 'admin' or 'deployer'"
        );
        let namespace = match role {
            "admin" => {
                ensure!(
                    namespace.is_none(),
                    "Administrators cannot have a namespace scope"
                );
                None
            }
            "deployer" => {
                let namespace = namespace.context("Deployers require a namespace")?;
                validate_namespace(namespace)?;
                Some(namespace.to_owned())
            }
            _ => unreachable!(),
        };

        let id = Uuid::new_v4().to_string();
        transaction
            .execute(
                "INSERT INTO auth_users (id, name, role, namespace, disabled)
                 VALUES (?1, ?2, ?3, ?4, 0)",
                params![id, name, role, namespace],
            )
            .context("Could not create user")?;
        insert_audit(&transaction, &actor.id, "create_user", &id)?;
        transaction.commit().context("Could not create user")?;

        Ok(User {
            id,
            name,
            role: role.to_owned(),
            namespace,
            disabled: false,
        })
    }

    /// Disable a user. Disabling an already disabled user is a no-op.
    ///
    /// # Errors
    ///
    /// Returns an error unless `actor` is an active administrator, the user
    /// exists, and disabling the user leaves a usable administrator.
    pub(crate) fn disable_user(&self, actor: &User, id: &str) -> Result<()> {
        let mut connection = self.connect()?;
        let transaction = immediate(&mut connection)?;
        require_admin(&transaction, actor)?;

        let target = transaction
            .query_row(
                "SELECT role, disabled FROM auth_users WHERE id = ?1",
                params![id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
            )
            .optional()
            .context("Could not read user")?;
        let Some((role, disabled)) = target else {
            bail!("User '{id}' was not found");
        };
        if disabled {
            transaction.commit().context("Could not disable user")?;
            return Ok(());
        }
        if role == "admin" {
            let remaining: i64 = transaction
                .query_row(
                    "SELECT COUNT(DISTINCT u.id)
                     FROM auth_users u
                     JOIN auth_keys k ON k.user_id = u.id
                     WHERE u.role = 'admin'
                       AND u.disabled = 0
                       AND k.revoked = 0
                       AND u.id != ?1",
                    params![id],
                    |row| row.get(0),
                )
                .context("Could not check remaining administrators")?;
            ensure!(
                remaining > 0,
                "Cannot disable the last usable administrator"
            );
        }

        transaction
            .execute(
                "UPDATE auth_users SET disabled = 1 WHERE id = ?1",
                params![id],
            )
            .context("Could not disable user")?;
        insert_audit(&transaction, &actor.id, "disable_user", id)?;
        transaction.commit().context("Could not disable user")?;
        Ok(())
    }

    /// List all API key records, in creation order. Tokens are never returned.
    ///
    /// # Errors
    ///
    /// Returns an error if the authentication database cannot be read.
    pub(crate) fn keys(&self) -> Result<Vec<Key>> {
        let connection = self.connect()?;
        let mut statement = connection
            .prepare(
                "SELECT id, user_id, name, revoked
                 FROM auth_keys ORDER BY rowid",
            )
            .context("Could not list API keys")?;
        let rows = statement
            .query_map([], read_key)
            .context("Could not list API keys")?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .context("Could not read API keys")
    }

    /// Create an API key for an enabled user and return its one-time token.
    ///
    /// # Errors
    ///
    /// Returns an error unless `actor` is an active administrator, the target
    /// user exists and is enabled, and the key label is valid.
    pub(crate) fn create_key(&self, actor: &User, user_id: &str, name: &str) -> Result<CreatedKey> {
        let mut connection = self.connect()?;
        let transaction = immediate(&mut connection)?;
        require_admin(&transaction, actor)?;
        let name = validate_label(name, "API key name")?;

        let target = transaction
            .query_row(
                "SELECT disabled FROM auth_users WHERE id = ?1",
                params![user_id],
                |row| row.get::<_, bool>(0),
            )
            .optional()
            .context("Could not read user")?;
        let Some(disabled) = target else {
            bail!("User '{user_id}' was not found");
        };
        ensure!(!disabled, "Cannot create an API key for a disabled user");

        let id = Uuid::new_v4().to_string();
        let token = generate_token();
        let digest = token_digest(&token);
        transaction
            .execute(
                "INSERT INTO auth_keys (id, user_id, name, token_hash, revoked)
                 VALUES (?1, ?2, ?3, ?4, 0)",
                params![id, user_id, name, digest],
            )
            .context("Could not create API key")?;
        insert_audit(&transaction, &actor.id, "create_key", &id)?;
        transaction.commit().context("Could not create API key")?;

        Ok(CreatedKey {
            id,
            user_id: user_id.to_owned(),
            name,
            token,
        })
    }

    /// Revoke an API key. Revoking an already revoked key is a no-op.
    ///
    /// # Errors
    ///
    /// Returns an error unless `actor` is an active administrator, the key
    /// exists, and revoking it leaves a usable administrator.
    pub(crate) fn revoke_key(&self, actor: &User, id: &str) -> Result<()> {
        let mut connection = self.connect()?;
        let transaction = immediate(&mut connection)?;
        require_admin(&transaction, actor)?;

        let target = transaction
            .query_row(
                "SELECT u.role, u.disabled, k.revoked
                 FROM auth_keys k
                 JOIN auth_users u ON u.id = k.user_id
                 WHERE k.id = ?1",
                params![id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, bool>(2)?,
                    ))
                },
            )
            .optional()
            .context("Could not read API key")?;
        let Some((role, disabled, revoked)) = target else {
            bail!("API key '{id}' was not found");
        };
        if revoked {
            transaction.commit().context("Could not revoke API key")?;
            return Ok(());
        }
        if role == "admin" && !disabled {
            let remaining: i64 = transaction
                .query_row(
                    "SELECT EXISTS (
                         SELECT 1
                         FROM auth_users u
                         JOIN auth_keys k ON k.user_id = u.id
                         WHERE u.role = 'admin'
                           AND u.disabled = 0
                           AND k.revoked = 0
                           AND k.id != ?1
                     )",
                    params![id],
                    |row| row.get(0),
                )
                .context("Could not check remaining administrator keys")?;
            ensure!(
                remaining != 0,
                "Cannot revoke the last usable administrator's API key"
            );
        }

        transaction
            .execute(
                "UPDATE auth_keys SET revoked = 1 WHERE id = ?1",
                params![id],
            )
            .context("Could not revoke API key")?;
        insert_audit(&transaction, &actor.id, "revoke_key", id)?;
        transaction.commit().context("Could not revoke API key")?;
        Ok(())
    }

    fn connect(&self) -> Result<Connection> {
        open_database(&self.database, false).context("Could not open authentication database")
    }
}

fn open_database(path: &Path, create: bool) -> rusqlite::Result<Connection> {
    let mut flags = OPEN_FLAGS;
    if create {
        flags |= OpenFlags::SQLITE_OPEN_CREATE;
    }
    let connection = Connection::open_with_flags(path, flags)?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    connection.pragma_update(None, "foreign_keys", true)?;
    Ok(connection)
}

fn immediate(connection: &mut Connection) -> Result<Transaction<'_>> {
    connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .context("Could not begin authentication transaction")
}

fn read_user(row: &rusqlite::Row<'_>) -> rusqlite::Result<User> {
    Ok(User {
        id: row.get(0)?,
        name: row.get(1)?,
        role: row.get(2)?,
        namespace: row.get(3)?,
        disabled: row.get(4)?,
    })
}

fn read_key(row: &rusqlite::Row<'_>) -> rusqlite::Result<Key> {
    Ok(Key {
        id: row.get(0)?,
        user_id: row.get(1)?,
        name: row.get(2)?,
        revoked: row.get(3)?,
    })
}

fn require_admin(transaction: &Transaction<'_>, actor: &User) -> Result<()> {
    ensure!(
        actor.role == "admin",
        "Only administrators can manage users and API keys"
    );
    let stored = transaction
        .query_row(
            "SELECT u.role, u.disabled,
                    EXISTS (
                        SELECT 1 FROM auth_keys k
                        WHERE k.user_id = u.id AND k.revoked = 0
                    )
             FROM auth_users u WHERE u.id = ?1",
            params![actor.id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()
        .context("Could not verify actor")?;
    match stored {
        Some((role, false, true)) if role == "admin" => Ok(()),
        Some(_) => bail!("Actor is not a usable administrator"),
        None => bail!("Actor '{}' was not found", actor.id),
    }
}

fn require_active_actor(transaction: &Transaction<'_>, actor: &User) -> Result<()> {
    let stored = transaction
        .query_row(
            "SELECT role, disabled FROM auth_users WHERE id = ?1",
            params![actor.id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()
        .context("Could not verify actor")?;
    match stored {
        Some((role, false)) if role == actor.role => Ok(()),
        Some(_) => bail!("Actor is disabled or no longer has this role"),
        None => bail!("Actor '{}' was not found", actor.id),
    }
}

pub(crate) fn audit_deployment(
    transaction: &Transaction<'_>,
    actor: &User,
    target: &str,
) -> Result<()> {
    require_active_actor(transaction, actor)?;
    insert_audit(transaction, &actor.id, "deploy", target)
}

fn insert_audit(
    transaction: &Transaction<'_>,
    actor_id: &str,
    action: &str,
    target: &str,
) -> Result<()> {
    transaction
        .execute(
            "INSERT INTO auth_audit (actor_id, action, target) VALUES (?1, ?2, ?3)",
            params![actor_id, action, target],
        )
        .context("Could not record audit event")?;
    Ok(())
}

fn validate_label(value: &str, kind: &str) -> Result<String> {
    let value = value.trim();
    ensure!(!value.is_empty(), "{kind} cannot be blank");
    ensure!(
        value.len() <= MAX_LABEL_BYTES,
        "{kind} must be at most {MAX_LABEL_BYTES} bytes"
    );
    ensure!(
        !value.chars().any(char::is_control),
        "{kind} contains a control character"
    );
    Ok(value.to_owned())
}

fn validate_namespace(namespace: &str) -> Result<()> {
    ensure!(
        !namespace.is_empty() && namespace.len() <= MAX_LABEL_BYTES,
        "Namespace must be between 1 and {MAX_LABEL_BYTES} bytes"
    );
    ensure!(
        namespace.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        }),
        "Namespace must contain only lowercase ASCII letters, digits, hyphens, and underscores"
    );
    Ok(())
}

fn generate_token() -> String {
    format!(
        "fiber_{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    )
}

fn token_digest(token: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(token.as_bytes());
    let mut output = String::with_capacity(digest.len() * 2);
    for byte in digest {
        output.push(HEX[usize::from(byte >> 4)] as char);
        output.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    output
}

fn bootstrap(connection: &mut Connection, bootstrap_key_path: &Path) -> Result<()> {
    let transaction = immediate(connection)?;
    let users: i64 = transaction
        .query_row("SELECT COUNT(*) FROM auth_users", [], |row| row.get(0))
        .context("Could not inspect users during bootstrap")?;
    if users > 0 {
        let keys: i64 = transaction
            .query_row("SELECT COUNT(*) FROM auth_keys", [], |row| row.get(0))
            .context("Could not inspect API keys during bootstrap")?;
        ensure!(
            keys > 0,
            "Authentication database has users but no API keys"
        );
        transaction.commit().context("Could not finish bootstrap")?;
        return Ok(());
    }
    let keys: i64 = transaction
        .query_row("SELECT COUNT(*) FROM auth_keys", [], |row| row.get(0))
        .context("Could not inspect API keys during bootstrap")?;
    ensure!(
        keys == 0,
        "Authentication database has API keys without users"
    );

    let token = load_or_create_bootstrap_token(bootstrap_key_path)?;
    let admin_id = Uuid::new_v4().to_string();
    let key_id = Uuid::new_v4().to_string();
    transaction
        .execute(
            "INSERT INTO auth_users (id, name, role, namespace, disabled)
             VALUES (?1, ?2, 'admin', NULL, 0)",
            params![admin_id, BOOTSTRAP_USER_NAME],
        )
        .context("Could not create bootstrap administrator")?;
    transaction
        .execute(
            "INSERT INTO auth_keys (id, user_id, name, token_hash, revoked)
             VALUES (?1, ?2, ?3, ?4, 0)",
            params![key_id, admin_id, BOOTSTRAP_KEY_NAME, token_digest(&token)],
        )
        .context("Could not create bootstrap API key")?;
    transaction.commit().context("Could not commit bootstrap")?;
    Ok(())
}

fn load_or_create_bootstrap_token(path: &Path) -> Result<String> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            validate_bootstrap_file_metadata(path, &metadata)?;
            ensure!(
                metadata.len() <= MAX_BOOTSTRAP_FILE_BYTES,
                "Bootstrap key file '{}' is too large",
                path.display()
            );
            let mut file = OpenOptions::new().read(true).open(path).with_context(|| {
                format!("Could not read bootstrap key file '{}'", path.display())
            })?;
            let mut contents = String::new();
            file.read_to_string(&mut contents).with_context(|| {
                format!("Could not read bootstrap key file '{}'", path.display())
            })?;
            let token = contents.trim();
            if token.is_empty() {
                drop(file);
                fs::remove_file(path).with_context(|| {
                    format!(
                        "Could not replace empty bootstrap key file '{}'",
                        path.display()
                    )
                })?;
                let token = generate_token();
                create_bootstrap_file(path, &token)?;
                return Ok(token);
            }
            ensure!(
                token.len() <= MAX_TOKEN_BYTES,
                "Bootstrap key file '{}' does not contain a valid token",
                path.display()
            );
            ensure!(
                token.bytes().all(|byte| byte.is_ascii_graphic()),
                "Bootstrap key file '{}' does not contain a valid token",
                path.display()
            );
            Ok(token.to_owned())
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let token = generate_token();
            create_bootstrap_file(path, &token)?;
            Ok(token)
        }
        Err(error) => Err(error)
            .with_context(|| format!("Could not inspect bootstrap key file '{}'", path.display())),
    }
}

fn create_bootstrap_file(path: &Path, token: &str) -> Result<()> {
    let parent = parent_or_current(path);
    let mut file = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("Could not create bootstrap key file '{}'", path.display()))?;
    file.write_all(token.as_bytes())
        .with_context(|| format!("Could not write bootstrap key file '{}'", path.display()))?;
    file.as_file()
        .sync_all()
        .with_context(|| format!("Could not sync bootstrap key file '{}'", path.display()))?;
    file.persist_noclobber(path)
        .with_context(|| format!("Could not install bootstrap key file '{}'", path.display()))?;
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn validate_paths(database: &Path, bootstrap_key_path: &Path) -> Result<()> {
    ensure!(
        !database.as_os_str().is_empty(),
        "Authentication database path cannot be empty"
    );
    ensure!(
        !bootstrap_key_path.as_os_str().is_empty(),
        "Bootstrap key path cannot be empty"
    );
    ensure!(
        database != bootstrap_key_path,
        "Authentication database and bootstrap key paths must differ"
    );
    match fs::symlink_metadata(database) {
        Ok(metadata) => {
            ensure!(
                !metadata.file_type().is_symlink(),
                "Authentication database cannot be a symbolic link"
            );
            ensure!(
                metadata.is_file(),
                "Authentication database path must be a regular file"
            );
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "Could not inspect authentication database '{}'",
                    database.display()
                )
            });
        }
    }

    ensure_directory(
        parent_or_current(database),
        false,
        "Authentication database directory",
    )?;
    ensure_directory(
        parent_or_current(bootstrap_key_path),
        true,
        "Bootstrap key directory",
    )?;
    match fs::symlink_metadata(bootstrap_key_path) {
        Ok(metadata) => validate_bootstrap_file_metadata(bootstrap_key_path, &metadata)?,
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error).with_context(|| {
                format!(
                    "Could not inspect bootstrap key file '{}'",
                    bootstrap_key_path.display()
                )
            });
        }
    }
    Ok(())
}

fn parent_or_current(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn ensure_directory(path: &Path, protected: bool, label: &str) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(
                !metadata.file_type().is_symlink(),
                "{label} '{}' cannot be a symbolic link",
                path.display()
            );
            ensure!(
                metadata.is_dir(),
                "{label} '{}' must be a directory",
                path.display()
            );
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            fs::create_dir_all(path)
                .with_context(|| format!("Could not create {label} '{}'", path.display()))?;
            #[cfg(unix)]
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                .with_context(|| format!("Could not protect {label} '{}'", path.display()))?;
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Could not inspect {label} '{}'", path.display()));
        }
    }
    if protected {
        #[cfg(unix)]
        {
            let metadata = fs::symlink_metadata(path)
                .with_context(|| format!("Could not inspect {label} '{}'", path.display()))?;
            let mode = metadata.permissions().mode() & 0o777;
            ensure!(
                mode & 0o022 == 0,
                "{label} '{}' must not be writable by group or others",
                path.display()
            );
            if mode & 0o077 != 0 {
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("Could not protect {label} '{}'", path.display()))?;
            }
        }
    }
    Ok(())
}

fn validate_bootstrap_file_metadata(path: &Path, metadata: &fs::Metadata) -> Result<()> {
    ensure!(
        !metadata.file_type().is_symlink(),
        "Bootstrap key file '{}' cannot be a symbolic link",
        path.display()
    );
    ensure!(
        metadata.is_file(),
        "Bootstrap key file '{}' must be a regular file",
        path.display()
    );
    #[cfg(unix)]
    {
        let mode = metadata.permissions().mode() & 0o777;
        ensure!(
            mode & 0o077 == 0,
            "Bootstrap key file '{}' must not be accessible by group or others",
            path.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("fiber-control-auth-{}", Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn bootstrap_token(path: &Path) -> String {
        fs::read_to_string(path).unwrap()
    }

    #[test]
    fn bootstrap_restart_keeps_admin_and_key() {
        let directory = TestDir::new();
        let database = directory.0.join("auth.db");
        let key_path = directory.0.join("bootstrap.key");

        let auth = Auth::open(&database, &key_path).unwrap();
        let token = bootstrap_token(&key_path);
        assert!(!token.is_empty());
        #[cfg(unix)]
        {
            let mode = fs::symlink_metadata(&key_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
            let directory_mode = fs::symlink_metadata(&directory.0)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(directory_mode & 0o077, 0);
        }
        let admin = auth.authenticate(&token).unwrap().unwrap();
        assert_eq!(admin.name, "admin");
        assert_eq!(admin.role, "admin");
        assert_eq!(admin.namespace, None);
        assert!(!admin.disabled);
        assert_eq!(auth.users().unwrap(), vec![admin.clone()]);
        assert_eq!(auth.keys().unwrap().len(), 1);

        let created = auth.create_key(&admin, &admin.id, "secondary").unwrap();
        assert!(!format!("{created:?}").contains(&created.token));
        assert_eq!(
            auth.authenticate(&created.token).unwrap().unwrap().id,
            admin.id
        );
        let wal = PathBuf::from(format!("{}-wal", database.display()));
        for path in [&database, &wal] {
            if let Ok(bytes) = fs::read(path) {
                for secret in [token.as_bytes(), created.token.as_bytes()] {
                    assert!(!bytes.windows(secret.len()).any(|window| window == secret));
                }
            }
        }
        drop(auth);

        let auth = Auth::open(&database, &key_path).unwrap();
        assert_eq!(bootstrap_token(&key_path), token);
        let admin = auth.authenticate(&token).unwrap().unwrap();
        assert_eq!(auth.users().unwrap().len(), 1);
        assert_eq!(auth.keys().unwrap().len(), 2);
        assert_eq!(
            auth.authenticate(&created.token).unwrap().unwrap().id,
            admin.id
        );
    }

    #[test]
    fn revoked_key_is_rejected() {
        let directory = TestDir::new();
        let database = directory.0.join("auth.db");
        let key_path = directory.0.join("bootstrap.key");
        let auth = Auth::open(&database, &key_path).unwrap();
        let token = bootstrap_token(&key_path);
        let admin = auth.authenticate(&token).unwrap().unwrap();

        let created = auth.create_key(&admin, &admin.id, "deploy").unwrap();
        assert!(auth.authenticate(&created.token).unwrap().is_some());
        auth.revoke_key(&admin, &created.id).unwrap();
        assert!(auth.authenticate(&created.token).unwrap().is_none());
        assert!(
            auth.keys()
                .unwrap()
                .into_iter()
                .find(|key| key.id == created.id)
                .unwrap()
                .revoked
        );
        assert!(auth.authenticate(&token).unwrap().is_some());
    }

    #[test]
    fn admin_scope_and_last_admin_are_protected() {
        let directory = TestDir::new();
        let database = directory.0.join("auth.db");
        let key_path = directory.0.join("bootstrap.key");
        let auth = Auth::open(&database, &key_path).unwrap();
        let token = bootstrap_token(&key_path);
        let admin = auth.authenticate(&token).unwrap().unwrap();
        let bootstrap_key = auth.keys().unwrap().remove(0);

        assert!(auth.revoke_key(&admin, &bootstrap_key.id).is_err());
        assert!(auth.disable_user(&admin, &admin.id).is_err());
        assert!(auth.authenticate(&token).unwrap().is_some());
        assert!(
            auth.create_user(&admin, "Bad", "admin", Some("prod"))
                .is_err()
        );
        assert!(auth.create_user(&admin, "Bad", "deployer", None).is_err());
        assert!(
            auth.create_user(&admin, "Bad", "deployer", Some("Bad/ID"))
                .is_err()
        );
        assert!(auth.create_user(&admin, " ", "admin", None).is_err());

        let deployer = auth
            .create_user(&admin, "Deploy Bot", " deployer ", Some("prod-1"))
            .unwrap();
        assert_eq!(deployer.role, "deployer");
        assert_eq!(deployer.namespace.as_deref(), Some("prod-1"));
        let deploy_key = auth.create_key(&admin, &deployer.id, "ci").unwrap();
        let actor = auth.authenticate(&deploy_key.token).unwrap().unwrap();
        assert!(auth.create_key(&actor, &deployer.id, "nope").is_err());
        assert!(auth.disable_user(&actor, &deployer.id).is_err());
        let mut connection = auth.connect().unwrap();
        let transaction = immediate(&mut connection).unwrap();
        audit_deployment(&transaction, &actor, "deployment-1").unwrap();
        transaction.commit().unwrap();

        auth.disable_user(&admin, &deployer.id).unwrap();
        assert!(auth.authenticate(&deploy_key.token).unwrap().is_none());
    }
}
