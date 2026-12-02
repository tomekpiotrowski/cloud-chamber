use std::env::var_os;
use std::ffi::OsString;
use std::fs::{
    File, OpenOptions, TryLockError, create_dir_all, read, read_to_string, remove_dir_all, rename,
};
use std::future::{Future, ready};
use std::io::{Error as IoError, ErrorKind, Write, stderr, stdin, stdout};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};
use std::pin::pin;
use std::process::ExitCode;
use std::sync::Arc;

use account::{
    Error as AccountError, LoginPrompt, SessionManager, SessionStore, http_client, login,
};
use clap::{Parser, Subcommand};
use cloud_chamber::{
    Cache, Drive, Error as MountError, MountOptions, UploadSummary, create_private_dir,
    discard_pending, mount, pending_summary,
};
use drive_sdk::{DriveClient, Error as DriveError, Node, NodeKind};
use getrandom::fill;
use rpassword::prompt_password;
use thiserror::Error;
use tokio::select;
use tokio::signal::unix::{SignalKind, signal};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use zeroize::Zeroizing;

const AUTH_REQUIRED: u8 = 77;

#[derive(Parser)]
#[command(version, about = "Mount Proton Drive as a folder")]
struct Args {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Sign in to Proton and save the session in the desktop keyring.
    Login,
    /// Remove the saved session and downloaded files.
    Logout {
        /// Drop queued uploads that have not yet reached Proton Drive.
        #[arg(long)]
        discard_pending: bool,
    },
    /// Mount My Files and stay in the foreground.
    Mount {
        dir: PathBuf,
        #[arg(long, default_value = "5G", value_parser = cache_size)]
        cache_size: u64,
    },
    /// Show whether a session is saved, the mount status, and pending uploads.
    Status,
    /// List the contents of a folder under My Files.
    Ls {
        #[arg(default_value = "/")]
        path: PathBuf,
    },
}

#[derive(Debug, Error)]
enum Error {
    #[error(transparent)]
    Account(#[from] AccountError),
    #[error(transparent)]
    Drive(#[from] DriveError),
    #[error(transparent)]
    Mount(#[from] MountError),
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("no session is saved. Run cloud-chamber login.")]
    NoSession,
    #[error("could not locate your home directory")]
    NoHome,
    #[error("the requested Drive folder does not exist")]
    MissingFolder,
    #[error(
        "another cloud-chamber command is using the session. Stop cloud-chamber.service and try again."
    )]
    SessionBusy,
    #[error("{count} upload{verb} still pending. Wait for uploads to finish or run cloud-chamber logout --discard-pending.", count = .0, verb = if *.0 == 1 { " is" } else { "s are" })]
    PendingUploads(usize),
}

impl Error {
    fn exit_code(&self) -> ExitCode {
        match self {
            Self::NoSession
            | Self::Account(AccountError::SessionExpired)
            | Self::Drive(DriveError::Account(AccountError::SessionExpired))
            | Self::Mount(MountError::Drive(DriveError::Account(AccountError::SessionExpired))) => {
                ExitCode::from(AUTH_REQUIRED)
            }
            _ => ExitCode::FAILURE,
        }
    }
}

struct Paths {
    home: PathBuf,
    cache: PathBuf,
    state: PathBuf,
}

impl Paths {
    fn load() -> Result<Self, Error> {
        let home = var_os("HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .ok_or(Error::NoHome)?;
        let cache = absolute_env("XDG_CACHE_HOME")
            .unwrap_or_else(|| home.join(".cache"))
            .join("cloud-chamber");
        let state = absolute_env("XDG_STATE_HOME")
            .unwrap_or_else(|| home.join(".local/state"))
            .join("cloud-chamber");
        Ok(Self { home, cache, state })
    }

    fn lock_session(&self) -> Result<File, Error> {
        create_private_dir(&self.state)?;
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(self.state.join("session.lock"))?;
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(TryLockError::WouldBlock) => Err(Error::SessionBusy),
            Err(TryLockError::Error(error)) => Err(error.into()),
        }
    }

    fn files(&self) -> PathBuf {
        self.cache.join("files")
    }

    fn uploads(&self) -> PathBuf {
        self.state.join("uploads")
    }

    fn client_id(&self) -> Result<String, Error> {
        Ok(load_or_create_client_id(&self.state)?)
    }
}

/// Read or create a stable client identifier stored in `state_dir`.
///
/// The Proton Drive library tags server-side upload drafts with this identifier
/// and automatically deletes and retries leftover drafts belonging to the same
/// client after a crash or restart.
fn load_or_create_client_id(state_dir: &Path) -> Result<String, IoError> {
    create_private_dir(state_dir)?;
    let path = state_dir.join("client-id");
    match read_to_string(&path) {
        Ok(existing) => {
            let trimmed = existing.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_owned());
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let id = generate_uuid_v4()?;
    let temp_path = state_dir.join(format!(".client-id-{id}.tmp"));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp_path)?;
    file.write_all(id.as_bytes())?;
    file.sync_all()?;
    drop(file);
    rename(&temp_path, &path)?;
    Ok(id)
}

fn generate_uuid_v4() -> Result<String, IoError> {
    let mut bytes = [0_u8; 16];
    fill(&mut bytes).map_err(|error| IoError::other(error.to_string()))?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    ))
}

fn absolute_env(name: &str) -> Option<PathBuf> {
    var_os(name)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(stderr)
        .init();

    match run(args.command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cloud-chamber: {error}");
            error.exit_code()
        }
    }
}

async fn run(action: Action) -> Result<(), Error> {
    let paths = Paths::load()?;
    let store = SessionStore;
    match action {
        Action::Login => {
            let _session_lock = paths.lock_session()?;
            println!("This is a third-party application not officially supported by Proton.");
            print!("Proton username: ");
            stdout().flush()?;
            let mut username = String::new();
            stdin().read_line(&mut username)?;
            let password = Zeroizing::new(prompt_password("Proton password: ")?);
            let client = http_client()?;
            let session = login(client.clone(), username.trim(), &password, ask_for_secret).await?;
            let manager = SessionManager::new(client, session, None);
            manager.addresses().await?;
            let session = manager.session().await;
            remove_cache(&paths.cache)?;
            store.save(&session)?;
            println!("Signed in. The session is stored in your desktop keyring.");
        }
        Action::Logout {
            discard_pending: discard,
        } => {
            let _session_lock = paths.lock_session()?;
            let uploads = paths.uploads();
            let pending = pending_summary(&uploads)?.pending;
            if pending > 0 && !discard {
                return Err(Error::PendingUploads(pending));
            }
            if discard {
                discard_pending(&uploads)?;
            }
            store.remove()?;
            remove_cache(&paths.cache)?;
            if discard && pending > 0 {
                println!("Removed the session, cache, and {pending} pending upload(s).");
            } else {
                println!("Removed the session and cache.");
            }
        }
        Action::Mount { dir, cache_size } => {
            let _session_lock = paths.lock_session()?;
            let client = connect(&paths, store).await?;
            let root = my_files(&client).await?;
            create_dir_all(&dir)?;
            let cache = Arc::new(Cache::new(paths.files(), cache_size)?);
            let mounting = mount(
                &dir,
                Arc::new(client.clone()),
                root,
                cache,
                paths.uploads(),
                MountOptions::default(),
            );
            let mut mount = unless_expired(client.session_expired(), mounting).await?;
            info!(directory = %dir.display(), "mounted My Files");
            let mut terminate = signal(SignalKind::terminate())?;
            let mut interrupt = signal(SignalKind::interrupt())?;
            select! {
                biased;
                _ = client.session_expired() => {
                    if let Err(error) = mount.stop().await {
                        warn!(%error, "could not stop the mount after the session expired");
                    }
                    return Err(AccountError::SessionExpired.into());
                }
                result = mount.wait() => result?,
                _ = terminate.recv() => mount.stop().await?,
                _ = interrupt.recv() => mount.stop().await?,
            }
        }
        Action::Status => {
            let mount_point = paths.home.join("ProtonDrive");
            let uploads = pending_summary(&paths.uploads())?;
            println!(
                "Saved session: {}",
                if store.load()?.is_some() { "yes" } else { "no" }
            );
            println!("Downloaded cache: {} bytes", Cache::size(&paths.files())?);
            println!("{}", format_pending_uploads(&uploads));
            println!(
                "{}: {}",
                mount_point.display(),
                if is_mounted(&mount_point)? {
                    "mounted"
                } else {
                    "unmounted"
                }
            );
        }
        Action::Ls { path } => {
            let _session_lock = paths.lock_session()?;
            let client = connect(&paths, store).await?;
            let root = my_files(&client).await?;
            let listing = list(&client, root, &path);
            for name in unless_expired(client.session_expired(), listing).await? {
                println!("{name}");
            }
        }
    }
    Ok(())
}

/// The sorted names inside the folder at `path`, counted from `folder`.
async fn list(drive: &dyn Drive, mut folder: Node, path: &Path) -> Result<Vec<String>, Error> {
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(name) => {
                folder = drive
                    .folder_children(&folder.id)
                    .await?
                    .into_iter()
                    .filter(is_visible)
                    .find(|entry| entry.name.as_deref().is_some_and(|value| name == value))
                    .filter(|node| matches!(node.kind, NodeKind::Folder))
                    .ok_or(Error::MissingFolder)?;
            }
            _ => return Err(Error::MissingFolder),
        }
    }
    let mut names: Vec<_> = drive
        .folder_children(&folder.id)
        .await?
        .into_iter()
        .filter(is_visible)
        .filter_map(|entry| entry.name)
        .collect();
    names.sort();
    Ok(names)
}

fn is_visible(node: &Node) -> bool {
    !node.trashed
}

async fn connect(paths: &Paths, store: SessionStore) -> Result<DriveClient, Error> {
    let session = store.load()?.ok_or(Error::NoSession)?;
    create_private_dir(&paths.cache)?;
    let client_id = paths.client_id()?;
    let session = SessionManager::new(http_client()?, session, Some(store));
    Ok(DriveClient::connect(session, &paths.cache.join("sdk"), Some(&client_id)).await?)
}

async fn my_files(client: &DriveClient) -> Result<Node, Error> {
    unless_expired(client.session_expired(), client.my_files_folder()).await
}

/// Run a Drive operation, reporting an expired session as such.
///
/// The Drive library describes it only as one of its own errors, and systemd
/// must not retry it.
///
/// `expired` finishes once the session is known to have expired. It is checked
/// again after a failure, which can arrive at the same moment.
async fn unless_expired<T, E>(
    expired: impl Future<Output = ()>,
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, Error>
where
    Error: From<E>,
{
    let mut expired = pin!(expired);
    let result = select! {
        biased;
        _ = &mut expired => return Err(AccountError::SessionExpired.into()),
        result = operation => result,
    };
    if result.is_err() {
        select! {
            biased;
            _ = expired => return Err(AccountError::SessionExpired.into()),
            _ = ready(()) => {}
        }
    }
    Ok(result?)
}

fn ask_for_secret(prompt: LoginPrompt) -> Result<Zeroizing<String>, AccountError> {
    let message = match prompt {
        LoginPrompt::TwoFactorCode => "Two-factor code: ",
        LoginPrompt::MailboxPassword => "Proton mailbox password: ",
    };
    prompt_password(message)
        .map(Zeroizing::new)
        .map_err(|_| AccountError::SignInCancelled)
}

fn remove_cache(path: &Path) -> Result<(), IoError> {
    match remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn is_mounted(path: &Path) -> Result<bool, IoError> {
    let mountinfo = read("/proc/self/mountinfo")?;
    Ok(mountinfo.split(|byte| *byte == b'\n').any(|entry| {
        let mut fields = entry.split(|byte| *byte == b' ');
        let Some(mount_point) = fields.nth(4) else {
            return false;
        };
        let filesystem = fields
            .find(|field| *field == b"-")
            .and_then(|_| fields.next());
        filesystem == Some(b"fuse.cloud-chamber".as_slice()) && unescape_path(mount_point) == path
    }))
}

fn unescape_path(input: &[u8]) -> PathBuf {
    let mut bytes = Vec::with_capacity(input.len());
    let mut remaining = input;
    while let Some((&first, rest)) = remaining.split_first() {
        if first == b'\\'
            && let Some(digits) = rest.get(..3)
            && digits.iter().all(|digit| matches!(digit, b'0'..=b'7'))
        {
            let value = u16::from(digits[0] - b'0') * 64
                + u16::from(digits[1] - b'0') * 8
                + u16::from(digits[2] - b'0');
            if let Ok(value) = u8::try_from(value) {
                bytes.push(value);
                remaining = &rest[3..];
                continue;
            }
        }
        bytes.push(first);
        remaining = rest;
    }
    PathBuf::from(OsString::from_vec(bytes))
}

fn format_pending_uploads(summary: &UploadSummary) -> String {
    if summary.failing == 0 {
        return format!("Pending uploads: {}", summary.pending);
    }
    match &summary.last_error {
        Some(error) => format!(
            "Pending uploads: {} ({} failing, last error: {error})",
            summary.pending, summary.failing
        ),
        None => format!(
            "Pending uploads: {} ({} failing)",
            summary.pending, summary.failing
        ),
    }
}

fn cache_size(value: &str) -> Result<u64, String> {
    let (number, unit) = value.split_at(
        value
            .trim_end_matches(|ch: char| ch.is_ascii_alphabetic())
            .len(),
    );
    let scale = match unit.to_ascii_uppercase().as_str() {
        "" | "B" => 1,
        "K" | "KIB" => 1024,
        "M" | "MIB" => 1024 * 1024,
        "G" | "GIB" => 1024 * 1024 * 1024,
        "T" | "TIB" => 1024 * 1024 * 1024 * 1024,
        _ => return Err("use a byte count or a size such as 5G".into()),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|number| number.checked_mul(scale))
        .ok_or_else(|| "use a byte count or a size such as 5G".into())
}

#[cfg(test)]
#[path = "main/tests.rs"]
mod tests;
