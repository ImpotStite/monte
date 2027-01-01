//! Exclusive, non-blocking `flock` on a file, naming whoever holds it.
//!
//! The kernel releases the lock when its file closes, however the process
//! exits, so a crash never leaves one stranded. flock belongs to the open file
//! description, so a second lock on the same path from this process conflicts
//! with the first.
use anyhow::{Context, Result, bail};
use std::{
    ffi::{CString, OsStr},
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    mem::MaybeUninit,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::ffi::OsStrExt,
    },
    path::Path,
    process,
    sync::Mutex,
};

/// Maximum bytes read from a lock file when reporting who holds it.
const MAX_HOLDER_BYTES: u64 = 256;

/// Locks held for the life of the process.
static HELD: Mutex<Vec<File>> = Mutex::new(Vec::new());

#[derive(Debug)]
pub enum LockError {
    /// Another open of the file holds it; `holder` is what it recorded.
    Held {
        holder: String,
    },
    Other(anyhow::Error),
}

/// Lock `path`, creating it if needed, and record this process as the holder.
/// The lock lasts as long as the returned file stays open.
pub fn try_exclusive(path: &Path) -> Result<File, LockError> {
    try_lock(path, libc::LOCK_EX)
}

/// Like [`try_exclusive`], but any number of shared holders coexist; only an
/// exclusive holder conflicts, either way round. A sharer does not record
/// itself: the sharers hold no lock against each other, so they would race to
/// truncate the record, and whichever wrote last would go on being named long
/// after it exited. Name them from whatever each one holds exclusively.
pub fn try_shared(path: &Path) -> Result<File, LockError> {
    try_lock(path, libc::LOCK_SH)
}

/// Who holds `path` exclusively, if anyone, without claiming it: for an error
/// that has to name a holder it is not competing for. A lock this process
/// holds on another descriptor counts as held, as it does for
/// [`try_exclusive`]. The probe takes the lock shared for an instant, so a
/// writer claiming `path` right then is refused; only a failing claim probes,
/// and such a writer is restarted.
pub fn exclusive_holder(path: &Path) -> Option<String> {
    let (dir, name) = split_lock_path(path).ok()?;
    // SAFETY: `geteuid` has no preconditions and never fails.
    let euid = unsafe { libc::geteuid() };
    let dir_fd = open_checked_dir(dir, euid).ok()?;
    let c_name = os_str_to_c_string(name).ok()?;
    // SAFETY: `dir_fd` is an open directory descriptor and `c_name` is NUL-terminated.
    // `O_NONBLOCK` prevents hanging if a FIFO exists at `path` before `fstat` runs.
    let fd = unsafe {
        libc::openat(
            dir_fd.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
            0 as libc::c_uint,
        )
    };
    if fd < 0 {
        return None;
    }
    // SAFETY: `fd` is a newly opened, owned descriptor.
    let mut file = unsafe { File::from_raw_fd(fd) };
    let stat = fstat_fd(file.as_raw_fd()).ok()?;
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFREG || stat.st_uid != euid || stat.st_nlink != 1 {
        return None;
    }
    // SAFETY: `file` owns the descriptor for the duration of the call.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } == 0 {
        // Nobody holds it exclusively; closing `file` releases the probe's own
        // shared lock.
        return None;
    }
    if std::io::Error::last_os_error().raw_os_error() != Some(libc::EWOULDBLOCK) {
        return None;
    }
    Some(read_holder(&mut file))
}

fn try_lock(path: &Path, operation: libc::c_int) -> Result<File, LockError> {
    let (dir, name) = split_lock_path(path).map_err(LockError::Other)?;
    // SAFETY: `geteuid` has no preconditions and never fails.
    let euid = unsafe { libc::geteuid() };
    let dir_fd = open_checked_dir(dir, euid).map_err(LockError::Other)?;
    let c_name = os_str_to_c_string(name).map_err(LockError::Other)?;

    // SAFETY: `dir_fd` is an open directory descriptor and `c_name` is NUL-terminated.
    // `O_NONBLOCK` prevents blocking on non-regular files (e.g. FIFOs) before `fstat`.
    let fd = unsafe {
        libc::openat(
            dir_fd.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_RDWR | libc::O_CREAT | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
            0o600 as libc::c_uint,
        )
    };
    if fd < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::PermissionDenied
            && let Ok(stat) = lstat_at(dir_fd.as_raw_fd(), &c_name)
            && stat.st_uid != euid
        {
            return Err(LockError::Other(anyhow::anyhow!(
                "failed to open {}: owned by uid {}, expected uid {} ({error})",
                path.display(),
                stat.st_uid,
                euid,
            )));
        }
        return Err(LockError::Other(
            anyhow::Error::from(error).context(format!("failed to open {}", path.display())),
        ));
    }
    // SAFETY: `fd` is a newly opened, owned descriptor.
    let mut file = unsafe { File::from_raw_fd(fd) };

    let stat = fstat_fd(file.as_raw_fd())
        .with_context(|| format!("failed to stat {}", path.display()))
        .map_err(LockError::Other)?;
    if (stat.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(LockError::Other(anyhow::anyhow!(
            "refusing to use {}: not a regular file",
            path.display(),
        )));
    }
    if stat.st_uid != euid {
        return Err(LockError::Other(anyhow::anyhow!(
            "refusing to use {}: owned by uid {}, expected uid {}",
            path.display(),
            stat.st_uid,
            euid,
        )));
    }
    if stat.st_nlink != 1 {
        return Err(LockError::Other(anyhow::anyhow!(
            "refusing to use {}: link count is {}, expected 1",
            path.display(),
            stat.st_nlink,
        )));
    }

    // SAFETY: `file` owns the descriptor for the duration of the call.
    if unsafe { libc::flock(file.as_raw_fd(), operation | libc::LOCK_NB) } != 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(LockError::Other(
                anyhow::Error::from(error).context(format!("failed to lock {}", path.display())),
            ));
        }
        return Err(LockError::Held {
            holder: read_holder(&mut file),
        });
    }

    if (stat.st_mode & 0o077) != 0 {
        // Tighten pre-existing group/world-accessible lock files (including
        // venue locks taken shared by category recorders) to 0600 so other
        // accounts cannot open them to hold flock.
        // SAFETY: `file` owns the descriptor and `stat.st_uid == euid`.
        if unsafe { libc::fchmod(file.as_raw_fd(), 0o600) } != 0 {
            let error = std::io::Error::last_os_error();
            return Err(LockError::Other(
                anyhow::Error::from(error).context(format!("failed to chmod {}", path.display())),
            ));
        }
    }

    // Only an exclusive holder records itself; see [`try_shared`].
    if operation == libc::LOCK_EX {
        record_holder(&mut file)
            .with_context(|| format!("failed to write {}", path.display()))
            .map_err(LockError::Other)?;
    }
    Ok(file)
}

fn split_lock_path(path: &Path) -> Result<(&Path, &OsStr)> {
    let name = path
        .file_name()
        .with_context(|| format!("lock path {} has no file name", path.display()))?;
    let dir = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    Ok((dir, name))
}

fn os_str_to_c_string(value: &OsStr) -> Result<CString> {
    CString::new(value.as_bytes()).context("lock path contains interior NUL byte")
}

fn open_checked_dir(dir: &Path, euid: libc::uid_t) -> Result<OwnedFd> {
    let c_dir = os_str_to_c_string(dir.as_os_str())?;
    // SAFETY: `c_dir` is a valid NUL-terminated C string.
    let raw_fd = unsafe {
        libc::open(
            c_dir.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("failed to open lock directory {}", dir.display()));
    }
    // SAFETY: `raw_fd` is a newly opened, owned descriptor.
    let dir_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
    let stat = fstat_fd(dir_fd.as_raw_fd())
        .with_context(|| format!("failed to stat lock directory {}", dir.display()))?;
    if stat.st_uid != 0 && stat.st_uid != euid {
        bail!(
            "lock directory {} is owned by uid {}, expected uid {} or root",
            dir.display(),
            stat.st_uid,
            euid,
        );
    }
    let mode = stat.st_mode & 0o7777;
    if (mode & 0o022) != 0 {
        bail!(
            "lock directory {} has unsafe mode {:04o}; must not be group- or world-writable",
            dir.display(),
            mode,
        );
    }
    Ok(dir_fd)
}

fn fstat_fd(fd: libc::c_int) -> std::io::Result<libc::stat> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `stat` is valid for writes of `libc::stat`.
    if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstat` succeeded and initialized `stat`.
    Ok(unsafe { stat.assume_init() })
}

fn lstat_at(dir_fd: libc::c_int, name: &CString) -> std::io::Result<libc::stat> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `name` is NUL-terminated and `stat` is valid for writes of `libc::stat`.
    if unsafe {
        libc::fstatat(
            dir_fd,
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fstatat` succeeded and initialized `stat`.
    Ok(unsafe { stat.assume_init() })
}

fn read_holder(file: &mut File) -> String {
    let _ = file.seek(SeekFrom::Start(0));
    let mut bytes = Vec::new();
    let _ = file.take(MAX_HOLDER_BYTES).read_to_end(&mut bytes);
    sanitize_holder(&String::from_utf8_lossy(&bytes))
}

fn sanitize_holder(raw: &str) -> String {
    let mut cleaned: String = raw.chars().filter(|c| !c.is_control()).collect();
    let max_bytes = MAX_HOLDER_BYTES as usize;
    if cleaned.len() > max_bytes {
        let mut end = max_bytes;
        while !cleaned.is_char_boundary(end) {
            end -= 1;
        }
        cleaned.truncate(end);
    }
    match cleaned.trim() {
        "" => "another process".to_string(),
        holder => holder.to_string(),
    }
}

/// Keep `file`, and so its lock, open until the process exits.
pub fn hold_for_process(file: File) -> Result<()> {
    HELD.lock()
        .map_err(|_| anyhow::anyhow!("process lock registry is poisoned"))?
        .push(file);
    Ok(())
}

fn record_holder(file: &mut File) -> std::io::Result<()> {
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    writeln!(file, "pid {} ({})", process::id(), invocation())?;
    file.flush()
}

/// The systemd unit when there is one, else the executable name: enough for
/// the next operator to find the holder. systemd does not put the unit in the
/// environment, but the cgroup names it.
fn invocation() -> String {
    let unit = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|cgroup| {
            cgroup
                .split(['/', '\n'])
                .find(|part| part.ends_with(".service"))
                .map(str::to_string)
        });
    unit.or_else(|| {
        std::env::current_exe().ok().and_then(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        })
    })
    .unwrap_or_else(|| "unknown".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::{self, DirBuilder, Permissions},
        os::unix::{
            ffi::OsStrExt,
            fs::{DirBuilderExt, PermissionsExt, symlink},
        },
        path::PathBuf,
    };

    fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("process_lock_{name}_{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut builder = DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(&dir).unwrap();
        dir
    }

    #[test]
    fn refuses_symlink_lock_file_without_truncating_target() {
        let dir = test_dir("symlink_file");
        let target = dir.join("secrets.env");
        fs::write(&target, "STRATEGY_PRIVATE_KEY=keep-me\n").unwrap();
        let link = dir.join("wallet.lock");
        symlink(&target, &link).unwrap();

        let err = match try_exclusive(&link) {
            Err(LockError::Other(err)) => err,
            Ok(_) => panic!("symlink lock file must be refused"),
            Err(LockError::Held { holder }) => panic!("unexpected Held({holder})"),
        };
        assert!(
            format!("{err:#}").contains("failed to open"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            fs::read_to_string(&target).unwrap(),
            "STRATEGY_PRIVATE_KEY=keep-me\n",
            "symlink target must not be truncated"
        );
        assert!(exclusive_holder(&link).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn refuses_symlink_lock_directory() {
        let real_dir = test_dir("symlink_dir_real");
        let link_dir =
            std::env::temp_dir().join(format!("process_lock_symlink_dir_{}", process::id()));
        let _ = fs::remove_file(&link_dir);
        symlink(&real_dir, &link_dir).unwrap();

        let err = match try_exclusive(&link_dir.join("wallet.lock")) {
            Err(LockError::Other(err)) => err,
            Ok(_) => panic!("symlink lock directory must be refused"),
            Err(LockError::Held { holder }) => panic!("unexpected Held({holder})"),
        };
        assert!(
            format!("{err:#}").contains("failed to open lock directory"),
            "unexpected error: {err:#}"
        );

        let _ = fs::remove_file(&link_dir);
        let _ = fs::remove_dir_all(&real_dir);
    }

    #[test]
    fn refuses_group_or_world_writable_lock_directory() {
        for mode in [0o770, 0o775, 0o777, 0o1777] {
            let dir = test_dir(&format!("mode_{mode:o}"));
            fs::set_permissions(&dir, Permissions::from_mode(mode)).unwrap();

            let err = match try_exclusive(&dir.join("wallet.lock")) {
                Err(LockError::Other(err)) => err,
                Ok(_) => panic!("directory mode {mode:04o} must be refused"),
                Err(LockError::Held { holder }) => panic!("unexpected Held({holder})"),
            };
            assert!(
                format!("{err:#}").contains("unsafe mode"),
                "mode {mode:04o} error: {err:#}"
            );

            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn refuses_fifo_lock_file() {
        let dir = test_dir("fifo");
        let fifo = dir.join("wallet.lock");
        let c_fifo = CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c_fifo` is NUL-terminated.
        assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);

        let err = match try_exclusive(&fifo) {
            Err(LockError::Other(err)) => err,
            Ok(_) => panic!("FIFO lock file must be refused"),
            Err(LockError::Held { holder }) => panic!("unexpected Held({holder})"),
        };
        assert!(
            format!("{err:#}").contains("not a regular file"),
            "unexpected error: {err:#}"
        );
        // Must return immediately (O_NONBLOCK) rather than hanging on the FIFO.
        assert!(exclusive_holder(&fifo).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn refuses_hardlinked_lock_file_without_truncating_target() {
        let dir = test_dir("hardlink");
        let target = dir.join("secrets.env");
        fs::write(&target, "STRATEGY_PRIVATE_KEY=keep-me\n").unwrap();
        let link = dir.join("wallet.lock");
        fs::hard_link(&target, &link).unwrap();

        let err = match try_exclusive(&link) {
            Err(LockError::Other(err)) => err,
            Ok(_) => panic!("hardlinked lock file must be refused"),
            Err(LockError::Held { holder }) => panic!("unexpected Held({holder})"),
        };
        assert!(
            format!("{err:#}").contains("link count"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            fs::read_to_string(&target).unwrap(),
            "STRATEGY_PRIVATE_KEY=keep-me\n",
            "hardlink target must not be truncated"
        );
        assert!(exclusive_holder(&link).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn creates_0600_lock_file_and_tightens_legacy_mode() {
        let _guard = crate::test_env::checking_locks();
        let dir = test_dir("mode_0600");
        let lock_path = dir.join("wallet.lock");

        let held = try_exclusive(&lock_path).unwrap();
        let mode = fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        drop(held);

        // Simulate a legacy 0644 .writer.lock file; next exclusive claim tightens it.
        fs::set_permissions(&lock_path, Permissions::from_mode(0o644)).unwrap();
        let held = try_exclusive(&lock_path).unwrap();
        let mode = fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        drop(held);

        // Category writers using try_shared must also tighten legacy 0644 venue locks.
        fs::set_permissions(&lock_path, Permissions::from_mode(0o644)).unwrap();
        let _shared = try_shared(&lock_path).unwrap();
        let mode = fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn caps_and_sanitizes_holder_read() {
        let _guard = crate::test_env::checking_locks();
        let dir = test_dir("sanitize_holder");
        let lock_path = dir.join("wallet.lock");

        let mut held = try_exclusive(&lock_path).unwrap();
        held.set_len(0).unwrap();
        held.seek(SeekFrom::Start(0)).unwrap();
        let payload = format!("\x1b[31mpid 99\x07\x00{}\n", "x".repeat(1024));
        held.write_all(payload.as_bytes()).unwrap();
        held.flush().unwrap();

        let holder = match try_exclusive(&lock_path) {
            Err(LockError::Held { holder }) => holder,
            Ok(_) => panic!("expected lock to be held"),
            Err(LockError::Other(err)) => panic!("unexpected error: {err:#}"),
        };
        assert!(
            holder.len() <= MAX_HOLDER_BYTES as usize,
            "len={}",
            holder.len()
        );
        assert!(!holder.chars().any(char::is_control), "{holder:?}");
        assert!(holder.starts_with("[31mpid 99"), "{holder:?}");

        let probed = exclusive_holder(&lock_path).unwrap();
        assert_eq!(probed, holder);

        // Invalid UTF-8 bytes expand under lossy replacement; output stays capped.
        held.set_len(0).unwrap();
        held.seek(SeekFrom::Start(0)).unwrap();
        held.write_all(&[0xff; 300]).unwrap();
        held.flush().unwrap();
        let holder = match try_exclusive(&lock_path) {
            Err(LockError::Held { holder }) => holder,
            other => panic!("expected Held, got {other:?}"),
        };
        assert!(
            holder.len() <= MAX_HOLDER_BYTES as usize,
            "len={}",
            holder.len()
        );

        // Control-only content falls back to "another process".
        held.set_len(0).unwrap();
        held.seek(SeekFrom::Start(0)).unwrap();
        held.write_all(b"\x1b\x07\n\r\t").unwrap();
        held.flush().unwrap();
        let holder = match try_exclusive(&lock_path) {
            Err(LockError::Held { holder }) => holder,
            other => panic!("expected Held, got {other:?}"),
        };
        assert_eq!(holder, "another process");

        drop(held);
        let _ = fs::remove_dir_all(&dir);
    }
}
