//! Watching the process at the other end of a Unix socket.
use std::{io, os::fd::OwnedFd, os::unix::net::UnixStream};

/// A descriptor that is readable once the process that listens at the other end
/// of `stream` has ended, whoever else holds a copy of its socket.
#[cfg(target_os = "linux")]
pub(super) fn open(stream: &UnixStream) -> io::Result<Option<OwnedFd>> {
    use std::{
        mem::size_of,
        os::fd::{AsRawFd, FromRawFd, RawFd},
    };

    let mut peer = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut length = size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `peer` and `length` are live for the call, and `length` is the
    // size of `peer`.
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut peer).cast(),
            &raw mut length,
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: plain system call; the descriptor is checked before use.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, peer.pid, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a descriptor just made, which nothing else owns.
    Ok(Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) }))
}

/// Only Linux has these. Wakers run only there too.
#[cfg(not(target_os = "linux"))]
pub(super) fn open(_: &UnixStream) -> io::Result<Option<OwnedFd>> {
    Ok(None)
}
