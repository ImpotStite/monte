//! Passing an open socket to another process, over a Unix socket. The standard
//! library has this only in nightly builds.
use std::{
    io,
    mem::{size_of, zeroed},
    os::{
        fd::{AsRawFd, BorrowedFd, FromRawFd, RawFd},
        unix::net::UnixStream,
    },
};

const FD_BYTES: libc::c_uint = size_of::<RawFd>() as libc::c_uint;

/// Room for one control message holding one descriptor, aligned for its header.
#[repr(C)]
union Control {
    _align: libc::cmsghdr,
    bytes: [u8; 64],
}

fn message(bytes: &mut libc::iovec, control: &mut Control) -> libc::msghdr {
    // SAFETY: all zeros is a valid, empty `msghdr`.
    let mut message: libc::msghdr = unsafe { zeroed() };
    message.msg_iov = bytes;
    message.msg_iovlen = 1;
    message.msg_control = (&raw mut *control).cast();
    // SAFETY: computes a size, and touches no memory.
    message.msg_controllen = unsafe { libc::CMSG_SPACE(FD_BYTES) } as _;
    message
}

/// Send `bytes`, which must not be empty, with `fd` attached. Returns how many
/// bytes went; `fd` went with the first.
pub(super) fn send(stream: &UnixStream, bytes: &[u8], fd: BorrowedFd<'_>) -> io::Result<usize> {
    let mut bytes = libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = Control { bytes: [0; 64] };
    let message = message(&mut bytes, &mut control);
    // SAFETY: `message` points at `control`, which is aligned for a header and
    // has room for one descriptor after it. `sendmsg` only reads what
    // `message` points at, all live for the call.
    let sent = unsafe {
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(FD_BYTES) as _;
        libc::CMSG_DATA(header)
            .cast::<RawFd>()
            .write_unaligned(fd.as_raw_fd());
        libc::sendmsg(stream.as_raw_fd(), &raw const message, 0)
    };
    usize::try_from(sent).map_err(|_| io::Error::last_os_error())
}

/// Read into `bytes`, with the socket attached to them, if any. One read never
/// returns bytes that two sockets came with.
pub(crate) fn receive(
    stream: &UnixStream,
    bytes: &mut [u8],
) -> io::Result<(usize, Option<UnixStream>)> {
    let mut bytes = libc::iovec {
        iov_base: bytes.as_mut_ptr().cast(),
        iov_len: bytes.len(),
    };
    let mut control = Control { bytes: [0; 64] };
    let mut message = message(&mut bytes, &mut control);
    // Without the padding after it, which has room for a second descriptor
    // that nothing would close.
    // SAFETY: computes a size, and touches no memory.
    message.msg_controllen = unsafe { libc::CMSG_LEN(FD_BYTES) } as _;
    // SAFETY: `message` points at live buffers of the lengths it gives.
    let count = unsafe { libc::recvmsg(stream.as_raw_fd(), &raw mut message, 0) };
    let count = usize::try_from(count).map_err(|_| io::Error::last_os_error())?;
    // SAFETY: `recvmsg` left `message` describing the control messages it
    // wrote. One of this type and length holds a descriptor that is now this
    // process's, and nothing else owns it.
    let socket = unsafe {
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        (!header.is_null()
            && (*header).cmsg_level == libc::SOL_SOCKET
            && (*header).cmsg_type == libc::SCM_RIGHTS
            && (*header).cmsg_len as usize == libc::CMSG_LEN(FD_BYTES) as usize)
            .then(|| {
                UnixStream::from_raw_fd(libc::CMSG_DATA(header).cast::<RawFd>().read_unaligned())
            })
    };
    Ok((count, socket))
}
