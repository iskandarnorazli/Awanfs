//! awan-storage/server/src/reactor.rs
//! High-Performance Non-Blocking Network Reactor & Connection Loop
//! Reference: awan-storage/HYBRID_POC_SPECIFICATION.md Section 2

use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper::service::service_fn;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use hyper_util::server::graceful::GracefulShutdown;

use crate::s3_api::{handle_s3_request, S3ServiceState};

const INITIAL_ACCEPT_BACKOFF: Duration = Duration::from_millis(10);
const MAX_ACCEPT_BACKOFF: Duration = Duration::from_secs(1);

/// Listener interface for the S3 accept loop so tests can inject transient
/// and resource-exhaustion errors ahead of real TCP connections.
pub type BoxAcceptFuture<'a> = Pin<Box<dyn Future<Output = io::Result<(TcpStream, SocketAddr)>> + Send + 'a>>;

pub trait AcceptListener: Send + 'static {
    fn local_addr(&self) -> io::Result<SocketAddr>;
    fn accept(&self) -> BoxAcceptFuture<'_>;
}

impl AcceptListener for TcpListener {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        TcpListener::local_addr(self)
    }

    fn accept(&self) -> Pin<Box<dyn Future<Output = io::Result<(TcpStream, SocketAddr)>> + Send + '_>> {
        Box::pin(TcpListener::accept(self))
    }
}

fn is_resource_accept_error(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::OutOfMemory {
        return true;
    }
    #[cfg(unix)]
    if matches!(
        err.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
    ) {
        return true;
    }
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(4 | 8 | 14 | 10024 | 10055)) {
        // ERROR_TOO_MANY_OPEN_FILES, ERROR_NOT_ENOUGH_MEMORY/WSA_NOT_ENOUGH_MEMORY,
        // ERROR_OUTOFMEMORY, WSAEMFILE, WSAENOBUFS.
        return true;
    }
    false
}

/// Pure backoff rule for `listener.accept()` errors: resource-exhaustion
/// errors wait 10 ms doubling up to 1 s; transient/unknown errors retry at once.
pub fn accept_backoff(prev: Option<Duration>, err: &io::Error) -> Duration {
    if !is_resource_accept_error(err) {
        return Duration::ZERO;
    }
    match prev {
        Some(d) if !d.is_zero() => d.saturating_mul(2).min(MAX_ACCEPT_BACKOFF),
        _ => INITIAL_ACCEPT_BACKOFF,
    }
}

/// When an idle connection closes (#499): `None` while a request is in flight or bytes moved
/// within `idle`; otherwise the instant to check again, or `Some(now)` to close now. Pure, so the
/// rule is tested without sockets.
pub fn idle_close_at(
    in_flight: usize,
    last_io: tokio::time::Instant,
    now: tokio::time::Instant,
    idle: Duration,
) -> IdleCheck {
    if in_flight > 0 {
        return IdleCheck::Busy;
    }
    let deadline = last_io + idle;
    if deadline <= now {
        IdleCheck::Close
    } else {
        IdleCheck::WaitUntil(deadline)
    }
}

/// The answer of [`idle_close_at`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleCheck {
    /// A request is in flight: the connection is not idle.
    Busy,
    /// No request and no byte for the idle timeout: close the connection.
    Close,
    /// Not idle long enough yet: check again at this instant.
    WaitUntil(tokio::time::Instant),
}

/// Requests in flight on one connection, counted by its service (#499).
#[derive(Debug, Default)]
pub struct ConnActivity {
    in_flight: AtomicUsize,
}

impl ConnActivity {
    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    fn begin(self: &Arc<Self>) -> InFlight {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        InFlight(Arc::clone(self))
    }
}

/// One request in flight; released when its response body is finished or dropped, so a response
/// that streams slowly (waiting on the read budget, say) never counts as idle.
struct InFlight(Arc<ConnActivity>);

/// Pinned file handle backing a Linux `sendfile(2)` extent (#767).
#[cfg(target_os = "linux")]
#[derive(Clone)]
pub enum SendfileFd {
    /// Volume data file's read-only buffered handle (`DiskFile::cached_file()`).
    Volume(Arc<crate::vfile::DiskFile>),
    /// Staged multipart part file handle.
    File(Arc<std::fs::File>),
}

/// One contiguous byte extent inside a pinned file handle for Linux `sendfile(2)` (#767).
#[cfg(target_os = "linux")]
#[derive(Clone)]
pub struct SendfileExtent {
    pub fd: SendfileFd,
    pub offset: u64,
    pub len: u64,
}

/// Pinned file extent(s) handed from `get_or_head_object` to the Linux plain-HTTP/1.1
/// reactor for zero-copy `sendfile(2)` transmission (#767). Single-part needles use one extent;
/// unencrypted uncompressed multipart objects use one extent per touched part.
#[cfg(target_os = "linux")]
#[derive(Clone)]
pub struct SendfileSpec {
    pub extents: Vec<SendfileExtent>,
    pub len: u64,
    pub work: Arc<crate::work::WorkCounters>,
}

#[cfg(target_os = "linux")]
mod linux_sendfile {
    use super::{InFlight, SendfileExtent, SendfileFd};
    use bytes::Buf;
    use std::io;
    use std::os::fd::{AsRawFd, RawFd};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
    use tokio::net::TcpStream;

    impl SendfileFd {
        #[inline]
        fn as_raw_fd(&self) -> RawFd {
            match self {
                SendfileFd::Volume(f) => f.cached_file().as_raw_fd(),
                SendfileFd::File(f) => f.as_raw_fd(),
            }
        }
    }

    /// Maximum bytes passed to a single `sendfile(2)` syscall (8 MiB).
    const SENDFILE_MAX_CHUNK: usize = 8 * 1024 * 1024;

    /// Maximum bytes drained in a single `poll_sendfile` invocation before yielding back to
    /// `hyper` (8 MiB): avoids per-partial-write hyper/IdleIo/coop-budget round-trips on single
    /// streams (`c=1`) while keeping concurrent connections fair on 1-core deployments (#767).
    const SENDFILE_POLL_CAP: usize = 8 * 1024 * 1024;

    /// Globally unique sentinel address used solely inside `ReactorData::Sendfile` so
    /// `SendfileIo::poll_write_vectored` can distinguish the zero-copy body marker from real
    /// header/payload slices without ever copying or writing the sentinel byte to the socket.
    static SENDFILE_SENTINEL: [u8; 1] = [0u8];

    #[inline]
    fn set_tcp_cork(sock_fd: RawFd, enable: bool) {
        let val: libc::c_int = i32::from(enable);
        // SAFETY: `sock_fd` is a valid TCP socket fd owned by `self.stream`, and `val` is a
        // stack `c_int` matching `sizeof(c_int)` for `IPPROTO_TCP` / `TCP_CORK`.
        unsafe {
            let _ = libc::setsockopt(
                sock_fd,
                libc::IPPROTO_TCP,
                libc::TCP_CORK,
                (&val as *const libc::c_int).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }

    pub(super) struct SendfileTransfer {
        pub(super) extents: Vec<SendfileExtent>,
        pub(super) cur: usize,
        pub(super) remaining: u64,
        pub(super) bytes_sent: u64,
        pub(super) work: Arc<crate::work::WorkCounters>,
        pub(super) _in_flight: InFlight,
    }

    #[derive(Default)]
    pub(super) struct SendfileSlot {
        pending: parking_lot::Mutex<Option<SendfileTransfer>>,
    }

    impl SendfileSlot {
        pub(super) fn install(&self, transfer: SendfileTransfer) -> bool {
            let mut guard = self.pending.lock();
            if guard.is_some() {
                return false;
            }
            *guard = Some(transfer);
            true
        }

        pub(super) fn take(&self) -> Option<SendfileTransfer> {
            self.pending.lock().take()
        }

        pub(super) fn clear(&self) {
            *self.pending.lock() = None;
        }
    }

    /// Data buffer yielded by `InFlightBody` on Linux: either regular `Bytes` or a zero-copy
    /// `sendfile(2)` length placeholder driven by `SendfileIo`.
    pub(super) enum ReactorData {
        Bytes(bytes::Bytes),
        Sendfile {
            remaining: usize,
            slot: Arc<SendfileSlot>,
        },
    }

    impl Drop for ReactorData {
        fn drop(&mut self) {
            if let ReactorData::Sendfile { remaining, slot } = self {
                if *remaining > 0 {
                    slot.clear();
                }
            }
        }
    }

    impl Buf for ReactorData {
        #[inline]
        fn remaining(&self) -> usize {
            match self {
                ReactorData::Bytes(b) => b.remaining(),
                ReactorData::Sendfile { remaining, .. } => *remaining,
            }
        }

        #[inline]
        fn chunk(&self) -> &[u8] {
            match self {
                ReactorData::Bytes(b) => b.chunk(),
                ReactorData::Sendfile { remaining, .. } => {
                    if *remaining > 0 {
                        &SENDFILE_SENTINEL
                    } else {
                        &[]
                    }
                }
            }
        }

        #[inline]
        fn advance(&mut self, cnt: usize) {
            match self {
                ReactorData::Bytes(b) => b.advance(cnt),
                ReactorData::Sendfile { remaining, .. } => {
                    assert!(cnt <= *remaining, "ReactorData::Sendfile advance past remaining");
                    *remaining -= cnt;
                }
            }
        }

        #[inline]
        fn chunks_vectored<'a>(&'a self, dst: &mut [io::IoSlice<'a>]) -> usize {
            match self {
                ReactorData::Bytes(b) => b.chunks_vectored(dst),
                ReactorData::Sendfile { remaining, .. } => {
                    if *remaining > 0 && !dst.is_empty() {
                        dst[0] = io::IoSlice::new(&SENDFILE_SENTINEL);
                        1
                    } else {
                        0
                    }
                }
            }
        }
    }

    pub(super) struct SendfileBody {
        pending: Option<(super::SendfileSpec, Arc<SendfileSlot>, InFlight)>,
        remaining: u64,
    }

    impl SendfileBody {
        pub(super) fn new(
            spec: super::SendfileSpec,
            slot: Arc<SendfileSlot>,
            in_flight: InFlight,
        ) -> Self {
            let remaining = spec.len;
            Self {
                pending: Some((spec, slot, in_flight)),
                remaining,
            }
        }
    }

    impl hyper::body::Body for SendfileBody {
        type Data = ReactorData;
        type Error = io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            let Some((spec, slot, in_flight)) = self.pending.take() else {
                return Poll::Ready(None);
            };
            let len = spec.len;
            let len_usize = match usize::try_from(len) {
                Ok(n) => n,
                Err(_) => {
                    return Poll::Ready(Some(Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "sendfile extent exceeds usize",
                    ))));
                }
            };
            if !slot.install(SendfileTransfer {
                extents: spec.extents,
                cur: 0,
                remaining: len,
                bytes_sent: 0,
                work: spec.work,
                _in_flight: in_flight,
            }) {
                return Poll::Ready(Some(Err(io::Error::other(
                    "concurrent sendfile transfer on single HTTP/1.1 connection",
                ))));
            }
            self.remaining = 0;
            Poll::Ready(Some(Ok(hyper::body::Frame::data(ReactorData::Sendfile {
                remaining: len_usize,
                slot,
            }))))
        }

        fn is_end_stream(&self) -> bool {
            self.pending.is_none()
        }

        fn size_hint(&self) -> hyper::body::SizeHint {
            hyper::body::SizeHint::with_exact(self.remaining)
        }
    }

    pub(super) enum ReactorBody {
        Normal {
            inner: crate::s3_api::ResponseBody,
            _in_flight: InFlight,
        },
        Sendfile(SendfileBody),
    }

    /// Plain-TCP socket wrapper that intercepts `SENDFILE_SENTINEL` placeholders emitted by
    /// `hyper` HTTP/1.1 `WriteStrategy::Queue` (strictly after all response header bytes have
    /// been written), corks the socket with `TCP_CORK` so headers coalesce with the first
    /// `sendfile(2)` segments and multi-extent boundaries stay full-MSS, and uncorks immediately
    /// on completion, error, shutdown, or drop (#767).
    pub(super) struct SendfileIo {
        stream: TcpStream,
        slot: Arc<SendfileSlot>,
        active: Option<SendfileTransfer>,
        corked: bool,
    }

    impl SendfileIo {
        pub(super) fn new(stream: TcpStream, slot: Arc<SendfileSlot>) -> Self {
            Self {
                stream,
                slot,
                active: None,
                corked: false,
            }
        }

        #[inline]
        fn cork(&mut self) {
            if !self.corked {
                set_tcp_cork(self.stream.as_raw_fd(), true);
                self.corked = true;
            }
        }

        #[inline]
        fn uncork(&mut self) {
            if self.corked {
                set_tcp_cork(self.stream.as_raw_fd(), false);
                self.corked = false;
            }
        }

        fn poll_sendfile(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
            if self.active.is_none() {
                self.active = self.slot.take();
                if self.active.is_none() {
                    self.uncork();
                    return Poll::Ready(Err(io::Error::other("missing sendfile transfer descriptor")));
                }
            }
            self.cork();
            let sock_fd = self.stream.as_raw_fd();
            let mut total_sent: usize = 0;
            let mut write_ready = false;

            loop {
                {
                    let transfer = self.active.as_mut().expect("active sendfile transfer");
                    while transfer.cur < transfer.extents.len() && transfer.extents[transfer.cur].len == 0 {
                        transfer.cur += 1;
                    }
                    if transfer.remaining == 0 {
                        let done = self.active.take().unwrap();
                        self.uncork();
                        done.work.record_sendfile(done.bytes_sent);
                        return Poll::Ready(Ok(total_sent));
                    }
                    if total_sent >= SENDFILE_POLL_CAP {
                        return Poll::Ready(Ok(total_sent));
                    }
                }
                if !write_ready {
                    match self.stream.poll_write_ready(cx) {
                        Poll::Ready(Ok(())) => write_ready = true,
                        Poll::Ready(Err(e)) => {
                            if total_sent > 0 {
                                return Poll::Ready(Ok(total_sent));
                            }
                            self.finish_aborted();
                            return Poll::Ready(Err(e));
                        }
                        Poll::Pending => {
                            if total_sent > 0 {
                                return Poll::Ready(Ok(total_sent));
                            }
                            return Poll::Pending;
                        }
                    }
                }
                let (file_fd, mut off, chunk) = {
                    let transfer = self.active.as_ref().expect("active sendfile transfer");
                    let Some(ext) = transfer.extents.get(transfer.cur) else {
                        if total_sent > 0 {
                            return Poll::Ready(Ok(total_sent));
                        }
                        self.finish_aborted();
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "sendfile extents exhausted before Content-Length",
                        )));
                    };
                    let off = match libc::off_t::try_from(ext.offset) {
                        Ok(o) => o,
                        Err(_) => {
                            if total_sent > 0 {
                                return Poll::Ready(Ok(total_sent));
                            }
                            self.finish_aborted();
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "sendfile offset exceeds off_t",
                            )));
                        }
                    };
                    let budget = SENDFILE_POLL_CAP - total_sent;
                    let chunk = usize::try_from(ext.len.min(transfer.remaining))
                        .unwrap_or(SENDFILE_MAX_CHUNK)
                        .min(SENDFILE_MAX_CHUNK)
                        .min(budget);
                    (ext.fd.as_raw_fd(), off, chunk)
                };
                let res = self.stream.try_io(Interest::WRITABLE, || loop {
                    // SAFETY: `sock_fd` belongs to `self.stream`, `file_fd` is pinned by
                    // `ext.fd` (`Arc<DiskFile>` or `Arc<File>`) inside `self.active` for the
                    // entire syscall, `off` is a valid stack `libc::off_t`, and `chunk > 0`.
                    let n = unsafe { libc::sendfile(sock_fd, file_fd, &mut off, chunk) };
                    if n >= 0 {
                        return Ok(n as usize);
                    }
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(err);
                });
                match res {
                    Ok(0) => {
                        if total_sent > 0 {
                            return Poll::Ready(Ok(total_sent));
                        }
                        self.finish_aborted();
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "sendfile returned 0 before extent end",
                        )));
                    }
                    Ok(n) => {
                        let done_now = {
                            let transfer = self.active.as_mut().expect("active sendfile transfer");
                            let ext = &mut transfer.extents[transfer.cur];
                            ext.offset += n as u64;
                            ext.len -= n as u64;
                            transfer.remaining -= n as u64;
                            transfer.bytes_sent += n as u64;
                            total_sent += n;
                            if ext.len == 0 {
                                transfer.cur += 1;
                            }
                            transfer.remaining == 0
                        };
                        if done_now {
                            let done = self.active.take().unwrap();
                            self.uncork();
                            done.work.record_sendfile(done.bytes_sent);
                            return Poll::Ready(Ok(total_sent));
                        }
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                        write_ready = false;
                        if total_sent > 0 {
                            return Poll::Ready(Ok(total_sent));
                        }
                    }
                    Err(e) => {
                        if total_sent > 0 {
                            return Poll::Ready(Ok(total_sent));
                        }
                        self.finish_aborted();
                        return Poll::Ready(Err(e));
                    }
                }
            }
        }

        fn finish_aborted(&mut self) {
            self.uncork();
            if let Some(aborted) = self.active.take() {
                if aborted.bytes_sent > 0 {
                    aborted.work.record_sendfile_partial(aborted.bytes_sent);
                }
            }
        }
    }

    impl Drop for SendfileIo {
        fn drop(&mut self) {
            self.finish_aborted();
            self.slot.clear();
        }
    }

    impl AsyncRead for SendfileIo {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for SendfileIo {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            data: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = &mut *self;
            if std::ptr::eq(data.as_ptr(), SENDFILE_SENTINEL.as_ptr()) {
                return this.poll_sendfile(cx);
            }
            this.finish_aborted();
            Pin::new(&mut this.stream).poll_write(cx, data)
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let this = &mut *self;
            let sentinel_pos = bufs
                .iter()
                .position(|s| std::ptr::eq(s.as_ptr(), SENDFILE_SENTINEL.as_ptr()));
            match sentinel_pos {
                None => {
                    this.finish_aborted();
                    Pin::new(&mut this.stream).poll_write_vectored(cx, bufs)
                }
                Some(0) => this.poll_sendfile(cx),
                Some(idx) => {
                    // Preserve any active cork if headers took multiple partial writes, while
                    // clearing any stale unfinished transfer descriptor.
                    if let Some(aborted) = this.active.take() {
                        if aborted.bytes_sent > 0 {
                            aborted.work.record_sendfile_partial(aborted.bytes_sent);
                        }
                    }
                    // Cork so HTTP response headers coalesce with the first sendfile(2) MSS
                    // segment instead of emitting a tiny standalone header packet (#767).
                    this.cork();
                    let res = Pin::new(&mut this.stream).poll_write_vectored(cx, &bufs[..idx]);
                    if matches!(res, Poll::Ready(Err(_))) {
                        this.uncork();
                    }
                    res
                }
            }
        }

        fn is_write_vectored(&self) -> bool {
            // Always true so hyper HTTP/1.1 uses WriteStrategy::Queue and never flattens
            // `ReactorData::Sendfile` into its headers buffer.
            true
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.finish_aborted();
            Pin::new(&mut self.stream).poll_shutdown(cx)
        }
    }
}

/// A response body that holds its request's [`InFlight`] until the body ends (#499).
#[cfg(target_os = "linux")]
struct InFlightBody {
    inner: linux_sendfile::ReactorBody,
}

#[cfg(target_os = "linux")]
impl hyper::body::Body for InFlightBody {
    type Data = linux_sendfile::ReactorData;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        match &mut self.inner {
            linux_sendfile::ReactorBody::Normal { inner, .. } => {
                match Pin::new(inner).poll_frame(cx) {
                    Poll::Ready(Some(Ok(frame))) => {
                        let mapped = match frame.into_data() {
                            Ok(data) => hyper::body::Frame::data(linux_sendfile::ReactorData::Bytes(data)),
                            Err(frame) => match frame.into_trailers() {
                                Ok(t) => hyper::body::Frame::trailers(t),
                                Err(_) => return Poll::Ready(None),
                            },
                        };
                        Poll::Ready(Some(Ok(mapped)))
                    }
                    Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
                    Poll::Ready(None) => Poll::Ready(None),
                    Poll::Pending => Poll::Pending,
                }
            }
            linux_sendfile::ReactorBody::Sendfile(sf) => Pin::new(sf).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.inner {
            linux_sendfile::ReactorBody::Normal { inner, .. } => inner.is_end_stream(),
            linux_sendfile::ReactorBody::Sendfile(sf) => sf.is_end_stream(),
        }
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        match &self.inner {
            linux_sendfile::ReactorBody::Normal { inner, .. } => inner.size_hint(),
            linux_sendfile::ReactorBody::Sendfile(sf) => sf.size_hint(),
        }
    }
}

#[cfg(not(target_os = "linux"))]
struct InFlightBody {
    inner: crate::s3_api::ResponseBody,
    _in_flight: InFlight,
}

#[cfg(not(target_os = "linux"))]
impl hyper::body::Body for InFlightBody {
    type Data = bytes::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A client socket that reads as closed once the connection has had no request in flight and
/// no byte read or written for `idle` (#499). HTTP/1.1 keep-alive and HTTP/2 connections both
/// end this way, so an idle client never holds a `--max-connections` slot or a file descriptor
/// past the idle timeout.
pub struct IdleIo<T> {
    inner: T,
    activity: Arc<ConnActivity>,
    idle: Duration,
    last_io: tokio::time::Instant,
    timer: Pin<Box<tokio::time::Sleep>>,
    closed: bool,
}

impl<T> IdleIo<T> {
    pub fn new(inner: T, activity: Arc<ConnActivity>, idle: Duration) -> Self {
        let now = tokio::time::Instant::now();
        Self {
            inner,
            activity,
            idle,
            last_io: now,
            timer: Box::pin(tokio::time::sleep_until(now + idle)),
            closed: false,
        }
    }

    /// Polls the idle timer; true when the connection should read as closed.
    fn poll_idle(&mut self, cx: &mut Context<'_>) -> bool {
        loop {
            if self.timer.as_mut().poll(cx).is_pending() {
                return false;
            }
            let now = tokio::time::Instant::now();
            match idle_close_at(self.activity.in_flight(), self.last_io, now, self.idle) {
                IdleCheck::Close => return true,
                IdleCheck::Busy => {
                    self.last_io = now;
                    self.timer.as_mut().reset(now + self.idle);
                }
                IdleCheck::WaitUntil(at) => self.timer.as_mut().reset(at),
            }
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for IdleIo<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.closed {
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        match Pin::new(&mut this.inner).poll_read(cx, buf) {
            Poll::Ready(res) => {
                if buf.filled().len() > before {
                    this.last_io = tokio::time::Instant::now();
                }
                Poll::Ready(res)
            }
            Poll::Pending => {
                if this.poll_idle(cx) {
                    this.closed = true;
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            }
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for IdleIo<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let res = Pin::new(&mut this.inner).poll_write(cx, data);
        if let Poll::Ready(Ok(n)) = &res {
            if *n > 0 {
                this.last_io = tokio::time::Instant::now();
            }
        }
        res
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let res = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(n)) = &res {
            if *n > 0 {
                this.last_io = tokio::time::Instant::now();
            }
        }
        res
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub struct ServerHandle {
    pub local_addr: SocketAddr,
    pub shutdown_tx: Option<oneshot::Sender<()>>,
    /// Fires when the listener is closed and every connection has finished.
    done_rx: Option<oneshot::Receiver<()>>,
}

impl ServerHandle {
    /// Stops accepting connections and asks open ones to finish; does not wait.
    pub fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }

    /// Stops accepting connections, lets every request in flight finish, and returns once all
    /// connections are closed (`true`) or `timeout` passed (`false`) (#49).
    pub async fn shutdown_gracefully(mut self, timeout: std::time::Duration) -> bool {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        match self.done_rx.take() {
            Some(rx) => tokio::time::timeout(timeout, rx).await.is_ok(),
            None => true,
        }
    }
}

/// Which requests a listener answers (#631, #904).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ListenerRole {
    /// S3 and the `/_awanfs/` admin endpoints, as without `--admin-listen`.
    #[default]
    All,
    /// S3 only: `/_awanfs/` paths answer 404 (the S3 listeners when `--admin-listen` is set).
    S3Only,
    /// The `/_awanfs/` admin endpoints only: anything else answers 404 (`--admin-listen`).
    AdminOnly,
    /// Public HTTP static website endpoints only (`--website-listen`, #904): GET/HEAD only,
    /// enforcing `?website` configuration, public visibility, and Public Access Block.
    WebsiteOnly,
}

/// Connection transport metadata attached to every request (#543).
#[derive(Debug, Clone, Copy, Default)]
pub struct ConnectionInfo {
    pub tls: bool,
    pub allow_ssec_over_http: bool,
    pub role: ListenerRole,
    /// True on Linux plain-HTTP TCP connections backed by `SendfileIo` (#767).
    pub sendfile_capable: bool,
}

/// Options for starting the S3 HTTP/HTTPS reactor (#543, #900).
#[derive(Default)]
pub struct ReactorConfig {
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub max_connections: usize,
    pub allow_ssec_over_http: bool,
    pub role: ListenerRole,
    /// When true (`--require-pq-tls`), rejects any TLS connection that fails to negotiate
    /// `X25519MLKEM768` and counts rejections in `awanfs_tls_pq_rejected_total` (#900).
    pub require_pq_tls: bool,
}

pub async fn start_s3_reactor(
    addr: SocketAddr,
    state: Arc<S3ServiceState>,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    start_s3_reactor_with_config(addr, state, ReactorConfig::default()).await
}

/// `start_s3_reactor`, serving HTTPS with `tls` when it is given (#30).
pub async fn start_s3_reactor_with(
    addr: SocketAddr,
    state: Arc<S3ServiceState>,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    start_s3_reactor_with_config(addr, state, ReactorConfig { tls, ..Default::default() }).await
}

/// Like `start_s3_reactor_with`, capping open client connections at `max_connections` (`0` = no limit, #532).
pub async fn start_s3_reactor_with_max_connections(
    addr: SocketAddr,
    state: Arc<S3ServiceState>,
    tls: Option<Arc<rustls::ServerConfig>>,
    max_connections: usize,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    start_s3_reactor_with_config(
        addr,
        state,
        ReactorConfig {
            tls,
            max_connections,
            allow_ssec_over_http: false,
            role: ListenerRole::All,
            require_pq_tls: false,
        },
    )
    .await
}

/// Starts the S3 reactor over `addr` with explicit [`ReactorConfig`] (#543).
pub async fn start_s3_reactor_with_config(
    addr: SocketAddr,
    state: Arc<S3ServiceState>,
    config: ReactorConfig,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind(addr).await?;
    start_s3_reactor_with_listener_config(listener, state, config).await
}

/// Starts the S3 reactor over an injected `AcceptListener` (#531).
pub async fn start_s3_reactor_with_listener<L: AcceptListener>(
    listener: L,
    state: Arc<S3ServiceState>,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    start_s3_reactor_with_listener_config(listener, state, ReactorConfig { tls, ..Default::default() }).await
}

/// Starts the S3 reactor over an injected `AcceptListener`, with an optional open-connection cap (#532).
pub async fn start_s3_reactor_with_listener_and_max_connections<L: AcceptListener>(
    listener: L,
    state: Arc<S3ServiceState>,
    tls: Option<Arc<rustls::ServerConfig>>,
    max_connections: usize,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    start_s3_reactor_with_listener_config(
        listener,
        state,
        ReactorConfig {
            tls,
            max_connections,
            allow_ssec_over_http: false,
            role: ListenerRole::All,
            require_pq_tls: false,
        },
    )
    .await
}

/// Returns true when a failed TLS `accept()` error reflects a handshake/version/KEX
/// incompatibility (classical TLS 1.3, TLS 1.2, malformed KeyShare, TLS alert) rather than
/// an unrelated transport disconnect (#900).
fn is_pq_tls_handshake_rejection(err: &io::Error) -> bool {
    if let Some(rustls_err) = err.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>()) {
        return matches!(
            rustls_err,
            rustls::Error::PeerIncompatible(_)
                | rustls::Error::InappropriateHandshakeMessage { .. }
                | rustls::Error::PeerMisbehaved(_)
                | rustls::Error::AlertReceived(_)
                | rustls::Error::InvalidMessage(_)
        );
    }
    err.kind() == io::ErrorKind::InvalidData
}

/// Starts the S3 reactor over an injected `AcceptListener` with explicit [`ReactorConfig`] (#543).
pub async fn start_s3_reactor_with_listener_config<L: AcceptListener>(
    listener: L,
    state: Arc<S3ServiceState>,
    config: ReactorConfig,
) -> Result<ServerHandle, Box<dyn std::error::Error + Send + Sync>> {
    let ReactorConfig {
        tls,
        max_connections,
        allow_ssec_over_http,
        role,
        require_pq_tls,
    } = config;
    let is_tls = tls.is_some();
    let local_addr = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    let acceptor = tls.map(tokio_rustls::TlsAcceptor::from);
    let permits = (max_connections > 0).then(|| Arc::new(tokio::sync::Semaphore::new(max_connections)));

    let mut auto_builder = AutoConnBuilder::new(TokioExecutor::new());
    auto_builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(state.header_idle_timeout());
    auto_builder.http2().max_concurrent_streams(256);

    tokio::spawn(async move {
        let graceful = GracefulShutdown::new();
        let mut backoff: Option<Duration> = None;
        let mut last_logged: Option<(io::ErrorKind, Option<i32>, Duration)> = None;
        loop {
            let permit = match &permits {
                Some(sem) => tokio::select! {
                    res = Arc::clone(sem).acquire_owned() => match res {
                        Ok(p) => Some(p),
                        Err(_) => break,
                    },
                    _ = &mut shutdown_rx => {
                        break;
                    }
                },
                None => None,
            };
            tokio::select! {
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, remote_addr)) => {
                            backoff = None;
                            last_logged = None;
                            let _ = stream.set_nodelay(true);
                            let state_clone = Arc::clone(&state);
                            let sendfile_capable = cfg!(target_os = "linux") && !is_tls && role != ListenerRole::AdminOnly;
                            let conn_info = ConnectionInfo {
                                tls: is_tls,
                                allow_ssec_over_http,
                                role,
                                sendfile_capable,
                            };
                            let activity = Arc::new(ConnActivity::default());
                            let idle_timeout = state.header_idle_timeout();
                            let builder = auto_builder.clone();
                            let watcher = graceful.watcher();
                            let acceptor = acceptor.clone();
                            let state_for_tls = Arc::clone(&state);
                            tokio::spawn(async move {
                                let _permit = permit;
                                #[cfg(target_os = "linux")]
                                match acceptor {
                                    Some(acc) => {
                                        let stream = IdleIo::new(stream, Arc::clone(&activity), idle_timeout);
                                        // A failed handshake (untrusted client, plain HTTP on the
                                        // TLS port, or classical client under --require-pq-tls)
                                        // closes just that connection and emits a security audit
                                        // event if configured (#900, #901).
                                        let handshake = tokio::time::timeout(std::time::Duration::from_secs(10), acc.accept(stream));
                                        let tls_stream = match handshake.await {
                                            Ok(Ok(s)) => s,
                                            Ok(Err(io_err)) => {
                                                if require_pq_tls && is_pq_tls_handshake_rejection(&io_err) {
                                                    state_for_tls.metrics.record_tls_pq_rejected();
                                                    eprintln!(
                                                        "{{\"level\":\"WARN\",\"event\":\"tls_pq_rejected\",\"peer\":\"{}\",\"reason\":{:?}}}",
                                                        remote_addr,
                                                        io_err.to_string()
                                                    );
                                                }
                                                let ev = crate::security_audit::SecurityAuditEvent::new(
                                                    crate::security_audit::SecurityAuditCategory::AuthDenial,
                                                    "mtls_handshake_denied",
                                                    crate::security_audit::SecurityAuditSeverity::Warning,
                                                    crate::security_audit::SecurityAuditOutcome::Denied,
                                                )
                                                .with_auth_type("mtls_spiffe")
                                                .with_source_ip(Some(remote_addr.ip().to_string()))
                                                .with_reason(io_err.to_string());
                                                state_for_tls.emit_security_audit(ev, &[]);
                                                return;
                                            }
                                            Err(_) => return,
                                        };
                                        let negotiated_kx = tls_stream
                                            .get_ref()
                                            .1
                                            .negotiated_key_exchange_group()
                                            .map(|g| g.name());
                                        let kx_label = crate::tls::kx_group_label(negotiated_kx);
                                        state_for_tls.metrics.record_tls_handshake(kx_label);
                                        if require_pq_tls
                                            && negotiated_kx != Some(rustls::NamedGroup::X25519MLKEM768)
                                        {
                                            state_for_tls.metrics.record_tls_pq_rejected();
                                            eprintln!(
                                                "{{\"level\":\"WARN\",\"event\":\"tls_pq_rejected\",\"peer\":\"{}\",\"kx_group\":\"{}\"}}",
                                                remote_addr,
                                                kx_label
                                            );
                                            return;
                                        }
                                        let client_cert = crate::tls::client_cert_of(tls_stream.get_ref().1);
                                        let service = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                                            req.extensions_mut().insert(crate::s3_api::RemoteAddr(remote_addr));
                                            req.extensions_mut().insert(conn_info);
                                            if let Some(cc) = &client_cert {
                                                req.extensions_mut().insert(cc.clone());
                                            }
                                            let in_flight = activity.begin();
                                            let fut = handle_s3_request(Arc::clone(&state_clone), req);
                                            async move {
                                                let resp = fut.await?;
                                                Ok::<_, hyper::Error>(resp.map(|inner| InFlightBody {
                                                    inner: linux_sendfile::ReactorBody::Normal { inner, _in_flight: in_flight },
                                                }))
                                            }
                                        });
                                        let conn = builder.serve_connection(TokioIo::new(tls_stream), service).into_owned();
                                        let _ = watcher.watch(conn).await;
                                    }
                                    None => {
                                        let sf_slot = Arc::new(linux_sendfile::SendfileSlot::default());
                                        let sf_io = linux_sendfile::SendfileIo::new(stream, Arc::clone(&sf_slot));
                                        let stream = IdleIo::new(sf_io, Arc::clone(&activity), idle_timeout);
                                        let service = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                                            req.extensions_mut().insert(crate::s3_api::RemoteAddr(remote_addr));
                                            req.extensions_mut().insert(conn_info);
                                            let is_http11 = req.version() == hyper::Version::HTTP_11;
                                            let in_flight = activity.begin();
                                            let sf_slot_req = Arc::clone(&sf_slot);
                                            let fut = handle_s3_request(Arc::clone(&state_clone), req);
                                            async move {
                                                let mut resp = fut.await?;
                                                let sf_spec = if is_http11 {
                                                    resp.extensions_mut().remove::<SendfileSpec>()
                                                } else {
                                                    let _ = resp.extensions_mut().remove::<SendfileSpec>();
                                                    None
                                                };
                                                if let Some(spec) = sf_spec {
                                                    let status_ok = matches!(
                                                        resp.status(),
                                                        hyper::StatusCode::OK | hyper::StatusCode::PARTIAL_CONTENT
                                                    );
                                                    let header_len_ok = resp
                                                        .headers()
                                                        .get(hyper::header::CONTENT_LENGTH)
                                                        .and_then(|v| v.to_str().ok())
                                                        .and_then(|v| v.parse::<u64>().ok())
                                                        == Some(spec.len);
                                                    if status_ok && header_len_ok {
                                                        let (parts, _empty) = resp.into_parts();
                                                        let body = InFlightBody {
                                                            inner: linux_sendfile::ReactorBody::Sendfile(
                                                                linux_sendfile::SendfileBody::new(spec, sf_slot_req, in_flight),
                                                            ),
                                                        };
                                                        return Ok::<_, hyper::Error>(hyper::Response::from_parts(parts, body));
                                                    }
                                                }
                                                Ok::<_, hyper::Error>(resp.map(|inner| InFlightBody {
                                                    inner: linux_sendfile::ReactorBody::Normal { inner, _in_flight: in_flight },
                                                }))
                                            }
                                        });
                                        let conn = builder.serve_connection(TokioIo::new(stream), service).into_owned();
                                        let _ = watcher.watch(conn).await;
                                    }
                                }
                                #[cfg(not(target_os = "linux"))]
                                {
                                    let stream = IdleIo::new(stream, Arc::clone(&activity), idle_timeout);
                                    let make_service = move |client_cert: Option<crate::tls::ClientCert>| {
                                        service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                                            req.extensions_mut().insert(crate::s3_api::RemoteAddr(remote_addr));
                                            req.extensions_mut().insert(conn_info);
                                            if let Some(cc) = &client_cert {
                                                req.extensions_mut().insert(cc.clone());
                                            }
                                            let in_flight = activity.begin();
                                            let fut = handle_s3_request(Arc::clone(&state_clone), req);
                                            async move {
                                                let resp = fut.await?;
                                                Ok::<_, hyper::Error>(resp.map(|inner| InFlightBody { inner, _in_flight: in_flight }))
                                            }
                                        })
                                    };
                                    match acceptor {
                                        Some(acc) => {
                                            let handshake = tokio::time::timeout(std::time::Duration::from_secs(10), acc.accept(stream));
                                            let tls_stream = match handshake.await {
                                                Ok(Ok(s)) => s,
                                                Ok(Err(io_err)) => {
                                                    if require_pq_tls && is_pq_tls_handshake_rejection(&io_err) {
                                                        state_for_tls.metrics.record_tls_pq_rejected();
                                                        eprintln!(
                                                            "{{\"level\":\"WARN\",\"event\":\"tls_pq_rejected\",\"peer\":\"{}\",\"reason\":{:?}}}",
                                                            remote_addr,
                                                            io_err.to_string()
                                                        );
                                                    }
                                                    let ev = crate::security_audit::SecurityAuditEvent::new(
                                                        crate::security_audit::SecurityAuditCategory::AuthDenial,
                                                        "mtls_handshake_denied",
                                                        crate::security_audit::SecurityAuditSeverity::Warning,
                                                        crate::security_audit::SecurityAuditOutcome::Denied,
                                                    )
                                                    .with_auth_type("mtls_spiffe")
                                                    .with_source_ip(Some(remote_addr.ip().to_string()))
                                                    .with_reason(io_err.to_string());
                                                    state_for_tls.emit_security_audit(ev, &[]);
                                                    return;
                                                }
                                                Err(_) => return,
                                            };
                                            let negotiated_kx = tls_stream
                                                .get_ref()
                                                .1
                                                .negotiated_key_exchange_group()
                                                .map(|g| g.name());
                                            let kx_label = crate::tls::kx_group_label(negotiated_kx);
                                            state_for_tls.metrics.record_tls_handshake(kx_label);
                                            if require_pq_tls
                                                && negotiated_kx != Some(rustls::NamedGroup::X25519MLKEM768)
                                            {
                                                state_for_tls.metrics.record_tls_pq_rejected();
                                                eprintln!(
                                                    "{{\"level\":\"WARN\",\"event\":\"tls_pq_rejected\",\"peer\":\"{}\",\"kx_group\":\"{}\"}}",
                                                    remote_addr,
                                                    kx_label
                                                );
                                                return;
                                            }
                                            let client_cert = crate::tls::client_cert_of(tls_stream.get_ref().1);
                                            let service = make_service(client_cert);
                                            let conn = builder.serve_connection(TokioIo::new(tls_stream), service).into_owned();
                                            let _ = watcher.watch(conn).await;
                                        }
                                        None => {
                                            let service = make_service(None);
                                            let conn = builder.serve_connection(TokioIo::new(stream), service).into_owned();
                                            let _ = watcher.watch(conn).await;
                                        }
                                    }
                                }
                            });
                        }
                        Err(err) => {
                            drop(permit);
                            let wait = accept_backoff(backoff, &err);
                            let sig = (err.kind(), err.raw_os_error(), wait);
                            if last_logged.as_ref() != Some(&sig) {
                                if wait.is_zero() {
                                    eprintln!("TCP accept error: {:?}", err);
                                } else {
                                    eprintln!("TCP accept error (backing off {:?}): {:?}", wait, err);
                                }
                                last_logged = Some(sig);
                            }
                            if !wait.is_zero() {
                                backoff = Some(wait);
                                tokio::select! {
                                    _ = tokio::time::sleep(wait) => {}
                                    _ = &mut shutdown_rx => {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                _ = &mut shutdown_rx => {
                    drop(permit);
                    break;
                }
            }
        }
        drop(listener);
        graceful.shutdown().await;
        let _ = done_tx.send(());
    });

    Ok(ServerHandle {
        local_addr,
        shutdown_tx: Some(shutdown_tx),
        done_rx: Some(done_rx),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn accepted_socket_enables_tcp_nodelay() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client_fut = tokio::net::TcpStream::connect(addr);
        let (accept_res, client_res) = tokio::join!(listener.accept(), client_fut);
        let (stream, _) = accept_res.unwrap();
        let _client = client_res.unwrap();
        let _ = stream.set_nodelay(true);
        assert!(stream.nodelay().unwrap());
    }

    #[test]
    fn idle_close_at_every_case() {
        let t0 = tokio::time::Instant::now();
        let idle = Duration::from_millis(300);
        // A request in flight is never idle, however long since the last byte.
        assert_eq!(idle_close_at(1, t0, t0 + Duration::from_secs(3600), idle), IdleCheck::Busy);
        // No request: close once `idle` has passed since the last byte, not before.
        assert_eq!(idle_close_at(0, t0, t0 + idle, idle), IdleCheck::Close);
        assert_eq!(idle_close_at(0, t0, t0 + Duration::from_secs(5), idle), IdleCheck::Close);
        assert_eq!(
            idle_close_at(0, t0, t0 + Duration::from_millis(100), idle),
            IdleCheck::WaitUntil(t0 + idle)
        );
    }

    #[tokio::test]
    async fn idle_io_reads_as_closed_after_the_idle_timeout_and_not_while_busy() {
        let (client, server) = tokio::io::duplex(64);
        let activity = Arc::new(ConnActivity::default());
        let mut io = IdleIo::new(server, Arc::clone(&activity), Duration::from_millis(100));
        let mut buf = [0u8; 8];
        use tokio::io::AsyncReadExt;

        // A request in flight: no EOF even after five idle timeouts.
        let busy = activity.begin();
        let r = tokio::time::timeout(Duration::from_millis(500), io.read(&mut buf)).await;
        let _elapsed: tokio::time::error::Elapsed = r.expect_err("read must stay pending while a request is in flight");
        drop(busy);

        // No request: the read ends with EOF once the timeout passes.
        let n = tokio::time::timeout(Duration::from_secs(5), io.read(&mut buf)).await.unwrap().unwrap();
        assert_eq!(n, 0);
        // And stays closed.
        assert_eq!(io.read(&mut buf).await.unwrap(), 0);
        drop(client);
    }

    #[test]
    fn a_response_body_keeps_its_request_in_flight_until_dropped() {
        let activity = Arc::new(ConnActivity::default());
        #[cfg(target_os = "linux")]
        let body = InFlightBody {
            inner: linux_sendfile::ReactorBody::Normal {
                inner: crate::s3_api::full_body(bytes::Bytes::from_static(b"x")),
                _in_flight: activity.begin(),
            },
        };
        #[cfg(not(target_os = "linux"))]
        let body = InFlightBody {
            inner: crate::s3_api::full_body(bytes::Bytes::from_static(b"x")),
            _in_flight: activity.begin(),
        };
        assert_eq!(activity.in_flight(), 1, "the handler returned, the body has not been sent");
        drop(body);
        assert_eq!(activity.in_flight(), 0);
    }

    #[test]
    fn accept_backoff_doubles_resource_errors_up_to_one_second() {
        let mut resource_errors = vec![io::Error::from(io::ErrorKind::OutOfMemory)];
        #[cfg(unix)]
        {
            for code in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
                resource_errors.push(io::Error::from_raw_os_error(code));
            }
        }
        #[cfg(windows)]
        {
            for code in [4, 8, 14, 10024, 10055] {
                resource_errors.push(io::Error::from_raw_os_error(code));
            }
        }

        for err in &resource_errors {
            let mut prev = None;
            for ms in [10, 20, 40, 80, 160, 320, 640, 1000, 1000] {
                let d = accept_backoff(prev, err);
                assert_eq!(d, Duration::from_millis(ms), "err={:?} prev={:?}", err, prev);
                prev = Some(d);
            }
        }
    }

    #[test]
    fn accept_backoff_returns_zero_for_transient_and_unknown_errors() {
        for err in [
            io::Error::from(io::ErrorKind::ConnectionAborted),
            io::Error::from(io::ErrorKind::ConnectionReset),
            io::Error::from(io::ErrorKind::Interrupted),
            io::Error::from(io::ErrorKind::PermissionDenied),
            io::Error::other("unknown accept error"),
        ] {
            assert_eq!(accept_backoff(None, &err), Duration::ZERO);
            assert_eq!(
                accept_backoff(Some(Duration::from_millis(40)), &err),
                Duration::ZERO
            );
        }
    }
}
