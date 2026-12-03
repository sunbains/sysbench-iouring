//! C ABI for the real mysql-client-lib client (sql-rust protocol revision 2).
//! Transport callbacks yield to sysbench's coroutine on the same worker; this
//! crate creates no OS threads.
//!
//! - Results stream to the caller's sink as rows are read: nothing is
//!   materialized here, and each field is borrowed for its callback.
//! - Parameters are borrowed from the caller; string parameters go to the
//!   socket from its memory.
//! - Pipelined sends (`SEND_QUERY`, `SEND_EXECUTE`, `READ_REPLY`) use the
//!   client's pipeline, which lives as long as the connection. Replies are
//!   read in send order; each request is ordered after the one before it
//!   (`Order::BeforeContinue`), like classic pipelining, so a failure does not
//!   cancel the next one. `QUERY_STREAM` sends independent copies of a query
//!   with no ordering between them.
//! - Requests are batched until a reply is read unless the connection asked
//!   to send each one at once (`send_now`).
use std::alloc::{GlobalAlloc, Layout};
use std::collections::VecDeque;
use std::ffi::c_void;
use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::slice;

use mysql_client::protocol::{CLIENT_CONNECT_ATTRS, MYSQL_TYPE_DATE};
use mysql_client::rdma::{RdmaOptions, RdmaStream};
use mysql_client::{
    Client, Completion, Completions, ConnectOptions, Error, Order, Outcome, Pipeline,
    PreparedStatement, Request, RequestId, ResultStream, ServerError, SharedDuplex, Socket,
    Statement, Transport, ValueRef,
};

unsafe extern "C" {
    fn sb_mysql_v2_allocate(size: usize, alignment: usize) -> *mut u8;
    fn sb_mysql_v2_deallocate(pointer: *mut u8);
}

struct ArenaAllocator;
unsafe impl GlobalAlloc for ArenaAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { sb_mysql_v2_allocate(layout.size(), layout.align()) }
    }
    unsafe fn dealloc(&self, pointer: *mut u8, _: Layout) {
        unsafe { sb_mysql_v2_deallocate(pointer) }
    }
}
#[global_allocator]
static ALLOCATOR: ArenaAllocator = ArenaAllocator;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Bytes {
    data: *const u8,
    size: usize,
}
impl Bytes {
    fn borrowed(bytes: &[u8]) -> Self {
        Self {
            data: bytes.as_ptr(),
            size: bytes.len(),
        }
    }
    unsafe fn slice<'a>(self) -> &'a [u8] {
        if self.size == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(self.data, self.size) }
        }
    }
    unsafe fn text<'a>(self) -> mysql_client::Result<&'a str> {
        std::str::from_utf8(unsafe { self.slice() })
            .map_err(|_| Error::Protocol("SQL and connection options must be UTF-8"))
    }
}

/// A bounded text buffer on the stack, for values formatted as text.
struct Scratch<const N: usize> {
    bytes: [u8; N],
    used: usize,
}
impl<const N: usize> Scratch<N> {
    fn new() -> Self {
        Self {
            bytes: [0; N],
            used: 0,
        }
    }
    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.used]
    }
}
impl<const N: usize> std::fmt::Write for Scratch<N> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let take = text.len().min(N - self.used);
        self.bytes[self.used..self.used + take].copy_from_slice(&text.as_bytes()[..take]);
        self.used += take;
        Ok(())
    }
}

#[repr(C)]
pub struct FfiError {
    code: i32,
    fatal: u8,
    state: [u8; 6],
    message: *mut u8,
    message_capacity: usize,
}
impl FfiError {
    /// Marks success; the state and message are only written on an error.
    fn clear(&mut self) {
        self.code = 0;
    }
    fn set(&mut self, error: &Error) {
        self.code = 2027;
        self.fatal = 1;
        self.state = *b"HY000\0";
        if let Error::Server(server) = error {
            self.code = i32::from(server.code);
            self.fatal = u8::from(!matches!(server.code, 1205 | 1213));
            self.state[..5].copy_from_slice(server.state.as_str().as_bytes());
        } else if matches!(error, Error::Io(_)) {
            self.code = 2013;
        } else if matches!(error, Error::Tls(_)) {
            self.code = 2026;
        }
        if self.message.is_null() || self.message_capacity == 0 {
            return;
        }
        let mut message = Scratch::<1023>::new();
        if let Error::Server(server) = error {
            let _ = write!(message, "{}", server.message);
        } else {
            let _ = write!(message, "{error}");
        }
        let used = message.used.min(self.message_capacity - 1);
        // SAFETY: the caller's buffer holds `message_capacity` bytes.
        let target = unsafe { slice::from_raw_parts_mut(self.message, self.message_capacity) };
        target[..used].copy_from_slice(&message.as_bytes()[..used]);
        target[used] = 0;
    }
}

#[repr(C)]
pub struct Parameter {
    kind: u32,
    integer: i64,
    real: f64,
    bytes: Bytes,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Options {
    user: Bytes,
    password: Bytes,
    database: Bytes,
    max_packet_size: u32,
    tls_mode: u32,
    tls_verify_server_cert: u8,
    server_name: Bytes,
    tls_ca: Bytes,
    tls_cert: Bytes,
    tls_key: Bytes,
    pipeline_depth: u16,
    send_now: u8,
    transport: u8,
    rdma_peer: Bytes,
    rdma_local: Bytes,
    rdma_frame: u32,
    rdma_send_depth: u16,
    rdma_recv_depth: u16,
    connections_per_socket: u16,
    context: *mut c_void,
    read: unsafe extern "C" fn(*mut c_void, *mut u8, usize) -> isize,
    write: unsafe extern "C" fn(*mut c_void, *const u8, usize) -> isize,
    token: *mut c_void,
    wait_fd: unsafe extern "C" fn(i32, u32) -> i32,
    wait_poll: unsafe extern "C" fn(
        unsafe extern "C" fn(*mut c_void) -> i32,
        unsafe extern "C" fn(*mut c_void) -> i32,
        *mut c_void,
        i32,
    ) -> i32,
    park: unsafe extern "C" fn(*mut c_void),
    wake: unsafe extern "C" fn(*mut c_void),
}

/// The scheduler's waiting functions (the same for every connection):
/// every wait of a client that owns its transport goes through them, so the
/// runtime drives it (an io_uring poll, a worker-polled RDMA queue, a parked
/// coroutine) and no worker thread is ever held.
#[derive(Clone, Copy)]
struct Hooks {
    wait_fd: unsafe extern "C" fn(i32, u32) -> i32,
    wait_poll: unsafe extern "C" fn(
        unsafe extern "C" fn(*mut c_void) -> i32,
        unsafe extern "C" fn(*mut c_void) -> i32,
        *mut c_void,
        i32,
    ) -> i32,
    park: unsafe extern "C" fn(*mut c_void),
    wake: unsafe extern "C" fn(*mut c_void),
}
static HOOKS: std::sync::OnceLock<Hooks> = std::sync::OnceLock::new();

fn hooks() -> &'static Hooks {
    HOOKS.get().expect("waiting hooks are installed at the first connect")
}

fn wait_fd(fd: i32, events: i16) -> io::Result<()> {
    // SAFETY: the runtime's function, called on the connection's own stack.
    if unsafe { (hooks().wait_fd)(fd, events as u32) } < 0 {
        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "waiting on the socket failed"));
    }
    Ok(())
}

/// The bridge's own TCP socket (non-blocking), shared by the connections
/// multiplexed on it: a read or write that would block waits for readiness
/// through the runtime.
struct RuntimeTcp(std::net::TcpStream);

impl RuntimeTcp {
    /// Connects without blocking: the connect completes through the runtime.
    fn connect(peer: &str) -> io::Result<Self> {
        use std::os::fd::{AsRawFd, FromRawFd};
        let address: std::net::SocketAddr = std::net::ToSocketAddrs::to_socket_addrs(peer)?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address"))?;
        let (family, storage, length) = socket_address(&address);
        // SAFETY: plain socket calls on a descriptor this function owns.
        let fd = unsafe { libc::socket(family, libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fd is a fresh socket, owned by the stream from here on.
        let stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
        // SAFETY: the address outlives the call.
        if unsafe { libc::connect(fd, &storage as *const _ as *const libc::sockaddr, length) } != 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::EINPROGRESS) {
                return Err(error);
            }
            wait_fd(fd, libc::POLLOUT)?;
            if let Some(error) = stream.take_error()? {
                return Err(error);
            }
        }
        stream.set_nodelay(true)?;
        debug_assert_eq!(stream.as_raw_fd(), fd);
        Ok(Self(stream))
    }

    fn fd(&self) -> i32 {
        std::os::fd::AsRawFd::as_raw_fd(&self.0)
    }
}

fn socket_address(address: &std::net::SocketAddr) -> (i32, libc::sockaddr_storage, libc::socklen_t) {
    // SAFETY: zeroed storage is a valid sockaddr_storage.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    match address {
        std::net::SocketAddr::V4(v4) => {
            let raw = libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: v4.port().to_be(),
                sin_addr: libc::in_addr { s_addr: u32::from_ne_bytes(v4.ip().octets()) },
                sin_zero: [0; 8],
            };
            // SAFETY: sockaddr_in fits in sockaddr_storage.
            unsafe { std::ptr::write(&mut storage as *mut _ as *mut libc::sockaddr_in, raw) };
            (libc::AF_INET, storage, std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t)
        }
        std::net::SocketAddr::V6(v6) => {
            let raw = libc::sockaddr_in6 {
                sin6_family: libc::AF_INET6 as libc::sa_family_t,
                sin6_port: v6.port().to_be(),
                sin6_flowinfo: v6.flowinfo(),
                sin6_addr: libc::in6_addr { s6_addr: v6.ip().octets() },
                sin6_scope_id: v6.scope_id(),
            };
            // SAFETY: sockaddr_in6 fits in sockaddr_storage.
            unsafe { std::ptr::write(&mut storage as *mut _ as *mut libc::sockaddr_in6, raw) };
            (libc::AF_INET6, storage, std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t)
        }
    }
}

impl SharedDuplex for RuntimeTcp {
    fn read_shared(&self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            match (&self.0).read(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => wait_fd(self.fd(), libc::POLLIN)?,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                other => return other,
            }
        }
    }
    fn write_vectored_shared(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        loop {
            match (&self.0).write_vectored(bufs) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => wait_fd(self.fd(), libc::POLLOUT)?,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                other => return other,
            }
        }
    }
}

/// RDMA waits handed to the runtime: its worker polls the queue from its own
/// loop and sleeps on the completion channel only when it has nothing else.
struct RuntimeRdmaWait;

unsafe extern "C" fn rdma_ready_poll(context: *mut c_void) -> i32 {
    // SAFETY: the RdmaReady lives on the waiting connection's suspended stack.
    i32::from(unsafe { &*context.cast::<mysql_client::rdma::RdmaReady<'_>>() }.poll())
}
unsafe extern "C" fn rdma_ready_arm(context: *mut c_void) -> i32 {
    // SAFETY: as in rdma_ready_poll.
    i32::from(unsafe { &*context.cast::<mysql_client::rdma::RdmaReady<'_>>() }.arm())
}

impl mysql_client::rdma::RdmaWait for RuntimeRdmaWait {
    fn wait(&self, ready: &mysql_client::rdma::RdmaReady<'_>) -> io::Result<()> {
        let context = std::ptr::from_ref(ready).cast_mut().cast::<c_void>();
        // SAFETY: `ready` outlives the call, which returns once it is ready.
        unsafe { (hooks().wait_poll)(rdma_ready_poll, rdma_ready_arm, context, ready.fd().unwrap_or(-1)) };
        Ok(())
    }

    fn wait_readable(&self, fd: std::os::fd::RawFd) -> io::Result<()> {
        wait_fd(fd, libc::POLLIN)
    }
}

/// Parking a connection: its coroutine (or thread), through the runtime.
struct RuntimePark(*mut c_void);
// SAFETY: the token is the C++ connection's call object, which lives as long
// as the client and whose park/wake functions are thread-safe.
unsafe impl Send for RuntimePark {}
unsafe impl Sync for RuntimePark {}
impl mysql_client::Park for RuntimePark {
    fn park(&self) {
        // SAFETY: called by the connection itself.
        unsafe { (hooks().park)(self.0) };
    }
}

const RUNTIME_WAKER: std::task::RawWakerVTable = std::task::RawWakerVTable::new(
    |token| std::task::RawWaker::new(token, &RUNTIME_WAKER),
    // SAFETY (all): the token is the connection's call object (see RuntimePark).
    |token| unsafe { (hooks().wake)(token.cast_mut().cast()) },
    |token| unsafe { (hooks().wake)(token.cast_mut().cast()) },
    |_| {},
);

fn runtime_parker(token: *mut c_void) -> mysql_client::Parker {
    // SAFETY: the vtable's functions follow the RawWaker contract.
    let waker = unsafe { std::task::Waker::from_raw(std::task::RawWaker::new(token.cast_const().cast(), &RUNTIME_WAKER)) };
    mysql_client::Parker::new(std::sync::Arc::new(RuntimePark(token)), waker)
}

/// The connection's byte stream: sysbench's socket through the read/write
/// callbacks (TCP), the client's own TCP socket (shared by several
/// connections), or the client's own RDMA queue pair.
enum CallbackTransport {
    Callbacks(Options),
    Tcp(RuntimeTcp),
    Rdma(RdmaStream),
}
impl Read for CallbackTransport {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Callbacks(options) => {
                let count = unsafe { (options.read)(options.context, bytes.as_mut_ptr(), bytes.len()) };
                if count < 0 {
                    Err(io::Error::from_raw_os_error(5))
                } else {
                    Ok(count as usize)
                }
            }
            Self::Tcp(stream) => stream.read_shared(bytes),
            Self::Rdma(stream) => stream.read(bytes),
        }
    }
}
impl Write for CallbackTransport {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::Callbacks(options) => {
                let count = unsafe { (options.write)(options.context, bytes.as_ptr(), bytes.len()) };
                if count < 0 {
                    Err(io::Error::from_raw_os_error(5))
                } else {
                    Ok(count as usize)
                }
            }
            Self::Tcp(stream) => stream.write_vectored_shared(&[io::IoSlice::new(bytes)]),
            Self::Rdma(stream) => stream.write(bytes),
        }
    }
    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.write_vectored_shared(bufs),
            Self::Rdma(stream) => stream.write_vectored(bufs),
            Self::Callbacks(_) => {
                let first = bufs.iter().find(|buf| !buf.is_empty()).map_or(&[][..], |buf| &buf[..]);
                self.write(first)
            }
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Transport for CallbackTransport {
    fn transport_info(&self) -> mysql_client::TransportInfo {
        match self {
            Self::Callbacks(_) => mysql_client::TransportInfo::tcp(),
            Self::Tcp(_) => mysql_client::TransportInfo::tcp(),
            Self::Rdma(stream) => stream.transport_info(),
        }
    }
    fn shared_duplex(&self) -> Option<&dyn SharedDuplex> {
        match self {
            // sysbench's callbacks serve one coroutine at a time.
            Self::Callbacks(_) => None,
            Self::Tcp(stream) => Some(stream),
            Self::Rdma(stream) => stream.shared_duplex(),
        }
    }
}

// SAFETY: the callbacks variant (raw pointers into the C++ connection,
// which outlives its client) is only ever used by that connection, from the
// coroutine or thread running it: its shared_duplex() is None, so a socket
// over it carries one connection and never reads or writes from two threads.
// The variants that are shared, TcpStream and RdmaStream, are Send + Sync.
unsafe impl Send for CallbackTransport {}
unsafe impl Sync for CallbackTransport {}

/// Sockets connections share (--mysql-connections-per-socket): a connection
/// joins the first with room, or connects a new one. Touched only when
/// connections open; the table is allocated once.
struct SharedSocket {
    socket: Socket<CallbackTransport>,
    opened: u32,
}
const SHARED_SOCKETS: usize = 1024;
static SOCKETS: std::sync::Mutex<Vec<SharedSocket>> = std::sync::Mutex::new(Vec::new());
type MySql = Client<CallbackTransport>;

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct ResultInfo {
    columns: usize,
    rows: usize,
    affected_rows: u64,
    last_insert_id: u64,
    warnings: u16,
    status: u16,
}

#[repr(C)]
pub struct Column {
    name: Bytes,
    column_type: u8,
    flags: u16,
    charset: u16,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Sink {
    context: *mut c_void,
    columns: unsafe extern "C" fn(*mut c_void, usize),
    column: unsafe extern "C" fn(*mut c_void, Column),
    field: unsafe extern "C" fn(*mut c_void, Bytes, u8),
    row_end: unsafe extern "C" fn(*mut c_void),
    done: unsafe extern "C" fn(*mut c_void, ResultInfo),
}

#[repr(C)]
pub struct Command {
    operation: u32,
    client: *mut c_void,
    statement: *mut c_void,
    sql: Bytes,
    parameters: *const Parameter,
    parameter_count: usize,
    options: Options,
    sink: Sink,
    depth: u32,
    total: u64,
    pending: u32,
    granted_depth: u32,
    error: FfiError,
}

/// What became of a pipelined request.
struct Reply {
    id: u64,
    /// Its first failure: a server error, or `None` with `canceled`.
    failure: Option<ServerError>,
    canceled: bool,
    finished: bool,
}

/// The pipeline's completion handler. Replies to sends are kept in send
/// order until read; a stream only counts its completions.
struct Replies {
    replies: VecDeque<Reply>,
    streaming: bool,
    stream_finished: u64,
    stream_failure: Option<ServerError>,
}

impl Replies {
    /// The reply to request `id`. Ids are handed out in order and replies
    /// are kept in send order, so it sits `id - front id` from the front.
    fn reply_mut(&mut self, id: u64) -> Option<&mut Reply> {
        let front = self.replies.front()?.id;
        let index = id.checked_sub(front)? as usize;
        match self.replies.get(index) {
            Some(reply) if reply.id == id => self.replies.get_mut(index),
            _ => self.replies.iter_mut().find(|reply| reply.id == id),
        }
    }
}

impl Completions<CallbackTransport> for Replies {
    fn complete(&mut self, done: Completion<'_, CallbackTransport>) -> mysql_client::Result<()> {
        // Rows nobody reads are skipped as their stream drops.
        let (failure, canceled) = match done.outcome {
            Outcome::Error(error) => (Some(error), false),
            Outcome::Canceled { .. } => (None, true),
            _ => (None, false),
        };
        if self.streaming {
            if self.stream_failure.is_none() {
                self.stream_failure = failure;
            }
            return Ok(());
        }
        if let Some(reply) = self.reply_mut(done.id.0) {
            if reply.failure.is_none() && !reply.canceled {
                reply.failure = failure;
                reply.canceled = canceled;
            }
        }
        Ok(())
    }

    fn finished(&mut self, id: RequestId) {
        if self.streaming {
            self.stream_finished += 1;
        } else if let Some(reply) = self.reply_mut(id.0) {
            reply.finished = true;
        }
    }
}

/// A connection: the client, and its pipeline while one is open.
struct Session {
    /// Borrows `client` for as long as it exists; declared first, so it is
    /// dropped (and drained) before the client.
    pipeline: Option<Pipeline<'static, CallbackTransport, Replies>>,
    client: Box<MySql>,
    next_id: u64,
    send_now: bool,
    depth: usize,
}

impl Session {
    /// The client, for a classic command: any pipeline is drained and
    /// closed first, since it borrows the client.
    fn client(&mut self) -> &mut MySql {
        self.pipeline = None;
        &mut self.client
    }

    /// The pipeline, opened on first use.
    fn pipeline(&mut self) -> mysql_client::Result<&mut Pipeline<'static, CallbackTransport, Replies>> {
        if self.pipeline.is_none() {
            // SAFETY: the client is boxed, so its address is stable; the
            // pipeline is the only user of it until `client()` drops the
            // pipeline, and it is dropped before the client.
            let client: &'static mut MySql = unsafe { &mut *(&mut *self.client as *mut MySql) };
            let mut replies = VecDeque::new();
            replies.reserve(self.depth.max(1));
            let mut pipeline = client.pipeline(Replies {
                replies,
                streaming: false,
                stream_finished: 0,
                stream_failure: None,
            })?;
            pipeline.set_send_now(self.send_now);
            self.pipeline = Some(pipeline);
        }
        self.pipeline
            .as_mut()
            .ok_or(Error::Protocol("the MySQL v2 pipeline did not open"))
    }

    fn pending(&self) -> u32 {
        self.pipeline
            .as_ref()
            .map_or(0, |pipeline| pipeline.handler().replies.len() as u32)
    }

    /// Sends `request`, ordered after the one sent before it.
    fn send(&mut self, request: Request<'_>) -> mysql_client::Result<()> {
        let id = self.next_id;
        self.next_id += 1;
        let pipeline = self.pipeline()?;
        pipeline.handler_mut().replies.push_back(Reply {
            id,
            failure: None,
            canceled: false,
            finished: false,
        });
        let sent = pipeline.submit(RequestId(id), request, Order::BeforeContinue);
        if sent.is_err() {
            pipeline.handler_mut().replies.retain(|reply| reply.id != id);
        }
        sent
    }

    /// As `send`, but only batches: false, with nothing done, when sending
    /// would touch the transport now.
    fn try_send(&mut self, request: Request<'_>) -> mysql_client::Result<bool> {
        let id = self.next_id;
        let pipeline = self.pipeline()?;
        pipeline.handler_mut().replies.push_back(Reply {
            id,
            failure: None,
            canceled: false,
            finished: false,
        });
        match pipeline.try_submit(RequestId(id), request, Order::BeforeContinue) {
            Ok(true) => {
                self.next_id += 1;
                Ok(true)
            }
            other => {
                pipeline.handler_mut().replies.pop_back();
                other
            }
        }
    }

    /// The oldest reply sent and not yet read.
    fn read_reply(&mut self) -> mysql_client::Result<()> {
        let pipeline = self
            .pipeline
            .as_mut()
            .ok_or(Error::Protocol("no pipelined reply is pending"))?;
        loop {
            match pipeline.handler().replies.front() {
                None => return Err(Error::Protocol("no pipelined reply is pending")),
                Some(reply) if reply.finished => break,
                Some(_) => {
                    if pipeline.wait(1)? == 0 {
                        return Err(Error::Protocol("a pipelined reply never arrived"));
                    }
                }
            }
        }
        match pipeline.handler_mut().replies.pop_front() {
            Some(Reply { failure: Some(error), .. }) => Err(Error::Server(error)),
            Some(Reply { canceled: true, .. }) => {
                Err(Error::Protocol("the pipelined request was canceled"))
            }
            _ => Ok(()),
        }
    }

    /// Reads the oldest replies until at most `keep` are left unread, in
    /// one go: the requests batched are sent once, and completions are
    /// taken as they come. Stops at the first reply that failed (that
    /// reply is read; the ones after it stay).
    fn read_replies(&mut self, keep: u32) -> mysql_client::Result<()> {
        while self.pending() > keep {
            let pipeline = self
                .pipeline
                .as_mut()
                .ok_or(Error::Protocol("no pipelined reply is pending"))?;
            // How many of those to read have not completed yet.
            let to_read = pipeline.handler().replies.len() - keep as usize;
            let unfinished = pipeline
                .handler()
                .replies
                .iter()
                .take(to_read)
                .filter(|reply| !reply.finished)
                .count();
            if unfinished != 0 && pipeline.wait(unfinished)? == 0 {
                return Err(Error::Protocol("a pipelined reply never arrived"));
            }
            let replies = &mut pipeline.handler_mut().replies;
            while replies.len() > keep as usize && replies.front().is_some_and(|reply| reply.finished) {
                match replies.pop_front() {
                    Some(Reply { failure: Some(error), .. }) => return Err(Error::Server(error)),
                    Some(Reply { canceled: true, .. }) => {
                        return Err(Error::Protocol("the pipelined request was canceled"));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// `total` copies of `sql`, at most `depth` in flight, unordered; their
    /// results are skipped. Stops at the first failure.
    fn query_stream(&mut self, sql: &str, depth: u32, total: u64) -> mysql_client::Result<()> {
        if self.pending() != 0 {
            return Err(Error::Protocol("read the pipelined replies before streaming"));
        }
        let depth = u64::from(depth.max(1));
        let first = self.next_id;
        self.next_id += total;
        let pipeline = self.pipeline()?;
        {
            let replies = pipeline.handler_mut();
            replies.streaming = true;
            replies.stream_finished = 0;
            replies.stream_failure = None;
        }
        let mut streamed = || -> mysql_client::Result<()> {
            for sent in 0..total {
                while sent - pipeline.handler().stream_finished >= depth {
                    pipeline.wait(1)?;
                }
                if pipeline.handler().stream_failure.is_some() {
                    break;
                }
                pipeline.submit(RequestId(first + sent), Request::Query(sql), Order::Weak)?;
            }
            pipeline.finish()
        };
        let result = streamed();
        let replies = pipeline.handler_mut();
        replies.streaming = false;
        result?;
        match replies.stream_failure.take() {
            Some(error) => Err(Error::Server(error)),
            None => Ok(()),
        }
    }
}

/// The parameters, borrowed: on the stack for up to 64 of them.
fn with_values<R>(
    parameters: &[Parameter],
    run: impl FnOnce(&[ValueRef<'_>]) -> mysql_client::Result<R>,
) -> mysql_client::Result<R> {
    let value = |parameter: &Parameter| match parameter.kind {
        0 => ValueRef::Null,
        1 => ValueRef::Int(parameter.integer),
        2 => ValueRef::Double(parameter.real),
        _ => ValueRef::Bytes(unsafe { parameter.bytes.slice() }),
    };
    // A few parameters is the usual case: no need to set up 64 slots for it.
    if parameters.len() <= 8 {
        let mut values = [ValueRef::Null; 8];
        for (slot, parameter) in values.iter_mut().zip(parameters) {
            *slot = value(parameter);
        }
        run(&values[..parameters.len()])
    } else if parameters.len() <= 64 {
        let mut values = [ValueRef::Null; 64];
        for (slot, parameter) in values.iter_mut().zip(parameters) {
            *slot = value(parameter);
        }
        run(&values[..parameters.len()])
    } else {
        let values: Vec<ValueRef<'_>> = parameters.iter().map(value).collect();
        run(&values)
    }
}

/// Streams one result's columns and rows to `sink`, recording its counts.
fn stream_rows(
    stream: &mut ResultStream<'_, CallbackTransport>,
    sink: &Sink,
    info: &mut ResultInfo,
) -> mysql_client::Result<()> {
    let columns = stream.columns();
    info.columns = columns.len();
    unsafe { (sink.columns)(sink.context, columns.len()) };
    for column in columns {
        let column = Column {
            name: Bytes::borrowed(&column.name),
            column_type: column.column_type,
            flags: column.flags,
            charset: column.character_set,
        };
        unsafe { (sink.column)(sink.context, column) };
    }
    while let Some(row) = stream.next_row()? {
        let columns = row.columns();
        for index in 0..row.len() {
            let mut text = Scratch::<64>::new();
            let (bytes, is_null): (&[u8], u8) = match row.get(index)? {
                ValueRef::Null => (&[], 1),
                ValueRef::Bytes(bytes) => (bytes, 0),
                ValueRef::Int(value) => {
                    let _ = write!(text, "{value}");
                    (text.as_bytes(), 0)
                }
                ValueRef::UInt(value) => {
                    let _ = write!(text, "{value}");
                    (text.as_bytes(), 0)
                }
                ValueRef::Float(value) => {
                    let _ = write!(text, "{value}");
                    (text.as_bytes(), 0)
                }
                ValueRef::Double(value) => {
                    let _ = write!(text, "{value}");
                    (text.as_bytes(), 0)
                }
                ValueRef::Date { year, month, day, hour, minute, second, micros } => {
                    let _ = write!(text, "{year:04}-{month:02}-{day:02}");
                    if columns[index].column_type != MYSQL_TYPE_DATE {
                        let _ = write!(text, " {hour:02}:{minute:02}:{second:02}");
                        if micros != 0 {
                            let _ = write!(text, ".{micros:06}");
                        }
                    }
                    (text.as_bytes(), 0)
                }
                ValueRef::Time { negative, days, hours, minutes, seconds, micros } => {
                    let sign = if negative { "-" } else { "" };
                    let hours = u64::from(days) * 24 + u64::from(hours);
                    let _ = write!(text, "{sign}{hours:02}:{minutes:02}:{seconds:02}");
                    if micros != 0 {
                        let _ = write!(text, ".{micros:06}");
                    }
                    (text.as_bytes(), 0)
                }
            };
            unsafe { (sink.field)(sink.context, Bytes::borrowed(bytes), is_null) };
        }
        unsafe { (sink.row_end)(sink.context) };
        info.rows += 1;
    }
    counts(stream, info);
    Ok(())
}

fn counts(stream: &ResultStream<'_, CallbackTransport>, info: &mut ResultInfo) {
    if let Some(ok) = stream.ok() {
        info.affected_rows = ok.affected_rows;
        info.last_insert_id = ok.last_insert_id;
        info.warnings = ok.warnings;
        info.status = ok.status_flags;
    } else if let Some(eof) = stream.eof() {
        info.warnings = eof.warnings;
        info.status = eof.status_flags;
    }
}

/// Streams the command's first result to the sink and skips any others,
/// whose counts complete a result that had none (an EOF-style RETURNING).
fn deliver(
    client: &mut MySql,
    first: impl FnOnce(&mut MySql) -> mysql_client::Result<ResultStream<'_, CallbackTransport>>,
    sink: &Sink,
) -> mysql_client::Result<()> {
    let mut info = ResultInfo::default();
    {
        let mut stream = first(client)?;
        stream_rows(&mut stream, sink, &mut info)?;
    }
    while let Some(mut next) = client.next_result_stream()? {
        next.finish()?;
        if info.affected_rows == 0 && next.ok().is_some() {
            let rows = info.rows;
            let columns = info.columns;
            counts(&next, &mut info);
            info.rows = rows;
            info.columns = columns;
        }
    }
    unsafe { (sink.done)(sink.context, info) };
    Ok(())
}

fn connect(command: &mut Command) -> mysql_client::Result<()> {
    let options_copy = command.options;
    let options = &options_copy;
    let _ = HOOKS.set(Hooks {
        wait_fd: options.wait_fd,
        wait_poll: options.wait_poll,
        park: options.park,
        wake: options.wake,
    });
    let mut connect = ConnectOptions::new(unsafe { options.user.text()? }, unsafe {
        options.password.text()?
    });
    if options.database.size != 0 {
        connect.database = Some(unsafe { options.database.text()? }.to_owned());
    }
    connect.max_packet_size = options.max_packet_size;
    if options.tls_mode != 0 {
        let mut tls = mysql_client::TlsOptions::new(unsafe { options.server_name.text()? });
        tls.mode = match options.tls_mode {
            1 => mysql_client::TlsMode::Preferred,
            2 => mysql_client::TlsMode::Required,
            _ => return Err(Error::Protocol("invalid TLS mode")),
        };
        tls.verify_server_cert = options.tls_verify_server_cert != 0;
        if options.tls_ca.size != 0 {
            tls.ca_file = Some(unsafe { options.tls_ca.text()? }.into());
        }
        if options.tls_cert.size != 0 {
            tls.client_cert_file = Some(unsafe { options.tls_cert.text()? }.into());
        }
        if options.tls_key.size != 0 {
            tls.client_key_file = Some(unsafe { options.tls_key.text()? }.into());
        }
        connect.tls = Some(tls);
    }
    connect.connect_attrs = vec![
        ("_client_name".into(), "sysbench-cpp".into()),
        ("sqlrust_protocol".into(), "2".into()),
    ];
    let per_socket = u32::from(options.connections_per_socket.max(1));
    if options.pipeline_depth > 1 || per_socket > 1 {
        connect = connect.with_pipeline(options.pipeline_depth.max(1));
        // Exactly what is asked for: a connection that does not share its
        // socket needs room for itself alone.
        connect = connect.with_connections_per_socket(per_socket);
    }
    if per_socket > 1 {
        let mut sockets = SOCKETS.lock().map_err(|_| Error::Protocol("socket table poisoned"))?;
        if sockets.capacity() == 0 {
            sockets.reserve_exact(SHARED_SOCKETS);
        }
        let free = sockets
            .iter_mut()
            .find(|shared| shared.opened < per_socket.min(shared.socket.connections()));
        let client = if let Some(shared) = free {
            shared.opened += 1;
            let socket = shared.socket.clone();
            drop(sockets);
            socket.open_with(runtime_parker(options.token))?
        } else {
            if sockets.len() == SHARED_SOCKETS {
                return Err(Error::Protocol("too many shared sockets"));
            }
            // Connecting waits through the runtime: not under the table's lock.
            drop(sockets);
            let (socket, mut client) = Socket::connect_over(own_transport(options)?, connect)?;
            client.set_parker(runtime_parker(options.token));
            SOCKETS
                .lock()
                .map_err(|_| Error::Protocol("socket table poisoned"))?
                .push(SharedSocket { socket, opened: 1 });
            client
        };
        return finish_connect(command, options, client);
    }
    let transport = if options.transport == 1 {
        own_transport(options)?
    } else {
        CallbackTransport::Callbacks(*options)
    };
    let mut client = Client::connect_over(transport, connect)?;
    if options.transport == 1 {
        client.set_parker(runtime_parker(options.token));
    }
    finish_connect(command, options, client)
}

/// The client's own transport to `rdma_peer`: an RDMA queue pair, or a TCP
/// socket (to share among connections).
fn own_transport(options: &Options) -> mysql_client::Result<CallbackTransport> {
    if options.transport != 1 {
        let peer = unsafe { options.rdma_peer.text()? };
        return Ok(CallbackTransport::Tcp(RuntimeTcp::connect(peer).map_err(Error::Io)?));
    }
    Ok({
        let peer = unsafe { options.rdma_peer.text()? }
            .parse()
            .map_err(|_| Error::Protocol("the RDMA peer must be ip:port"))?;
        let mut rdma = RdmaOptions::default();
        if options.rdma_frame != 0 {
            rdma.frame = options.rdma_frame;
        }
        if options.rdma_send_depth != 0 {
            rdma.send_depth = u32::from(options.rdma_send_depth);
        }
        if options.rdma_recv_depth != 0 {
            rdma.recv_depth = u32::from(options.rdma_recv_depth);
        } else if options.pipeline_depth > 1 {
            // Every reply in flight needs a posted receive buffer, or the
            // server's sends wait out RNR retries.
            rdma.recv_depth = rdma.recv_depth.max(u32::from(options.pipeline_depth));
        }
        if options.rdma_local.size != 0 {
            let local = unsafe { options.rdma_local.text()? };
            rdma.local = Some(
                format!("{local}:0")
                    .parse()
                    .map_err(|_| Error::Protocol("the RDMA local address must be an ip"))?,
            );
        }
        // The connect, then every wait of the stream, goes through the runtime.
        let stream = RdmaStream::connect_with(peer, &rdma, Some(std::sync::Arc::new(RuntimeRdmaWait)))
            .map_err(Error::Io)?;
        CallbackTransport::Rdma(stream)
    })
}

fn finish_connect(command: &mut Command, options: &Options, client: MySql) -> mysql_client::Result<()> {
    if client.handshake().capability_flags & CLIENT_CONNECT_ATTRS == 0 {
        return Err(Error::Protocol(
            "server lacks connection attributes required for sqlrust_protocol=2",
        ));
    }
    command.granted_depth = client.pipeline_grant().map_or(0, |grant| u32::from(grant.depth));
    let depth = command.granted_depth.max(1) as usize;
    let session = Session {
        pipeline: None,
        client: Box::new(client),
        next_id: 1,
        send_now: options.send_now != 0,
        depth,
    };
    command.client = Box::into_raw(Box::new(session)).cast();
    Ok(())
}

unsafe fn dispatch(command: &mut Command) -> mysql_client::Result<()> {
    if command.operation == 0 {
        return connect(command);
    }
    let session = unsafe { &mut *command.client.cast::<Session>() };
    let parameters = if command.parameter_count == 0 {
        &[][..]
    } else {
        unsafe { slice::from_raw_parts(command.parameters, command.parameter_count) }
    };
    let sink = command.sink;
    let result = match command.operation {
        1 => {
            let sql = unsafe { command.sql.text()? };
            deliver(session.client(), |client| client.query_stream(sql), &sink)
        }
        2 => {
            let statement = session.client().prepare(unsafe { command.sql.text()? })?;
            command.statement = Box::into_raw(Box::new(statement)).cast();
            Ok(())
        }
        3 => {
            let statement = unsafe { &*command.statement.cast::<PreparedStatement>() };
            if parameters.len() != statement.params.len() {
                return Err(Error::Protocol("wrong number of prepared statement parameters"));
            }
            with_values(parameters, |values| {
                deliver(session.client(), |client| client.execute_stream(statement, values), &sink)
            })
        }
        4 => {
            let statement = unsafe { &*command.statement.cast::<PreparedStatement>() };
            session.client().stmt_close(statement.statement_id)
        }
        5 => session.send(Request::Query(unsafe { command.sql.text()? })),
        6 => {
            let statement = unsafe { &*command.statement.cast::<PreparedStatement>() };
            if parameters.len() != statement.params.len() {
                return Err(Error::Protocol("wrong number of prepared statement parameters"));
            }
            let id = Statement::Id(statement.statement_id);
            with_values(parameters, |values| {
                session.send(Request::Execute { statement: id, params: values })
            })
        }
        7 => session.read_reply(),
        8 => session.query_stream(unsafe { command.sql.text()? }, command.depth, command.total),
        // Quit: drains any pipeline, then tells the server. Dropping the
        // client afterwards does no I/O.
        9 => session.client().send_quit(),
        // A pipelined execute, if it can simply be batched: `total` says
        // whether it was. Never touches the transport, so it may run on
        // the caller's own stack.
        11 => {
            let statement = unsafe { &*command.statement.cast::<PreparedStatement>() };
            if parameters.len() != statement.params.len() {
                return Err(Error::Protocol("wrong number of prepared statement parameters"));
            }
            let id = Statement::Id(statement.statement_id);
            let batched = with_values(parameters, |values| {
                session.try_send(Request::Execute { statement: id, params: values })
            })?;
            command.total = u64::from(batched);
            Ok(())
        }
        // Replies down to `depth` left unread, in one call.
        10 => session.read_replies(command.depth),
        _ => Err(Error::Protocol("unknown MySQL v2 bridge operation")),
    };
    command.pending = session.pending();
    result
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn sb_mysql_v2_run(command: *mut Command) {
    let command = unsafe { &mut *command };
    command.error.clear();
    match catch_unwind(AssertUnwindSafe(|| unsafe { dispatch(command) })) {
        Ok(Ok(())) => {}
        Ok(Err(error)) => command.error.set(&error),
        Err(_) => command
            .error
            .set(&Error::Protocol("Rust MySQL client panicked")),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn sb_mysql_v2_drop_client(pointer: *mut c_void) {
    if !pointer.is_null() {
        let mut session = unsafe { Box::from_raw(pointer.cast::<Session>()) };
        // Dropping a pipeline drains its replies from the socket, but this
        // runs outside the Rust stack, where a transport callback cannot
        // yield. The connection is closing: release the pipeline unread. Its
        // small window table stays in the connection's arena.
        if let Some(pipeline) = session.pipeline.take() {
            std::mem::forget(pipeline);
        }
        // Likewise the client's own quit: if it was not sent (see operation
        // 9), the socket's close ends the connection.
        session.client.abandon();
        drop(session);
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sb_mysql_v2_drop_statement(pointer: *mut c_void) {
    if !pointer.is_null() {
        drop(unsafe { Box::from_raw(pointer.cast::<PreparedStatement>()) });
    }
}
