// Copyright (C) 2026 Sunny Bains
// SPDX-License-Identifier: GPL-2.0-or-later

#include "mysql_transport.hpp"
#include "mysql_v2_ffi.h"
#include "sysbench/io_ring.hpp"
#include "sysbench/runtime.hpp"

#include <sys/socket.h>
#include <coroutine>
#include <atomic>
#include <unistd.h>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <poll.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <utility>

namespace sb::mysql {
namespace {

thread_local mem::MemoryResource* allocation_resource = nullptr;

class AllocationScope {
public:
    explicit AllocationScope(mem::MemoryResource& resource)
        : m_previous(std::exchange(allocation_resource, &resource)) {}
    ~AllocationScope() { allocation_resource = m_previous; }
private:
    mem::MemoryResource* m_previous;
};

/* The heap of a worker's connections that share sockets. A shared socket's
state (its buffers, its connections' inboxes) is allocated by whichever
connection happens to need it and freed by another, on any worker sharing
the socket, and it outlives the connection that opened it: so it cannot live
in a connection's own single-threaded heap. Each worker allocates from its
own shared heap, under a lock that only a free from another worker ever
contends for; the heaps are never destroyed. */
class SharedHeap final : public mem::MemoryResource {
public:
    SharedHeap(std::size_t bytes, int node) : m_heap(mem::global_root(), bytes, "shared-sockets", node) {}
    void* allocate(std::size_t bytes, std::size_t alignment) override {
        lock();
        void* result = nullptr;
        try {
            result = m_heap.allocate(bytes, alignment);
        } catch (...) {
            unlock();
            throw;
        }
        unlock();
        return result;
    }
    void deallocate(void* pointer, std::size_t bytes, std::size_t alignment) noexcept override {
        lock();
        m_heap.deallocate(pointer, bytes, alignment);
        unlock();
    }
    bool owns(const void* pointer) const noexcept override { return m_heap.owns(pointer); }
    [[nodiscard]] mem::ResourceStats stats() const noexcept override { return m_heap.stats(); }
    [[nodiscard]] std::string_view name() const noexcept override { return "shared-sockets"; }

    // The calling worker's heap, made on first use.
    static mem::MemoryResource& of_this_worker(std::size_t bytes) {
        static std::array<std::atomic<SharedHeap*>, sb::Runtime::kMaxWorkers> heaps{};
        static std::atomic_flag making = ATOMIC_FLAG_INIT;
        sb::Runtime* runtime = sb::Runtime::current();
        const std::uint32_t worker = sb::Runtime::current_worker_id() % sb::Runtime::kMaxWorkers;
        SharedHeap* heap = heaps[worker].load(std::memory_order_acquire);
        if (heap == nullptr) {
            // Once per worker, at its first connect.
            while (making.test_and_set(std::memory_order_acquire)) __builtin_ia32_pause();
            heap = heaps[worker].load(std::memory_order_acquire);
            if (heap == nullptr) {
                const int node = runtime != nullptr ? runtime->worker_numa_node(worker) : -1;
                try {
                    heap = mem::construct<SharedHeap>(mem::global_root(), bytes, node);
                } catch (...) {
                    making.clear(std::memory_order_release);
                    throw;
                }
                heaps[worker].store(heap, std::memory_order_release);
            }
            making.clear(std::memory_order_release);
        }
        return *heap;
    }

private:
    void lock() noexcept {
        while (m_locked.exchange(true, std::memory_order_acquire)) {
            while (m_locked.load(std::memory_order_relaxed)) __builtin_ia32_pause();
        }
    }
    void unlock() noexcept { m_locked.store(false, std::memory_order_release); }

    alignas(64) std::atomic<bool> m_locked{false};
    mem::HeapArena m_heap;
};

struct AllocationHeader {
    mem::MemoryResource* resource;
    void* base;
    std::size_t size, alignment;
};

/* A minimal x86-64 System V stack switch: it saves the callee-saved
registers, the MXCSR and x87 control words and the stack pointer, and loads
another's. Unlike swapcontext(3) it leaves the signal mask alone, which costs
an rt_sigprocmask system call per switch, two switches per socket read or
write. The signal mask is the thread's either way. */
extern "C" void sb_mysql_v2_switch(void** save, void* load);
asm(R"(
    .text
    .globl sb_mysql_v2_switch
    .type sb_mysql_v2_switch, @function
sb_mysql_v2_switch:
    pushq %rbp
    pushq %rbx
    pushq %r12
    pushq %r13
    pushq %r14
    pushq %r15
    subq $8, %rsp
    stmxcsr (%rsp)
    fnstcw 4(%rsp)
    movq %rsp, (%rdi)
    movq %rsi, %rsp
    ldmxcsr (%rsp)
    fldcw 4(%rsp)
    addq $8, %rsp
    popq %r15
    popq %r14
    popq %r13
    popq %r12
    popq %rbx
    popq %rbp
    ret
    .size sb_mysql_v2_switch, .-sb_mysql_v2_switch
    .section .note.GNU-stack,"",@progbits
    .text
)");

/* A stack laid out as sb_mysql_v2_switch leaves one, so that switching to it
"returns" into `entry` with the ABI's stack alignment for a function entry. */
void* prepare_stack(void* base, std::size_t size, void (*entry)()) noexcept {
    auto top = (reinterpret_cast<std::uintptr_t>(base) + size) & ~std::uintptr_t{15};
    auto* slot = reinterpret_cast<std::uint64_t*>(top);
    *--slot = 0;                                   // keeps `entry` at rsp % 16 == 8
    *--slot = reinterpret_cast<std::uint64_t>(entry);  // return address
    for (int i = 0; i < 6; ++i) *--slot = 0;       // rbp rbx r12 r13 r14 r15
    *--slot = (std::uint64_t{0x037F} << 32) | 0x1F80;  // x87 control word, MXCSR
    return slot;
}

SbV2Bytes bytes(std::string_view value) {
    return {reinterpret_cast<const std::uint8_t*>(value.data()), value.size()};
}

// mysql-client-lib implements std::io::Read/Write. A separate stack lets its
// synchronous callbacks suspend without blocking the runtime worker. Each
// callback returns to this coroutine, which awaits the existing fixed-buffer
// socket operation before resuming the Rust stack on the same owning worker.
class RustCall {
public:
    RustCall(mem::MemoryResource& resource, ByteStream& stream)
        : m_resource(&resource), m_stream(&stream) {
        m_stack = resource.allocate(kStackBytes, 16);
        m_rust_sp = prepare_stack(m_stack, kStackBytes, &enter);
    }
    ~RustCall() { m_resource->deallocate(m_stack, kStackBytes, 16); }

    SbV2Options options(const db::ConnectionOptions& source) {
        SbV2Options result{};
        result.user = bytes(source.m_user);
        result.password = bytes(source.m_password);
        result.database = bytes(source.m_database);
        result.max_packet_size = source.m_max_packet_size;
        result.tls_mode = static_cast<std::uint32_t>(source.m_tls_mode);
        result.tls_verify_server_cert = source.m_tls_verify_server_cert ? 1 : 0;
        result.server_name = bytes(source.m_host.empty() || source.m_host.front() == '/'
                                     ? std::string_view("localhost") : source.m_host);
        result.tls_ca = bytes(source.m_tls_ca);
        result.tls_cert = bytes(source.m_tls_cert);
        result.tls_key = bytes(source.m_tls_key);
        result.pipeline_depth = source.m_pipeline_depth;
        result.send_now = source.m_send_now ? 1 : 0;
        result.transport = source.m_rdma ? 1 : 0;
        result.rdma_local = bytes(source.m_rdma_local);
        result.rdma_frame = source.m_rdma_frame;
        result.rdma_send_depth = source.m_rdma_send_depth;
        result.rdma_recv_depth = source.m_rdma_recv_depth;
        result.connections_per_socket = source.m_connections_per_socket;
        result.context = this;
        result.read = &read_callback;
        result.write = &write_callback;
        result.token = this;
        result.wait_fd = &wait_fd_callback;
        result.wait_poll = &wait_poll_callback;
        result.park = &park_callback;
        result.wake = &wake_callback;
        return result;
    }

    Task<db::Status> run(SbV2Command& command) {
        m_command = &command;
        m_io_error.reset();
        resume();
        while (m_state != State::Done) {
            try {
                if (m_state == State::Read) {
                    const auto count = co_await m_stream->read({m_destination, m_count});
                    m_bytes_read += count;
                    m_transferred = static_cast<std::ptrdiff_t>(count);
                } else if (m_state == State::WaitFd) {
                    m_transferred = co_await FdPollWait{m_wait_fd, m_wait_events};
                } else if (m_state == State::WaitPoll) {
                    co_await IdlePollWait{&m_idle};
                    m_transferred = 0;
                } else if (m_state == State::Park) {
                    co_await ParkWait{this};
                    m_transferred = 0;
                } else {
                    co_await m_stream->write({m_source, m_count});
                    m_transferred = static_cast<std::ptrdiff_t>(m_count);
                }
            } catch (const db::Error& error) {
                m_io_error = error;
                m_transferred = -1;
            } catch (...) {
                m_io_error = db::Error("unexpected MySQL v2 transport error", 2013);
                m_transferred = -1;
            }
            resume();
        }
        m_command = nullptr;
        if (m_io_error) co_return db::Status::err(*m_io_error);
        if (command.error.code != 0) {
            co_return db::Status::err(db::Error(command.error.code,
                command.error.state, command.error.message, command.error.fatal != 0));
        }
        co_return db::Status::ok();
    }

    /* Runs `command` here, on the caller's stack, with the transport
    callbacks sending and receiving on the blocking socket `fd`: no
    coroutine, no stack switch, and the bytes received go straight into the
    client's buffer (blocking architecture, as libmysqlclient). */
    // Runs `command` here, on the caller's stack, for a transport inside the
    // client (RDMA), which never calls back.
    db::Status run_direct(SbV2Command& command) { return run_sync(command, -1); }

    db::Status run_sync(SbV2Command& command, int fd) {
        m_sync_fd = fd;
        m_sync = true;
        m_io_error.reset();
        {
            AllocationScope allocation(*m_resource);
            RustCall* previous = std::exchange(s_active, this);
            sb_mysql_v2_run(&command);
            s_active = previous;
        }
        m_sync = false;
        m_sync_fd = -1;
        if (m_io_error) return db::Status::err(*m_io_error);
        if (command.error.code != 0) {
            return db::Status::err(db::Error(command.error.code, command.error.state,
                                             command.error.message, command.error.fatal != 0));
        }
        return db::Status::ok();
    }

    [[nodiscard]] std::uint64_t bytes_read() const noexcept { return m_bytes_read; }

    // A zeroed command whose error message goes to this call's buffer.
    [[nodiscard]] SbV2Command command() noexcept {
        SbV2Command result{};
        result.error.message = m_message;
        result.error.message_capacity = sizeof m_message;
        return result;
    }

private:
    enum class State { Done, Read, Write, WaitFd, WaitPoll, Park };

    // An io_uring poll of an fd on the worker's ring.
    struct FdPollWait {
        int m_fd;
        std::uint32_t m_events;
        sb::IoCompletion m_completion{};
        [[nodiscard]] bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<>) noexcept {
            m_completion.m_task = detail::tls_current;
            m_completion.m_kind = sb::WaitKind::Reply;
            if (!sb::Runtime::submit_poll(m_fd, m_events, &m_completion)) {
                m_completion.m_result = -ENOBUFS;
                return false;
            }
            return true;
        }
        [[nodiscard]] std::ptrdiff_t await_resume() const noexcept {
            return m_completion.m_result < 0 ? -1 : 0;
        }
    };
    // I/O the worker polls from its own loop (an RDMA queue): see
    // sb::Runtime::add_idle_poll.
    struct IdlePollWait {
        sb::IdlePoll* m_poll;
        [[nodiscard]] bool await_ready() const noexcept {
            return m_poll->m_poll(m_poll->m_context) != 0;
        }
        bool await_suspend(std::coroutine_handle<>) noexcept {
            m_poll->m_completion = IoCompletion{};
            m_poll->m_completion.m_task = detail::tls_current;
            if (sb::Runtime::add_idle_poll(m_poll)) return true;
            // The worker's list is full: to the kernel directly.
            if (m_poll->m_fd < 0 || m_poll->m_arm(m_poll->m_context) != 0) return false;
            m_poll->m_completion.m_kind = sb::WaitKind::Reply;
            return sb::Runtime::submit_poll(m_poll->m_fd, POLLIN, &m_poll->m_completion);
        }
        void await_resume() const noexcept {}
    };
    // Parked until woken (park state: 0 idle, 1 parked, 2 woken).
    struct ParkWait {
        RustCall* m_call;
        [[nodiscard]] bool await_ready() const noexcept {
            std::uint32_t woken = 2;
            return m_call->m_park_state.compare_exchange_strong(woken, 0, std::memory_order_acq_rel);
        }
        bool await_suspend(std::coroutine_handle<>) noexcept {
            m_call->m_parked_task = detail::tls_current;
            m_call->m_parked_worker = sb::Runtime::current_worker_id();
            m_call->m_runtime = sb::Runtime::current();
            std::uint32_t idle = 0;
            if (m_call->m_park_state.compare_exchange_strong(idle, 1, std::memory_order_acq_rel)) {
                return true;
            }
            // Woken meanwhile.
            m_call->m_park_state.store(0, std::memory_order_release);
            return false;
        }
        void await_resume() const noexcept {}
    };

    static int wait_fd_callback(int fd, std::uint32_t events) noexcept {
        RustCall& self = *s_active;
        if (self.m_sync) {
            pollfd entry{.fd = fd, .events = static_cast<short>(events), .revents = 0};
            int ready;
            do {
                ready = ::poll(&entry, 1, -1);
            } while (ready < 0 && errno == EINTR);
            return ready < 0 ? -1 : 0;
        }
        self.m_wait_fd = fd;
        self.m_wait_events = events;
        self.m_state = State::WaitFd;
        self.suspend();
        return self.m_transferred < 0 ? -1 : 0;
    }
    static int wait_poll_callback(int (*poll)(void*), int (*arm)(void*), void* context,
                                  int fd) noexcept {
        RustCall& self = *s_active;
        if (self.m_sync) {
            // The blocking architecture: this thread is the connection's. Poll
            // for as long as a reply is expected while the runtime has a CPU
            // per task; then sleep on the fd.
            for (;;) {
                for (int spins = 0; spins < 4096; ++spins) {
                    if (poll(context) != 0) return 0;
                    __builtin_ia32_pause();
                }
                if (fd < 0) continue;
                if (arm(context) != 0) return 0;
                pollfd entry{.fd = fd, .events = POLLIN, .revents = 0};
                (void)::poll(&entry, 1, -1);
            }
        }
        self.m_idle.m_poll = poll;
        self.m_idle.m_arm = arm;
        self.m_idle.m_context = context;
        self.m_idle.m_fd = fd;
        self.m_state = State::WaitPoll;
        self.suspend();
        return 0;
    }
    static void park_callback(void* token) noexcept {
        RustCall& self = *static_cast<RustCall*>(token);
        if (self.m_sync) {
            std::uint32_t woken = 2;
            while (!self.m_park_state.compare_exchange_strong(woken, 0, std::memory_order_acq_rel)) {
                (void)::syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&self.m_park_state),
                                FUTEX_WAIT_PRIVATE, woken, nullptr, nullptr, 0);
                woken = 2;
            }
            return;
        }
        self.m_state = State::Park;
        self.suspend();
    }
    static void wake_callback(void* token) noexcept {
        RustCall& self = *static_cast<RustCall*>(token);
        const std::uint32_t previous = self.m_park_state.exchange(2, std::memory_order_acq_rel);
        if (previous == 1) {
            // Parked coroutine: to its worker's queue. (State 2 stays: its
            // next park returns at once, a harmless spurious wake.)
            self.m_runtime->resume_on(self.m_parked_worker, self.m_parked_task);
        } else if (self.m_sync) {
            (void)::syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&self.m_park_state),
                            FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
        }
    }
    static constexpr std::size_t kStackBytes = 256 * 1024;
    static thread_local RustCall* s_entering;
    // The call whose Rust code runs on this thread now (for the waiting
    // callbacks, which act on it).
    static thread_local RustCall* s_active;

    static void enter() {
        RustCall* self = s_entering;
        for (;;) {
            sb_mysql_v2_run(self->m_command);
            self->m_state = State::Done;
            self->suspend();
        }
    }
    void resume() {
        AllocationScope allocation(*m_resource);
        RustCall* previous = std::exchange(s_entering, this);
        RustCall* previous_active = std::exchange(s_active, this);
        sb_mysql_v2_switch(&m_host_sp, m_rust_sp);
        s_active = previous_active;
        s_entering = previous;
    }
    void suspend() noexcept { sb_mysql_v2_switch(&m_rust_sp, m_host_sp); }
    static std::ptrdiff_t read_callback(void* context, std::uint8_t* data,
                                        std::size_t count) noexcept {
        auto& self = *static_cast<RustCall*>(context);
        if (self.m_sync_fd >= 0) return self.read_sync(data, count);
        self.m_destination = reinterpret_cast<std::byte*>(data);
        self.m_count = count;
        self.m_state = State::Read;
        self.suspend();
        return self.m_transferred;
    }
    static std::ptrdiff_t write_callback(void* context, const std::uint8_t* data,
                                         std::size_t count) noexcept {
        auto& self = *static_cast<RustCall*>(context);
        if (self.m_sync_fd >= 0) return self.write_sync(data, count);
        self.m_source = reinterpret_cast<const std::byte*>(data);
        self.m_count = count;
        self.m_state = State::Write;
        self.suspend();
        return self.m_transferred;
    }

    std::ptrdiff_t read_sync(std::uint8_t* data, std::size_t count) noexcept {
        const auto buffered = m_stream->take_buffered({reinterpret_cast<std::byte*>(data), count});
        if (buffered != 0) {
            m_bytes_read += buffered;
            return static_cast<std::ptrdiff_t>(buffered);
        }
        ssize_t received;
        do {
            received = ::recv(m_sync_fd, data, count, 0);
        } while (received < 0 && errno == EINTR);
        if (received > 0) {
            m_bytes_read += static_cast<std::uint64_t>(received);
            return received;
        }
        m_io_error = received == 0 ? db::Error("MySQL server closed the connection", 2013)
                                   : db::Error("MySQL v2 receive failed", 2013);
        return -1;
    }
    std::ptrdiff_t write_sync(const std::uint8_t* data, std::size_t count) noexcept {
        ssize_t sent;
        do {
            sent = ::send(m_sync_fd, data, count, MSG_NOSIGNAL);
        } while (sent < 0 && errno == EINTR);
        if (sent >= 0) return sent;
        m_io_error = db::Error("MySQL v2 send failed", 2013);
        return -1;
    }

    mem::MemoryResource* m_resource;
    ByteStream* m_stream;
    void* m_stack;
    int m_sync_fd = -1;
    char m_message[1024];
    // Saved stack pointers: the host coroutine's while Rust runs, and the
    // Rust stack's while it is suspended.
    void* m_host_sp = nullptr;
    void* m_rust_sp = nullptr;
    SbV2Command* m_command = nullptr;
    State m_state = State::Done;
    std::byte* m_destination = nullptr;
    const std::byte* m_source = nullptr;
    std::size_t m_count = 0;
    std::ptrdiff_t m_transferred = 0;
    std::uint64_t m_bytes_read = 0;
    std::optional<db::Error> m_io_error;
    // Waiting (see the callbacks).
    bool m_sync = false;
    int m_wait_fd = -1;
    std::uint32_t m_wait_events = 0;
    sb::IdlePoll m_idle{};
    std::atomic<std::uint32_t> m_park_state{0};
    detail::PromiseBase* m_parked_task = nullptr;
    std::uint32_t m_parked_worker = 0;
    sb::Runtime* m_runtime = nullptr;
};
thread_local RustCall* RustCall::s_entering = nullptr;
thread_local RustCall* RustCall::s_active = nullptr;

struct StreamDeleter {
    mem::MemoryResource* resource;
    void operator()(ByteStream* stream) const noexcept { stream->destroy(*resource); }
};

/* Builds a reply from the rows the client streams: each field is copied once,
into the result's resource, as it is read. The callbacks run on the Rust
stack and must not throw; a failure is noted and reported after the call. */
struct ResultBuilder {
    db::ResultSet* m_result;
    mem::MemoryResource* m_resource;
    bool m_failed = false;

    SbV2Sink sink() noexcept {
        return {this, &columns, &column, &field, &row_end, &done};
    }

    static std::string_view copy(SbV2Bytes source, mem::MemoryResource& resource) {
        if (source.size == 0) return "";
        auto* target = static_cast<char*>(resource.allocate(source.size, 1));
        std::memcpy(target, source.data, source.size);
        return {target, source.size};
    }
    static void columns(void* context, std::size_t count) noexcept {
        auto& self = *static_cast<ResultBuilder*>(context);
        try {
            if (count > 4096) throw db::Error("too many MySQL v2 result columns", 2027);
            self.m_result->m_columns.reserve(count);
            self.m_result->m_has_rows = count != 0;
        } catch (...) {
            self.m_failed = true;
        }
    }
    static void column(void* context, SbV2Column column) noexcept {
        auto& self = *static_cast<ResultBuilder*>(context);
        if (self.m_failed) return;
        try {
            self.m_result->m_columns.push_back(
                {copy(column.name, *self.m_resource), column.type, column.flags, column.charset});
        } catch (...) {
            self.m_failed = true;
        }
    }
    static void field(void* context, SbV2Bytes bytes, std::uint8_t is_null) noexcept {
        auto& self = *static_cast<ResultBuilder*>(context);
        if (self.m_failed) return;
        try {
            if (bytes.size > std::numeric_limits<std::uint32_t>::max()) {
                throw db::Error("MySQL v2 field exceeds the result size limit", 2027);
            }
            if (is_null != 0) {
                self.m_result->m_fields.push_back({nullptr, 0, true});
            } else {
                const auto text = copy(bytes, *self.m_resource);
                self.m_result->m_fields.push_back(
                    {text.data(), static_cast<std::uint32_t>(text.size()), false});
            }
        } catch (...) {
            self.m_failed = true;
        }
    }
    static void row_end(void* context) noexcept {
        ++static_cast<ResultBuilder*>(context)->m_result->m_row_count;
    }
    static void done(void* context, SbV2ResultInfo info) noexcept {
        auto& result = *static_cast<ResultBuilder*>(context)->m_result;
        result.m_affected_rows = info.affected_rows;
        result.m_last_insert_id = info.last_insert_id;
        result.m_warnings = info.warnings;
        // The client reads every result of the command.
        result.m_status = static_cast<std::uint16_t>(info.status & ~0x0008u);
    }
};

class RustConnection;

class RustStatement final : public db::PreparedStatement {
public:
    RustStatement(RustConnection& connection, mem::MemoryResource& resource,
                  void* statement, std::string_view sql, std::uint64_t generation)
        : m_connection(&connection), m_resource(&resource), m_statement(statement),
          m_sql(sql, mem::Allocator<char>(&resource)), m_generation(generation) {}
    ~RustStatement() override {
        AllocationScope allocation(*m_resource);
        sb_mysql_v2_drop_statement(m_statement);
    }
    Task<db::QueryResult> execute(std::span<const db::BindValue> parameters,
                                  mem::MemoryResource& result_resource) override;
    Task<db::Status> send_execute(std::span<const db::BindValue> parameters,
                                  mem::MemoryResource& scratch) override;
    bool execute_into(std::span<const db::BindValue> parameters, db::ResultSet& out,
                      mem::MemoryResource& resource, db::Error& error) override;
    int try_send_execute(std::span<const db::BindValue> parameters, db::Error& error) override;
    Task<db::Status> close() override;
    [[nodiscard]] bool closed() const noexcept override { return m_closed; }
    [[nodiscard]] std::string_view sql() const noexcept override { return m_sql; }
    void destroy(mem::MemoryResource& resource) noexcept override { mem::destroy(resource, this); }
private:
    RustConnection* m_connection;
    mem::MemoryResource* m_resource;
    void* m_statement;
    mem::String m_sql;
    std::uint64_t m_generation;
    bool m_closed = false;
};

class RustConnection final : public db::Connection {
public:
    RustConnection(mem::MemoryResource& resource, const db::ConnectionOptions& options)
        : m_resource(&resource), m_rust_resource(&rust_resource(resource, options)),
          m_options(options),
          m_host(options.m_host, mem::Allocator<char>(&resource)),
          m_port(options.m_port, mem::Allocator<char>(&resource)),
          m_user(options.m_user, mem::Allocator<char>(&resource)),
          m_password(options.m_password, mem::Allocator<char>(&resource)),
          m_database(options.m_database, mem::Allocator<char>(&resource)),
          m_socket(options.m_socket_path, mem::Allocator<char>(&resource)),
          m_tls_ca(options.m_tls_ca, mem::Allocator<char>(&resource)),
          m_tls_cert(options.m_tls_cert, mem::Allocator<char>(&resource)),
          m_tls_key(options.m_tls_key, mem::Allocator<char>(&resource)),
          m_rdma_local(options.m_rdma_local, mem::Allocator<char>(&resource)),
          m_rdma_peer(mem::Allocator<char>(&resource)),
          m_stream(create_byte_stream(resource), StreamDeleter{&resource}),
          m_call(*m_rust_resource, *m_stream) {
        m_options.m_host = m_host;
        m_options.m_port = m_port;
        m_options.m_user = m_user;
        m_options.m_password = m_password;
        m_options.m_database = m_database;
        m_options.m_socket_path = m_socket;
        m_options.m_tls_ca = m_tls_ca;
        m_options.m_tls_cert = m_tls_cert;
        m_options.m_tls_key = m_tls_key;
        m_options.m_rdma_local = m_rdma_local;
    }
    ~RustConnection() override { close(); }

    // Where the Rust client's state lives: this connection's heap, or its
    // worker's shared heap when its socket is shared (see SharedHeap).
    static mem::MemoryResource& rust_resource(mem::MemoryResource& own,
                                              const db::ConnectionOptions& options) {
        if (options.m_connections_per_socket <= 1 || options.m_shared_heap_bytes == 0) return own;
        return SharedHeap::of_this_worker(options.m_shared_heap_bytes);
    }
    [[nodiscard]] mem::MemoryResource& rust_resource() const noexcept { return *m_rust_resource; }

    // The client owns its transport (its RDMA queue pair, or a socket it
    // shares with other connections), rather than reading and writing
    // through this connection's stream.
    [[nodiscard]] bool owns_transport() const noexcept {
        return m_options.m_rdma || m_options.m_connections_per_socket > 1;
    }
    // The blocking architecture: a thread per connection, blocking calls.
    [[nodiscard]] static bool blocking_runtime() noexcept {
        sb::Runtime* runtime = sb::Runtime::current();
        return runtime != nullptr && runtime->blocking_io();
    }

    Task<db::Status> connect() {
        SbV2Command command = m_call.command();
        command.operation = SB_V2_CONNECT;
        command.options = m_call.options(m_options);
        db::Status status = db::Status::ok();
        if (owns_transport()) {
            // The client connects its own queue pair or (shared) socket; it
            // waits through the runtime (see RustCall's waiting callbacks).
            m_rdma_peer.assign(m_options.m_host);
            m_rdma_peer.push_back(':');
            m_rdma_peer.append(m_options.m_port);
            command.options.rdma_peer = bytes(m_rdma_peer);
            status = blocking_runtime() ? m_call.run_direct(command) : co_await m_call.run(command);
        } else {
            co_await m_stream->connect(m_options);
            status = co_await m_call.run(command);
        }
        if (status.is_ok()) {
            m_client = command.client;
            m_granted_depth = command.granted_depth;
            m_pending = 0;
        }
        co_return status;
    }

    // Pipelined requests: the client's pipeline, granted by the server (or
    // emulated, one request at a time, when it grants none).
    Task<db::Status> query_stream(std::string_view sql, std::uint32_t depth, std::uint64_t total,
                                  mem::MemoryResource& scratch) override {
        (void)scratch;
        if (!healthy()) co_return db::Status::err(db::Error("MySQL v2 connection is closed"));
        SbV2Command command = m_call.command();
        command.operation = SB_V2_QUERY_STREAM;
        command.client = m_client;
        command.sql = bytes(sql);
        command.depth = depth;
        command.total = total;
        co_return co_await run_pipelined(command);
    }
    Task<db::Status> send_query(std::string_view sql, mem::MemoryResource& scratch) override {
        (void)scratch;
        if (!healthy()) co_return db::Status::err(db::Error("MySQL v2 connection is closed"));
        SbV2Command command = m_call.command();
        command.operation = SB_V2_SEND_QUERY;
        command.client = m_client;
        command.sql = bytes(sql);
        co_return co_await run_pipelined(command);
    }
    Task<db::Status> read_reply(mem::MemoryResource& scratch) override {
        (void)scratch;
        if (!healthy()) co_return db::Status::err(db::Error("MySQL v2 connection is closed"));
        SbV2Command command = m_call.command();
        command.operation = SB_V2_READ_REPLY;
        command.client = m_client;
        co_return co_await run_pipelined(command);
    }
    Task<db::Status> read_replies(std::uint32_t keep, mem::MemoryResource& scratch) override {
        (void)scratch;
        if (!healthy()) co_return db::Status::err(db::Error("MySQL v2 connection is closed"));
        SbV2Command command = m_call.command();
        command.operation = SB_V2_READ_REPLIES;
        command.client = m_client;
        command.depth = keep;
        co_return co_await run_pipelined(command);
    }
    [[nodiscard]] std::uint32_t pending_replies() const noexcept override { return m_pending; }

    // Synchronous requests: the blocking architecture's path (see RustCall::run_sync).
    [[nodiscard]] bool supports_sync() const noexcept override {
        return m_client != nullptr && m_pending == 0 &&
               (owns_transport() ? blocking_runtime() : m_stream->blocking_fd() >= 0);
    }
    bool query_into(std::string_view sql, db::ResultSet& out, mem::MemoryResource& resource,
                    db::Error& error) override {
        SbV2Command command = m_call.command();
        command.operation = SB_V2_QUERY;
        command.client = m_client;
        command.sql = bytes(sql);
        return run_into(command, out, resource, error);
    }
    bool execute_into(void* statement, std::span<const db::BindValue> parameters, db::ResultSet& out,
                      mem::MemoryResource& resource, db::Error& error) {
        SbV2Value values[64];
        if (parameters.size() > std::size(values)) {
            error = db::Error("too many MySQL v2 parameters", 2031);
            return false;
        }
        bind(parameters, values);
        SbV2Command command = m_call.command();
        command.operation = SB_V2_EXECUTE;
        command.client = m_client;
        command.statement = statement;
        command.parameters = values;
        command.parameter_count = parameters.size();
        return run_into(command, out, resource, error);
    }
    [[nodiscard]] std::uint32_t granted_depth() const noexcept { return m_granted_depth; }
    [[nodiscard]] std::uint32_t pipeline_window() const noexcept override { return m_granted_depth; }

    Task<db::QueryResult> query(std::string_view sql,
                                mem::MemoryResource& result_resource) override {
        if (!healthy()) co_return db::QueryResult::err(db::Error("MySQL v2 connection is closed"));
        SbV2Command command = m_call.command();
        command.operation = SB_V2_QUERY;
        command.client = m_client;
        command.sql = bytes(sql);
        co_return co_await execute_command(command, result_resource);
    }

    Task<db::PrepareResult> prepare(std::string_view sql) override {
        if (!healthy()) co_return db::PrepareResult::err(db::Error("MySQL v2 connection is closed"));
        SbV2Command command = m_call.command();
        command.operation = SB_V2_PREPARE;
        command.client = m_client;
        command.sql = bytes(sql);
        auto status = co_await m_call.run(command);
        const bool text_fallback = status.is_err() && status.error().code() == 1295 &&
                                   sql.find('?') == std::string_view::npos;
        if (status.is_err() && !text_fallback) co_return db::PrepareResult::err(status.error());
        AllocationScope allocation(*m_rust_resource);
        std::unique_ptr<void, decltype(&sb_mysql_v2_drop_statement)> statement(
            command.statement, &sb_mysql_v2_drop_statement);
        try {
            auto* result = mem::construct<RustStatement>(*m_resource, *this, *m_resource,
                                                         statement.get(), sql, m_generation);
            (void)statement.release();
            co_return db::PrepareResult::ok(static_cast<db::PreparedStatement*>(result));
        } catch (...) {
            co_return db::PrepareResult::err(db::Error("cannot allocate MySQL v2 statement", 2008));
        }
    }

    Task<db::Status> reconnect() override {
        co_await disconnect();
        try {
            auto status = co_await connect();
            if (status.is_err()) close();
            co_return status;
        } catch (const db::Error& error) {
            close();
            co_return db::Status::err(error);
        } catch (...) {
            close();
            co_return db::Status::err(db::Error("unexpected MySQL v2 reconnect error"));
        }
    }

    /* Tells the server the connection is ending, through the runtime like
    any request. Without it close() only drops the client, which must not
    write: it runs outside the client's stack, where nothing can wait. */
    Task<void> quit() {
        if (m_client == nullptr || !healthy()) co_return;
        SbV2Command command = m_call.command();
        command.operation = SB_V2_QUIT;
        command.client = m_client;
        try {
            if (owns_transport() && blocking_runtime()) {
                (void)m_call.run_direct(command);
            } else {
                (void)co_await m_call.run(command);
            }
        } catch (...) {
            // The connection is closing either way.
        }
    }
    Task<void> disconnect() override {
        co_await quit();
        close();
    }

    void close() noexcept override {
        AllocationScope allocation(*m_rust_resource);
        sb_mysql_v2_drop_client(std::exchange(m_client, nullptr));
        m_pending = 0;
        m_stream->close();
        ++m_generation;
    }
    [[nodiscard]] bool healthy() const noexcept override {
        return m_client != nullptr && (owns_transport() || m_stream->healthy());
    }
    [[nodiscard]] std::string_view driver_name() const noexcept override { return "mysql"; }
    void destroy(mem::MemoryResource& resource) noexcept override { mem::destroy(resource, this); }
    [[nodiscard]] std::uint64_t generation() const noexcept { return m_generation; }

    Task<db::Status> close_statement(void* statement) {
        SbV2Command command = m_call.command();
        command.operation = SB_V2_CLOSE_STATEMENT;
        command.client = m_client;
        command.statement = statement;
        co_return co_await m_call.run(command);
    }

    Task<db::QueryResult> execute(void* statement, std::span<const db::BindValue> parameters,
                                  mem::MemoryResource& result_resource) {
        SbV2Value values[64];
        if (parameters.size() > std::size(values)) {
            co_return db::QueryResult::err(db::Error("too many MySQL v2 parameters", 2031));
        }
        bind(parameters, values);
        SbV2Command command = m_call.command();
        command.operation = SB_V2_EXECUTE;
        command.client = m_client;
        command.statement = statement;
        command.parameters = values;
        command.parameter_count = parameters.size();
        co_return co_await execute_command(command, result_resource);
    }

    Task<db::Status> send_execute(void* statement, std::span<const db::BindValue> parameters) {
        SbV2Value values[64];
        if (parameters.size() > std::size(values)) {
            co_return db::Status::err(db::Error("too many MySQL v2 parameters", 2031));
        }
        bind(parameters, values);
        SbV2Command command = m_call.command();
        command.operation = SB_V2_SEND_EXECUTE;
        command.client = m_client;
        command.statement = statement;
        command.parameters = values;
        command.parameter_count = parameters.size();
        co_return co_await run_pipelined(command);
    }

    /* A pipelined execute that only joins the batch: run where the caller
    stands (no coroutine, no second stack), since the client then never
    reaches its transport. 1 sent, 0 not possible now, -1 failed. */
    int try_send_execute(void* statement, std::span<const db::BindValue> parameters, db::Error& error) {
        SbV2Value values[16];
        if (parameters.size() > std::size(values)) return 0;
        bind(parameters, values);
        SbV2Command command = m_call.command();
        command.operation = SB_V2_TRY_SEND_EXECUTE;
        command.client = m_client;
        command.statement = statement;
        command.parameters = values;
        command.parameter_count = parameters.size();
        auto status = m_call.run_direct(command);
        m_pending = command.pending;
        if (status.is_err()) {
            error = status.error();
            return -1;
        }
        return command.total != 0 ? 1 : 0;
    }

private:
    // The parameters, borrowed: the client sends string values from the
    // caller's memory.
    static void bind(std::span<const db::BindValue> parameters, SbV2Value* values) noexcept {
        for (std::size_t i = 0; i < parameters.size(); ++i) {
            const auto& value = parameters[i];
            values[i] = {static_cast<std::uint32_t>(value.m_kind), value.m_integer, value.m_real,
                         bytes(value.m_bytes)};
        }
    }

    bool run_into(SbV2Command& command, db::ResultSet& out, mem::MemoryResource& resource,
                  db::Error& error) {
        const int fd = owns_transport() ? -1 : m_stream->blocking_fd();
        if (fd < 0 && !owns_transport()) {
            error = db::Error("synchronous MySQL v2 request on a non-blocking connection", 2047);
            return false;
        }
        out.reset(resource);
        const auto before = m_call.bytes_read();
        ResultBuilder builder{&out, &resource};
        command.sink = builder.sink();
        auto status = owns_transport() ? m_call.run_direct(command) : m_call.run_sync(command, fd);
        m_pending = command.pending;
        if (status.is_err()) {
            error = status.error();
            if (error.code() == 2013) m_stream->close();
            return false;
        }
        if (builder.m_failed) {
            error = db::Error("MySQL client out of memory (heap exhausted)", 2008);
            return false;
        }
        out.m_bytes_read = m_call.bytes_read() - before;
        return true;
    }

    Task<db::Status> run_pipelined(SbV2Command& command) {
        auto status = co_await m_call.run(command);
        m_pending = command.pending;
        co_return status;
    }

    Task<db::QueryResult> execute_command(SbV2Command& command, mem::MemoryResource& resource) {
        const auto before = m_call.bytes_read();
        db::ResultSet result(resource);
        ResultBuilder builder{&result, &resource};
        command.sink = builder.sink();
        auto status = co_await m_call.run(command);
        m_pending = command.pending;
        if (status.is_err()) co_return db::QueryResult::err(status.error());
        if (builder.m_failed) {
            co_return db::QueryResult::err(db::Error("cannot allocate MySQL v2 result", 2008));
        }
        result.m_bytes_read = m_call.bytes_read() - before;
        co_return db::QueryResult::ok(std::move(result));
    }

    mem::MemoryResource* m_resource;
    mem::MemoryResource* m_rust_resource;
    db::ConnectionOptions m_options;
    mem::String m_host, m_port, m_user, m_password, m_database, m_socket;
    mem::String m_tls_ca, m_tls_cert, m_tls_key;
    mem::String m_rdma_local;
    // "host:port" for an RDMA connection, built at connect.
    mem::String m_rdma_peer;
    std::unique_ptr<ByteStream, StreamDeleter> m_stream;
    RustCall m_call;
    void* m_client = nullptr;
    std::uint64_t m_generation = 0;
    std::uint32_t m_granted_depth = 0;
    std::uint32_t m_pending = 0;
};

Task<db::QueryResult> RustStatement::execute(std::span<const db::BindValue> parameters,
                                           mem::MemoryResource& resource) {
    if (m_closed || !m_connection->healthy() || m_generation != m_connection->generation()) {
        co_return db::QueryResult::err(db::Error(1243, "HY000", "MySQL v2 statement is closed or stale"));
    }
    if (m_statement == nullptr) {
        if (!parameters.empty()) co_return db::QueryResult::err(db::Error("text statement takes no parameters", 2031));
        co_return co_await m_connection->query(m_sql, resource);
    }
    co_return co_await m_connection->execute(m_statement, parameters, resource);
}

Task<db::Status> RustStatement::send_execute(std::span<const db::BindValue> parameters,
                                            mem::MemoryResource& scratch) {
    if (m_closed || !m_connection->healthy() || m_generation != m_connection->generation()) {
        co_return db::Status::err(db::Error(1243, "HY000", "MySQL v2 statement is closed or stale"));
    }
    if (m_statement == nullptr) {
        if (!parameters.empty()) co_return db::Status::err(db::Error("text statement takes no parameters", 2031));
        co_return co_await m_connection->send_query(m_sql, scratch);
    }
    co_return co_await m_connection->send_execute(m_statement, parameters);
}

int RustStatement::try_send_execute(std::span<const db::BindValue> parameters, db::Error& error) {
    if (m_closed || m_statement == nullptr || !m_connection->healthy() ||
        m_generation != m_connection->generation()) {
        return 0;
    }
    return m_connection->try_send_execute(m_statement, parameters, error);
}

bool RustStatement::execute_into(std::span<const db::BindValue> parameters, db::ResultSet& out,
                                 mem::MemoryResource& resource, db::Error& error) {
    if (m_closed || !m_connection->healthy() || m_generation != m_connection->generation()) {
        error = db::Error(1243, "HY000", "MySQL v2 statement is closed or stale");
        return false;
    }
    if (m_statement == nullptr) {
        if (!parameters.empty()) {
            error = db::Error("text statement takes no parameters", 2031);
            return false;
        }
        return m_connection->query_into(m_sql, out, resource, error);
    }
    return m_connection->execute_into(m_statement, parameters, out, resource, error);
}

Task<db::Status> RustStatement::close() {
    if (m_closed) co_return db::Status::ok();
    m_closed = true;
    if (m_statement == nullptr || !m_connection->healthy() || m_generation != m_connection->generation()) {
        co_return db::Status::ok();
    }
    co_return co_await m_connection->close_statement(m_statement);
}

}  // namespace

Task<db::ConnectResult> connect_v2(const db::ConnectionOptions& options,
                                  mem::MemoryResource& persistent) {
    RustConnection* connection = nullptr;
    try {
        connection = mem::construct<RustConnection>(persistent, persistent, options);
        auto status = co_await connection->connect();
        if (status.is_ok()) co_return db::ConnectResult::ok(static_cast<db::Connection*>(connection));
        connection->destroy(persistent);
        co_return db::ConnectResult::err(status.error());
    } catch (const db::Error& error) {
        if (connection != nullptr) connection->destroy(persistent);
        co_return db::ConnectResult::err(error);
    } catch (const std::exception& failure) {
        if (connection != nullptr) connection->destroy(persistent);
        char message[256];
        std::snprintf(message, sizeof message, "MySQL v2 connect failed: %s", failure.what());
        co_return db::ConnectResult::err(db::Error(message));
    } catch (...) {
        if (connection != nullptr) connection->destroy(persistent);
        co_return db::ConnectResult::err(db::Error("unexpected MySQL v2 connect error"));
    }
}

}  // namespace sb::mysql

extern "C" void* sb_mysql_v2_allocate(std::size_t size, std::size_t alignment) {
    using sb::mysql::AllocationHeader;
    auto* resource = sb::mysql::allocation_resource;
    if (resource == nullptr) return nullptr;
    alignment = std::max(alignment, alignof(AllocationHeader));
    if (size > std::numeric_limits<std::size_t>::max() - alignment - sizeof(AllocationHeader)) return nullptr;
    const auto total = size + alignment + sizeof(AllocationHeader);
    try {
        void* base = resource->allocate(total, alignment);
        const auto address = (reinterpret_cast<std::uintptr_t>(base) + sizeof(AllocationHeader) +
                              alignment - 1) & ~(alignment - 1);
        auto* header = reinterpret_cast<AllocationHeader*>(address) - 1;
        *header = {resource, base, total, alignment};
        return reinterpret_cast<void*>(address);
    } catch (...) {
        return nullptr;
    }
}

extern "C" void sb_mysql_v2_deallocate(void* pointer) {
    if (pointer == nullptr) return;
    const auto header = *(static_cast<sb::mysql::AllocationHeader*>(pointer) - 1);
    header.resource->deallocate(header.base, header.size, header.alignment);
}
