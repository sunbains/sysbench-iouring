#pragma once

#include <stddef.h>
#include <stdint.h>

// Private C ABI to mysql-client-lib (protocol revision 2). Rust owns the
// opaque client and statement objects. Results are streamed to the caller's
// sink as they are read: every byte range passed to a sink callback is
// borrowed for that call only.
extern "C" {
struct SbV2Bytes { const uint8_t* data; size_t size; };
// A request's error: `code` 0 when it succeeded. The message is written to
// the caller's buffer (NUL-terminated) only when there is an error.
struct SbV2Error {
    int32_t code;
    uint8_t fatal;
    char state[6];
    char* message;
    size_t message_capacity;
};
struct SbV2Value { uint32_t kind; int64_t integer; double real; SbV2Bytes bytes; };
struct SbV2Options {
    SbV2Bytes user, password, database;
    uint32_t max_packet_size;
    uint32_t tls_mode;
    uint8_t tls_verify_server_cert;
    SbV2Bytes server_name, tls_ca, tls_cert, tls_key;
    // Pipelined requests in flight to ask the server for; 0 or 1: none.
    uint16_t pipeline_depth;
    // Write each pipelined request as it is sent, rather than batching them
    // until the next reply is read.
    uint8_t send_now;
    // 0: the byte stream is the read/write callbacks (TCP); 1: RDMA, the
    // client's own queue pair to rdma_peer ("ip:port"), optionally from
    // rdma_local ("ip"). Requests then run on the caller's stack and never
    // call back.
    uint8_t transport;
    SbV2Bytes rdma_peer, rdma_local;
    // RDMA buffers: the message size (it must match the server's
    // roce_frame_size) and the send and receive buffers, a message each;
    // 0: the client library's default.
    uint32_t rdma_frame;
    uint16_t rdma_send_depth, rdma_recv_depth;
    // Connections per socket (multiplexing): above 1, the client opens its
    // own TCP socket (or RDMA queue pair) to rdma_peer and shares it with up
    // to this many connections, each opened on it with no round trip.
    uint16_t connections_per_socket;
    void* context;
    ptrdiff_t (*read)(void*, uint8_t*, size_t);
    ptrdiff_t (*write)(void*, const uint8_t*, size_t);
    // Waiting, for a client that owns its transport (a shared socket, an
    // RDMA queue pair): every wait goes to the caller's scheduler. Each acts
    // on the connection running on the calling thread; in an io_uring
    // runtime it suspends that coroutine, in the blocking architecture it
    // blocks its thread.
    //   wait_fd: until `fd` is ready for `events` (POLLIN/POLLOUT); 0 or -1.
    //   wait_poll: until poll(ctx) != 0; the worker polls it from its loop
    //     and, before sleeping, calls arm(ctx) (nonzero: ready) and waits
    //     on `fd` (fd < 0: none; the worker keeps polling).
    //   park: until wake(token) (or spuriously); a wake before it counts.
    //   wake: from any thread.
    void* token;
    int (*wait_fd)(int fd, uint32_t events);
    int (*wait_poll)(int (*poll)(void*), int (*arm)(void*), void* ctx, int fd);
    void (*park)(void* token);
    void (*wake)(void* token);
};
struct SbV2Column { SbV2Bytes name; uint8_t type; uint16_t flags, charset; };
struct SbV2ResultInfo {
    size_t columns, rows;
    uint64_t affected_rows, last_insert_id;
    uint16_t warnings, status;
};
// Where a result goes: its columns, then each row's fields in order, then
// its counts. Called on the Rust stack; the callbacks must not throw.
struct SbV2Sink {
    void* context;
    void (*columns)(void*, size_t count);
    void (*column)(void*, SbV2Column column);
    void (*field)(void*, SbV2Bytes bytes, uint8_t is_null);
    void (*row_end)(void*);
    void (*done)(void*, SbV2ResultInfo info);
};
enum SbV2Operation : uint32_t {
    SB_V2_CONNECT,
    SB_V2_QUERY,            // sql -> sink
    SB_V2_PREPARE,          // sql -> statement
    SB_V2_EXECUTE,          // statement, parameters -> sink
    SB_V2_CLOSE_STATEMENT,  // statement
    SB_V2_SEND_QUERY,       // sql, pipelined; its reply waits for READ_REPLY
    SB_V2_SEND_EXECUTE,     // statement, parameters, pipelined
    SB_V2_READ_REPLY,       // the oldest pipelined reply's status
    SB_V2_QUERY_STREAM,     // `total` copies of sql, `depth` in flight
    SB_V2_QUIT,             // tells the server; the client is then only dropped
    SB_V2_READ_REPLIES,     // the oldest replies, until `depth` are left unread
    SB_V2_TRY_SEND_EXECUTE, // as SEND_EXECUTE if it only batches; `total` = whether it did
};
struct SbV2Command {
    uint32_t operation;
    void* client;
    void* statement;
    SbV2Bytes sql;
    const SbV2Value* parameters;
    size_t parameter_count;
    SbV2Options options;
    SbV2Sink sink;
    uint32_t depth;
    uint64_t total;
    // Out: pipelined replies sent and not yet read.
    uint32_t pending;
    // Out (CONNECT): the depth the server granted; 0 when pipelining is
    // emulated, one request at a time.
    uint32_t granted_depth;
    SbV2Error error;
};

void sb_mysql_v2_run(SbV2Command* command);
void sb_mysql_v2_drop_client(void* client);
void sb_mysql_v2_drop_statement(void* statement);
void* sb_mysql_v2_allocate(size_t size, size_t alignment);
void sb_mysql_v2_deallocate(void* pointer);
}
