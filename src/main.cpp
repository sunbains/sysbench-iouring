// Copyright (C) 2026 Sunny Bains
//
// This program is free software; you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation; either version 2 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program; if not, write to the Free Software
// Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA.

#include <print>
#include "sysbench/lua.hpp"
#include "sysbench/memory.hpp"
#include "sysbench/mysql.hpp"
#include "sysbench/numa.hpp"
#include "sysbench/options.hpp"
#include "sysbench/runtime.hpp"
#include "sysbench/socket_io.hpp"

#include <algorithm>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string_view>

namespace {

void handle_signal(int) {
    sb::request_lua_stop();
}

void print_error(sb::mem::String& error) {
    if (!error.empty()) std::println(stderr, "sysbench: {}", error.c_str());
}

void print_version() {
    std::println("sysbench-cpp {} (C++26, io_uring, Lua 5.4)", SYSBENCH_VERSION);
}

void print_builtin_help(sb::Options& options) {
    std::println("Usage: sysbench [options] SCRIPT COMMAND\n");
    std::println("Commands:");
    std::println("  run       Execute the benchmark");
    std::println("  prepare   Create the benchmark dataset");
    std::println("  cleanup   Drop the benchmark dataset");
    std::println("  warmup    Warm up the database cache");
    std::println("  help      Show benchmark-specific help\n");
    std::println("Options:");
    for (std::size_t i = 0; i < options.size(); ++i) {
        const sb::OptionDef* option = options.at(i);
        if (option == nullptr) continue;
        char display[192]{};
        const std::size_t length =
            std::min(option->m_name.size(), sizeof(display) - 1);
        for (std::size_t j = 0; j < length; ++j) {
            display[j] = option->m_name[j] == '_' ? '-' : option->m_name[j];
        }
        std::println("  --{:<28} {} (default: {})", display,
                    option->m_description.c_str(), option->m_value.c_str());
    }
}

struct MemoryDefaults {
    std::uint64_t m_bytes = 4ull * 1024 * 1024 * 1024;
    bool m_populate = false;
};

MemoryDefaults prescan_memory(int argc, char** argv) {
    MemoryDefaults result;
    bool explicit_size = false;
    std::uint64_t threads = 1;
    std::uint64_t connection_heap = (1024ull + 64) * 1024;
    const auto value_of = [&](int& i, std::string_view argument,
                              std::string_view name) -> std::string_view {
        if (argument.starts_with(name) && argument.size() > name.size() &&
            argument[name.size()] == '=') {
            return argument.substr(name.size() + 1);
        }
        if (argument == name && i + 1 < argc) return std::string_view(argv[++i]);
        return {};
    };
    for (int i = 1; i < argc; ++i) {
        const std::string_view argument(argv[i]);
        std::uint64_t parsed = 0;
        if (argument == "--populate-memory") {
            result.m_populate = true;
        } else if (auto v = value_of(i, argument, "--memory-size"); !v.empty()) {
            if (sb::Options::parse_size_value(v, parsed) && parsed > 0) {
                result.m_bytes = parsed;
                explicit_size = true;
            }
        } else if (auto t = value_of(i, argument, "--threads"); !t.empty()) {
            if (sb::Options::parse_size_value(t, parsed) && parsed > 0) threads = parsed;
        } else if (auto h = value_of(i, argument, "--lua-heap-size"); !h.empty()) {
            if (sb::Options::parse_size_value(h, parsed) && parsed > 0)
                connection_heap = parsed + 64 * 1024;
        }
    }
    /* The reservation is address space (MAP_NORESERVE), so without an explicit
    size it simply covers every connection's heap plus the workers. */
    if (!explicit_size) {
        const std::uint64_t needed =
            threads * (connection_heap + 96 * 1024) * 5 / 4 +
            threads * connection_heap * 5 / 4 /* shared sockets' heaps */ + 4ull * 1024 * 1024 * 1024;
        result.m_bytes = std::max(result.m_bytes, needed);
    }
    if (result.m_bytes < 64ull * 1024 * 1024) result.m_bytes = 64ull * 1024 * 1024;
    return result;
}

std::uint64_t choose_worker_heap(std::uint64_t root_capacity,
                                 std::uint64_t main_heap,
                                 std::uint32_t workers,
                                 std::uint64_t buffer_bytes) {
    constexpr std::uint64_t minimum = 4ull * 1024 * 1024;
    constexpr std::uint64_t maximum = 512ull * 1024 * 1024;
    if (root_capacity <= main_heap + buffer_bytes + minimum) return minimum;
    const std::uint64_t available =
        (root_capacity - main_heap - buffer_bytes) * 8 / 10;
    const std::uint64_t per_worker = available / workers;
    return std::clamp<std::uint64_t>(per_worker, minimum, maximum);
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    const MemoryDefaults memory = prescan_memory(argc, argv);
    try {
        sb::mem::GlobalAllocator::instance().initialize(memory.m_bytes, memory.m_populate);
    } catch (const std::exception& error) {
        std::println(stderr, "sysbench: cannot reserve {} bytes: {}",
                     static_cast<unsigned long long>(memory.m_bytes), error.what());
        return EXIT_FAILURE;
    }

    const auto& numa_topology = sb::numa::Topology::instance();
    const int home_node = numa_topology.available() ? numa_topology.home_node() : -1;
    if (home_node >= 0) {
        (void)sb::numa::set_preferred(home_node);
        sb::mem::set_thread_frame_node(home_node);
    }
    const int reserved_cpu = numa_topology.reserved_cpu();
    if (reserved_cpu >= 0) {
        (void)sb::numa::pin_current_thread_to_cpu(
            static_cast<unsigned>(reserved_cpu));
    }
    auto& root = sb::mem::GlobalAllocator::instance().root();
    const std::uint64_t main_heap_bytes =
        std::min<std::uint64_t>(256ull * 1024 * 1024,
                                std::max<std::uint64_t>(16ull * 1024 * 1024,
                                                        memory.m_bytes / 16));
    sb::mem::HeapArena main_heap(root, static_cast<std::size_t>(main_heap_bytes),
                                 "main", home_node);
    sb::Options options(main_heap);

    sb::ParsedArgs parsed;
    sb::mem::String error{sb::mem::Allocator<char>(&main_heap)};
    if (!options.scan_arguments(argc, argv, parsed, error)) {
        print_error(error);
        print_builtin_help(options);
        return EXIT_FAILURE;
    }
    if (parsed.m_version) {
        print_version();
        return EXIT_SUCCESS;
    }
    if (parsed.m_help && parsed.m_script_path.empty()) {
        print_builtin_help(options);
        return EXIT_SUCCESS;
    }

    sb::mysql::register_driver();

    auto engine = sb::mem::construct<sb::LuaEngine>(
        main_heap, main_heap, options, std::string_view(parsed.m_script_path),
        std::string_view(parsed.m_command), argc, argv);
    if (!engine->load(error)) {
        print_error(error);
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    if (!engine->collect_options(error)) {
        print_error(error);
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    if (parsed.m_help) {
        engine->print_help();
        sb::mem::destroy(main_heap, engine);
        return EXIT_SUCCESS;
    }
    if (!options.apply_arguments(argc, argv, parsed, error)) {
        print_error(error);
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    if (!engine->install_options(error)) {
        print_error(error);
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }

    const std::uint32_t threads = static_cast<std::uint32_t>(
        std::max<std::int64_t>(1, options.as_int("threads", 1)));
    const std::uint64_t time_seconds =
        static_cast<std::uint64_t>(std::max<std::int64_t>(0, options.as_int("time", 10)));
    const std::uint64_t events =
        static_cast<std::uint64_t>(std::max<std::int64_t>(0, options.as_int("events", 0)));
    if (parsed.m_command == "run" && time_seconds == 0 && events == 0) {
        std::println(stderr, "sysbench: either --time or --events must be non-zero");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }

    const std::uint32_t workers_setting = static_cast<std::uint32_t>(
        std::max<std::int64_t>(0, options.as_int("workers", 0)));
    /* Each worker owns an io_uring and its share of the connections: it runs
    their events, submits and reaps in batches.  The worker count follows the
    connection count: one worker per --connections-per-worker connections, at
    most one per CPU (and the runtime's limit).  --workers overrides it. */
    /* --io-blocking: sysbench's network architecture.  A blocking
    recv() holds its thread, so each connection gets its own worker. */
    bool blocking_io = options.as_bool("io-blocking", true);
    /* A blocking connection holds a worker, and there are at most kMaxWorkers:
    past that, many connections must share a worker, which only the io_uring
    architecture can do. */
    if (blocking_io && threads > sb::Runtime::kMaxWorkers) {
        std::println(stderr,
                     "sysbench: {} connections exceed {} blocking workers; using the io_uring architecture",
                     threads, sb::Runtime::kMaxWorkers);
        blocking_io = false;
    }
    const std::uint32_t per_worker = blocking_io ? 1u : static_cast<std::uint32_t>(
        std::max<std::int64_t>(1, options.as_int("connections-per-worker", 2)));
    const std::uint32_t cpus = std::max<std::uint32_t>(1, sb::Runtime::hardware_workers());
    /* Blocking I/O holds a worker per connection, so its count is the
    connection count even past the CPU count (as sysbench runs a thread each). */
    std::uint32_t workers =
        workers_setting != 0
            ? workers_setting
            : blocking_io ? std::max<std::uint32_t>(1, threads)
                          : std::min<std::uint32_t>(cpus, (std::max<std::uint32_t>(1, threads) +
                                                           per_worker - 1) / per_worker);
    if (workers > sb::Runtime::kMaxWorkers) {
        if (workers_setting != 0) {
            std::println(stderr, "sysbench: --workers capped at {}",
                         sb::Runtime::kMaxWorkers);
        }
        workers = sb::Runtime::kMaxWorkers;
    }
    const std::uint64_t lua_heap_bytes = std::max<std::uint64_t>(
        1024, options.as_size("lua-heap-size", 1024ull * 1024));
    const std::uint64_t connection_heap_bytes = std::max<std::uint64_t>(
        1024, options.as_size("connection-heap-size", 8 * 1024));
    /* Connections that share sockets keep their client state in a heap per
    worker (the sockets' state is reached from every worker sharing them):
    each holds what its connections' own heaps would. */
    const std::uint64_t shared_heap_bytes =
        options.as_int("mysql-connections-per-socket", 1) > 1
            ? std::min<std::uint64_t>((static_cast<std::uint64_t>(threads) + workers - 1) / workers *
                                              connection_heap_bytes * 5 / 4 + 1024 * 1024,
                                      3ull << 30)
            : 0;
    // A thread's Lua heap is granted half again as headroom (see
    // lua_heap_capacity in lua_engine.cpp).
    const std::uint64_t io_bytes = static_cast<std::uint64_t>(threads) *
                                       (96 * 1024 + lua_heap_bytes + lua_heap_bytes / 2 +
                                        connection_heap_bytes) +
                                   shared_heap_bytes * workers;
    const std::uint64_t worker_heap_bytes =
        choose_worker_heap(root.capacity(), main_heap_bytes, workers, io_bytes);
    const std::uint64_t required =
        main_heap_bytes + worker_heap_bytes * workers + io_bytes;
    if (required > root.capacity() * 9 / 10) {
        std::println(stderr,
                     "sysbench: --memory-size is too small for {} worker(s) and "
                     "{} thread(s); need at least {:.1f} GiB",
                     workers, threads,
                     static_cast<double>(required) * 1.25 /
                         (1024.0 * 1024.0 * 1024.0));
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }

    sb::db::ConnectionOptions database;
    const auto host = options.as_string("mysql-host", "127.0.0.1");
    const auto port = options.as_string("mysql-port", "3306");
    const auto user = options.as_string("mysql-user", "root");
    const auto password = options.as_string("mysql-password", "");
    const auto database_name = options.as_string("mysql-db", "");
    const auto socket_path = options.as_string("mysql-socket", "");
    database.m_host = host;
    database.m_port = port;
    database.m_user = user;
    database.m_password = password;
    database.m_database = database_name;
    database.m_socket_path = socket_path;
    const auto protocol_version = options.as_int("mysql-protocol", 1);
    if (protocol_version != 1 && protocol_version != 2) {
        std::println(stderr, "sysbench: --mysql-protocol must be 1 or 2");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    database.m_protocol_version = static_cast<std::uint32_t>(protocol_version);
    const auto pipeline_depth = options.as_int("mysql-pipeline-depth", 64);
    if (pipeline_depth < 0 || pipeline_depth > 256) {
        std::println(stderr, "sysbench: --mysql-pipeline-depth must be 0..256");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    database.m_pipeline_depth = static_cast<std::uint16_t>(pipeline_depth);
    database.m_send_now = options.as_bool("mysql-send-now", false);
    const auto transport = options.as_string("mysql-transport", "tcp");
    if (transport != "tcp" && transport != "rdma") {
        std::println(stderr, "sysbench: --mysql-transport must be tcp or rdma");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    database.m_rdma = transport == "rdma";
    if (database.m_rdma && database.m_protocol_version != 2) {
        std::println(stderr, "sysbench: --mysql-transport=rdma needs --mysql-protocol=2");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    const auto rdma_local = options.as_string("mysql-rdma-local", "");
    database.m_rdma_local = rdma_local;
    database.m_connections_per_socket = static_cast<std::uint16_t>(
        std::clamp<std::int64_t>(options.as_int("mysql-connections-per-socket", 1), 1, 64));
    database.m_shared_heap_bytes = shared_heap_bytes;
    if (database.m_connections_per_socket > 1 && database.m_protocol_version != 2) {
        std::println(stderr, "sysbench: --mysql-connections-per-socket needs --mysql-protocol=2");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    database.m_rdma_frame = static_cast<std::uint32_t>(
        std::clamp<std::int64_t>(options.as_int("mysql-rdma-frame", 0), 0, 1 << 20));
    database.m_rdma_send_depth = static_cast<std::uint16_t>(
        std::clamp<std::int64_t>(options.as_int("mysql-rdma-send-depth", 0), 0, 1024));
    database.m_rdma_recv_depth = static_cast<std::uint16_t>(
        std::clamp<std::int64_t>(options.as_int("mysql-rdma-recv-depth", 0), 0, 1024));
    database.m_connect_timeout_ms = 5000;
    database.m_steer_rx = options.as_bool("nic-steering", false) && options.as_bool("pin-workers", true);
    const auto ssl_mode = options.as_string("mysql-ssl", "off");
    if (ssl_mode == "on" || ssl_mode == "required") {
        database.m_tls_mode = sb::db::TlsMode::Required;
    } else if (ssl_mode == "preferred") {
        database.m_tls_mode = sb::db::TlsMode::Preferred;
    } else if (ssl_mode == "off" || ssl_mode == "disabled") {
        database.m_tls_mode = sb::db::TlsMode::Disabled;
    } else {
        std::println(stderr, "sysbench: --mysql-ssl must be off, preferred, or required");
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }
    database.m_tls_verify_server_cert =
        options.as_bool("mysql-ssl-verify-server-cert", false);
    database.m_tls_ca = options.as_string("mysql-ssl-ca", "");
    database.m_tls_cert = options.as_string("mysql-ssl-cert", "");
    database.m_tls_key = options.as_string("mysql-ssl-key", "");

    sb::LuaRunOptions run_options;
    run_options.m_database = database;
    run_options.m_threads = threads;
    run_options.m_workers = workers;
    run_options.m_time_seconds = time_seconds;
    run_options.m_events = events;
    run_options.m_warmup_seconds =
        static_cast<std::uint64_t>(std::max<std::int64_t>(0, options.as_int("warmup-time", 0)));
    run_options.m_rate =
        static_cast<std::uint64_t>(std::max<std::int64_t>(0, options.as_int("rate", 0)));
    run_options.m_report_interval = static_cast<std::uint32_t>(
        std::max<std::int64_t>(0, options.as_int("report-interval", 1)));
    run_options.m_percentile = static_cast<std::uint32_t>(
        std::clamp<std::int64_t>(options.as_int("percentile", 95), 0, 100));
    run_options.m_histogram = options.as_bool("histogram", false);
    run_options.m_lua_heap_bytes = lua_heap_bytes;
    run_options.m_connection_heap_bytes = connection_heap_bytes;
    const std::int64_t seed = options.as_int("seed", 0) != 0
                                  ? options.as_int("seed", 0)
                                  : options.as_int("rand-seed", 0);
    run_options.m_seed = static_cast<std::uint64_t>(std::max<std::int64_t>(0, seed));
    const bool numa_enabled = options.as_bool("numa", true);
    const bool pin_workers = options.as_bool("pin-workers", true);
    const std::int64_t stall_seconds =
        std::max<std::int64_t>(0, options.as_int("stall-timeout", 60));

    if (parsed.m_command == "help") {
        const int result = engine->call_help();
        sb::mem::destroy(main_heap, engine);
        return result;
    }

    /* --io-busy-poll=auto follows the host: with
    net.core.busy_read set, every blocking recv() on this host busy-polls the
    NIC (that is what a blocking client gets without asking); io_uring receives
    get the same only through NAPI busy polling, so turn that on. */
    const auto busy_poll_mode = options.as_string("io-busy-poll", "off");
    bool busy_poll = busy_poll_mode == "on";
    if (busy_poll_mode == "auto") {
        if (FILE* file = std::fopen("/proc/sys/net/core/busy_read", "r")) {
            int usec = 0;
            busy_poll = std::fscanf(file, "%d", &usec) == 1 && usec > 0;
            std::fclose(file);
        }
    }

    sb::Runtime runtime;
    try {
        runtime.start(sb::Runtime::Config{
            .m_workers = workers,
            .m_worker_heap_bytes = static_cast<std::size_t>(worker_heap_bytes),
            .m_pin_workers = pin_workers,
            .m_numa_aware = numa_enabled,
            .m_first_cpu = 0,
            .m_stall_timeout = std::chrono::milliseconds(stall_seconds * 1000),
            .m_busy_poll = busy_poll,
            .m_send_zc = options.as_bool("io-send-zc", false),
            .m_multishot_receive = options.as_bool("io-multishot-recv", true),
            .m_direct_send = options.as_bool("io-direct-send", false),
            .m_blocking_io = blocking_io});
    } catch (const std::exception& failure) {
        std::println(stderr, "sysbench: cannot start runtime: {}", failure.what());
        sb::mem::destroy(main_heap, engine);
        return EXIT_FAILURE;
    }

    int result = EXIT_SUCCESS;
    if (parsed.m_command == "run") {
        std::println("sysbench {}: running {} with {} thread(s) on {} worker(s), "
                     "{} NUMA node(s){}",
                     SYSBENCH_VERSION, parsed.m_script_arg.c_str(), threads, workers,
                     numa_topology.node_count(),
                     numa_enabled && numa_topology.available() ? " (node-local)" : "");
        result = engine->run(runtime, run_options);
    } else {
        const bool parallel = engine->command_parallel(parsed.m_command);
        std::println("sysbench {}: executing '{}' with {} thread(s)",
                    SYSBENCH_VERSION, parsed.m_command.c_str(),
                    parallel ? threads : 1u);
        result = engine->run_command(runtime, run_options, parsed.m_command, parallel);
    }

    runtime.shutdown();
    sb::mem::destroy(main_heap, engine);
    return result;
}
