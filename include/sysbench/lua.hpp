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

#pragma once

#include "sysbench/db.hpp"
#include "sysbench/memory.hpp"
#include "sysbench/options.hpp"
#include "sysbench/runtime.hpp"
#include "sysbench/stats.hpp"

#include <cstdint>
#include <string_view>

namespace sb {

// Async-signal-safe cooperative stop request (for SIGINT).
void request_lua_stop() noexcept;

struct LuaRunOptions {
    db::ConnectionOptions m_database;
    std::uint32_t m_threads = 1;
    std::uint32_t m_workers = 0;
    std::uint64_t m_time_seconds = 10;
    std::uint64_t m_events = 0;
    std::uint64_t m_warmup_seconds = 0;
    std::uint64_t m_rate = 0;
    std::uint32_t m_report_interval = 1;
    std::uint32_t m_percentile = 95;
    bool m_histogram = false;
    std::uint64_t m_seed = 0;
    // Each connection (benchmark task) owns two heaps, neither tied to a
    // worker: the Lua heap (the script's state and each event's results) and
    // the connection heap (the MySQL session state and its counters).
    std::uint64_t m_lua_heap_bytes = 1024ull * 1024;
    std::uint64_t m_connection_heap_bytes = 8 * 1024;
};

// Owns the script's bootstrap Lua state and runs benchmark/command states on
// the runtime.  The bootstrap state is used for option discovery and reporting
// hooks; worker states are created on their owning worker and use that worker's
// arena for every Lua allocation.
class LuaEngine {
public:
    LuaEngine(mem::MemoryResource& resource, Options& options,
              std::string_view script_path, std::string_view command,
              int argc, char** argv);
    ~LuaEngine();

    LuaEngine(const LuaEngine&) = delete;
    LuaEngine& operator=(const LuaEngine&) = delete;

    bool load(mem::String& error);
    bool collect_options(mem::String& error);
    bool install_options(mem::String& error);
    [[nodiscard]] bool command_parallel(std::string_view command);
    [[nodiscard]] bool has_global(std::string_view name);

    // Runs the benchmark until its time/event limit, printing periodic and final
    // reports.  Returns 0 on success.
    int run(Runtime& runtime, const LuaRunOptions& run_options);

    // Runs prepare/cleanup/custom commands.  parallel=true executes one state per
    // --threads; otherwise a single state.
    int run_command(Runtime& runtime, const LuaRunOptions& run_options,
                    std::string_view command, bool parallel);

    int call_help();

    void print_help() const;

private:
    struct Impl;
    Impl* m_impl;
};

namespace testing {
// Tests: after `skip` more requests, the next `count` a Lua state hands to its
// connection fail as if their memory could not be had (std::bad_alloc where
// they run).
void fail_requests(int skip, int count) noexcept;
}  // namespace testing

}  // namespace sb
