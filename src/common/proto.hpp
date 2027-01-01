#pragma once

#include <cstdint>
#include <string>
#include <vector>

// Wire protocol: frames are [u32be payload_len | u8 type | payload].
// Payloads are fields joined by FS ('\x1f'); inner lists are joined by
// RS ('\x1e'). Field values must not contain either byte (checked at
// submit time; worker scrubs them from captured output).

namespace probeq {

enum class Msg : uint8_t {
    // optional auth handshake preamble (first frame when token is configured)
    Auth = 0,       // token

    // worker -> scheduler
    Register = 1,   // name, cpus, mem_mb, gpus, labels(RS) [, probe_port, probe_host, ts_host, ts_os, ts_relay]
    Heartbeat,      // worker_id, RS-joined running task ids [, rif, median_lat_us, err_rate_bp]
    TaskResult,     // task_id, exit_code, output_tail [, exec_us]
    LogData,        // task_id, chunk
    ProbeResp,      // probe_id, rif, latency_us, error_rate_bp, sample_count, oldest_inflight_us, echo_ts_us [, error_samples]

    // cli -> scheduler
    Submit = 16,    // name, prio, cpus, mem_mb, gpus, max_retries, cwd,
                    // env(RS), argv(RS), after(RS), require(RS), limit
    ListJobs,       // (empty)
    JobInfo,        // job_id
    CancelJob,      // job_id
    ListWorkers,    // (empty)
    Stats,          // (empty)
    JobState,       // job_id -> reply "state<FS>exit_code"
    DrainWorker,    // worker_id, "1" (drain) or "0" (undrain)
    SubLogs,        // job_id, follow("1"/"0")
    PrequalStats,   // (empty) -> detailed Prequal diagnostics & probe pool

    // scheduler -> worker
    RegAck = 32,    // worker_id
    Assign,         // task_id, job_id, cwd, env(RS), argv(RS), mem_mb, limit
    Kill,           // task_id
    LogSub,         // task_id (start streaming this task's log)
    ProbeReq,       // probe_id, send_ts_us [, token]

    // scheduler -> cli
    Reply = 48,     // free-form text
    Error,          // error text
    LogChunk = 51,  // raw output bytes
    LogEnd,         // stream finished
    AuthAck = 53,   // (empty)
};

std::string join_fields(const std::vector<std::string>& fields);
std::vector<std::string> split_fields(const std::string& payload);

std::string join_list(const std::vector<std::string>& items);
std::vector<std::string> split_list(const std::string& s);

std::string sanitize(std::string s); // replaces FS/RS with spaces

} // namespace probeq
