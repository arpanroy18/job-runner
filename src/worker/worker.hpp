#pragma once

#include <string>
#include <vector>

namespace probeq {

struct WorkerOpts {
    std::string name;                  // default: Tailscale short name or hostname
    int cpus = 0;                      // 0 = hardware_concurrency
    int mem_mb = 0;                    // 0 = system total RAM
    int gpus = 0;
    std::vector<std::string> labels;   // "k=v" placement constraints
    std::string token;                 // optional shared secret ($PROBEQ_TOKEN)
    bool tailscale = false;            // bind probe server to Tailscale IP
    bool auto_ts_labels = true;        // auto-attach ts.* labels if Tailscale present
    int probe_port = 0;                // 0 = ephemeral, -1 = control-channel only
    std::string probe_host;            // optional advertised probe host/IP
    int heartbeat_ms = 2000;
    bool reconnect = true;             // exponential backoff reconnect on drop
};

// Connects to the scheduler, registers, runs a PrequalServer load-signal module
// + optional direct probe listener, and serves Assign/Kill/LogSub/ProbeReq.
// Runs until SIGINT/SIGTERM (or disconnect if !opts.reconnect).
int run_worker(const std::string& host, int port, const WorkerOpts& opts,
               const std::string& state_dir);

} // namespace probeq
