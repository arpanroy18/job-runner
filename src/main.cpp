// probeq — a Tailscale-ready distributed job runner using Google Prequal (NSDI '24).
//
//   probeq schedd      run the scheduler (accepts workers + cli)
//   probeq worker      run a worker agent (with Prequal load-signal module)
//   probeq submit      submit a job (deps, labels, limits, retries)
//   probeq list        list jobs
//   probeq info <job>  job detail + placement reason + output tail
//   probeq logs <job>  captured output tail (-f streams live)
//   probeq wait <job>  block until the job terminates
//   probeq cancel <job>
//   probeq workers     list workers (incl. Tailscale peer, RIF, latency, RTT)
//   probeq drain <w>   pause/resume new assignments on a worker
//   probeq stats       one-line status
//   probeq prequal     inspect Prequal probe pool, parameters, and selection stats
//   probeq tailscale   inspect local Tailscale status, IPs, and tailnet peers
//   probeq top         live dashboard
//
// Global: --addr host:port (or $PROBEQ_ADDR), --token SECRET (or $PROBEQ_TOKEN),
//         --discover [--discover-tag TAG] (auto-discover scheduler on Tailscale).

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "cli/cli.hpp"
#include "common/proto.hpp"
#include "common/tailscale.hpp"
#include "common/util.hpp"
#include "sched/prequal.hpp"
#include "sched/scheduler.hpp"
#include "worker/worker.hpp"

using namespace probeq;

static std::string state_dir() {
    const char* env = getenv("PROBEQ_STATE");
    if (env && *env) return env;
    const char* home = getenv("HOME");
    return std::string(home ? home : ".") + "/.probeq";
}

static int usage() {
    fputs(
        "usage: probeq [global opts] <command> [args]\n"
        "  schedd [--port N] [--bind ADDR|tailscale] [--state-dir DIR]\n"
        "         [--tailscale] [--tailscale-only] [--heartbeat-timeout MS]\n"
        "         [--policy prequal|prequal-sync|bestfit|random]\n"
        "         [--prequal-r-probe F] [--prequal-r-remove F] [--prequal-q-rif F]\n"
        "         [--prequal-pool-size N] [--prequal-max-age-ms N] [--prequal-delta F]\n"
        "         [--prequal-probe-timeout-ms N] [--prequal-idle-ms N]\n"
        "         [--prequal-sync-d N] [--prequal-sync-wait N]\n"
        "         [--prequal-net-latency 0|1] [--prequal-error-threshold F]\n"
        "  worker [--cpus N] [--mem V] [--gpus N] [--name S] [--label K=V]...\n"
        "         [--tailscale] [--probe-port N|-1] [--probe-host H]\n"
        "         [--heartbeat-ms N] [--no-reconnect] [--no-ts-labels]\n"
        "  submit [opts] <cmd> [args...]           (see probeq submit -h)\n"
        "  list | workers | stats | prequal | tailscale | top\n"
        "  info <job> | logs <job> [-f] | wait <job> | cancel <job>\n"
        "  drain <worker> | undrain <worker>       pause/resume new assignments\n"
        "  global: --addr host:port (or $PROBEQ_ADDR, default 127.0.0.1:7890)\n"
        "          --token SECRET (or $PROBEQ_TOKEN)\n"
        "          --discover [--discover-tag TAG]  find scheduler over Tailscale\n",
        stderr);
    return 2;
}

int main(int argc, char** argv) {
    std::vector<std::string> args(argv + 1, argv + argc);
    if (args.empty()) return usage();

    std::string addr_arg, token_arg, discover_tag;
    bool discover = false;
    // Extract global flags before the command (or anywhere for --addr/--token/--discover).
    // Stop scanning at "--" or after submit's command starts.
    for (size_t i = 0; i < args.size();) {
        if (args[i] == "--") break;
        if (args[i] == "--addr" && i + 1 < args.size()) {
            addr_arg = args[i + 1];
            args.erase(args.begin() + (ptrdiff_t)i, args.begin() + (ptrdiff_t)i + 2);
            continue;
        }
        if (args[i] == "--token" && i + 1 < args.size()) {
            token_arg = args[i + 1];
            args.erase(args.begin() + (ptrdiff_t)i, args.begin() + (ptrdiff_t)i + 2);
            continue;
        }
        if (args[i] == "--discover") {
            discover = true;
            args.erase(args.begin() + (ptrdiff_t)i);
            continue;
        }
        if (args[i] == "--discover-tag" && i + 1 < args.size()) {
            discover_tag = args[i + 1];
            discover = true;
            args.erase(args.begin() + (ptrdiff_t)i, args.begin() + (ptrdiff_t)i + 2);
            continue;
        }
        i++;
    }

    if (args.empty()) return usage();

    const std::string& cmd = args[0];
    std::vector<std::string> rest(args.begin() + 1, args.end());

    Addr addr = parse_addr(addr_arg, token_arg);

    if (discover && cmd != "schedd" && cmd != "tailscale") {
        tailscale::TsNode matched;
        std::string found = tailscale::discover_scheduler(addr.port, discover_tag, 600, &matched);
        if (found.empty()) {
            fprintf(stderr, "probeq: no reachable scheduler discovered on Tailscale port %d\n", addr.port);
            return 1;
        }
        addr.host = found;
        fprintf(stderr, "probeq: discovered scheduler at %s (%s)\n",
                found.c_str(), matched.short_name.empty() ? "-" : matched.short_name.c_str());
    }

    if (cmd == "schedd") {
        SchedulerOpts o;
        o.port = addr.port;
        o.state_dir = state_dir();
        o.token = addr.token;

        for (size_t i = 0; i < rest.size(); i++) {
            auto need = [&](const char* f) -> std::string {
                if (i + 1 >= rest.size()) { fprintf(stderr, "probeq: %s needs a value\n", f); exit(2); }
                return rest[++i];
            };
            const std::string& s = rest[i];
            if (s == "--port") {
                o.port = atoi(need("--port").c_str());
                if (o.port < 1 || o.port > 65535) {
                    fprintf(stderr, "probeq: --port must be in [1, 65535]\n");
                    return 2;
                }
            }
            else if (s == "--bind") o.bind_addr = need("--bind");
            else if (s == "--state-dir") o.state_dir = need("--state-dir");
            else if (s == "--tailscale") o.tailscale = true;
            else if (s == "--tailscale-only") o.tailscale_only = true;
            else if (s == "--heartbeat-timeout") o.heartbeat_timeout_ms = strtoll(need("--heartbeat-timeout").c_str(), nullptr, 10);
            else if (s == "--policy") {
                std::string p = need("--policy");
                if (!parse_policy(p, o.prequal.policy)) {
                    fprintf(stderr, "probeq: unknown policy '%s' (want prequal|prequal-sync|bestfit|random)\n", p.c_str());
                    return 2;
                }
            }
            else if (s == "--prequal-r-probe") {
                o.prequal.r_probe = atof(need("--prequal-r-probe").c_str());
                if (o.prequal.r_probe < 0.0) {
                    fprintf(stderr, "probeq: --prequal-r-probe must be >= 0\n");
                    return 2;
                }
            }
            else if (s == "--prequal-r-remove") {
                o.prequal.r_remove = atof(need("--prequal-r-remove").c_str());
                if (o.prequal.r_remove < 0.0) {
                    fprintf(stderr, "probeq: --prequal-r-remove must be >= 0\n");
                    return 2;
                }
            }
            else if (s == "--prequal-q-rif") {
                o.prequal.q_rif = atof(need("--prequal-q-rif").c_str());
                if (o.prequal.q_rif < 0.0 || o.prequal.q_rif > 1.0) {
                    fprintf(stderr, "probeq: --prequal-q-rif must be in [0, 1]\n");
                    return 2;
                }
            }
            else if (s == "--prequal-pool-size") {
                int m = atoi(need("--prequal-pool-size").c_str());
                if (m < 1) { fprintf(stderr, "probeq: --prequal-pool-size must be >= 1\n"); return 2; }
                o.prequal.max_pool_size = (size_t)m;
            }
            else if (s == "--prequal-max-age-ms") {
                o.prequal.max_probe_age_ms = strtoll(need("--prequal-max-age-ms").c_str(), nullptr, 10);
                if (o.prequal.max_probe_age_ms < 0) {
                    fprintf(stderr, "probeq: --prequal-max-age-ms must be >= 0\n");
                    return 2;
                }
            }
            else if (s == "--prequal-delta") {
                o.prequal.delta = atof(need("--prequal-delta").c_str());
                if (o.prequal.delta < 0.0) {
                    fprintf(stderr, "probeq: --prequal-delta must be >= 0\n");
                    return 2;
                }
            }
            else if (s == "--prequal-probe-timeout-ms") {
                o.prequal.probe_timeout_ms = atoi(need("--prequal-probe-timeout-ms").c_str());
                if (o.prequal.probe_timeout_ms < 1) {
                    fprintf(stderr, "probeq: --prequal-probe-timeout-ms must be >= 1\n");
                    return 2;
                }
            }
            else if (s == "--prequal-idle-ms") {
                o.prequal.idle_probe_ms = atoi(need("--prequal-idle-ms").c_str());
                if (o.prequal.idle_probe_ms < 1) {
                    fprintf(stderr, "probeq: --prequal-idle-ms must be >= 1\n");
                    return 2;
                }
            }
            else if (s == "--prequal-sync-d") {
                o.prequal.sync_d = atoi(need("--prequal-sync-d").c_str());
                if (o.prequal.sync_d < 2) { fprintf(stderr, "probeq: --prequal-sync-d must be >= 2\n"); return 2; }
            }
            else if (s == "--prequal-sync-wait") o.prequal.sync_wait = atoi(need("--prequal-sync-wait").c_str());
            else if (s == "--prequal-net-latency") o.prequal.include_net_latency = need("--prequal-net-latency") != "0";
            else if (s == "--prequal-error-threshold") {
                o.prequal.error_threshold = atof(need("--prequal-error-threshold").c_str());
                if (o.prequal.error_threshold < 0.0 || o.prequal.error_threshold > 1.0) {
                    fprintf(stderr, "probeq: --prequal-error-threshold must be in [0, 1]\n");
                    return 2;
                }
            }
            else return usage();
        }
        Scheduler s;
        return s.run(o);
    }

    if (cmd == "worker") {
        WorkerOpts o;
        o.token = addr.token;
        for (size_t i = 0; i < rest.size(); i++) {
            auto need = [&](const char* f) -> std::string {
                if (i + 1 >= rest.size()) { fprintf(stderr, "probeq: %s needs a value\n", f); exit(2); }
                return rest[++i];
            };
            const std::string& s = rest[i];
            if (s == "--cpus") o.cpus = atoi(need("--cpus").c_str());
            else if (s == "--mem" || s == "--memory") {
                o.mem_mb = parse_mem_mb(need("--mem"));
                if (o.mem_mb < 0) { fprintf(stderr, "probeq: bad --mem\n"); return 2; }
            }
            else if (s == "--gpus") o.gpus = atoi(need("--gpus").c_str());
            else if (s == "--gpu") o.gpus = 1;
            else if (s == "--name") o.name = need("--name");
            else if (s == "--label") o.labels.push_back(need("--label"));
            else if (s == "--tailscale") o.tailscale = true;
            else if (s == "--probe-port") o.probe_port = atoi(need("--probe-port").c_str());
            else if (s == "--probe-host") o.probe_host = need("--probe-host");
            else if (s == "--heartbeat-ms") o.heartbeat_ms = atoi(need("--heartbeat-ms").c_str());
            else if (s == "--no-reconnect") o.reconnect = false;
            else if (s == "--no-ts-labels") o.auto_ts_labels = false;
            else return usage();
        }
        return run_worker(addr.host, addr.port, o, state_dir());
    }

    if (cmd == "submit")    return cli_submit(addr, rest);
    if (cmd == "list" || cmd == "ls") return cli_request(addr, (uint8_t)Msg::ListJobs);
    if (cmd == "workers")   return cli_request(addr, (uint8_t)Msg::ListWorkers);
    if (cmd == "stats")     return cli_request(addr, (uint8_t)Msg::Stats);
    if (cmd == "prequal")   return cli_request(addr, (uint8_t)Msg::PrequalStats);
    if (cmd == "tailscale") return cli_tailscale();
    if (cmd == "top")       return cli_top(addr);
    if (cmd == "info" || cmd == "cancel") {
        if (rest.size() != 1) return usage();
        return cli_request(addr, cmd == "info" ? (uint8_t)Msg::JobInfo
                                               : (uint8_t)Msg::CancelJob, rest[0]);
    }
    if (cmd == "wait") {
        if (rest.size() != 1) return usage();
        return cli_wait(addr, rest[0]);
    }
    if (cmd == "logs") {
        if (rest.empty() || rest.size() > 2) return usage();
        bool follow = rest.size() == 2 && (rest[1] == "-f" || rest[1] == "--follow");
        if (rest.size() == 2 && !follow) return usage();
        return cli_logs(addr, rest[0], follow);
    }
    if (cmd == "drain" || cmd == "undrain") {
        if (rest.size() != 1) return usage();
        return cli_request(addr, (uint8_t)Msg::DrainWorker,
                           join_fields({rest[0], cmd == "drain" ? "1" : "0"}));
    }
    return usage();
}
