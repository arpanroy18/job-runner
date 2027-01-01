#include "worker.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <fcntl.h>
#include <map>
#include <mutex>
#include <set>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "../common/net.hpp"
#include "../common/proto.hpp"
#include "../common/tailscale.hpp"
#include "../common/util.hpp"
#include "../sched/prequal.hpp"

namespace probeq {

static constexpr size_t kTailBytes = 48 << 10;

namespace {

struct Ctx {
    Conn conn;
    std::mutex send_mu;
    std::mutex run_mu;
    std::map<std::string, pid_t> running; // task_id -> child pgid
    std::set<std::string> active;         // tasks assigned and not yet reaped
    std::set<std::string> cancelled;      // tasks killed via Msg::Kill
    std::set<std::string> streaming;      // tasks with a live log streamer
    std::string id;
    std::string spool_dir;
    std::string token;
    int heartbeat_ms = 2000;
    PrequalServer prequal;
    std::atomic<bool> alive{true};

    bool send(uint8_t type, const std::string& payload) {
        std::lock_guard<std::mutex> lk(send_mu);
        return conn.send_msg(type, payload);
    }
};

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

void mkdir_p(const std::string& dir) {
    for (size_t i = 1; i < dir.size(); i++)
        if (dir[i] == '/') ::mkdir(dir.substr(0, i).c_str(), 0755);
    ::mkdir(dir.c_str(), 0755);
}

std::string read_tail(const std::string& path, size_t max) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) return {};
    off_t size = lseek(fd, 0, SEEK_END);
    off_t off = size > (off_t)max ? size - max : 0;
    std::string out;
    out.resize((size_t)(size - off));
    lseek(fd, off, SEEK_SET);
    ssize_t n = ::read(fd, out.data(), out.size());
    ::close(fd);
    if (n < 0) return {};
    out.resize((size_t)n);
    return sanitize(std::move(out));
}

std::string build_probe_resp(const PrequalServer& srv, const std::string& probe_id,
                             int64_t echo_ts_us) {
    ServerLoadSnapshot s = srv.snapshot(echo_ts_us, now_us());
    int err_bp = (int)std::lround(std::clamp(s.error_rate, 0.0, 1.0) * 10000.0);
    return join_fields({
        probe_id,
        std::to_string(s.rif),
        std::to_string(s.latency_us),
        std::to_string(err_bp),
        std::to_string(s.sample_count),
        std::to_string(s.oldest_inflight_us),
        std::to_string(s.echo_ts_us),
        std::to_string(s.error_samples),
    });
}

// Handles a persistent direct Prequal probe connection from the scheduler.
void serve_probe_conn(std::shared_ptr<Ctx> ctx, Conn pc) {
    pc.set_nodelay(true);
    pc.set_timeouts(15000, 2000);
    while (ctx->alive && !g_stop) {
        uint8_t type = 0;
        std::string payload;
        if (!pc.recv_msg(type, payload)) break;
        if ((Msg)type != Msg::ProbeReq) break;
        auto f = split_fields(payload);
        if (f.empty()) break;
        if (!ctx->token.empty()) {
            std::string presented = f.size() > 2 ? f[2] : "";
            if (!const_time_eq(presented, ctx->token)) {
                pc.send_msg((uint8_t)Msg::Error, "unauthorized probe");
                break;
            }
        }
        int64_t echo_ts = f.size() > 1 ? strtoll(f[1].c_str(), nullptr, 10) : 0;
        if (!pc.send_msg((uint8_t)Msg::ProbeResp, build_probe_resp(ctx->prequal, f[0], echo_ts)))
            break;
    }
}

void probe_accept_loop(std::shared_ptr<Ctx> ctx, int listen_fd) {
    while (ctx->alive && !g_stop) {
        Conn pc = tcp_accept(listen_fd);
        if (!pc) {
            if (errno == EINTR && ctx->alive && !g_stop) continue;
            break;
        }
        std::thread(serve_probe_conn, ctx, std::move(pc)).detach();
    }
}

void stream_task(std::shared_ptr<Ctx> ctx, const std::string& task_id) {
    std::string path = ctx->spool_dir + "/" + task_id + ".log";
    int fd = -1;
    off_t pos = 0;
    for (;;) {
        bool active;
        {
            std::lock_guard<std::mutex> lk(ctx->run_mu);
            active = ctx->active.count(task_id) > 0;
        }
        if (fd < 0) {
            fd = ::open(path.c_str(), O_RDONLY);
            if (fd < 0 && !active) return;
        }
        bool read_any = false;
        if (fd >= 0) {
            char buf[16384];
            lseek(fd, pos, SEEK_SET);
            ssize_t n;
            while ((n = ::read(fd, buf, sizeof(buf))) > 0) {
                pos += n;
                read_any = true;
                if (!ctx->send((uint8_t)Msg::LogData,
                               join_fields({task_id, sanitize(std::string(buf, (size_t)n))})))
                    { ::close(fd); return; }
            }
        }
        if (!active && !read_any) {
            if (fd >= 0) ::close(fd);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
}

void run_task(std::shared_ptr<Ctx> ctx, const std::string& task_id, const std::string& cwd,
              const std::vector<std::string>& env,
              const std::vector<std::string>& argv, int mem_mb, bool limit) {
    std::string log_path = ctx->spool_dir + "/" + task_id + ".log";
    int logfd = ::open(log_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);

    pid_t pid = fork();
    if (pid == 0) {
        setsid(); // own process group -> Kill can take down the whole tree
        if (logfd >= 0) {
            dup2(logfd, STDOUT_FILENO);
            dup2(logfd, STDERR_FILENO);
        }
        if (limit && mem_mb > 0) {
            rlimit rl{(rlim_t)mem_mb << 20, (rlim_t)mem_mb << 20};
            setrlimit(RLIMIT_AS, &rl);
        }
        for (const auto& kv : env) {
            size_t eq = kv.find('=');
            if (eq != std::string::npos)
                setenv(kv.substr(0, eq).c_str(), kv.substr(eq + 1).c_str(), 1);
        }
        if (!cwd.empty() && ::chdir(cwd.c_str()) != 0)
            dprintf(STDERR_FILENO, "chdir(%s) failed\n", cwd.c_str());
        std::vector<char*> args;
        for (const auto& a : argv) args.push_back(const_cast<char*>(a.c_str()));
        args.push_back(nullptr);
        execvp(args[0], args.data());
        dprintf(STDERR_FILENO, "execvp(%s) failed\n", argv[0].c_str());
        _exit(127);
    }
    if (logfd >= 0) ::close(logfd);

    if (pid < 0) {
        int64_t exec_us = ctx->prequal.on_task_finish(task_id, true, false, now_us());
        {
            std::lock_guard<std::mutex> lk(ctx->run_mu);
            ctx->active.erase(task_id);
        }
        ctx->send((uint8_t)Msg::TaskResult,
                  join_fields({task_id, "127", "fork failed", std::to_string(exec_us)}));
        return;
    }
    {
        std::lock_guard<std::mutex> lk(ctx->run_mu);
        ctx->running[task_id] = pid; // pid == pgid after setsid
    }

    int status = 0;
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {}

    bool was_cancelled = false;
    {
        std::lock_guard<std::mutex> lk(ctx->run_mu);
        ctx->running.erase(task_id);
        ctx->active.erase(task_id);
        was_cancelled = ctx->cancelled.erase(task_id) > 0;
    }

    int code = WIFEXITED(status) ? WEXITSTATUS(status)
             : WIFSIGNALED(status) ? 128 + WTERMSIG(status) : -1;
    int64_t exec_us = ctx->prequal.on_task_finish(task_id, code != 0, was_cancelled, now_us());
    ctx->send((uint8_t)Msg::TaskResult,
              join_fields({task_id, std::to_string(code), read_tail(log_path, kTailBytes),
                           std::to_string(exec_us)}));
}

void kill_task(Ctx& ctx, const std::string& task_id) {
    std::lock_guard<std::mutex> lk(ctx.run_mu);
    ctx.cancelled.insert(task_id);
    auto it = ctx.running.find(task_id);
    if (it != ctx.running.end()) ::kill(-it->second, SIGKILL);
}

void heartbeat_loop(std::shared_ptr<Ctx> ctx) {
    int slices = 20;
    int slice_ms = std::max(10, ctx->heartbeat_ms / slices);
    while (ctx->alive && !g_stop) {
        std::vector<std::string> ids;
        {
            std::lock_guard<std::mutex> lk(ctx->run_mu);
            for (auto& [id, _] : ctx->running) ids.push_back(id);
        }
        ServerLoadSnapshot snap = ctx->prequal.snapshot(0, now_us());
        int err_bp = (int)std::lround(std::clamp(snap.error_rate, 0.0, 1.0) * 10000.0);
        if (!ctx->send((uint8_t)Msg::Heartbeat,
                       join_fields({ctx->id, join_list(ids),
                                    std::to_string(snap.rif),
                                    std::to_string(snap.latency_us),
                                    std::to_string(err_bp)})))
            return; // connection dead; main loop notices too
        for (int i = 0; i < slices && ctx->alive && !g_stop; i++)
            std::this_thread::sleep_for(std::chrono::milliseconds(slice_ms));
    }
}

void sleep_interruptible_ms(int ms) {
    int64_t end = now_ms() + ms;
    while (!g_stop && now_ms() < end) {
        int step = (int)std::min<int64_t>(200, end - now_ms());
        std::this_thread::sleep_for(std::chrono::milliseconds(std::max(1, step)));
    }
}

} // namespace

int run_worker(const std::string& host, int port, const WorkerOpts& opts,
               const std::string& state_dir) {
    struct sigaction sa{};
    sa.sa_handler = on_signal;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    signal(SIGPIPE, SIG_IGN);
    g_stop = false;

    std::string spool_dir = state_dir + "/logs";
    mkdir_p(spool_dir);

    // Detect Tailscale identity once (used for auto-labels, probe bind, default name).
    tailscale::TsStatus ts = tailscale::query_status(1500);
    std::string local_ts_ip = ts.available
                                  ? (!ts.self.ipv4.empty() ? ts.self.ipv4 : ts.self.ipv6)
                                  : tailscale::preferred_local_ip();

    std::string name = opts.name;
    if (name.empty()) {
        if (ts.available && !ts.self.short_name.empty()) name = ts.self.short_name;
        else name = hostname();
    }

    int cpus = opts.cpus > 0 ? opts.cpus : (int)std::max(1u, std::thread::hardware_concurrency());
    int mem = opts.mem_mb > 0 ? opts.mem_mb : system_total_mem_mb();

    std::vector<std::string> labels = opts.labels;
    if (opts.auto_ts_labels) {
        std::vector<std::string> auto_l;
        if (ts.available) {
            auto_l = tailscale::auto_labels(ts.self);
        } else if (!local_ts_ip.empty()) {
            auto_l.push_back("ts.ip=" + local_ts_ip);
        }
        for (const auto& l : auto_l) {
            if (std::find(labels.begin(), labels.end(), l) == labels.end())
                labels.push_back(l);
        }
    }

    std::string ts_host = ts.available ? ts.self.short_name : "";
    std::string ts_os = ts.available ? ts.self.os : "";
    std::string ts_relay = ts.available ? ts.self.relay : "";

    int backoff_ms = 1000;
    bool ever_registered = false;

    while (!g_stop) {
        auto ctx = std::make_shared<Ctx>();
        ctx->spool_dir = spool_dir;
        ctx->token = opts.token;
        ctx->heartbeat_ms = std::max(200, opts.heartbeat_ms);

        ctx->conn = tcp_connect(host, port, 5000);
        if (!ctx->conn) {
            log_line("work", "cannot connect to " + host + ":" + std::to_string(port));
            if (!opts.reconnect) return 1;
            log_line("work", "retrying in " + std::to_string(backoff_ms / 1000) + "s");
            sleep_interruptible_ms(backoff_ms);
            backoff_ms = std::min(backoff_ms * 2, 30000);
            continue;
        }

        std::string auth_err;
        if (!client_auth(ctx->conn, opts.token, &auth_err)) {
            log_line("work", "auth failed: " + auth_err);
            return 1; // don't spin on bad credentials
        }

        // Start optional direct Prequal probe listener for out-of-band probing.
        int probe_lfd = -1;
        int actual_probe_port = 0;
        std::string advertised_probe_host = opts.probe_host;
        std::thread probe_thr;
        if (opts.probe_port >= 0) {
            std::string bind_target;
            if (opts.tailscale && !local_ts_ip.empty()) {
                bind_target = local_ts_ip;
                if (advertised_probe_host.empty()) advertised_probe_host = local_ts_ip;
            }
            probe_lfd = tcp_listen_ephemeral(bind_target, opts.probe_port, actual_probe_port);
            if (probe_lfd < 0 && !bind_target.empty()) {
                // Fallback to dual-stack if Tailscale IP bind fails.
                probe_lfd = tcp_listen_ephemeral("", opts.probe_port, actual_probe_port);
            }
            if (probe_lfd >= 0) {
                if (advertised_probe_host.empty() && !local_ts_ip.empty() && opts.tailscale)
                    advertised_probe_host = local_ts_ip;
                probe_thr = std::thread(probe_accept_loop, ctx, probe_lfd);
            } else {
                log_line("work", "direct probe listener unavailable; using control-channel probing");
                actual_probe_port = 0;
            }
        }

        if (!ctx->conn.send_msg((uint8_t)Msg::Register,
                                join_fields({name, std::to_string(cpus),
                                             std::to_string(mem), std::to_string(opts.gpus),
                                             join_list(labels),
                                             std::to_string(actual_probe_port),
                                             advertised_probe_host,
                                             ts_host, ts_os, ts_relay}))) {
            ctx->alive = false;
            if (probe_lfd >= 0) { ::shutdown(probe_lfd, SHUT_RDWR); ::close(probe_lfd); }
            if (probe_thr.joinable()) probe_thr.join();
            if (!opts.reconnect) return 1;
            sleep_interruptible_ms(backoff_ms);
            backoff_ms = std::min(backoff_ms * 2, 30000);
            continue;
        }

        uint8_t type = 0;
        std::string payload;
        if (!ctx->conn.recv_msg(type, payload) || (Msg)type != Msg::RegAck) {
            log_line("work", (Msg)type == Msg::Error ? ("registration rejected: " + payload)
                                                     : "registration rejected");
            ctx->alive = false;
            if (probe_lfd >= 0) { ::shutdown(probe_lfd, SHUT_RDWR); ::close(probe_lfd); }
            if (probe_thr.joinable()) probe_thr.join();
            return 1;
        }

        ctx->id = payload;
        ever_registered = true;
        int64_t up_since = now_ms();
        std::string probe_desc = actual_probe_port > 0
                                     ? (", probe :" + std::to_string(actual_probe_port))
                                     : ", probe ctrl";
        std::string ts_desc = !local_ts_ip.empty() ? (", ts " + local_ts_ip) : "";
        log_line("work", "registered as " + ctx->id + " (" + name + "): " +
                         std::to_string(cpus) + " cpu, " + std::to_string(mem) +
                         " MB, " + std::to_string(opts.gpus) + " gpu" +
                         probe_desc + ts_desc);

        std::thread hb(heartbeat_loop, ctx);

        while (ctx->alive && !g_stop) {
            if (!ctx->conn.recv_msg(type, payload)) break;
            auto f = split_fields(payload);
            if ((Msg)type == Msg::Assign && f.size() >= 5) {
                std::string tid = f[0], cwd = f[2];
                auto env = split_list(f[3]);
                auto argv = split_list(f[4]);
                int mem_mb = f.size() > 5 ? atoi(f[5].c_str()) : 0;
                bool limit = f.size() > 6 && f[6] == "1";
                if (!argv.empty()) {
                    ctx->prequal.on_task_arrive(tid, now_us());
                    {
                        std::lock_guard<std::mutex> lk(ctx->run_mu);
                        ctx->active.insert(tid);
                    }
                    std::thread(run_task, ctx, tid, cwd, env, argv, mem_mb, limit)
                        .detach();
                }
            } else if ((Msg)type == Msg::Kill && f.size() >= 1) {
                kill_task(*ctx, f[0]);
            } else if ((Msg)type == Msg::LogSub && f.size() >= 1) {
                std::lock_guard<std::mutex> lk(ctx->run_mu);
                if (ctx->streaming.insert(f[0]).second)
                    std::thread(stream_task, ctx, f[0]).detach();
            } else if ((Msg)type == Msg::ProbeReq && f.size() >= 1) {
                // Control-channel probe fallback (when direct probe port disabled/unreachable).
                int64_t echo_ts = f.size() > 1 ? strtoll(f[1].c_str(), nullptr, 10) : 0;
                ctx->send((uint8_t)Msg::ProbeResp, build_probe_resp(ctx->prequal, f[0], echo_ts));
            }
        }

        // Connection ended or shutdown requested: clean up children & threads.
        ctx->alive = false;
        ctx->conn.close();
        if (probe_lfd >= 0) {
            ::shutdown(probe_lfd, SHUT_RDWR);
            ::close(probe_lfd);
        }
        {
            std::lock_guard<std::mutex> lk(ctx->run_mu);
            for (auto& [_, pgid] : ctx->running) ::kill(-pgid, SIGKILL);
        }
        if (hb.joinable()) hb.join();
        if (probe_thr.joinable()) probe_thr.join();

        if (g_stop || !opts.reconnect) {
            log_line("work", ctx->id + " stopped");
            return 0;
        }
        if (now_ms() - up_since > 10000) backoff_ms = 1000;
        log_line("work", "lost scheduler connection; reconnecting in " +
                         std::to_string(backoff_ms / 1000) + "s");
        sleep_interruptible_ms(backoff_ms);
        backoff_ms = std::min(backoff_ms * 2, 30000);
    }

    return ever_registered ? 0 : 1;
}

} // namespace probeq
