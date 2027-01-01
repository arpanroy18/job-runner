#include "scheduler.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <errno.h>
#include <thread>
#include <unistd.h>

#include "../common/proto.hpp"
#include "../common/util.hpp"

namespace probeq {

static constexpr size_t kMaxJobName = 40;
static constexpr size_t kMaxConcurrentProbes = 8;

namespace {
std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

bool parse_probe_resp_fields(const std::string& worker_id,
                             const std::vector<std::string>& f,
                             int64_t recv_ts_us,
                             ProbeSample& out) {
    if (f.size() < 3) return false;
    out.worker_id = worker_id;
    out.rif = std::max(0, atoi(f[1].c_str()));
    out.latency_us = std::max<int64_t>(0, strtoll(f[2].c_str(), nullptr, 10));
    if (f.size() > 3) {
        int err_bp = atoi(f[3].c_str());
        out.error_rate = std::clamp(err_bp / 10000.0, 0.0, 1.0);
    }
    if (f.size() > 4) out.sample_count = std::max(0, atoi(f[4].c_str()));
    if (f.size() > 5) out.oldest_inflight_us = std::max<int64_t>(0, strtoll(f[5].c_str(), nullptr, 10));
    if (f.size() > 6) {
        int64_t echo_ts = strtoll(f[6].c_str(), nullptr, 10);
        if (echo_ts > 0 && recv_ts_us >= echo_ts)
            out.rtt_us = recv_ts_us - echo_ts;
    }
    if (f.size() > 7) out.error_samples = std::max(0, atoi(f[7].c_str()));
    return true;
}

} // namespace

const char* state_name(JobState s) {
    switch (s) {
        case JobState::Queued:    return "queued";
        case JobState::Blocked:   return "blocked";
        case JobState::Running:   return "running";
        case JobState::Done:      return "done";
        case JobState::Failed:    return "failed";
        case JobState::Cancelled: return "cancelled";
    }
    return "?";
}

static bool is_terminal(JobState s) {
    return s == JobState::Done || s == JobState::Failed || s == JobState::Cancelled;
}

static int to_int(const std::string& s, int fallback = -1) {
    if (s.empty()) return fallback;
    char* end = nullptr;
    long v = strtol(s.c_str(), &end, 10);
    return (end && *end == 0) ? (int)v : fallback;
}

// ---------------------------------------------------------------- main loop

int Scheduler::run(int port, const std::string& state_dir) {
    SchedulerOpts o;
    o.port = port;
    o.state_dir = state_dir;
    return run(o);
}

int Scheduler::run(const SchedulerOpts& opts) {
    opts_ = opts;
    if (opts_.heartbeat_timeout_ms < 1000) opts_.heartbeat_timeout_ms = 1000;
    prequal_.set_config(opts_.prequal);
    g_stop = false;
    stopping_ = false;

    if (!journal_.open(opts_.state_dir + "/journal")) {
        log_line("sched", "cannot open journal in " + opts_.state_dir);
        return 1;
    }
    recover();

    // Detect Tailscale status (used for --tailscale bind + peer enrichment).
    ts_status_ = tailscale::query_status(1500);
    std::string bind_target = opts_.bind_addr;
    if (opts_.tailscale && bind_target.empty()) {
        std::string ts_ip = ts_status_.available
                                ? (!ts_status_.self.ipv4.empty() ? ts_status_.self.ipv4
                                                                 : ts_status_.self.ipv6)
                                : tailscale::preferred_local_ip();
        if (!ts_ip.empty()) {
            bind_target = ts_ip;
        } else {
            log_line("sched", "warning: --tailscale set but no local Tailscale IP found; "
                              "binding all interfaces");
        }
    }

    int lfd = tcp_listen(bind_target, opts_.port);
    if (lfd < 0) {
        log_line("sched", "cannot listen on " +
                          (bind_target.empty() ? std::string("*") : bind_target) +
                          ":" + std::to_string(opts_.port) + ": " + strerror(errno));
        return 1;
    }
    bind_ip_desc_ = (bind_target.empty() ? "*" : bind_target) + ":" + std::to_string(opts_.port);

    struct sigaction sa{};
    sa.sa_handler = on_signal;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    signal(SIGPIPE, SIG_IGN);

    std::string flags;
    if (opts_.tailscale_only) flags += ", tailscale-only";
    if (!opts_.token.empty()) flags += ", auth=token";
    if (ts_status_.available && !ts_status_.self.short_name.empty())
        flags += ", ts=" + ts_status_.self.short_name;

    log_line("sched", "listening on " + bind_ip_desc_ +
                      ", policy " + policy_name(opts_.prequal.policy) +
                      flags +
                      ", state dir " + opts_.state_dir);

    std::thread janitor(&Scheduler::janitor_loop, this);
    std::thread prober;
    if (opts_.prequal.policy == SchedPolicy::Prequal)
        prober = std::thread(&Scheduler::prober_loop, this);
    std::thread sync_disp;
    if (opts_.prequal.policy == SchedPolicy::PrequalSync)
        sync_disp = std::thread(&Scheduler::sync_dispatch_loop, this);

    while (!g_stop) {
        Conn c = tcp_accept(lfd);
        if (!c) {
            if (errno == EINTR) continue;
            break;
        }
        std::thread([this, c = std::move(c)]() mutable { serve_conn(std::move(c)); }).detach();
    }

    stopping_ = true;
    {
        std::lock_guard<std::mutex> lk(prober_mu_);
        prober_wake_ = true;
    }
    prober_cv_.notify_all();
    {
        std::lock_guard<std::mutex> lk(sync_mu_);
        sync_wake_ = true;
    }
    sync_cv_.notify_all();

    ::close(lfd);
    janitor.join();
    if (prober.joinable()) prober.join();
    if (sync_disp.joinable()) sync_disp.join();
    while (active_sync_probes_.load() > 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    {
        std::lock_guard<std::mutex> lk(mu_);
        maybe_compact(true);
    }
    log_line("sched", "stopped");
    return 0;
}

void Scheduler::serve_conn(Conn c) {
    // Optional Tailscale-only network guard (always permits loopback).
    if (opts_.tailscale_only) {
        std::string pip = c.peer_ip();
        if (!tailscale::is_tailscale_or_loopback(pip)) {
            log_line("sched", "rejected non-tailscale peer " + c.peer);
            c.send_msg((uint8_t)Msg::Error, "access denied: tailscale-only scheduler");
            return;
        }
    }

    uint8_t type = 0;
    std::string payload;
    if (!c.recv_msg(type, payload)) return;

    // Optional shared-secret authentication preamble.
    if (!opts_.token.empty()) {
        if ((Msg)type != Msg::Auth || !const_time_eq(payload, opts_.token)) {
            log_line("sched", "auth rejected from " + c.peer);
            c.send_msg((uint8_t)Msg::Error, "unauthorized: invalid or missing token");
            return;
        }
        if (!c.send_msg((uint8_t)Msg::AuthAck, "")) return;
        if (!c.recv_msg(type, payload)) return;
    } else if ((Msg)type == Msg::Auth) {
        // Client sent token to an open scheduler; ack politely and continue.
        if (!c.send_msg((uint8_t)Msg::AuthAck, "")) return;
        if (!c.recv_msg(type, payload)) return;
    }

    auto f = split_fields(payload);

    if ((Msg)type == Msg::Register) {
        on_register(std::move(c), f); // owns conn, runs until worker drops
        return;
    }

    if ((Msg)type == Msg::SubLogs) {
        std::lock_guard<std::mutex> lk(mu_);
        on_sub_logs(std::move(c), f); // owns conn until LogEnd
        return;
    }

    std::string reply;
    bool need_sync_wake = false;
    {
        std::lock_guard<std::mutex> lk(mu_);
        switch ((Msg)type) {
            case Msg::Submit:
                on_submit(c, f);
                return;
            case Msg::CancelJob:
                on_cancel(c, f);
                return;
            case Msg::ListJobs:     reply = job_table(); break;
            case Msg::ListWorkers:  reply = worker_table(); break;
            case Msg::JobInfo:      reply = f.empty() ? "usage: info <job>" : job_info(f[0]); break;
            case Msg::Stats:        reply = stats(); break;
            case Msg::PrequalStats: reply = prequal_report(); break;
            case Msg::JobState: {
                auto it = f.empty() ? jobs_.end() : jobs_.find(f[0]);
                reply = it == jobs_.end()
                        ? "unknown"
                        : join_fields({state_name(it->second.state),
                                       std::to_string(it->second.exit_code)});
                break;
            }
            case Msg::DrainWorker: {
                if (f.size() < 2) {
                    c.send_msg((uint8_t)Msg::Error, "usage: drain <worker> [0|1]");
                    return;
                }
                auto it = workers_.find(f[0]);
                if (it == workers_.end() || !it->second->alive) {
                    c.send_msg((uint8_t)Msg::Error, "no live worker: " + f[0]);
                    return;
                }
                it->second->draining = f[1] != "0";
                if (it->second->draining) {
                    prequal_.remove_worker(it->first);
                } else {
                    notify_prober();
                }
                c.send_msg((uint8_t)Msg::Reply,
                           f[0] + (it->second->draining ? " draining\n" : " undrained\n"));
                if (opts_.prequal.policy == SchedPolicy::PrequalSync) need_sync_wake = true;
                else dispatch_locked();
                break;
            }
            default:
                c.send_msg((uint8_t)Msg::Error, "unknown request");
                return;
        }
    }
    if (need_sync_wake) notify_dispatch();
    if (!reply.empty()) c.send_msg((uint8_t)Msg::Reply, reply);
}

// ------------------------------------------------------------------ workers

void Scheduler::on_register(Conn c, const std::vector<std::string>& f) {
    if (f.size() < 4) {
        c.send_msg((uint8_t)Msg::Error, "bad register");
        return;
    }
    std::shared_ptr<Worker> w;
    std::string wid;
    {
        std::lock_guard<std::mutex> lk(mu_);
        wid = "w-" + std::to_string(next_worker_++);
        w = std::make_shared<Worker>();
        w->id = wid;
        w->name = f[0].empty() ? wid : f[0];
        w->peer = c.peer;
        w->peer_ip = c.peer_ip();
        w->is_tailscale = tailscale::is_tailscale_ip(w->peer_ip);
        w->cpus = std::max(1, to_int(f[1], 1));
        w->mem_mb = std::max(0, to_int(f[2], 0));
        w->gpus = std::max(0, to_int(f[3], 0));
        if (f.size() > 4)
            for (const auto& l : split_list(f[4]))
                if (!l.empty()) w->labels.insert(l);
        if (f.size() > 5) w->probe_port = std::max(0, to_int(f[5], 0));
        if (f.size() > 6 && !f[6].empty()) w->probe_host = f[6];
        else w->probe_host = w->peer_ip;
        if (f.size() > 7) w->ts_host = f[7];
        if (f.size() > 8) w->ts_os = f[8];
        if (f.size() > 9) w->ts_relay = f[9];

        // Enrich from scheduler's view of tailnet if worker didn't supply metadata.
        if (ts_status_.available) {
            if (const auto* n = tailscale::find_node_by_ip(ts_status_, w->peer_ip)) {
                w->is_tailscale = true;
                if (w->ts_host.empty()) w->ts_host = n->short_name;
                if (w->ts_os.empty()) w->ts_os = n->os;
                if (w->ts_relay.empty()) w->ts_relay = n->relay;
            }
        }

        w->last_seen = now_ms();
        w->conn = std::move(c);
        workers_.emplace(wid, w);
        if (!send_to_worker(*w, (uint8_t)Msg::RegAck, wid)) {
            workers_.erase(wid);
            return;
        }

        std::string extra;
        if (w->probe_port > 0) extra += ", probe " + format_peer(w->probe_host, (uint16_t)w->probe_port);
        else extra += ", probe ctrl";
        if (w->is_tailscale) extra += ", ts";
        log_line("sched", "worker " + wid + " (" + w->name + ") up: " +
                          std::to_string(w->cpus) + " cpu, " +
                          std::to_string(w->mem_mb) + " MB, " +
                          std::to_string(w->gpus) + " gpu" + extra);
        if (opts_.prequal.policy != SchedPolicy::PrequalSync) dispatch_locked();
    }

    notify_prober();
    if (opts_.prequal.policy == SchedPolicy::PrequalSync) notify_dispatch();

    for (;;) {
        uint8_t type = 0;
        std::string payload;
        if (!w->conn.recv_msg(type, payload)) break;
        auto mf = split_fields(payload);

        // Handle control-channel probe responses outside mu_ to unblock waiting prober immediately.
        if ((Msg)type == Msg::ProbeResp) {
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (w->alive) w->last_seen = now_ms();
            }
            on_probe_resp_ctrl(wid, mf);
            continue;
        }

        bool need_sync_wake = false;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (!w->alive) break;
            w->last_seen = now_ms();
            if ((Msg)type == Msg::TaskResult) {
                on_task_result(mf);
                if (opts_.prequal.policy == SchedPolicy::PrequalSync) need_sync_wake = true;
            } else if ((Msg)type == Msg::LogData) {
                on_log_data(mf);
            } else if ((Msg)type == Msg::Heartbeat) {
                on_heartbeat(*w, mf);
            }
        }
        if (need_sync_wake) notify_dispatch();
    }

    {
        std::lock_guard<std::mutex> lk(mu_);
        if (w->alive) kill_worker(*w);
        if (opts_.prequal.policy != SchedPolicy::PrequalSync) dispatch_locked();
    }
    drop_probe_link(wid);
    if (opts_.prequal.policy == SchedPolicy::PrequalSync) notify_dispatch();
}

void Scheduler::on_heartbeat(Worker& w, const std::vector<std::string>& f) {
    // Heartbeat: worker_id, running_ids(RS) [, rif, median_lat_us, err_rate_bp]
    if (f.size() >= 3) {
        int rif = std::max(0, to_int(f[2], 0));
        int64_t lat = f.size() > 3 ? strtoll(f[3].c_str(), nullptr, 10) : -1;
        double err = f.size() > 4 ? std::clamp(to_int(f[4], 0) / 10000.0, 0.0, 1.0) : -1.0;
        prequal_.update_heartbeat_signal(w.id, rif, lat, err, now_ms());
    }
}

void Scheduler::kill_worker(Worker& w) {
    w.alive = false;
    w.conn.close();
    prequal_.remove_worker(w.id);
    auto lost = std::move(w.tasks);
    w.used_cpus = w.used_mem = w.used_gpus = 0;
    log_line("sched", "worker " + w.id + " lost");
    for (const auto& tid : lost) {
        auto it = tasks_.find(tid);
        if (it == tasks_.end()) continue;
        Task t = it->second;
        tasks_.erase(it);
        auto jit = jobs_.find(t.job_id);
        if (jit == jobs_.end()) continue;
        Job& j = jit->second;
        j.worker_id.clear();
        j.task_id.clear();
        fail_or_retry(j, "worker lost");
    }
}

bool Scheduler::send_to_worker(Worker& w, uint8_t type, const std::string& payload) {
    std::lock_guard<std::mutex> lk(w.conn_mu);
    return w.conn.send_msg(type, payload);
}

// ------------------------------------------------------------------ probing

void Scheduler::notify_prober() {
    if (opts_.prequal.policy != SchedPolicy::Prequal) return;
    {
        std::lock_guard<std::mutex> lk(prober_mu_);
        prober_wake_ = true;
    }
    prober_cv_.notify_one();
}

void Scheduler::notify_dispatch() {
    if (opts_.prequal.policy == SchedPolicy::PrequalSync) {
        {
            std::lock_guard<std::mutex> lk(sync_mu_);
            sync_wake_ = true;
        }
        sync_cv_.notify_one();
    }
}

void Scheduler::drop_probe_link(const std::string& worker_id) {
    std::lock_guard<std::mutex> lk(probe_links_mu_);
    probe_links_.erase(worker_id);
}

std::vector<ProbeTarget> Scheduler::snapshot_live_targets_locked() const {
    std::vector<ProbeTarget> out;
    out.reserve(workers_.size());
    for (const auto& [_, wp] : workers_) {
        if (!wp->alive || wp->draining) continue;
        out.push_back(ProbeTarget{wp->id, wp->probe_host, wp->probe_port, wp});
    }
    return out;
}

bool Scheduler::probe_worker_direct(const ProbeTarget& t, const std::string& probe_id,
                                    int64_t send_ts_us, ProbeSample& out) {
    if (t.probe_port <= 0 || t.probe_host.empty()) return false;
    std::shared_ptr<ProbeLink> link;
    {
        std::lock_guard<std::mutex> lk(probe_links_mu_);
        auto& slot = probe_links_[t.worker_id];
        if (!slot) slot = std::make_shared<ProbeLink>();
        link = slot;
    }

    int timeout_ms = std::max(50, opts_.prequal.probe_timeout_ms);
    std::lock_guard<std::mutex> lk(link->mu);
    if (!link->conn) {
        link->conn = tcp_connect(t.probe_host, t.probe_port, timeout_ms);
        if (!link->conn) return false;
        link->conn.set_nodelay(true);
        link->conn.set_timeouts(timeout_ms, timeout_ms);
    }

    std::string req = opts_.token.empty()
                          ? join_fields({probe_id, std::to_string(send_ts_us)})
                          : join_fields({probe_id, std::to_string(send_ts_us), opts_.token});
    if (!link->conn.send_msg((uint8_t)Msg::ProbeReq, req)) {
        link->conn.close();
        return false;
    }
    uint8_t rtype = 0;
    std::string body;
    if (!link->conn.recv_msg(rtype, body) || (Msg)rtype != Msg::ProbeResp) {
        link->conn.close();
        return false;
    }
    int64_t recv_ts_us = now_us();
    auto f = split_fields(body);
    if (f.empty() || f[0] != probe_id) {
        link->conn.close();
        return false;
    }
    return parse_probe_resp_fields(t.worker_id, f, recv_ts_us, out);
}

bool Scheduler::probe_worker_ctrl(const ProbeTarget& t, const std::string& probe_id,
                                  int64_t send_ts_us, ProbeSample& out) {
    if (!t.worker || !t.worker->alive) return false;
    auto pending = std::make_shared<PendingCtrlProbe>();
    {
        std::lock_guard<std::mutex> lk(pending_probes_mu_);
        pending_ctrl_probes_[probe_id] = pending;
    }

    std::string req = join_fields({probe_id, std::to_string(send_ts_us)});
    if (!send_to_worker(*t.worker, (uint8_t)Msg::ProbeReq, req)) {
        std::lock_guard<std::mutex> lk(pending_probes_mu_);
        pending_ctrl_probes_.erase(probe_id);
        return false;
    }

    int timeout_ms = std::max(50, opts_.prequal.probe_timeout_ms);
    bool ok = false;
    {
        std::unique_lock<std::mutex> lk(pending->mu);
        ok = pending->cv.wait_for(lk, std::chrono::milliseconds(timeout_ms),
                                  [&] { return pending->done || stopping_.load(); });
        if (ok && pending->done) out = pending->sample;
        else ok = false;
    }
    {
        std::lock_guard<std::mutex> lk(pending_probes_mu_);
        pending_ctrl_probes_.erase(probe_id);
    }
    return ok;
}

void Scheduler::on_probe_resp_ctrl(const std::string& worker_id,
                                   const std::vector<std::string>& f) {
    if (f.empty()) return;
    std::shared_ptr<PendingCtrlProbe> pending;
    {
        std::lock_guard<std::mutex> lk(pending_probes_mu_);
        auto it = pending_ctrl_probes_.find(f[0]);
        if (it == pending_ctrl_probes_.end()) return;
        pending = it->second;
    }
    int64_t recv_ts_us = now_us();
    ProbeSample s;
    if (!parse_probe_resp_fields(worker_id, f, recv_ts_us, s)) return;
    {
        std::lock_guard<std::mutex> lk(pending->mu);
        pending->sample = std::move(s);
        pending->done = true;
    }
    pending->cv.notify_one();
}

bool Scheduler::probe_worker(const ProbeTarget& t, ProbeSample& out) {
    std::string probe_id = "p-" + std::to_string(next_probe_++);
    int64_t send_ts_us = now_us();
    prequal_.record_probe_sent(1);
    if (probe_worker_direct(t, probe_id, send_ts_us, out)) return true;
    // Fallback over control channel (e.g. asymmetric Tailscale firewall or probe-port disabled).
    if (probe_worker_ctrl(t, probe_id, send_ts_us, out)) return true;
    prequal_.record_probe_failure();
    return false;
}

void Scheduler::prober_loop() {
    int idle_ms = std::max(100, opts_.prequal.idle_probe_ms);
    while (!stopping_) {
        {
            std::unique_lock<std::mutex> lk(prober_mu_);
            prober_cv_.wait_for(lk, std::chrono::milliseconds(idle_ms),
                                [&] { return prober_wake_ || stopping_.load(); });
            prober_wake_ = false;
        }
        if (stopping_) break;

        std::vector<ProbeTarget> live;
        {
            std::lock_guard<std::mutex> lk(mu_);
            live = snapshot_live_targets_locked();
        }
        if (live.empty()) continue;

        int want = prequal_.take_pending_probes();
        int64_t now = now_ms();
        if (want <= 0 && now - last_probe_ts_.load() >= idle_ms) {
            // Idle refresh keeps probe pool populated and accurate during quiet periods.
            want = (int)std::min(live.size(), (size_t)std::max(1, (int)std::ceil(opts_.prequal.r_probe)));
        }
        if (want <= 0) continue;

        last_probe_ts_.store(now);
        want = std::min(want, 32);

        std::unordered_map<std::string, ProbeTarget> by_id;
        std::vector<std::string> ids;
        ids.reserve(live.size());
        for (const auto& t : live) {
            ids.push_back(t.worker_id);
            by_id.emplace(t.worker_id, t);
        }

        // Sample uniformly at random without replacement in rounds.
        std::vector<ProbeTarget> batch;
        batch.reserve((size_t)want);
        while ((int)batch.size() < want) {
            size_t need = (size_t)(want - (int)batch.size());
            auto picked = prequal_.sample_targets(ids, need);
            if (picked.empty()) break;
            for (const auto& id : picked) batch.push_back(by_id.at(id));
        }

        size_t n_live = live.size();
        // Run probes in bounded parallel waves so a slow/dead Tailscale node never stalls the rest.
        for (size_t off = 0; off < batch.size() && !stopping_; off += kMaxConcurrentProbes) {
            size_t end = std::min(batch.size(), off + kMaxConcurrentProbes);
            std::vector<std::thread> thrs;
            thrs.reserve(end - off);
            for (size_t i = off; i < end; i++) {
                ProbeTarget tgt = batch[i];
                thrs.emplace_back([this, tgt, n_live]() {
                    ProbeSample s;
                    if (probe_worker(tgt, s))
                        prequal_.record_probe(s, n_live, now_ms());
                });
            }
            for (auto& th : thrs) th.join();
        }
    }
}

std::vector<ProbeSample> Scheduler::probe_sync_batch(const std::vector<ProbeTarget>& targets,
                                                     int fanout, int wait_n) {
    if (targets.empty()) return {};
    std::unordered_map<std::string, ProbeTarget> by_id;
    std::vector<std::string> ids;
    ids.reserve(targets.size());
    for (const auto& t : targets) {
        ids.push_back(t.worker_id);
        by_id.emplace(t.worker_id, t);
    }
    int d = std::max(1, std::min(fanout, (int)targets.size()));
    int quorum = wait_n > 0 ? std::min(wait_n, d) : std::max(1, d - 1);
    auto picked = prequal_.sample_targets(ids, (size_t)d);

    struct SharedState {
        std::mutex mu;
        std::condition_variable cv;
        std::vector<ProbeSample> results;
        int finished = 0;
        int total = 0;
    };
    auto st = std::make_shared<SharedState>();
    st->total = (int)picked.size();

    for (const auto& wid : picked) {
        ProbeTarget tgt = by_id.at(wid);
        active_sync_probes_.fetch_add(1);
        std::thread([this, tgt, st]() {
            ProbeSample s;
            bool ok = probe_worker(tgt, s);
            {
                std::lock_guard<std::mutex> lk(st->mu);
                if (ok) st->results.push_back(std::move(s));
                st->finished++;
            }
            st->cv.notify_all();
            active_sync_probes_.fetch_sub(1);
        }).detach();
    }

    int timeout_ms = std::max(50, opts_.prequal.probe_timeout_ms);
    std::unique_lock<std::mutex> lk(st->mu);
    st->cv.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&] {
        return (int)st->results.size() >= quorum || st->finished >= st->total || stopping_.load();
    });
    return st->results;
}

// ------------------------------------------------------------------ dispatch

bool Scheduler::worker_fits(const Worker& w, const Job& j) const {
    if (!w.alive || w.draining) return false;
    if (w.cpus - w.used_cpus < j.cpus) return false;
    if (w.mem_mb - w.used_mem < j.mem_mb) return false;
    if (w.gpus - w.used_gpus < j.gpus) return false;
    for (const auto& r : j.require)
        if (!w.labels.count(r)) return false;
    return true;
}

void Scheduler::promote_blocked() {
    for (auto& [_, j] : jobs_) {
        if (j.state != JobState::Blocked) continue;
        bool bad_dep = false;
        for (const auto& d : j.after) {
            auto it = jobs_.find(d);
            if (it != jobs_.end() && it->second.state != JobState::Done) {
                if (it->second.state == JobState::Failed ||
                    it->second.state == JobState::Cancelled)
                    bad_dep = true;
            }
        }
        if (bad_dep) {
            j.note = "dependency failed";
            finish_job(j, JobState::Failed);
            log_line("sched", "job " + j.id + " failed (dependency failed)");
        } else {
            bool all_done = true;
            for (const auto& d : j.after) {
                auto it = jobs_.find(d);
                if (it == jobs_.end() || it->second.state != JobState::Done)
                    all_done = false;
            }
            if (all_done) {
                j.state = JobState::Queued;
                j.ready_ts = 0;
                journal_state(j);
                log_line("sched", "job " + j.id + " unblocked");
            }
        }
    }
}

bool Scheduler::assign_job_locked(Job& j, Worker& w, const std::string& reason, int64_t now) {
    Task t;
    t.id = "t-" + std::to_string(next_task_++);
    t.job_id = j.id;
    t.worker_id = w.id;
    std::string payload = join_fields({t.id, j.id, j.cwd, join_list(j.env),
                                       join_list(j.argv), std::to_string(j.mem_mb),
                                       j.limit ? "1" : "0"});
    if (!send_to_worker(w, (uint8_t)Msg::Assign, payload)) {
        kill_worker(w);
        return false;
    }
    w.used_cpus += j.cpus;
    w.used_mem += j.mem_mb;
    w.used_gpus += j.gpus;
    w.tasks.insert(t.id);
    tasks_.emplace(t.id, t);
    j.runs++;
    j.state = JobState::Running;
    j.start_ts = now;
    j.ready_ts = 0;
    j.worker_id = w.id;
    j.task_id = t.id;
    j.place_reason = reason;
    journal_state(j);
    log_line("sched", "job " + j.id + " -> " + w.id + " (run " +
                      std::to_string(j.runs) + ", " + reason + ")");
    auto it = subs_.find(j.id);
    if (it != subs_.end() && !it->second.empty())
        send_to_worker(w, (uint8_t)Msg::LogSub, t.id);
    return true;
}

void Scheduler::dispatch_locked() {
    promote_blocked();
    if (opts_.prequal.policy == SchedPolicy::PrequalSync) return; // handled by sync_dispatch_loop

    std::vector<Job*> queued;
    int64_t now = now_ms();
    for (auto& [_, j] : jobs_)
        if (j.state == JobState::Queued && j.ready_ts <= now) queued.push_back(&j);
    std::sort(queued.begin(), queued.end(), [](const Job* a, const Job* b) {
        return a->prio != b->prio ? a->prio > b->prio : a->submit_ts < b->submit_ts;
    });

    bool dispatched_any = false;
    for (Job* j : queued) {
        std::vector<std::shared_ptr<Worker>> eligible;
        for (auto& [_, wp] : workers_)
            if (worker_fits(*wp, *j)) eligible.push_back(wp);
        if (eligible.empty()) continue;

        Worker* chosen = nullptr;
        std::string reason;

        if (opts_.prequal.policy == SchedPolicy::BestFit) {
            for (auto& wp : eligible) {
                int free_cpu = wp->cpus - wp->used_cpus;
                if (!chosen || free_cpu < chosen->cpus - chosen->used_cpus)
                    chosen = wp.get();
            }
            reason = "bestfit";
        } else if (opts_.prequal.policy == SchedPolicy::Random) {
            std::vector<std::string> ids;
            ids.reserve(eligible.size());
            for (auto& wp : eligible) ids.push_back(wp->id);
            std::string cid = prequal_.select_random(ids);
            auto it = workers_.find(cid);
            if (it != workers_.end()) chosen = it->second.get();
            reason = "random";
        } else {
            // Async Prequal (HCL rule on active probe pool, off critical path!)
            std::vector<std::string> ids;
            ids.reserve(eligible.size());
            for (auto& wp : eligible) ids.push_back(wp->id);
            std::string cid = prequal_.select_async(ids, now, &reason);
            auto it = workers_.find(cid);
            if (it != workers_.end()) chosen = it->second.get();
            reason = "prequal/" + reason;
        }

        if (!chosen) continue;
        if (assign_job_locked(*j, *chosen, reason, now))
            dispatched_any = true;
    }

    if (dispatched_any && opts_.prequal.policy == SchedPolicy::Prequal)
        notify_prober();
}

void Scheduler::sync_dispatch_loop() {
    while (!stopping_) {
        {
            std::unique_lock<std::mutex> lk(sync_mu_);
            sync_cv_.wait_for(lk, std::chrono::milliseconds(250),
                              [&] { return sync_wake_ || stopping_.load(); });
            sync_wake_ = false;
        }
        if (stopping_) break;

        for (; !stopping_;) {
            std::string job_id;
            std::vector<ProbeTarget> targets;
            std::vector<std::string> eligible_ids;
            {
                std::lock_guard<std::mutex> lk(mu_);
                promote_blocked();
                int64_t now = now_ms();
                std::vector<Job*> queued;
                for (auto& [_, j] : jobs_)
                    if (j.state == JobState::Queued && j.ready_ts <= now) queued.push_back(&j);
                std::sort(queued.begin(), queued.end(), [](const Job* a, const Job* b) {
                    return a->prio != b->prio ? a->prio > b->prio : a->submit_ts < b->submit_ts;
                });
                for (Job* j : queued) {
                    std::vector<ProbeTarget> t;
                    for (auto& [_, wp] : workers_) {
                        if (worker_fits(*wp, *j))
                            t.push_back(ProbeTarget{wp->id, wp->probe_host, wp->probe_port, wp});
                    }
                    if (!t.empty()) {
                        job_id = j->id;
                        targets = std::move(t);
                        for (const auto& pt : targets) eligible_ids.push_back(pt.worker_id);
                        break;
                    }
                }
            }
            if (job_id.empty()) break;

            // Issue d sync probes outside mu_ and wait for quorum (typically d - 1).
            auto responses = probe_sync_batch(targets, opts_.prequal.sync_d, opts_.prequal.sync_wait);
            std::string reason;
            std::string cid = prequal_.select_sync(responses, eligible_ids, now_ms(), &reason);
            reason = "prequal-sync/" + reason;

            std::lock_guard<std::mutex> lk(mu_);
            auto jit = jobs_.find(job_id);
            if (jit == jobs_.end() || jit->second.state != JobState::Queued) continue;
            Job& j = jit->second;
            auto wit = workers_.find(cid);
            if (wit == workers_.end() || !worker_fits(*wit->second, j)) {
                // Re-check any fitting worker if chosen one changed while probing.
                wit = workers_.end();
                for (auto it = workers_.begin(); it != workers_.end(); ++it) {
                    if (worker_fits(*it->second, j)) { wit = it; break; }
                }
            }
            if (wit == workers_.end()) break;
            assign_job_locked(j, *wit->second, reason, now_ms());
        }
    }
}

void Scheduler::release_task(const Task& t) {
    auto wit = workers_.find(t.worker_id);
    if (wit != workers_.end()) {
        Worker& w = *wit->second;
        auto jit = jobs_.find(t.job_id);
        if (jit != jobs_.end()) {
            w.used_cpus -= jit->second.cpus;
            w.used_mem -= jit->second.mem_mb;
            w.used_gpus -= jit->second.gpus;
        }
        w.tasks.erase(t.id);
    }
    tasks_.erase(t.id);
}

void Scheduler::finish_job(Job& j, JobState s) {
    j.state = s;
    j.end_ts = now_ms();
    j.task_id.clear();
    journal_state(j);
    end_subs(j.id);
    maybe_compact();
}

void Scheduler::fail_or_retry(Job& j, const std::string& note) {
    j.note = note;
    if (j.runs <= j.max_retries) {
        j.state = JobState::Queued;
        // linear backoff: run n waits n*2s before requeue
        j.ready_ts = now_ms() + j.runs * 2000;
        journal_state(j);
        log_line("sched", "job " + j.id + " requeued (" + note + ")");
    } else {
        finish_job(j, JobState::Failed);
        log_line("sched", "job " + j.id + " failed (" + note + ")");
    }
    maybe_compact();
}

void Scheduler::on_task_result(const std::vector<std::string>& f) {
    if (f.size() < 2) return;
    auto it = tasks_.find(f[0]);
    if (it == tasks_.end()) return; // stale result
    Task t = it->second;
    release_task(t);

    Job& j = jobs_.at(t.job_id);
    if (j.state != JobState::Running || j.task_id != t.id) return; // stale

    j.task_id.clear();
    j.exit_code = to_int(f[1], -1);
    if (f.size() > 2) j.output_tail = sanitize(f[2]);
    if (f.size() > 3) j.exec_us = strtoll(f[3].c_str(), nullptr, 10);

    bool is_error = (j.exit_code != 0);
    prequal_.record_worker_outcome(t.worker_id, is_error, false);

    if (j.exit_code == 0) {
        finish_job(j, JobState::Done);
        log_line("sched", "job " + j.id + " done");
    } else {
        fail_or_retry(j, "exit " + std::to_string(j.exit_code));
    }
    maybe_compact();
    if (opts_.prequal.policy != SchedPolicy::PrequalSync) dispatch_locked();
}

void Scheduler::on_log_data(const std::vector<std::string>& f) {
    if (f.size() < 2) return;
    auto it = tasks_.find(f[0]);
    if (it == tasks_.end()) return;
    auto sit = subs_.find(it->second.job_id);
    if (sit == subs_.end()) return;
    const std::string& chunk = f[1];
    auto& subs = sit->second;
    for (size_t i = 0; i < subs.size();) {
        Sub& s = *subs[i];
        std::lock_guard<std::mutex> lk(s.mu);
        if (s.conn.send_msg((uint8_t)Msg::LogChunk, chunk)) {
            i++;
        } else {
            s.conn.close();
            subs.erase(subs.begin() + (ptrdiff_t)i);
        }
    }
}

void Scheduler::on_sub_logs(Conn c, const std::vector<std::string>& f) {
    if (f.empty()) {
        c.send_msg((uint8_t)Msg::Error, "usage: logs <job> [-f]");
        return;
    }
    auto it = jobs_.find(f[0]);
    if (it == jobs_.end()) {
        c.send_msg((uint8_t)Msg::Error, "no such job: " + f[0]);
        return;
    }
    Job& j = it->second;
    bool follow = f.size() > 1 && f[1] == "1";
    if (!j.output_tail.empty()) c.send_msg((uint8_t)Msg::LogChunk, j.output_tail);
    if (!follow || is_terminal(j.state)) {
        c.send_msg((uint8_t)Msg::LogEnd, "");
        return;
    }
    auto sub = std::make_shared<Sub>();
    sub->conn = std::move(c);
    subs_[j.id].push_back(sub);
    if (j.state == JobState::Running && !j.task_id.empty()) {
        auto wit = workers_.find(j.worker_id);
        if (wit != workers_.end() && wit->second->alive)
            send_to_worker(*wit->second, (uint8_t)Msg::LogSub, j.task_id);
    }
}

void Scheduler::end_subs(const std::string& job_id) {
    auto it = subs_.find(job_id);
    if (it == subs_.end()) return;
    for (auto& s : it->second) {
        std::lock_guard<std::mutex> lk(s->mu);
        s->conn.send_msg((uint8_t)Msg::LogEnd, "");
        s->conn.close();
    }
    subs_.erase(it);
}

// --------------------------------------------------------------------- cli

void Scheduler::on_submit(Conn& c, const std::vector<std::string>& f) {
    if (f.size() < 9) {
        c.send_msg((uint8_t)Msg::Error, "bad submit");
        return;
    }
    Job j;
    j.id = "j-" + std::to_string(next_job_++);
    j.name = f[0].substr(0, kMaxJobName);
    j.prio = to_int(f[1], 0);
    j.cpus = to_int(f[2], 1);
    j.mem_mb = to_int(f[3], 256);
    j.gpus = to_int(f[4], 0);
    j.max_retries = to_int(f[5], 0);
    j.cwd = f[6];
    j.env = split_list(f[7]);
    j.argv = split_list(f[8]);
    if (f.size() > 9) j.after = split_list(f[9]);
    if (f.size() > 10) j.require = split_list(f[10]);
    if (f.size() > 11) j.limit = f[11] == "1";
    j.submit_ts = now_ms();

    if (j.argv.empty() || j.argv[0].empty() || j.cpus < 1 || j.mem_mb < 1 || j.gpus < 0) {
        c.send_msg((uint8_t)Msg::Error, "invalid job spec");
        return;
    }
    bool unmet = false;
    for (const auto& d : j.after) {
        auto it = jobs_.find(d);
        if (it == jobs_.end()) {
            c.send_msg((uint8_t)Msg::Error, "unknown dependency: " + d);
            return;
        }
        if (it->second.state != JobState::Done) unmet = true;
    }
    std::string id = j.id;
    journal_submit(j);
    jobs_.emplace(id, std::move(j));
    c.send_msg((uint8_t)Msg::Reply, "submitted " + id + "\n");
    log_line("sched", "job " + id + " submitted");
    if (unmet) jobs_.at(id).state = JobState::Blocked;
    maybe_compact();
    if (opts_.prequal.policy == SchedPolicy::PrequalSync) notify_dispatch();
    else dispatch_locked();
}

void Scheduler::on_cancel(Conn& c, const std::vector<std::string>& f) {
    if (f.empty()) {
        c.send_msg((uint8_t)Msg::Error, "usage: cancel <job>");
        return;
    }
    auto it = jobs_.find(f[0]);
    if (it == jobs_.end()) {
        c.send_msg((uint8_t)Msg::Error, "no such job: " + f[0]);
        return;
    }
    Job& j = it->second;
    if (j.state == JobState::Done || j.state == JobState::Failed ||
        j.state == JobState::Cancelled) {
        c.send_msg((uint8_t)Msg::Reply, f[0] + " already " + state_name(j.state) + "\n");
        return;
    }
    std::shared_ptr<Worker> w;
    std::string task = j.task_id;
    if (j.state == JobState::Running) {
        auto tit = tasks_.find(j.task_id);
        if (tit != tasks_.end()) {
            auto wit = workers_.find(tit->second.worker_id);
            if (wit != workers_.end()) w = wit->second;
            release_task(tit->second);
        }
    }
    finish_job(j, JobState::Cancelled);
    if (w) send_to_worker(*w, (uint8_t)Msg::Kill, task);
    c.send_msg((uint8_t)Msg::Reply, "cancelled " + f[0] + "\n");
    log_line("sched", "job " + f[0] + " cancelled");
    if (opts_.prequal.policy == SchedPolicy::PrequalSync) notify_dispatch();
    else dispatch_locked();
}

// ------------------------------------------------------------------ replies

std::string Scheduler::job_table() const {
    std::vector<const Job*> js;
    for (auto& [_, j] : jobs_) js.push_back(&j);
    std::sort(js.begin(), js.end(),
              [](const Job* a, const Job* b) { return a->submit_ts < b->submit_ts; });

    std::string out;
    char line[256];
    snprintf(line, sizeof(line), "%-9s %-10s %-7s %4s %4s %6s  %s\n",
             "JOB", "STATE", "WORKER", "PRIO", "RUNS", "AGE", "COMMAND");
    out += line;
    int64_t now = now_ms();
    for (const Job* j : js) {
        std::string cmd;
        for (const auto& a : j->argv) { if (!cmd.empty()) cmd += ' '; cmd += a; }
        if (cmd.size() > 60) cmd = cmd.substr(0, 57) + "...";
        int64_t end = j->end_ts ? j->end_ts : now;
        snprintf(line, sizeof(line), "%-9s %-10s %-7s %4d %4d %6s  %s\n",
                 j->id.c_str(), state_name(j->state),
                 j->worker_id.empty() ? "-" : j->worker_id.c_str(),
                 j->prio, j->runs, fmt_age(end - j->submit_ts).c_str(), cmd.c_str());
        out += line;
    }
    if (js.empty()) out += "(no jobs)\n";
    return out;
}

std::string Scheduler::worker_table() const {
    std::vector<const Worker*> ws;
    size_t live = 0;
    for (auto& [_, wp] : workers_) {
        ws.push_back(wp.get());
        if (wp->alive && !wp->draining) live++;
    }
    std::sort(ws.begin(), ws.end(),
              [](const Worker* a, const Worker* b) { return a->id < b->id; });

    int64_t now = now_ms();
    PrequalStatsSnapshot pq = prequal_.snapshot(live, now);

    std::string out;
    char line[512];
    snprintf(line, sizeof(line),
             "%-7s %-14s %-22s %-6s %-7s %-11s %-4s %-3s %-8s %-8s %-6s %s\n",
             "WORKER", "NAME", "PEER", "STATE", "CPU", "MEM(MB)", "GPU",
             "RIF", "LAT", "RTT", "BEAT", "LABELS");
    out += line;
    for (const Worker* w : ws) {
        char cpu[16], mem[24], gpu[16], rif_s[12];
        snprintf(cpu, sizeof(cpu), "%d/%d", w->used_cpus, w->cpus);
        snprintf(mem, sizeof(mem), "%d/%d", w->used_mem, w->mem_mb);
        snprintf(gpu, sizeof(gpu), "%d/%d", w->used_gpus, w->gpus);
        std::string labels;
        for (const auto& l : w->labels) { if (!labels.empty()) labels += ','; labels += l; }
        const char* st = !w->alive ? "lost" : w->draining ? "drain" : "up";

        std::string peer_disp = w->peer;
        if (w->is_tailscale && !w->ts_host.empty())
            peer_disp = w->ts_host + " (ts)";
        if (peer_disp.size() > 22) peer_disp = peer_disp.substr(0, 19) + "...";

        std::string lat_s = "-", rtt_s = "-";
        auto lit = pq.latest.find(w->id);
        if (lit != pq.latest.end()) {
            snprintf(rif_s, sizeof(rif_s), "%d", lit->second.rif);
            lat_s = fmt_latency_us(lit->second.latency_us);
            if (lit->second.rtt_us > 0) rtt_s = fmt_latency_us(lit->second.rtt_us);
        } else {
            snprintf(rif_s, sizeof(rif_s), "%zu", w->tasks.size());
        }

        snprintf(line, sizeof(line),
                 "%-7s %-14s %-22s %-6s %-7s %-11s %-4s %-3s %-8s %-8s %-6s %s\n",
                 w->id.c_str(), w->name.c_str(), peer_disp.c_str(), st,
                 cpu, mem, gpu, rif_s, lat_s.c_str(), rtt_s.c_str(),
                 fmt_age(now - w->last_seen).c_str(), labels.c_str());
        out += line;
    }
    if (ws.empty()) out += "(no workers)\n";
    return out;
}

std::string Scheduler::job_info(const std::string& id) const {
    auto it = jobs_.find(id);
    if (it == jobs_.end()) return "no such job: " + id + "\n";
    const Job& j = it->second;
    int64_t now = now_ms();
    std::string out;
    char line[256];
    snprintf(line, sizeof(line), "%s  %-10s  prio %d\n", j.id.c_str(),
             state_name(j.state), j.prio);
    out += line;
    if (!j.name.empty()) out += "  name:      " + j.name + "\n";
    std::string cmd;
    for (const auto& a : j.argv) { if (!cmd.empty()) cmd += ' '; cmd += a; }
    out += "  command:   " + cmd + "\n";
    if (!j.cwd.empty()) out += "  cwd:       " + j.cwd + "\n";
    if (!j.env.empty()) out += "  env:       " + join_list(j.env) + "\n";
    snprintf(line, sizeof(line), "  request:   %d cpu, %d MB, %d gpu%s\n",
             j.cpus, j.mem_mb, j.gpus, j.limit ? " (enforced)" : "");
    out += line;
    if (!j.require.empty()) out += "  requires:  " + join_list(j.require) + "\n";
    if (!j.after.empty())   out += "  after:     " + join_list(j.after) + "\n";
    snprintf(line, sizeof(line), "  runs:      %d (max_retries %d)\n", j.runs, j.max_retries);
    out += line;
    if (j.state == JobState::Queued && j.ready_ts > now)
        out += "  backoff:   ready in " + fmt_age(j.ready_ts - now) + "\n";
    if (!j.worker_id.empty()) out += "  worker:    " + j.worker_id + "\n";
    if (!j.place_reason.empty()) out += "  placement: " + j.place_reason + "\n";
    out += "  submitted: " + fmt_age(now - j.submit_ts) + " ago\n";
    if (j.start_ts) out += "  started:   " + fmt_age(now - j.start_ts) + " ago\n";
    if (j.end_ts) out += "  finished:  " + fmt_age(j.end_ts - j.start_ts) + " runtime\n";
    if (j.exec_us >= 0) out += "  exec time: " + fmt_latency_us(j.exec_us) + "\n";
    if (j.exit_code >= 0)
        out += "  exit:      " + std::to_string(j.exit_code) + "\n";
    if (!j.note.empty()) out += "  note:      " + j.note + "\n";
    if (!j.output_tail.empty()) out += "--- output tail ---\n" + j.output_tail;
    return out;
}

std::string Scheduler::stats() const {
    int up = 0, down = 0, dr = 0, ts_up = 0, q = 0, b = 0, r = 0, d = 0, fl = 0, cx = 0;
    for (auto& [_, wp] : workers_) {
        if (!wp->alive) down++;
        else if (wp->draining) dr++;
        else { up++; if (wp->is_tailscale) ts_up++; }
    }
    for (auto& [_, j] : jobs_) {
        switch (j.state) {
            case JobState::Queued: q++; break;
            case JobState::Blocked: b++; break;
            case JobState::Running: r++; break;
            case JobState::Done: d++; break;
            case JobState::Failed: fl++; break;
            case JobState::Cancelled: cx++; break;
        }
    }
    PrequalStatsSnapshot pq = prequal_.snapshot((size_t)up, now_ms());
    char buf[384];
    snprintf(buf, sizeof(buf),
             "policy: %s (pool %zu/%zu, q_rif=%.2f, theta=%d) | "
             "workers: %d up (%d ts), %d draining, %d lost | "
             "jobs: %d queued, %d blocked, %d running, %d done, %d failed, %d cancelled\n",
             policy_name(opts_.prequal.policy),
             pq.pool_size, opts_.prequal.max_pool_size, opts_.prequal.q_rif, pq.theta_rif,
             up, ts_up, dr, down, q, b, r, d, fl, cx);
    return buf;
}

std::string Scheduler::prequal_report() const {
    size_t live = 0;
    for (const auto& [_, wp] : workers_)
        if (wp->alive && !wp->draining) live++;
    int64_t now = now_ms();
    PrequalStatsSnapshot s = prequal_.snapshot(live, now);
    const auto& cfg = opts_.prequal;

    std::string out;
    char line[384];
    snprintf(line, sizeof(line),
             "policy: %s | bind: %s | tailscale-only: %s | auth: %s\n",
             policy_name(cfg.policy), bind_ip_desc_.c_str(),
             opts_.tailscale_only ? "yes" : "no",
             opts_.token.empty() ? "none" : "token");
    out += line;
    snprintf(line, sizeof(line),
             "params: r_probe=%.2f r_remove=%.2f q_rif=%.3f pool=%zu max_age=%lldms "
             "delta=%.2f timeout=%dms idle=%dms net_lat=%s err_thr=%.2f\n",
             cfg.r_probe, cfg.r_remove, cfg.q_rif, cfg.max_pool_size,
             (long long)cfg.max_probe_age_ms, cfg.delta, cfg.probe_timeout_ms,
             cfg.idle_probe_ms, cfg.include_net_latency ? "on" : "off",
             cfg.error_threshold);
    out += line;
    if (cfg.policy == SchedPolicy::PrequalSync) {
        snprintf(line, sizeof(line), "sync:   d=%d wait=%d\n",
                 cfg.sync_d, cfg.sync_wait > 0 ? cfg.sync_wait : std::max(1, cfg.sync_d - 1));
        out += line;
    }
    snprintf(line, sizeof(line),
             "state:  live=%zu pool=%zu/%zu theta_rif=%d rif_samples=%zu b_reuse=%.2f\n",
             live, s.pool_size, cfg.max_pool_size, s.theta_rif, s.rif_window_len,
             s.expected_reuse_budget);
    out += line;
    snprintf(line, sizeof(line),
             "probes: sent=%llu ok=%llu failed=%llu\n",
             (unsigned long long)s.probes_sent,
             (unsigned long long)s.probes_ok,
             (unsigned long long)s.probes_failed);
    out += line;
    snprintf(line, sizeof(line),
             "picks:  cold_lat=%llu hot_rif=%llu fallback=%llu sync=%llu sinkholes_avoided=%llu\n",
             (unsigned long long)s.selections_cold_lat,
             (unsigned long long)s.selections_hot_rif,
             (unsigned long long)s.selections_fallback,
             (unsigned long long)s.selections_sync,
             (unsigned long long)s.sinkholes_avoided);
    out += line;
    snprintf(line, sizeof(line),
             "evict:  overflow=%llu reuse=%llu timeout=%llu oldest=%llu worst=%llu\n",
             (unsigned long long)s.removals_overflow,
             (unsigned long long)s.removals_reuse,
             (unsigned long long)s.removals_timeout,
             (unsigned long long)s.removals_oldest,
             (unsigned long long)s.removals_worst);
    out += line;

    out += "\nPROBE POOL:\n";
    snprintf(line, sizeof(line),
             "%-7s %-12s %-4s %-4s %-9s %-9s %-9s %-6s %-7s %-6s %s\n",
             "WORKER", "NAME", "RIF", "TEMP", "SRV-LAT", "NET-RTT", "EFF-LAT",
             "AGE", "USE/B", "ERR%", "SAMPLES");
    out += line;

    int max_rif = 0;
    for (const auto& e : s.pool) max_rif = std::max(max_rif, e.rif);
    for (const auto& e : s.pool) {
        auto wit = workers_.find(e.worker_id);
        std::string wname = wit != workers_.end() ? wit->second->name : "-";
        bool hot = prequal_.is_hot(e.rif, s.theta_rif, max_rif);
        int64_t eff = prequal_.effective_latency_us(e);
        char use[16];
        snprintf(use, sizeof(use), "%d/%d", e.reuses, e.reuse_budget);
        snprintf(line, sizeof(line),
                 "%-7s %-12s %-4d %-4s %-9s %-9s %-9s %-6s %-7s %5.1f%% %d\n",
                 e.worker_id.c_str(), wname.c_str(), e.rif, hot ? "HOT" : "cold",
                 fmt_latency_us(e.latency_us).c_str(),
                 fmt_latency_us(e.rtt_us).c_str(),
                 fmt_latency_us(eff).c_str(),
                 fmt_age(now - e.recv_ts_ms).c_str(),
                 use, e.error_rate * 100.0, e.sample_count);
        out += line;
    }
    if (s.pool.empty()) out += "(pool empty)\n";
    return out;
}

// ------------------------------------------------------------------ journal

void Scheduler::journal_submit(const Job& j) {
    journal_.append(join_fields({
        "S", j.id, j.name, std::to_string(j.prio), std::to_string(j.cpus),
        std::to_string(j.mem_mb), std::to_string(j.gpus), std::to_string(j.max_retries),
        std::to_string(j.submit_ts), j.cwd, join_list(j.env), join_list(j.argv),
        join_list(j.after), join_list(j.require), j.limit ? "1" : "0"}));
}

void Scheduler::journal_state(const Job& j) {
    journal_.append(join_fields({
        "T", j.id, state_name(j.state), std::to_string(now_ms()),
        std::to_string(j.exit_code), j.note, std::to_string(j.runs)}));
}

void Scheduler::recover() {
    journal_.replay([this](const std::string& line) {
        auto f = split_fields(line);
        if (f.empty()) return;
        if (f[0] == "S" && f.size() >= 12) {
            Job j;
            j.id = f[1];
            j.name = f[2];
            j.prio = to_int(f[3], 0);
            j.cpus = to_int(f[4], 1);
            j.mem_mb = to_int(f[5], 256);
            j.gpus = to_int(f[6], 0);
            j.max_retries = to_int(f[7], 0);
            j.submit_ts = strtoll(f[8].c_str(), nullptr, 10);
            j.cwd = f[9];
            j.env = split_list(f[10]);
            j.argv = split_list(f[11]);
            if (f.size() > 12) j.after = split_list(f[12]);
            if (f.size() > 13) j.require = split_list(f[13]);
            if (f.size() > 14) j.limit = f[14] == "1";
            jobs_[j.id] = std::move(j);
        } else if (f[0] == "T" && f.size() >= 3) {
            auto it = jobs_.find(f[1]);
            if (it == jobs_.end()) return;
            Job& j = it->second;
            for (auto s : {JobState::Queued, JobState::Blocked, JobState::Running,
                           JobState::Done, JobState::Failed, JobState::Cancelled})
                if (f[2] == state_name(s)) j.state = s;
            if (f.size() > 4) j.exit_code = to_int(f[4], -1);
            if (f.size() > 5) j.note = f[5];
            if (f.size() > 6) j.runs = to_int(f[6], 0);
        } else if (f[0] == "W" && f.size() >= 4) {
            next_job_ = strtoull(f[1].c_str(), nullptr, 10);
            next_task_ = strtoull(f[2].c_str(), nullptr, 10);
            next_worker_ = strtoull(f[3].c_str(), nullptr, 10);
        }
    });
    for (auto& [_, j] : jobs_) {
        if (j.state == JobState::Running) {
            j.state = JobState::Queued;
            j.worker_id.clear();
            j.task_id.clear();
            j.note = "requeued after scheduler restart";
        }
        if (j.state == JobState::Queued && !j.after.empty()) {
            for (const auto& d : j.after) {
                auto it = jobs_.find(d);
                if (it != jobs_.end() && it->second.state != JobState::Done)
                    j.state = JobState::Blocked;
            }
        }
    }
    if (!jobs_.empty())
        log_line("sched", "recovered " + std::to_string(jobs_.size()) + " jobs from journal");
}

void Scheduler::maybe_compact(bool force) {
    if (!force && journal_.lines() < 5000) return;
    std::vector<std::string> recs;
    for (auto& [_, j] : jobs_) {
        recs.push_back(join_fields({
            "S", j.id, j.name, std::to_string(j.prio), std::to_string(j.cpus),
            std::to_string(j.mem_mb), std::to_string(j.gpus), std::to_string(j.max_retries),
            std::to_string(j.submit_ts), j.cwd, join_list(j.env), join_list(j.argv),
            join_list(j.after), join_list(j.require), j.limit ? "1" : "0"}));
        recs.push_back(join_fields({
            "T", j.id, state_name(j.state), std::to_string(j.end_ts),
            std::to_string(j.exit_code), j.note, std::to_string(j.runs)}));
    }
    recs.push_back(join_fields({"W", std::to_string(next_job_),
                                std::to_string(next_task_), std::to_string(next_worker_)}));
    journal_.rewrite(recs);
}

// ------------------------------------------------------------------ janitor

void Scheduler::janitor_loop() {
    while (!stopping_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        bool need_sync = false;
        std::vector<std::string> dropped;
        {
            std::lock_guard<std::mutex> lk(mu_);
            int64_t now = now_ms();
            for (auto& [wid, wp] : workers_) {
                if (wp->alive && now - wp->last_seen > opts_.heartbeat_timeout_ms) {
                    kill_worker(*wp);
                    dropped.push_back(wid);
                }
            }
            prequal_.purge_stale(now);
            if (opts_.prequal.policy == SchedPolicy::PrequalSync) need_sync = true;
            else dispatch_locked();
        }
        for (const auto& wid : dropped) drop_probe_link(wid);
        if (need_sync) notify_dispatch();
    }
}

} // namespace probeq
