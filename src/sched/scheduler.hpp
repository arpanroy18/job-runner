#pragma once

#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "../common/net.hpp"
#include "../common/tailscale.hpp"
#include "journal.hpp"
#include "prequal.hpp"

namespace probeq {

enum class JobState { Queued, Blocked, Running, Done, Failed, Cancelled };
const char* state_name(JobState s);

struct SchedulerOpts {
    std::string bind_addr;            // "", "*", "any", IP, or "tailscale"
    int port = 7890;
    std::string state_dir;
    bool tailscale = false;           // auto-bind tailscale IP + enrich peer metadata
    bool tailscale_only = false;      // reject peers outside Tailscale/loopback CIDRs
    std::string token;                // optional shared secret ($PROBEQ_TOKEN)
    int64_t heartbeat_timeout_ms = 10000;
    PrequalConfig prequal;
};

struct Job {
    std::string id, name, cwd;
    std::vector<std::string> argv, env;
    std::vector<std::string> after;   // job ids that must reach done first
    std::vector<std::string> require; // worker labels required ("k=v")
    int cpus = 1, mem_mb = 256, gpus = 0;
    int prio = 0, max_retries = 0;
    int runs = 0;
    bool limit = false;               // enforce mem_mb as RLIMIT_AS on the child
    JobState state = JobState::Queued;
    int64_t submit_ts = 0, start_ts = 0, end_ts = 0;
    int64_t ready_ts = 0;             // retry backoff: earliest dispatch time
    int64_t exec_us = -1;             // worker-measured execution latency
    int exit_code = -1;
    std::string worker_id;
    std::string task_id;
    std::string place_reason;         // e.g. "cold-lat", "hot-rif", "bestfit"
    std::string output_tail;
    std::string note;
};

struct Worker {
    std::string id, name, peer, peer_ip;
    std::string probe_host;
    int probe_port = 0;
    std::string ts_host, ts_os, ts_relay;
    bool is_tailscale = false;
    int cpus = 0, mem_mb = 0, gpus = 0;
    int used_cpus = 0, used_mem = 0, used_gpus = 0;
    std::set<std::string> labels;
    std::set<std::string> tasks;
    int64_t last_seen = 0;
    bool alive = true;
    bool draining = false;            // no new assignments
    Conn conn;
    std::mutex conn_mu;               // serializes sends to this worker
};

// A CLI connection subscribed to a job's output stream.
struct Sub {
    Conn conn;
    std::mutex mu;
};

struct Task {
    std::string id, job_id, worker_id;
};

struct ProbeTarget {
    std::string worker_id;
    std::string probe_host;
    int probe_port = 0;
    std::shared_ptr<Worker> worker;   // for control-channel fallback
};

// Threading model:
//   - one thread per connection; state is guarded by mu_
//   - dedicated async prober thread keeps Prequal probe pool fresh off the
//     critical dispatch path (never holds mu_ during probe network I/O)
//   - lock order: never acquire mu_ while holding prequal_.mu_,
//     probe_links_mu_, or pending_probes_mu_
class Scheduler {
public:
    int run(const SchedulerOpts& opts);
    int run(int port, const std::string& state_dir); // legacy overload

private:
    struct ProbeLink {
        std::mutex mu;
        Conn conn;
    };

    struct PendingCtrlProbe {
        std::mutex mu;
        std::condition_variable cv;
        bool done = false;
        ProbeSample sample;
    };

    SchedulerOpts opts_;
    PrequalClient prequal_;
    tailscale::TsStatus ts_status_;
    std::string bind_ip_desc_;

    std::mutex mu_;
    std::unordered_map<std::string, Job> jobs_;
    std::unordered_map<std::string, std::shared_ptr<Worker>> workers_;
    std::unordered_map<std::string, Task> tasks_;
    std::unordered_map<std::string, std::vector<std::shared_ptr<Sub>>> subs_;
    uint64_t next_job_ = 1, next_task_ = 1, next_worker_ = 1;
    std::atomic<uint64_t> next_probe_{1};
    std::atomic<int> active_sync_probes_{0};
    Journal journal_;
    std::atomic<bool> stopping_{false};

    // Prober wakeup & sync dispatch coordination
    std::mutex prober_mu_;
    std::condition_variable prober_cv_;
    bool prober_wake_ = false;
    std::atomic<int64_t> last_probe_ts_{0};

    std::mutex sync_mu_;
    std::condition_variable sync_cv_;
    bool sync_wake_ = false;

    // Persistent direct probe links (never accessed while holding mu_)
    std::mutex probe_links_mu_;
    std::unordered_map<std::string, std::shared_ptr<ProbeLink>> probe_links_;

    // Pending control-channel fallback probes
    std::mutex pending_probes_mu_;
    std::unordered_map<std::string, std::shared_ptr<PendingCtrlProbe>> pending_ctrl_probes_;

    void serve_conn(Conn c);
    // --- handlers (called with mu_ held unless noted) ---
    void on_submit(Conn& c, const std::vector<std::string>& f);
    void on_register(Conn c, const std::vector<std::string>& f); // owns conn, acquires mu_ internally
    void on_heartbeat(Worker& w, const std::vector<std::string>& f);
    void on_task_result(const std::vector<std::string>& f);
    void on_probe_resp_ctrl(const std::string& worker_id, const std::vector<std::string>& f);
    void on_log_data(const std::vector<std::string>& f);
    void on_cancel(Conn& c, const std::vector<std::string>& f);
    void on_sub_logs(Conn c, const std::vector<std::string>& f); // owns conn

    // --- core ---
    bool worker_fits(const Worker& w, const Job& j) const;
    void dispatch_locked();                 // async Prequal / BestFit / Random
    void notify_dispatch();                 // triggers async dispatch or sync worker
    void sync_dispatch_loop();              // dedicated loop for prequal-sync mode
    bool assign_job_locked(Job& j, Worker& w, const std::string& reason, int64_t now);
    void promote_blocked();                 // blocked -> queued/failed via deps
    void fail_or_retry(Job& j, const std::string& note);
    void kill_worker(Worker& w);
    void release_task(const Task& t);
    void finish_job(Job& j, JobState s);
    bool send_to_worker(Worker& w, uint8_t type, const std::string& payload);
    void end_subs(const std::string& job_id);

    // --- probing ---
    void notify_prober();
    void prober_loop();
    bool probe_worker(const ProbeTarget& t, ProbeSample& out);
    bool probe_worker_direct(const ProbeTarget& t, const std::string& probe_id,
                             int64_t send_ts_us, ProbeSample& out);
    bool probe_worker_ctrl(const ProbeTarget& t, const std::string& probe_id,
                           int64_t send_ts_us, ProbeSample& out);
    std::vector<ProbeSample> probe_sync_batch(const std::vector<ProbeTarget>& targets,
                                              int fanout, int wait_n);
    std::vector<ProbeTarget> snapshot_live_targets_locked() const;
    void drop_probe_link(const std::string& worker_id);

    // --- replies ---
    std::string job_table() const;
    std::string worker_table() const;
    std::string job_info(const std::string& id) const;
    std::string stats() const;
    std::string prequal_report() const;

    // --- journal ---
    void journal_submit(const Job& j);
    void journal_state(const Job& j);
    void recover();
    void maybe_compact(bool force = false);

    void janitor_loop();
};

} // namespace probeq
