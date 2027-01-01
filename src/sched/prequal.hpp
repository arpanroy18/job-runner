#pragma once

#include <array>
#include <cstdint>
#include <deque>
#include <mutex>
#include <random>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace probeq {

// ============================================================================
// Server-side (worker) Prequal load signal module (NSDI '24, §4 "Load signals")
//
// Tracks:
//   1. Exact instantaneous Requests-In-Flight (RIF) counter.
//   2. Per-RIF-bucket circular buffers of recent completed task execution
//      latencies (O(1) update per task), reporting the median at (or near)
//      the current RIF when probed.
//   3. Recent task error rate (sliding window) for sinkhole aversion (§4).
// ============================================================================

struct ServerLoadSnapshot {
    int rif = 0;
    int64_t latency_us = 0;          // RIF-conditional median execution latency
    int64_t oldest_inflight_us = 0;  // age of oldest currently running task
    double error_rate = 0.0;         // recent non-cancelled failure fraction [0, 1]
    int error_samples = 0;           // number of outcomes in error window
    int sample_count = 0;            // number of latency samples backing median
    int64_t echo_ts_us = 0;          // echoed client timestamp for RTT
};

class PrequalServer {
public:
    static constexpr size_t kMaxRifBuckets = 128;
    static constexpr size_t kBucketCap = 64;
    static constexpr size_t kGlobalCap = 128;
    static constexpr size_t kMinMedianSamples = 5;
    static constexpr int kMaxBucketExpand = 8;
    static constexpr size_t kErrorWindow = 20;

    // Called immediately when a task is accepted (before fork/queue).
    void on_task_arrive(const std::string& task_id, int64_t now_us_val);

    // Called when a task finishes. Returns measured execution latency in us.
    // Cancelled tasks update RIF but do not pollute the error-rate window.
    int64_t on_task_finish(const std::string& task_id, bool is_error,
                           bool is_cancelled, int64_t now_us_val);

    // Produces the instantaneous load snapshot for a probe response or heartbeat.
    ServerLoadSnapshot snapshot(int64_t echo_ts_us = 0, int64_t now_us_val = 0) const;

    int current_rif() const;

private:
    struct RingBuf {
        std::array<int64_t, kBucketCap> vals{};
        size_t head = 0;
        size_t count = 0;

        void push(int64_t v) {
            vals[head] = v;
            head = (head + 1) % kBucketCap;
            if (count < kBucketCap) count++;
        }
        void append_to(std::vector<int64_t>& out) const {
            for (size_t i = 0; i < count; i++) out.push_back(vals[i]);
        }
    };

    struct InFlight {
        int arrival_rif = 0;
        int64_t start_us = 0;
    };

    mutable std::mutex mu_;
    int rif_ = 0;
    std::unordered_map<std::string, InFlight> inflight_;
    std::array<RingBuf, kMaxRifBuckets> buckets_{};
    std::array<int64_t, kGlobalCap> global_vals_{};
    size_t global_head_ = 0;
    size_t global_count_ = 0;
    std::array<bool, kErrorWindow> err_win_{};
    size_t err_head_ = 0;
    size_t err_count_ = 0;
};

// ============================================================================
// Client-side (scheduler) Prequal load balancer (NSDI '24, §4)
//
// Implements:
//   - Async probing with bounded probe pool (default m = 16)
//   - Sync probing mode (d probes, wait for d-1)
//   - Hot-Cold Lexicographic (HCL) rule with empirical Q_RIF quantile
//   - Equation (1) dynamic reuse budget with randomized rounding
//   - Deterministic rounding for fractional r_probe and r_remove
//   - All 4 removal mechanisms (overflow, reuse budget, timeout, alternating
//     oldest / reversed-HCL worst)
//   - Overuse compensation (local RIF increment on probe reuse)
//   - Error aversion to prevent sinkholing
//   - Optional Tailscale network RTT inclusion in effective latency
// ============================================================================

enum class SchedPolicy {
    Prequal,      // async Prequal (default, NSDI '24 §4)
    PrequalSync,  // sync Prequal (d probes per decision, NSDI '24 §4)
    BestFit,      // legacy least-free-CPU best-fit
    Random,       // uniformly random feasible worker
};

const char* policy_name(SchedPolicy p);
bool parse_policy(const std::string& s, SchedPolicy& out);

struct PrequalConfig {
    SchedPolicy policy = SchedPolicy::Prequal;
    double r_probe = 3.0;           // probes per dispatched job (fractional ok)
    double r_remove = 1.0;          // removals per dispatched job (fractional ok)
    double q_rif = 0.8408964152537145; // 2^(-0.25) ≈ 0.84 (§5 baseline)
    size_t max_pool_size = 16;      // m (§4/§5 default: 16)
    int64_t max_probe_age_ms = 2000; // probe timeout (paper uses 1000ms intra-DC)
    double delta = 1.0;             // Equation (1) pool drift rate (§5: 1.0)
    int probe_timeout_ms = 500;     // RPC timeout for each active probe
    int idle_probe_ms = 500;        // max idle interval before issuing refresh probe
    int sync_d = 3;                 // sync mode fanout (typically 3-5)
    int sync_wait = 0;              // sync mode quorum (0 => max(1, sync_d - 1))
    bool include_net_latency = true; // add measured probe RTT to server latency
    double error_threshold = 0.5;   // sinkhole exclusion error-rate threshold
    int error_min_samples = 5;      // min outcomes before sinkhole exclusion activates
    size_t rif_window_size = 256;   // empirical RIF distribution sliding window
    int max_reuse_cap = 64;         // safety cap on b_reuse
};

struct ProbeSample {
    std::string worker_id;
    int rif = 0;
    int64_t latency_us = 0;
    int64_t rtt_us = 0;
    int64_t oldest_inflight_us = 0;
    double error_rate = 0.0;
    int error_samples = 0;
    int sample_count = 0;
};

struct ProbeEntry {
    std::string worker_id;
    int64_t recv_ts_ms = 0;
    int rif = 0;
    int64_t latency_us = 0;
    int64_t rtt_us = 0;
    int64_t oldest_inflight_us = 0;
    double error_rate = 0.0;
    int error_samples = 0;
    int sample_count = 0;
    int reuses = 0;
    int reuse_budget = 1;
};

struct PrequalStatsSnapshot {
    int theta_rif = 0;
    double expected_reuse_budget = 1.0;
    size_t pool_size = 0;
    size_t rif_window_len = 0;
    uint64_t probes_sent = 0;
    uint64_t probes_ok = 0;
    uint64_t probes_failed = 0;
    uint64_t selections_cold_lat = 0;
    uint64_t selections_hot_rif = 0;
    uint64_t selections_fallback = 0;
    uint64_t selections_sync = 0;
    uint64_t sinkholes_avoided = 0;
    uint64_t removals_overflow = 0;
    uint64_t removals_reuse = 0;
    uint64_t removals_timeout = 0;
    uint64_t removals_oldest = 0;
    uint64_t removals_worst = 0;
    std::vector<ProbeEntry> pool;
    std::unordered_map<std::string, ProbeEntry> latest;
};

class PrequalClient {
public:
    explicit PrequalClient(PrequalConfig cfg = {}, uint64_t seed = 0);

    const PrequalConfig& config() const { return cfg_; }
    void set_config(const PrequalConfig& cfg);

    // Equation (1) expected value before randomized rounding (exposed for testing).
    double expected_reuse_budget(size_t num_workers) const;

    // Effective latency taking include_net_latency into account.
    int64_t effective_latency_us(const ProbeEntry& e) const;

    // Records a completed active probe response into the pool and RIF window.
    void record_probe(const ProbeSample& s, size_t num_live_workers, int64_t now_ms_val);
    void record_probe_failure();
    void record_probe_sent(uint64_t count = 1);

    // Updates latest passive telemetry (e.g. from heartbeat) without polluting
    // the active probe pool's age/degradation invariants.
    void update_heartbeat_signal(const std::string& worker_id, int rif,
                                 int64_t latency_us, double error_rate, int64_t now_ms_val);

    // Records a worker outcome locally (fallback/complement for sinkhole detection).
    void record_worker_outcome(const std::string& worker_id, bool is_error, bool is_cancelled);

    // Removes a dead or draining worker from the pool and target list.
    void remove_worker(const std::string& worker_id);

    // Selects a worker from `eligible_ids` using async Prequal HCL rule.
    // Returns "" if eligible_ids is empty.
    // `reason` receives a brief human-readable tag ("cold-lat", "hot-rif", "fallback-random", "only").
    std::string select_async(const std::vector<std::string>& eligible_ids,
                             int64_t now_ms_val, std::string* reason = nullptr);

    // Selects a worker from sync probe responses using the exact same HCL rule.
    // Updates the RIF window and latest metrics cache from `responses`.
    std::string select_sync(const std::vector<ProbeSample>& responses,
                            const std::vector<std::string>& eligible_ids,
                            int64_t now_ms_val, std::string* reason = nullptr);

    // Selects a uniformly random worker from `eligible_ids` (used for --policy random).
    std::string select_random(const std::vector<std::string>& eligible_ids);

    // Consumes pending probe credits accumulated by deterministic rounding.
    int take_pending_probes();

    // Picks up to `k` distinct targets uniformly at random without replacement.
    std::vector<std::string> sample_targets(const std::vector<std::string>& live_ids, size_t k);

    // Purges stale probes exceeding max_probe_age_ms.
    void purge_stale(int64_t now_ms_val);

    // Returns a consistent snapshot for `probeq workers`, `probeq stats`, and `probeq prequal`.
    PrequalStatsSnapshot snapshot(size_t num_live_workers, int64_t now_ms_val) const;

    // Checks if a probe entry is currently considered hot at the given theta.
    bool is_hot(int rif, int theta, int max_rif) const;

    // Computes empirical Q_RIF threshold from current RIF window.
    int rif_threshold_locked(int* out_max_rif = nullptr) const;

private:
    struct LocalErrWin {
        std::array<bool, 20> vals{};
        size_t head = 0;
        size_t count = 0;
        void push(bool err) {
            vals[head] = err;
            head = (head + 1) % vals.size();
            if (count < vals.size()) count++;
        }
        double rate() const {
            if (count == 0) return 0.0;
            size_t e = 0;
            for (size_t i = 0; i < count; i++) if (vals[i]) e++;
            return (double)e / (double)count;
        }
    };

    int sample_reuse_budget_locked(size_t num_workers);
    void purge_stale_locked(int64_t now_ms_val);
    void apply_periodic_removals_locked(int64_t now_ms_val);
    void remove_one_oldest_locked();
    void remove_one_worst_locked();
    void push_rif_sample_locked(int rif);
    bool is_sinkhole_locked(const ProbeEntry& e) const;
    bool is_worker_sinkhole_locked(const std::string& wid) const;
    size_t find_pool_idx_locked(const std::string& wid) const;
    int pick_hcl_best_idx_locked(const std::vector<const ProbeEntry*>& cands,
                                 int theta, int max_rif, bool& used_hot) const;
    void credit_probes_locked();

    PrequalConfig cfg_;
    mutable std::mutex mu_;
    std::mt19937_64 rng_;

    std::vector<ProbeEntry> pool_;
    std::unordered_map<std::string, ProbeEntry> latest_;
    std::unordered_map<std::string, LocalErrWin> local_errs_;
    std::deque<int> rif_window_;

    double probe_credit_ = 0.0;
    double remove_credit_ = 0.0;
    int pending_probes_ = 0;
    bool remove_next_worst_ = true; // alternates between worst and oldest

    uint64_t probes_sent_ = 0;
    uint64_t probes_ok_ = 0;
    uint64_t probes_failed_ = 0;
    uint64_t choices_cold_lat_ = 0;
    uint64_t choices_hot_rif_ = 0;
    uint64_t choices_fallback_ = 0;
    uint64_t choices_sync_ = 0;
    uint64_t sinkholes_avoided_ = 0;
    uint64_t removals_overflow_ = 0;
    uint64_t removals_reuse_ = 0;
    uint64_t removals_timeout_ = 0;
    uint64_t removals_oldest_ = 0;
    uint64_t removals_worst_ = 0;
};

} // namespace probeq
