#include "prequal.hpp"

#include <algorithm>
#include <chrono>
#include <climits>
#include <cmath>
#include <limits>
#include <random>

namespace jr {

// ============================================================================
// PrequalServer
// ============================================================================

void PrequalServer::on_task_arrive(const std::string& task_id, int64_t now_us_val) {
    std::lock_guard<std::mutex> lk(mu_);
    int arrival_rif = rif_;
    rif_++;
    inflight_[task_id] = InFlight{arrival_rif, now_us_val};
}

int64_t PrequalServer::on_task_finish(const std::string& task_id, bool is_error,
                                      bool is_cancelled, int64_t now_us_val) {
    std::lock_guard<std::mutex> lk(mu_);
    int arrival_rif = std::max(0, rif_ - 1);
    int64_t lat_us = 0;
    auto it = inflight_.find(task_id);
    if (it != inflight_.end()) {
        arrival_rif = it->second.arrival_rif;
        lat_us = std::max<int64_t>(0, now_us_val - it->second.start_us);
        inflight_.erase(it);
    }
    if (rif_ > 0) rif_--;

    if (!is_cancelled) {
        // Record execution latency tagged by arrival RIF (O(1) ring buffer update).
        size_t bucket = std::min((size_t)std::max(0, arrival_rif), kMaxRifBuckets - 1);
        buckets_[bucket].push(lat_us);
        global_vals_[global_head_] = lat_us;
        global_head_ = (global_head_ + 1) % kGlobalCap;
        if (global_count_ < kGlobalCap) global_count_++;

        err_win_[err_head_] = is_error;
        err_head_ = (err_head_ + 1) % kErrorWindow;
        if (err_count_ < kErrorWindow) err_count_++;
    }
    return lat_us;
}

ServerLoadSnapshot PrequalServer::snapshot(int64_t echo_ts_us, int64_t now_us_val) const {
    std::lock_guard<std::mutex> lk(mu_);
    ServerLoadSnapshot s;
    s.rif = rif_;
    s.echo_ts_us = echo_ts_us;

    if (now_us_val > 0) {
        int64_t oldest = 0;
        for (const auto& [_, inf] : inflight_) {
            int64_t age = now_us_val - inf.start_us;
            if (age > oldest) oldest = age;
        }
        s.oldest_inflight_us = std::max<int64_t>(0, oldest);
    }

    // Consult recent latencies at (or near) the current RIF.
    std::vector<int64_t> samples;
    samples.reserve(kBucketCap * 2);
    int center = (int)std::min((size_t)std::max(0, rif_), kMaxRifBuckets - 1);
    buckets_[center].append_to(samples);
    for (int d = 1; d <= kMaxBucketExpand && samples.size() < kMinMedianSamples; d++) {
        if (center - d >= 0) buckets_[center - d].append_to(samples);
        if (center + d < (int)kMaxRifBuckets) buckets_[center + d].append_to(samples);
    }
    if (samples.empty() && global_count_ > 0) {
        for (size_t i = 0; i < global_count_; i++) samples.push_back(global_vals_[i]);
    }

    s.sample_count = (int)samples.size();
    if (!samples.empty()) {
        size_t mid = samples.size() / 2;
        std::nth_element(samples.begin(), samples.begin() + (ptrdiff_t)mid, samples.end());
        if (samples.size() % 2 == 1) {
            s.latency_us = samples[mid];
        } else {
            int64_t hi = samples[mid];
            int64_t lo = *std::max_element(samples.begin(), samples.begin() + (ptrdiff_t)mid);
            s.latency_us = (lo + hi) / 2;
        }
    }

    s.error_samples = (int)err_count_;
    if (err_count_ > 0) {
        size_t errs = 0;
        for (size_t i = 0; i < err_count_; i++)
            if (err_win_[i]) errs++;
        s.error_rate = (double)errs / (double)err_count_;
    }
    return s;
}

int PrequalServer::current_rif() const {
    std::lock_guard<std::mutex> lk(mu_);
    return rif_;
}

// ============================================================================
// Policy helpers
// ============================================================================

const char* policy_name(SchedPolicy p) {
    switch (p) {
        case SchedPolicy::Prequal:     return "prequal";
        case SchedPolicy::PrequalSync: return "prequal-sync";
        case SchedPolicy::BestFit:     return "bestfit";
        case SchedPolicy::Random:      return "random";
    }
    return "unknown";
}

bool parse_policy(const std::string& s, SchedPolicy& out) {
    if (s == "prequal" || s == "prequal-async" || s == "async") {
        out = SchedPolicy::Prequal;
        return true;
    }
    if (s == "prequal-sync" || s == "sync") {
        out = SchedPolicy::PrequalSync;
        return true;
    }
    if (s == "bestfit" || s == "best-fit") {
        out = SchedPolicy::BestFit;
        return true;
    }
    if (s == "random") {
        out = SchedPolicy::Random;
        return true;
    }
    return false;
}

// ============================================================================
// PrequalClient
// ============================================================================

PrequalClient::PrequalClient(PrequalConfig cfg, uint64_t seed) : cfg_(std::move(cfg)) {
    if (seed == 0) {
        std::random_device rd;
        seed = ((uint64_t)rd() << 32) ^ (uint64_t)rd() ^
               (uint64_t)std::chrono::steady_clock::now().time_since_epoch().count();
    }
    rng_.seed(seed);
}

void PrequalClient::set_config(const PrequalConfig& cfg) {
    std::lock_guard<std::mutex> lk(mu_);
    cfg_ = cfg;
}

double PrequalClient::expected_reuse_budget(size_t num_workers) const {
    if (num_workers == 0) return 1.0;
    double m = (double)cfg_.max_pool_size;
    double n = (double)num_workers;
    double denom = (1.0 - m / n) * cfg_.r_probe - cfg_.r_remove;
    // Small-cluster guard: when n <= m (typical Tailscale fleets) or the
    // nominal drift denominator is non-positive, degrade gracefully to the
    // net probe-minus-remove rate rather than dividing by zero/negative.
    double raw = 1.0;
    if (denom > 1e-9) {
        raw = (1.0 + cfg_.delta) / denom;
    } else if (cfg_.r_probe > cfg_.r_remove + 1e-9) {
        raw = (1.0 + cfg_.delta) / (cfg_.r_probe - cfg_.r_remove);
    } else {
        raw = 1.0;
    }
    return std::clamp(raw, 1.0, (double)std::max(1, cfg_.max_reuse_cap));
}

int PrequalClient::sample_reuse_budget_locked(size_t num_workers) {
    double b = expected_reuse_budget(num_workers);
    int lo = (int)std::floor(b);
    double frac = b - (double)lo;
    if (frac <= 1e-12) return std::max(1, lo);
    std::uniform_real_distribution<double> u(0.0, 1.0);
    return std::max(1, lo + (u(rng_) < frac ? 1 : 0));
}

int64_t PrequalClient::effective_latency_us(const ProbeEntry& e) const {
    return e.latency_us + (cfg_.include_net_latency ? e.rtt_us : 0);
}

bool PrequalClient::is_hot(int rif, int theta, int max_rif) const {
    if (cfg_.q_rif <= 0.0) return true;   // pure RIF-only control
    if (cfg_.q_rif >= 1.0) return false;  // pure latency-only control
    // §5.3 discontinuity: at Q_RIF = 0.999, any replica tied for max RIF is hot.
    if (cfg_.q_rif >= 0.999) return max_rif > 0 && rif >= max_rif;
    return rif > theta;
}

int PrequalClient::rif_threshold_locked(int* out_max_rif) const {
    if (out_max_rif) *out_max_rif = 0;
    if (cfg_.q_rif <= 0.0) return -1;
    if (cfg_.q_rif >= 1.0) return INT_MAX;
    if (rif_window_.empty()) return 0;

    std::vector<int> vals(rif_window_.begin(), rif_window_.end());
    int mx = *std::max_element(vals.begin(), vals.end());
    if (out_max_rif) *out_max_rif = mx;

    if (cfg_.q_rif >= 0.999) return mx;
    double pos = cfg_.q_rif * (double)(vals.size() - 1);
    size_t idx = (size_t)std::clamp<long>((long)std::floor(pos), 0, (long)vals.size() - 1);
    std::nth_element(vals.begin(), vals.begin() + (ptrdiff_t)idx, vals.end());
    return vals[idx];
}

void PrequalClient::push_rif_sample_locked(int rif) {
    rif_window_.push_back(std::max(0, rif));
    while (rif_window_.size() > cfg_.rif_window_size) rif_window_.pop_front();
}

} // namespace jr
