#include "prequal.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <climits>
#include <cmath>
#include <limits>
#include <random>

namespace probeq {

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

bool parse_policy(const std::string& raw, SchedPolicy& out) {
    std::string s = raw;
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return (char)std::tolower(c); });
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

bool PrequalClient::is_worker_sinkhole_locked(const std::string& wid) const {
    auto lit = latest_.find(wid);
    if (lit != latest_.end()) {
        if (lit->second.error_samples >= cfg_.error_min_samples &&
            lit->second.error_rate >= cfg_.error_threshold)
            return true;
    }
    auto eit = local_errs_.find(wid);
    if (eit != local_errs_.end()) {
        if ((int)eit->second.count >= cfg_.error_min_samples &&
            eit->second.rate() >= cfg_.error_threshold)
            return true;
    }
    return false;
}

bool PrequalClient::is_sinkhole_locked(const ProbeEntry& e) const {
    if (e.error_samples >= cfg_.error_min_samples && e.error_rate >= cfg_.error_threshold)
        return true;
    auto eit = local_errs_.find(e.worker_id);
    if (eit != local_errs_.end()) {
        if ((int)eit->second.count >= cfg_.error_min_samples &&
            eit->second.rate() >= cfg_.error_threshold)
            return true;
    }
    return false;
}

size_t PrequalClient::find_pool_idx_locked(const std::string& wid) const {
    for (size_t i = 0; i < pool_.size(); i++)
        if (pool_[i].worker_id == wid) return i;
    return pool_.size();
}

void PrequalClient::purge_stale_locked(int64_t now_ms_val) {
    if (cfg_.max_probe_age_ms <= 0) return;
    size_t out = 0;
    for (size_t i = 0; i < pool_.size(); i++) {
        if (now_ms_val - pool_[i].recv_ts_ms > cfg_.max_probe_age_ms) {
            removals_timeout_++;
            continue;
        }
        if (out != i) pool_[out] = std::move(pool_[i]);
        out++;
    }
    pool_.resize(out);
}

void PrequalClient::purge_stale(int64_t now_ms_val) {
    std::lock_guard<std::mutex> lk(mu_);
    purge_stale_locked(now_ms_val);
}

void PrequalClient::remove_one_oldest_locked() {
    if (pool_.empty()) return;
    size_t oldest = 0;
    for (size_t i = 1; i < pool_.size(); i++)
        if (pool_[i].recv_ts_ms < pool_[oldest].recv_ts_ms) oldest = i;
    pool_.erase(pool_.begin() + (ptrdiff_t)oldest);
    removals_oldest_++;
}

void PrequalClient::remove_one_worst_locked() {
    if (pool_.empty()) return;
    int max_rif = 0;
    int theta = rif_threshold_locked(&max_rif);

    bool has_hot = false;
    for (const auto& e : pool_)
        if (is_hot(e.rif, theta, max_rif)) { has_hot = true; break; }

    size_t worst = pool_.size();
    for (size_t i = 0; i < pool_.size(); i++) {
        const auto& e = pool_[i];
        bool hot = is_hot(e.rif, theta, max_rif);
        if (has_hot && !hot) continue;
        if (worst == pool_.size()) {
            worst = i;
            continue;
        }
        const auto& w = pool_[worst];
        int64_t el = effective_latency_us(e);
        int64_t wl = effective_latency_us(w);
        bool worse = false;
        if (has_hot) {
            // Reversed HCL (hot exists): highest RIF, tie-break highest latency, oldest
            if (e.rif != w.rif) worse = e.rif > w.rif;
            else if (el != wl) worse = el > wl;
            else worse = e.recv_ts_ms < w.recv_ts_ms;
        } else {
            // Reversed HCL (all cold): highest latency, tie-break highest RIF, oldest
            if (el != wl) worse = el > wl;
            else if (e.rif != w.rif) worse = e.rif > w.rif;
            else worse = e.recv_ts_ms < w.recv_ts_ms;
        }
        if (worse) worst = i;
    }
    if (worst < pool_.size()) {
        pool_.erase(pool_.begin() + (ptrdiff_t)worst);
        removals_worst_++;
    }
}

void PrequalClient::apply_periodic_removals_locked(int64_t /*now_ms_val*/) {
    if (cfg_.r_remove <= 0.0) return;
    remove_credit_ += cfg_.r_remove;
    int count = (int)std::floor(remove_credit_ + 1e-12);
    remove_credit_ -= (double)count;
    for (int i = 0; i < count && !pool_.empty(); i++) {
        if (remove_next_worst_) remove_one_worst_locked();
        else remove_one_oldest_locked();
        remove_next_worst_ = !remove_next_worst_;
    }
}

void PrequalClient::credit_probes_locked() {
    if (cfg_.r_probe <= 0.0) return;
    probe_credit_ += cfg_.r_probe;
    int k = (int)std::floor(probe_credit_ + 1e-12);
    probe_credit_ -= (double)k;
    pending_probes_ += k;
}

int PrequalClient::take_pending_probes() {
    std::lock_guard<std::mutex> lk(mu_);
    int p = pending_probes_;
    pending_probes_ = 0;
    return p;
}

void PrequalClient::record_probe_sent(uint64_t count) {
    std::lock_guard<std::mutex> lk(mu_);
    probes_sent_ += count;
}

void PrequalClient::record_probe_failure() {
    std::lock_guard<std::mutex> lk(mu_);
    probes_failed_++;
}

void PrequalClient::record_probe(const ProbeSample& s, size_t num_live_workers,
                                 int64_t now_ms_val) {
    std::lock_guard<std::mutex> lk(mu_);
    probes_ok_++;
    purge_stale_locked(now_ms_val);
    push_rif_sample_locked(s.rif);

    ProbeEntry e;
    e.worker_id = s.worker_id;
    e.recv_ts_ms = now_ms_val;
    e.rif = std::max(0, s.rif);
    e.latency_us = std::max<int64_t>(0, s.latency_us);
    e.rtt_us = std::max<int64_t>(0, s.rtt_us);
    e.oldest_inflight_us = std::max<int64_t>(0, s.oldest_inflight_us);
    e.error_rate = std::clamp(s.error_rate, 0.0, 1.0);
    e.error_samples = std::max(0, s.error_samples);
    e.sample_count = std::max(0, s.sample_count);
    e.reuses = 0;
    e.reuse_budget = sample_reuse_budget_locked(num_live_workers);

    latest_[e.worker_id] = e;

    size_t existing = find_pool_idx_locked(e.worker_id);
    if (existing < pool_.size()) {
        // Refresh existing entry in place so small clusters don't duplicate one worker.
        pool_[existing] = std::move(e);
        return;
    }
    if (cfg_.max_pool_size == 0) return;
    while (pool_.size() >= cfg_.max_pool_size) {
        size_t oldest = 0;
        for (size_t i = 1; i < pool_.size(); i++)
            if (pool_[i].recv_ts_ms < pool_[oldest].recv_ts_ms) oldest = i;
        pool_.erase(pool_.begin() + (ptrdiff_t)oldest);
        removals_overflow_++;
    }
    pool_.push_back(std::move(e));
}

void PrequalClient::update_heartbeat_signal(const std::string& worker_id, int rif,
                                            int64_t latency_us, double error_rate,
                                            int64_t now_ms_val) {
    std::lock_guard<std::mutex> lk(mu_);
    auto& e = latest_[worker_id];
    if (e.worker_id.empty()) {
        e.worker_id = worker_id;
        e.recv_ts_ms = now_ms_val;
    }
    e.rif = std::max(0, rif);
    if (latency_us >= 0 && e.sample_count == 0) e.latency_us = latency_us;
    if (error_rate >= 0.0 && e.error_samples == 0) e.error_rate = error_rate;
}

void PrequalClient::record_worker_outcome(const std::string& worker_id,
                                          bool is_error, bool is_cancelled) {
    if (is_cancelled) return;
    std::lock_guard<std::mutex> lk(mu_);
    local_errs_[worker_id].push(is_error);
}

void PrequalClient::remove_worker(const std::string& worker_id) {
    std::lock_guard<std::mutex> lk(mu_);
    pool_.erase(std::remove_if(pool_.begin(), pool_.end(),
                               [&](const ProbeEntry& e) { return e.worker_id == worker_id; }),
                pool_.end());
    latest_.erase(worker_id);
    local_errs_.erase(worker_id);
}

int PrequalClient::pick_hcl_best_idx_locked(const std::vector<const ProbeEntry*>& cands,
                                            int theta, int max_rif, bool& used_hot) const {
    if (cands.empty()) { used_hot = false; return -1; }
    bool any_cold = false;
    for (const ProbeEntry* e : cands) {
        if (!is_hot(e->rif, theta, max_rif)) { any_cold = true; break; }
    }
    used_hot = !any_cold;

    int best = -1;
    for (size_t i = 0; i < cands.size(); i++) {
        const ProbeEntry& e = *cands[i];
        bool hot = is_hot(e.rif, theta, max_rif);
        if (!used_hot && hot) continue; // cold exists -> ignore hot

        if (best < 0) { best = (int)i; continue; }
        const ProbeEntry& b = *cands[best];
        int64_t el = effective_latency_us(e);
        int64_t bl = effective_latency_us(b);
        bool better = false;
        if (used_hot) {
            // All probes hot -> lowest RIF, tie-break lowest effective latency, RTT, fresher
            if (e.rif != b.rif) better = e.rif < b.rif;
            else if (el != bl) better = el < bl;
            else if (e.rtt_us != b.rtt_us) better = e.rtt_us < b.rtt_us;
            else better = e.recv_ts_ms > b.recv_ts_ms;
        } else {
            // Cold probes exist -> lowest effective latency, tie-break lowest RIF, RTT, fresher
            if (el != bl) better = el < bl;
            else if (e.rif != b.rif) better = e.rif < b.rif;
            else if (e.rtt_us != b.rtt_us) better = e.rtt_us < b.rtt_us;
            else better = e.recv_ts_ms > b.recv_ts_ms;
        }
        if (better) best = (int)i;
    }
    return best;
}

std::string PrequalClient::select_async(const std::vector<std::string>& eligible_ids,
                                        int64_t now_ms_val, std::string* reason) {
    std::lock_guard<std::mutex> lk(mu_);
    if (eligible_ids.empty()) return {};

    credit_probes_locked();
    purge_stale_locked(now_ms_val);

    if (eligible_ids.size() == 1) {
        const std::string& only = eligible_ids[0];
        size_t idx = find_pool_idx_locked(only);
        if (idx < pool_.size()) {
            pool_[idx].rif++;
            pool_[idx].reuses++;
            if (pool_[idx].reuses >= pool_[idx].reuse_budget) {
                pool_.erase(pool_.begin() + (ptrdiff_t)idx);
                removals_reuse_++;
            }
        }
        apply_periodic_removals_locked(now_ms_val);
        if (reason) *reason = "only";
        return only;
    }

    std::unordered_set<std::string> elig_set(eligible_ids.begin(), eligible_ids.end());

    // Gather eligible entries in the probe pool.
    std::vector<size_t> all_idx, healthy_idx;
    for (size_t i = 0; i < pool_.size(); i++) {
        if (!elig_set.count(pool_[i].worker_id)) continue;
        all_idx.push_back(i);
        if (!is_sinkhole_locked(pool_[i])) healthy_idx.push_back(i);
    }

    bool avoided_sinkhole = false;
    std::vector<size_t>* active_idx = &all_idx;
    if (!healthy_idx.empty() && healthy_idx.size() < all_idx.size()) {
        active_idx = &healthy_idx;
        avoided_sinkhole = true;
    }

    // §4: invoke random fallback whenever pool occupancy drops below 2.
    if (active_idx->size() < 2) {
        std::vector<std::string> healthy_elig;
        for (const auto& wid : eligible_ids)
            if (!is_worker_sinkhole_locked(wid)) healthy_elig.push_back(wid);
        const auto& pick_from = healthy_elig.empty() ? eligible_ids : healthy_elig;
        if (!healthy_elig.empty() && healthy_elig.size() < eligible_ids.size())
            avoided_sinkhole = true;
        if (avoided_sinkhole) sinkholes_avoided_++;

        std::uniform_int_distribution<size_t> d(0, pick_from.size() - 1);
        std::string chosen = pick_from[d(rng_)];
        size_t pidx = find_pool_idx_locked(chosen);
        if (pidx < pool_.size()) {
            pool_[pidx].rif++;
            pool_[pidx].reuses++;
            if (pool_[pidx].reuses >= pool_[pidx].reuse_budget) {
                pool_.erase(pool_.begin() + (ptrdiff_t)pidx);
                removals_reuse_++;
            }
        }
        apply_periodic_removals_locked(now_ms_val);
        choices_fallback_++;
        if (reason) *reason = "fallback-random";
        return chosen;
    }

    if (avoided_sinkhole) sinkholes_avoided_++;

    std::vector<const ProbeEntry*> cands;
    cands.reserve(active_idx->size());
    for (size_t idx : *active_idx) cands.push_back(&pool_[idx]);

    int max_rif = 0;
    int theta = rif_threshold_locked(&max_rif);
    bool used_hot = false;
    int best_pos = pick_hcl_best_idx_locked(cands, theta, max_rif, used_hot);
    if (best_pos < 0) best_pos = 0;

    size_t pool_idx = (*active_idx)[(size_t)best_pos];
    std::string chosen = pool_[pool_idx].worker_id;

    // Update choice counters
    if (used_hot) choices_hot_rif_++;
    else choices_cold_lat_++;

    // §4 overuse compensation: increment RIF locally when sending to this replica.
    pool_[pool_idx].rif++;
    pool_[pool_idx].reuses++;
    if (pool_[pool_idx].reuses >= pool_[pool_idx].reuse_budget) {
        pool_.erase(pool_.begin() + (ptrdiff_t)pool_idx);
        removals_reuse_++;
    }

    // §4 periodic removal to prevent pool degradation (alternates worst / oldest).
    apply_periodic_removals_locked(now_ms_val);

    if (reason) *reason = used_hot ? "hot-rif" : "cold-lat";
    return chosen;
}

std::string PrequalClient::select_sync(const std::vector<ProbeSample>& responses,
                                       const std::vector<std::string>& eligible_ids,
                                       int64_t now_ms_val, std::string* reason) {
    std::lock_guard<std::mutex> lk(mu_);
    if (eligible_ids.empty()) return {};
    choices_sync_++;

    if (eligible_ids.size() == 1) {
        if (reason) *reason = "only";
        return eligible_ids[0];
    }

    std::unordered_set<std::string> elig_set(eligible_ids.begin(), eligible_ids.end());
    std::vector<ProbeEntry> temp;
    temp.reserve(responses.size());
    for (const auto& s : responses) {
        push_rif_sample_locked(s.rif);
        ProbeEntry e;
        e.worker_id = s.worker_id;
        e.recv_ts_ms = now_ms_val;
        e.rif = std::max(0, s.rif);
        e.latency_us = std::max<int64_t>(0, s.latency_us);
        e.rtt_us = std::max<int64_t>(0, s.rtt_us);
        e.oldest_inflight_us = std::max<int64_t>(0, s.oldest_inflight_us);
        e.error_rate = std::clamp(s.error_rate, 0.0, 1.0);
        e.error_samples = std::max(0, s.error_samples);
        e.sample_count = std::max(0, s.sample_count);
        latest_[e.worker_id] = e;
        if (elig_set.count(e.worker_id)) temp.push_back(std::move(e));
    }

    if (temp.empty()) {
        std::uniform_int_distribution<size_t> d(0, eligible_ids.size() - 1);
        choices_fallback_++;
        if (reason) *reason = "fallback-random";
        return eligible_ids[d(rng_)];
    }

    std::vector<const ProbeEntry*> all_cands, healthy_cands;
    for (const auto& e : temp) {
        all_cands.push_back(&e);
        if (!is_sinkhole_locked(e)) healthy_cands.push_back(&e);
    }
    const auto* cands = &all_cands;
    if (!healthy_cands.empty() && healthy_cands.size() < all_cands.size()) {
        cands = &healthy_cands;
        sinkholes_avoided_++;
    }

    int max_rif = 0;
    int theta = rif_threshold_locked(&max_rif);
    bool used_hot = false;
    int best_pos = pick_hcl_best_idx_locked(*cands, theta, max_rif, used_hot);
    if (best_pos < 0) best_pos = 0;

    if (used_hot) choices_hot_rif_++;
    else choices_cold_lat_++;
    if (reason) *reason = used_hot ? "sync-hot-rif" : "sync-cold-lat";
    return (*cands)[(size_t)best_pos]->worker_id;
}

std::string PrequalClient::select_random(const std::vector<std::string>& eligible_ids) {
    if (eligible_ids.empty()) return {};
    std::lock_guard<std::mutex> lk(mu_);
    std::uniform_int_distribution<size_t> d(0, eligible_ids.size() - 1);
    return eligible_ids[d(rng_)];
}

std::vector<std::string> PrequalClient::sample_targets(
    const std::vector<std::string>& live_ids, size_t k) {
    if (live_ids.empty() || k == 0) return {};
    std::vector<std::string> copy = live_ids;
    std::lock_guard<std::mutex> lk(mu_);
    size_t want = std::min(k, copy.size());
    // Partial Fisher-Yates shuffle for uniform sampling without replacement.
    for (size_t i = 0; i < want; i++) {
        std::uniform_int_distribution<size_t> d(i, copy.size() - 1);
        std::swap(copy[i], copy[d(rng_)]);
    }
    copy.resize(want);
    return copy;
}

PrequalStatsSnapshot PrequalClient::snapshot(size_t num_live_workers, int64_t /*now_ms_val*/) const {
    std::lock_guard<std::mutex> lk(mu_);
    PrequalStatsSnapshot s;
    int max_rif = 0;
    s.theta_rif = rif_threshold_locked(&max_rif);
    s.expected_reuse_budget = expected_reuse_budget(num_live_workers);
    s.pool_size = pool_.size();
    s.rif_window_len = rif_window_.size();
    s.probes_sent = probes_sent_;
    s.probes_ok = probes_ok_;
    s.probes_failed = probes_failed_;
    s.selections_cold_lat = choices_cold_lat_;
    s.selections_hot_rif = choices_hot_rif_;
    s.selections_fallback = choices_fallback_;
    s.selections_sync = choices_sync_;
    s.sinkholes_avoided = sinkholes_avoided_;
    s.removals_overflow = removals_overflow_;
    s.removals_reuse = removals_reuse_;
    s.removals_timeout = removals_timeout_;
    s.removals_oldest = removals_oldest_;
    s.removals_worst = removals_worst_;
    s.pool = pool_;
    s.latest = latest_;
    return s;
}

} // namespace probeq
