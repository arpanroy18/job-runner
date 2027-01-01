#include <cassert>
#include <cmath>
#include <cstdio>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/tailscale.hpp"
#include "common/util.hpp"
#include "sched/prequal.hpp"

using namespace probeq;

static int g_tests = 0;
#define CHECK(expr)                                                                 \
    do {                                                                            \
        if (!(expr)) {                                                              \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #expr);         \
            std::exit(1);                                                           \
        }                                                                           \
    } while (0)

#define RUN_TEST(fn)                                                                \
    do {                                                                            \
        fn();                                                                       \
        g_tests++;                                                                  \
        printf("  ok  %s\n", #fn);                                                  \
    } while (0)

// ------------------------------------------------------------ PrequalServer

static void test_server_rif_and_median() {
    PrequalServer srv;
    CHECK(srv.current_rif() == 0);
    auto s0 = srv.snapshot(1234, 10000);
    CHECK(s0.rif == 0);
    CHECK(s0.latency_us == 0);
    CHECK(s0.sample_count == 0);
    CHECK(s0.echo_ts_us == 1234);

    // Record 5 tasks at arrival RIF=0 with an extreme outlier (100x).
    int64_t lats[] = {100, 110, 105, 120, 50000};
    for (int i = 0; i < 5; i++) {
        std::string tid = "t-" + std::to_string(i);
        srv.on_task_arrive(tid, 1000);
        CHECK(srv.current_rif() == 1);
        int64_t d = srv.on_task_finish(tid, false, false, 1000 + lats[i]);
        CHECK(d == lats[i]);
        CHECK(srv.current_rif() == 0);
    }
    auto s1 = srv.snapshot(0, 2000);
    CHECK(s1.sample_count == 5);
    CHECK(s1.latency_us == 110); // median ignores 50000 outlier!
    CHECK(s1.error_rate == 0.0);

    // Record tasks at higher arrival RIF=2 with higher latency (contention).
    srv.on_task_arrive("h1", 2000);
    srv.on_task_arrive("h2", 2000);
    srv.on_task_arrive("h3", 2000); // arrival_rif = 2
    CHECK(srv.current_rif() == 3);
    auto smid = srv.snapshot(0, 2500);
    CHECK(smid.rif == 3);
    CHECK(smid.oldest_inflight_us == 500);
    srv.on_task_finish("h3", false, false, 12000); // 10000us at arrival RIF=2
    srv.on_task_finish("h2", false, false, 3000);
    srv.on_task_finish("h1", false, false, 3000);

    // Add 4 more samples at arrival RIF=2 so RIF=2 bucket dominates near RIF=2.
    for (int i = 0; i < 4; i++) {
        srv.on_task_arrive("b1", 3000);
        srv.on_task_arrive("b2", 3000);
        std::string t = "hi-" + std::to_string(i);
        srv.on_task_arrive(t, 3000);
        srv.on_task_finish(t, false, false, 3000 + 9500);
        srv.on_task_finish("b2", false, false, 3100);
        srv.on_task_finish("b1", false, false, 3100);
    }
    // Check RIF=2 sees ~9500us while RIF=0 still sees ~100us (not polluted by RIF=2!).
    auto at0 = srv.snapshot(0, 4000);
    CHECK(at0.rif == 0);
    CHECK(at0.latency_us == 102); // median of [100x5, 105, 110, 120, 1000, 50000]

    srv.on_task_arrive("c1", 4000);
    srv.on_task_arrive("c2", 4000);
    auto at2 = srv.snapshot(0, 4000);
    CHECK(at2.rif == 2);
    CHECK(at2.latency_us >= 9500);
    srv.on_task_finish("c1", false, true, 4100); // cancelled
    srv.on_task_finish("c2", false, true, 4100);
    CHECK(srv.current_rif() == 0);
}

static void test_server_error_window_ignores_cancel() {
    PrequalServer srv;
    for (int i = 0; i < 5; i++) {
        std::string t = "e-" + std::to_string(i);
        srv.on_task_arrive(t, 100);
        srv.on_task_finish(t, i < 3, false, 200); // 3 errors, 2 ok
    }
    auto s = srv.snapshot(0, 300);
    CHECK(s.error_samples == 5);
    CHECK(std::fabs(s.error_rate - 0.6) < 1e-6);

    // Cancelled tasks must not dilute or inflate error rate.
    srv.on_task_arrive("cx", 400);
    srv.on_task_finish("cx", true, true, 500);
    auto s2 = srv.snapshot(0, 600);
    CHECK(s2.error_samples == 5);
    CHECK(std::fabs(s2.error_rate - 0.6) < 1e-6);
}

// ------------------------------------------------------------ PrequalClient

static void test_reuse_budget_eq1() {
    PrequalConfig cfg;
    cfg.max_pool_size = 16;
    cfg.r_probe = 3.0;
    cfg.r_remove = 1.0;
    cfg.delta = 1.0;
    PrequalClient pq(cfg, 42);

    // Large cluster (n=100, m=16): (1+1) / ((1 - 16/100)*3 - 1) = 2 / (2.52 - 1) = 1.315789...
    double b100 = pq.expected_reuse_budget(100);
    CHECK(std::fabs(b100 - (2.0 / ((1.0 - 0.16) * 3.0 - 1.0))) < 1e-6);

    // Small cluster guard (n=3 <= m=16): must be finite and >= 1.0
    double b3 = pq.expected_reuse_budget(3);
    CHECK(std::isfinite(b3) && b3 >= 1.0);
    CHECK(std::fabs(b3 - 1.0) < 1e-6); // (1+1)/(3-1) = 1.0

    // Low probe rate (r_probe=0.5, r_remove=1.0) clamps safely to >= 1.0
    cfg.r_probe = 0.5;
    pq.set_config(cfg);
    CHECK(pq.expected_reuse_budget(100) == 1.0);
    CHECK(pq.expected_reuse_budget(2) == 1.0);
}

static void test_hcl_cold_latency_and_all_hot_rif() {
    PrequalConfig cfg;
    cfg.q_rif = 0.5;          // median of RIF window separates cold vs hot
    cfg.r_probe = 2.0;
    cfg.r_remove = 0.0;       // isolate HCL selection from periodic removals
    cfg.max_pool_size = 16;
    cfg.max_probe_age_ms = 5000;
    cfg.include_net_latency = false;
    PrequalClient pq(cfg, 7);

    // Seed RIF window: {2, 2, 2, 2, 10, 10, 10, 10} -> theta = 2
    int64_t t = 1000;
    pq.record_probe({"w1", 2, 5000, 100, 0, 0.0, 0, 10}, 10, t);   // cold, slower
    pq.record_probe({"w2", 2, 1000, 100, 0, 0.0, 0, 10}, 10, t);   // cold, fastest
    pq.record_probe({"w3", 10, 100, 100, 0, 0.0, 0, 10}, 10, t);   // hot, ultra-fast!
    pq.record_probe({"w4", 10, 200, 100, 0, 0.0, 0, 10}, 10, t);   // hot

    std::string reason;
    // Cold exists -> MUST pick w2 (cold with lowest latency), NOT hot w3!
    std::string pick = pq.select_async({"w1", "w2", "w3", "w4"}, t, &reason);
    CHECK(pick == "w2");
    CHECK(reason == "cold-lat");

    // Seed another cold sample so median stays at 2 when w5=15 arrives:
    // RIF window {2, 2, 2, 10, 10, 15} -> index floor(0.5*5)=2 -> theta=2.
    pq.record_probe({"w0", 2, 9000, 100, 0, 0.0, 0, 10}, 10, t);
    // When ONLY hot candidates are eligible (w3=10, w5=15) -> MUST pick lowest RIF (w3)!
    pq.record_probe({"w5", 15, 50, 100, 0, 0.0, 0, 10}, 10, t);
    pick = pq.select_async({"w3", "w5"}, t, &reason);
    CHECK(pick == "w3");
    CHECK(reason == "hot-rif");
}

static void test_hcl_net_latency_included() {
    PrequalConfig cfg;
    cfg.q_rif = 0.84;
    cfg.r_remove = 0.0;
    cfg.include_net_latency = true;
    PrequalClient pq(cfg, 11);

    int64_t t = 1000;
    // Same RIF=0 (both cold). w1 has lower server latency (1000us) but huge DERP RTT (80000us).
    // w2 has slightly higher server latency (2000us) but direct Tailscale RTT (500us).
    pq.record_probe({"w1", 0, 1000, 80000, 0, 0.0, 0, 10}, 10, t);
    pq.record_probe({"w2", 0, 2000, 500,   0, 0.0, 0, 10}, 10, t);
    CHECK(pq.select_async({"w1", "w2"}, t) == "w2");

    // With net latency disabled, w1 wins on server latency alone.
    cfg.include_net_latency = false;
    pq.set_config(cfg);
    pq.record_probe({"w1", 0, 1000, 80000, 0, 0.0, 0, 10}, 10, t);
    pq.record_probe({"w2", 0, 2000, 500,   0, 0.0, 0, 10}, 10, t);
    CHECK(pq.select_async({"w1", "w2"}, t) == "w1");
}

static void test_qrif_boundaries() {
    PrequalConfig cfg;
    cfg.r_remove = 0.0;
    cfg.include_net_latency = false;

    // Q_RIF = 0 => pure RIF-only control (picks lowest RIF even if slower).
    cfg.q_rif = 0.0;
    PrequalClient rif_only(cfg, 1);
    rif_only.record_probe({"slow_idle", 0, 9000, 0, 0, 0.0, 0, 10}, 10, 1000);
    rif_only.record_probe({"fast_busy", 1, 100,  0, 0, 0.0, 0, 10}, 10, 1000);
    std::string r;
    CHECK(rif_only.select_async({"slow_idle", "fast_busy"}, 1000, &r) == "slow_idle");
    CHECK(r == "hot-rif");

    // Q_RIF = 1 => pure latency-only control (picks lowest latency ignoring RIF).
    cfg.q_rif = 1.0;
    PrequalClient lat_only(cfg, 1);
    lat_only.record_probe({"slow_idle", 0, 9000, 0, 0, 0.0, 0, 10}, 10, 1000);
    lat_only.record_probe({"fast_busy", 99, 100, 0, 0, 0.0, 0, 10}, 10, 1000);
    CHECK(lat_only.select_async({"slow_idle", "fast_busy"}, 1000, &r) == "fast_busy");
    CHECK(r == "cold-lat");

    // Q_RIF = 0.999 discontinuity => max RIF is hot, so fast_busy (tied for max 99) is avoided!
    cfg.q_rif = 0.999;
    PrequalClient disc(cfg, 1);
    disc.record_probe({"slow_idle", 0, 9000, 0, 0, 0.0, 0, 10}, 10, 1000);
    disc.record_probe({"fast_busy", 99, 100, 0, 0, 0.0, 0, 10}, 10, 1000);
    CHECK(disc.select_async({"slow_idle", "fast_busy"}, 1000, &r) == "slow_idle");
    CHECK(r == "cold-lat");
}

static void test_pool_removals_and_fractional_rates() {
    PrequalConfig cfg;
    cfg.max_pool_size = 3;
    cfg.max_probe_age_ms = 1000;
    cfg.r_probe = 1.5;   // fractional deterministic rounding
    cfg.r_remove = 1.0;  // alternates worst and oldest
    cfg.q_rif = 0.5;
    cfg.include_net_latency = false;
    PrequalClient pq(cfg, 123);

    // Overflow eviction drops oldest.
    pq.record_probe({"w1", 0, 100, 0, 0, 0.0, 0, 5}, 10, 100);
    pq.record_probe({"w2", 0, 200, 0, 0, 0.0, 0, 5}, 10, 200);
    pq.record_probe({"w3", 0, 300, 0, 0, 0.0, 0, 5}, 10, 300);
    pq.record_probe({"w4", 0, 400, 0, 0, 0.0, 0, 5}, 10, 400);
    auto snap = pq.snapshot(10, 400);
    CHECK(snap.pool_size == 3);
    CHECK(snap.removals_overflow == 1);
    for (const auto& e : snap.pool) CHECK(e.worker_id != "w1");

    // Fractional r_probe=1.5 emits exactly 3 probes per 2 selections in the limit.
    int total_probes = 0;
    for (int i = 0; i < 10; i++) {
        pq.select_async({"w2", "w3", "w4"}, 500);
        total_probes += pq.take_pending_probes();
    }
    CHECK(total_probes == 15);
    auto mid_snap = pq.snapshot(10, 500);
    CHECK(mid_snap.removals_oldest > 0 || mid_snap.removals_worst > 0);

    // Timeout eviction drops probes older than max_probe_age_ms (1000ms).
    pq.record_probe({"w2", 0, 200, 0, 0, 0.0, 0, 5}, 10, 500);
    pq.record_probe({"w3", 0, 300, 0, 0, 0.0, 0, 5}, 10, 500);
    pq.purge_stale(2000);
    CHECK(pq.snapshot(10, 2000).pool_size == 0);
    CHECK(pq.snapshot(10, 2000).removals_timeout >= 2);
}

static void test_sinkhole_aversion_and_fallback() {
    PrequalConfig cfg;
    cfg.r_remove = 0.0;
    cfg.error_threshold = 0.5;
    cfg.error_min_samples = 5;
    cfg.include_net_latency = false;
    PrequalClient pq(cfg, 9);

    // "bad" returns instant errors (latency 10us, RIF 0, err 80%).
    pq.record_probe({"bad",  0, 10,   0, 0, 0.8, 10, 10}, 10, 1000);
    pq.record_probe({"ok1",  1, 5000, 0, 0, 0.0, 10, 10}, 10, 1000);
    pq.record_probe({"ok2",  1, 4000, 0, 0, 0.0, 10, 10}, 10, 1000);

    for (int i = 0; i < 5; i++) {
        std::string pick = pq.select_async({"bad", "ok1", "ok2"}, 1000);
        CHECK(pick != "bad");
        pq.record_probe({"ok1", 1, 5000, 0, 0, 0.0, 10, 10}, 10, 1000);
        pq.record_probe({"ok2", 1, 4000, 0, 0, 0.0, 10, 10}, 10, 1000);
    }
    CHECK(pq.snapshot(10, 1000).sinkholes_avoided >= 1);

    // Occupancy < 2 fallback: only 1 eligible probe in pool -> random fallback.
    PrequalClient pq2(cfg, 99);
    pq2.record_probe({"a", 0, 100, 0, 0, 0.0, 0, 5}, 10, 1000);
    std::string reason;
    pq2.select_async({"a", "b", "c"}, 1000, &reason);
    CHECK(reason == "fallback-random");
    CHECK(pq2.snapshot(10, 1000).selections_fallback == 1);
}

static void test_sync_mode_selection() {
    PrequalConfig cfg;
    cfg.policy = SchedPolicy::PrequalSync;
    cfg.q_rif = 0.84;
    cfg.include_net_latency = true;
    PrequalClient pq(cfg, 5);

    std::vector<ProbeSample> resps = {
        {"w1", 0, 5000, 200, 0, 0.0, 5, 10},
        {"w2", 0, 1500, 200, 0, 0.0, 5, 10},
        {"w3", 8, 100,  200, 0, 0.0, 5, 10},
    };
    std::string reason;
    std::string pick = pq.select_sync(resps, {"w1", "w2", "w3"}, 1000, &reason);
    CHECK(pick == "w2");
    CHECK(reason == "sync-cold-lat");
}

static void test_overuse_compensation() {
    PrequalConfig cfg;
    cfg.q_rif = 0.5;
    cfg.r_probe = 1.0;
    cfg.delta = 3.0; // b_reuse = 4 / (0.84 * 1.0) = 4.76 -> stays in pool after reuse
    cfg.r_remove = 0.0;
    cfg.include_net_latency = false;
    PrequalClient pq(cfg, 3);

    pq.record_probe({"w1", 0, 100, 0, 0, 0.0, 0, 5}, 100, 1000);
    pq.record_probe({"w2", 0, 100, 0, 0, 0.0, 0, 5}, 100, 1000);
    CHECK(pq.select_async({"w1", "w2"}, 1000) == "w1");
    auto s = pq.snapshot(100, 1000);
    bool found_w1_inc = false;
    for (const auto& e : s.pool) {
        if (e.worker_id == "w1" && e.rif == 1 && e.reuses == 1) found_w1_inc = true;
    }
    CHECK(found_w1_inc);
}

// ------------------------------------------------------------ Tailscale & util

static void test_tailscale_cidrs() {
    // 100.64.0.0/10 boundaries
    CHECK(!tailscale::is_tailscale_ipv4("100.63.255.255"));
    CHECK(tailscale::is_tailscale_ipv4("100.64.0.0"));
    CHECK(tailscale::is_tailscale_ipv4("100.100.100.100"));
    CHECK(tailscale::is_tailscale_ipv4("100.127.255.255"));
    CHECK(!tailscale::is_tailscale_ipv4("100.128.0.0"));
    CHECK(!tailscale::is_tailscale_ipv4("192.168.1.1"));

    // fd7a:115c:a1e0::/48 boundaries
    CHECK(tailscale::is_tailscale_ipv6("fd7a:115c:a1e0::1"));
    CHECK(tailscale::is_tailscale_ipv6("fd7a:115c:a1e0:ab12::34"));
    CHECK(!tailscale::is_tailscale_ipv6("fd7a:115c:a1e1::1"));
    CHECK(!tailscale::is_tailscale_ipv6("fe80::1"));

    // IPv4-mapped IPv6
    CHECK(tailscale::strip_ipv4_mapped("::ffff:100.64.1.2") == "100.64.1.2");
    CHECK(tailscale::is_tailscale_ip("::ffff:100.64.1.2"));
    CHECK(tailscale::is_tailscale_or_loopback("127.0.0.1"));
    CHECK(tailscale::is_tailscale_or_loopback("::1"));
    CHECK(tailscale::is_tailscale_or_loopback("::ffff:127.0.0.1"));
    CHECK(!tailscale::is_tailscale_or_loopback("8.8.8.8"));
}

static void test_tailscale_json_parser() {
    const std::string sample = R"({
      "BackendState": "Running",
      "CurrentTailnet": { "Name": "acme.ts.net" },
      "Self": {
        "HostName": "macbook",
        "DNSName": "macbook.acme.ts.net.",
        "TailscaleIPs": ["100.64.0.10", "fd7a:115c:a1e0::10"],
        "OS": "macOS",
        "Relay": "bom",
        "Online": true,
        "Tags": ["tag:dev"]
      },
      "Peer": {
        "nodekey:abc": {
          "HostName": "gpu-01",
          "DNSName": "gpu-01.acme.ts.net.",
          "TailscaleIPs": ["100.64.0.42", "fd7a:115c:a1e0::42"],
          "OS": "linux",
          "Relay": "sin",
          "Online": true,
          "Tags": ["tag:probeq-sched", "tag:gpu"]
        },
        "nodekey:def": {
          "HostName": "old-box",
          "DNSName": "old-box.acme.ts.net.",
          "TailscaleIPs": ["100.64.0.99"],
          "OS": "linux",
          "Online": false
        }
      }
    })";

    auto st = tailscale::parse_status_json(sample);
    CHECK(st.available);
    CHECK(st.backend_state == "Running");
    CHECK(st.tailnet_name == "acme.ts.net");
    CHECK(st.self.short_name == "macbook");
    CHECK(st.self.ipv4 == "100.64.0.10");
    CHECK(st.self.ipv6 == "fd7a:115c:a1e0::10");
    CHECK(st.peers.size() == 2);
    CHECK(st.peers[0].short_name == "gpu-01"); // online sorted first
    CHECK(st.peers[0].online);
    CHECK(!st.peers[1].online);

    const auto* found = tailscale::find_node_by_ip(st, "::ffff:100.64.0.42");
    CHECK(found && found->short_name == "gpu-01");

    auto labels = tailscale::auto_labels(st.peers[0]);
    bool has_os = false, has_tag = false, has_host = false;
    for (const auto& l : labels) {
        if (l == "ts.os=linux") has_os = true;
        if (l == "ts.tag=gpu") has_tag = true;
        if (l == "ts.host=gpu-01") has_host = true;
    }
    CHECK(has_os && has_tag && has_host);

    // Invalid JSON fails cleanly
    CHECK(!tailscale::parse_status_json("{bad").available);
}

static void test_host_port_and_auth_helpers() {
    std::string h = "127.0.0.1";
    int p = 7890;

    CHECK(parse_host_port("100.64.0.5:8080", h, p) && h == "100.64.0.5" && p == 8080);
    CHECK(parse_host_port("[fd7a:115c:a1e0::1]:9000", h, p) && h == "fd7a:115c:a1e0::1" && p == 9000);
    CHECK(parse_host_port("fd7a:115c:a1e0::2", h, p) && h == "fd7a:115c:a1e0::2");
    p = 7890;
    CHECK(parse_host_port(":7777", h, p) && p == 7777);
    CHECK(parse_host_port("sched.ts.net:7891", h, p) && h == "sched.ts.net" && p == 7891);
    CHECK(!parse_host_port("[unclosed:80", h, p));
    CHECK(!parse_host_port("host:99999", h, p));

    CHECK(const_time_eq("secret-token", "secret-token"));
    CHECK(!const_time_eq("secret-token", "secret-tokeN"));
    CHECK(!const_time_eq("short", "longer"));

    CHECK(fmt_latency_us(450) == "450us");
    CHECK(fmt_latency_us(2500) == "2.50ms");
    CHECK(fmt_latency_us(15000) == "15.0ms");
    CHECK(fmt_latency_us(1500000) == "1.50s");
}

static void test_parse_policy() {
    SchedPolicy p = SchedPolicy::Random;
    CHECK(parse_policy("prequal", p) && p == SchedPolicy::Prequal);
    CHECK(parse_policy("Prequal-Async", p) && p == SchedPolicy::Prequal);
    CHECK(parse_policy("ASYNC", p) && p == SchedPolicy::Prequal);
    CHECK(parse_policy("PreQual-Sync", p) && p == SchedPolicy::PrequalSync);
    CHECK(parse_policy("SYNC", p) && p == SchedPolicy::PrequalSync);
    CHECK(parse_policy("BestFit", p) && p == SchedPolicy::BestFit);
    CHECK(parse_policy("BEST-FIT", p) && p == SchedPolicy::BestFit);
    CHECK(parse_policy("Random", p) && p == SchedPolicy::Random);
    CHECK(!parse_policy("", p));
    CHECK(!parse_policy("round-robin", p));
}

int main() {
    printf("Running Prequal & Tailscale unit tests...\n");
    RUN_TEST(test_server_rif_and_median);
    RUN_TEST(test_server_error_window_ignores_cancel);
    RUN_TEST(test_reuse_budget_eq1);
    RUN_TEST(test_hcl_cold_latency_and_all_hot_rif);
    RUN_TEST(test_hcl_net_latency_included);
    RUN_TEST(test_qrif_boundaries);
    RUN_TEST(test_pool_removals_and_fractional_rates);
    RUN_TEST(test_sinkhole_aversion_and_fallback);
    RUN_TEST(test_sync_mode_selection);
    RUN_TEST(test_overuse_compensation);
    RUN_TEST(test_tailscale_cidrs);
    RUN_TEST(test_tailscale_json_parser);
    RUN_TEST(test_host_port_and_auth_helpers);
    RUN_TEST(test_parse_policy);
    printf("All %d unit tests passed.\n", g_tests);
    return 0;
}
