#pragma once

#include <string>
#include <vector>

namespace probeq::tailscale {

struct TsNode {
    std::string hostname;
    std::string dns_name;   // full MagicDNS name, trailing dot stripped
    std::string short_name; // first label of dns_name (or hostname)
    std::string ipv4;
    std::string ipv6;
    std::string os;
    std::string relay;      // DERP relay code (empty if direct/unknown)
    std::vector<std::string> tags;
    bool online = false;
    bool is_self = false;
};

struct TsStatus {
    bool available = false;
    std::string backend_state;
    std::string tailnet_name;
    TsNode self;
    std::vector<TsNode> peers;
};

// Strips "::ffff:" prefix from IPv4-mapped IPv6 addresses.
std::string strip_ipv4_mapped(const std::string& ip);

// Pure CIDR helpers (Tailscale CGNAT 100.64.0.0/10 and ULA fd7a:115c:a1e0::/48).
bool is_tailscale_ipv4(const std::string& ip);
bool is_tailscale_ipv6(const std::string& ip);
bool is_tailscale_ip(const std::string& ip);
bool is_loopback_ip(const std::string& ip);
bool is_tailscale_or_loopback(const std::string& ip);

// Scans local network interfaces (getifaddrs) for Tailscale IPs.
// Works even without the `tailscale` CLI in PATH.
std::vector<std::string> local_tailscale_ips();

// Returns preferred local Tailscale IP (IPv4 first, then IPv6), or "".
std::string preferred_local_ip();

// Runs `tailscale status --json` (no shell, bounded timeout) and parses it.
TsStatus query_status(int timeout_ms = 2000);

// Parses raw `tailscale status --json` payload (exposed for unit testing).
TsStatus parse_status_json(const std::string& json);

// Finds a node (self or peer) matching an IP address. Returns nullptr if none.
const TsNode* find_node_by_ip(const TsStatus& st, const std::string& ip);

// Generates automatic worker labels from Tailscale node info:
//   ts.ip=..., ts.host=..., ts.os=..., ts.tag=..., ts.relay=...
std::vector<std::string> auto_labels(const TsNode& node);

// Discovers a reachable scheduler peer on the tailnet listening on `port`.
// If `tag_filter` is non-empty, only peers carrying that tag are tried.
// Returns "" if none found; otherwise returns the reachable IP/host.
std::string discover_scheduler(int port, const std::string& tag_filter = {},
                               int timeout_ms = 600, TsNode* matched = nullptr);

// Formats a human-readable Tailscale summary table for `probeq tailscale`.
std::string format_status(const TsStatus& st, const std::vector<std::string>& local_ips);

} // namespace probeq::tailscale
