#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace probeq {

struct Addr {
    std::string host = "127.0.0.1";
    int port = 7890;
    std::string token; // optional shared secret ($PROBEQ_TOKEN or --token)
};

// Parses "host:port", "[ipv6]:port", "ipv6", "host", or ":port".
// Falls back to PROBEQ_ADDR env / defaults. Also reads PROBEQ_TOKEN if token_override empty.
Addr parse_addr(const std::string& s, const std::string& token_override = {});

int cli_submit(const Addr& a, std::vector<std::string> args);
int cli_request(const Addr& a, uint8_t type, const std::string& payload = {});
int cli_top(const Addr& a);
int cli_logs(const Addr& a, const std::string& job_id, bool follow);
int cli_wait(const Addr& a, const std::string& job_id);
int cli_tailscale();

} // namespace probeq
