#pragma once

#include <cstdint>
#include <string>

namespace probeq {

int64_t now_ms();
int64_t now_us();
std::string hostname();

// "45000" -> "45s", "3720000" -> "1h02m". Negative -> "0s".
std::string fmt_age(int64_t ms);

// "450us", "12.3ms", "1.45s". Negative -> "-".
std::string fmt_latency_us(int64_t us);

// "8G" -> 8192, "512M" -> 512, "64K" -> 0->rejected, "1024" -> 1024 (MB). -1 on error.
int parse_mem_mb(const std::string& s);

// Parses "host:port", "[ipv6]:port", "ipv6", "host", or ":port".
// Only modifies host/port components that are present in s.
bool parse_host_port(const std::string& s, std::string& host, int& port);

// True if s contains bytes reserved by the wire protocol.
bool has_reserved_chars(const std::string& s);

// Constant-time string comparison for shared-secret authentication.
bool const_time_eq(const std::string& a, const std::string& b);

// Cross-platform total system RAM in MB.
int system_total_mem_mb();

void log_line(const char* component, const std::string& msg);

} // namespace probeq
