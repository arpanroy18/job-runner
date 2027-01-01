#include "util.hpp"

#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <unistd.h>

#if defined(__APPLE__)
#include <sys/sysctl.h>
#elif defined(__linux__)
#include <sys/sysinfo.h>
#endif

namespace probeq {

int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

int64_t now_us() {
    using namespace std::chrono;
    return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

std::string hostname() {
    char buf[256];
    if (gethostname(buf, sizeof(buf)) != 0) return "?";
    buf[sizeof(buf) - 1] = 0;
    return buf;
}

std::string fmt_age(int64_t ms) {
    if (ms < 0) ms = 0;
    int64_t s = ms / 1000;
    char buf[32];
    if (s < 60) snprintf(buf, sizeof(buf), "%llds", (long long)s);
    else if (s < 3600) snprintf(buf, sizeof(buf), "%lldm%02llds", (long long)(s / 60), (long long)(s % 60));
    else snprintf(buf, sizeof(buf), "%lldh%02lldm", (long long)(s / 3600), (long long)(s % 3600 / 60));
    return buf;
}

std::string fmt_latency_us(int64_t us) {
    if (us < 0) return "-";
    char buf[32];
    if (us < 1000) snprintf(buf, sizeof(buf), "%lldus", (long long)us);
    else if (us < 10000) snprintf(buf, sizeof(buf), "%.2fms", us / 1000.0);
    else if (us < 1000000) snprintf(buf, sizeof(buf), "%.1fms", us / 1000.0);
    else snprintf(buf, sizeof(buf), "%.2fs", us / 1000000.0);
    return buf;
}

int parse_mem_mb(const std::string& s) {
    if (s.empty()) return -1;
    size_t i = 0;
    long long v = 0;
    while (i < s.size() && isdigit((unsigned char)s[i])) v = v * 10 + (s[i++] - '0');
    if (i == 0 || v <= 0) return -1;
    char suf = i < s.size() ? s[i++] : 'M';
    if (i != s.size() && (i != s.size() - 1 || s[i] != 'B')) return -1;
    switch (suf) {
        case 'K': case 'k': v /= 1024; break;
        case 'M': case 'm': break;
        case 'G': case 'g': v *= 1024; break;
        default: return -1;
    }
    if (v <= 0 || v > (1 << 20)) return -1; // at least 1 MB, at most 1 TB
    return (int)v;
}

bool parse_host_port(const std::string& s, std::string& host, int& port) {
    if (s.empty()) return false;
    // Bracketed IPv6: "[fd7a:115c:a1e0::1]:7890" or "[::1]"
    if (s[0] == '[') {
        size_t close = s.find(']');
        if (close == std::string::npos) return false;
        if (close > 1) host = s.substr(1, close - 1);
        if (close + 1 < s.size()) {
            if (s[close + 1] != ':') return false;
            char* end = nullptr;
            long p = strtol(s.c_str() + close + 2, &end, 10);
            if (!end || *end != 0 || p <= 0 || p > 65535) return false;
            port = (int)p;
        }
        return true;
    }
    size_t first_colon = s.find(':');
    size_t last_colon = s.rfind(':');
    if (first_colon == std::string::npos) {
        host = s;
        return true;
    }
    // Multiple colons without brackets => bare IPv6 address (no port)
    if (first_colon != last_colon) {
        host = s;
        return true;
    }
    // Single colon: "host:port" or ":port"
    if (first_colon > 0) host = s.substr(0, first_colon);
    std::string pstr = s.substr(first_colon + 1);
    if (!pstr.empty()) {
        char* end = nullptr;
        long p = strtol(pstr.c_str(), &end, 10);
        if (!end || *end != 0 || p <= 0 || p > 65535) return false;
        port = (int)p;
    }
    return true;
}

bool has_reserved_chars(const std::string& s) {
    return s.find('\x1f') != std::string::npos || s.find('\x1e') != std::string::npos;
}

bool const_time_eq(const std::string& a, const std::string& b) {
    size_t max_len = a.size() > b.size() ? a.size() : b.size();
    unsigned char diff = (unsigned char)(a.size() ^ b.size());
    for (size_t i = 0; i < max_len; i++) {
        unsigned char ca = i < a.size() ? (unsigned char)a[i] : 0;
        unsigned char cb = i < b.size() ? (unsigned char)b[i] : 0;
        diff |= (unsigned char)(ca ^ cb);
    }
    return diff == 0;
}

int system_total_mem_mb() {
#if defined(__APPLE__)
    uint64_t bytes = 0;
    size_t len = sizeof(bytes);
    if (sysctlbyname("hw.memsize", &bytes, &len, nullptr, 0) == 0 && bytes > 0)
        return (int)(bytes / (1024 * 1024));
#elif defined(__linux__)
    struct sysinfo si;
    if (sysinfo(&si) == 0)
        return (int)((uint64_t)si.totalram * si.mem_unit / (1024 * 1024));
#endif
    long pages = sysconf(_SC_PHYS_PAGES);
    long psize = sysconf(_SC_PAGE_SIZE);
    if (pages > 0 && psize > 0)
        return (int)((uint64_t)pages * (uint64_t)psize / (1024 * 1024));
    return 4096;
}

void log_line(const char* component, const std::string& msg) {
    using namespace std::chrono;
    int64_t t = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    char ts[32];
    time_t sec = t / 1000;
    struct tm tmv;
    localtime_r(&sec, &tmv);
    strftime(ts, sizeof(ts), "%H:%M:%S", &tmv);
    fprintf(stderr, "%s.%03d %-5s %s\n", ts, (int)(t % 1000), component, msg.c_str());
}

} // namespace probeq
