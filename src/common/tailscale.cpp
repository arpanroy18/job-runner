#include "tailscale.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cctype>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <ifaddrs.h>
#include <map>
#include <netinet/in.h>
#include <poll.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <variant>

#include "net.hpp"
#include "util.hpp"

namespace jr::tailscale {

// ------------------------------------------------------------ CIDR helpers

std::string strip_ipv4_mapped(const std::string& ip) {
    static const std::string prefix = "::ffff:";
    static const std::string prefix_upper = "::FFFF:";
    if (ip.size() > prefix.size() &&
        (ip.compare(0, prefix.size(), prefix) == 0 ||
         ip.compare(0, prefix_upper.size(), prefix_upper) == 0)) {
        std::string rest = ip.substr(prefix.size());
        struct in_addr addr{};
        if (inet_pton(AF_INET, rest.c_str(), &addr) == 1) return rest;
    }
    return ip;
}

bool is_tailscale_ipv4(const std::string& ip) {
    std::string clean = strip_ipv4_mapped(ip);
    struct in_addr addr{};
    if (inet_pton(AF_INET, clean.c_str(), &addr) != 1) return false;
    uint32_t h = ntohl(addr.s_addr);
    // 100.64.0.0/10 => 100.64.0.0 .. 100.127.255.255
    return (h & 0xFFC00000u) == 0x64400000u;
}

bool is_tailscale_ipv6(const std::string& ip) {
    struct in6_addr addr{};
    if (inet_pton(AF_INET6, ip.c_str(), &addr) != 1) return false;
    // fd7a:115c:a1e0::/48
    const uint8_t* b = addr.s6_addr;
    return b[0] == 0xfd && b[1] == 0x7a && b[2] == 0x11 &&
           b[3] == 0x5c && b[4] == 0xa1 && b[5] == 0xe0;
}

bool is_tailscale_ip(const std::string& ip) {
    std::string clean = strip_ipv4_mapped(ip);
    return is_tailscale_ipv4(clean) || is_tailscale_ipv6(clean);
}

bool is_loopback_ip(const std::string& ip) {
    std::string clean = strip_ipv4_mapped(ip);
    struct in_addr a4{};
    if (inet_pton(AF_INET, clean.c_str(), &a4) == 1)
        return (ntohl(a4.s_addr) & 0xFF000000u) == 0x7F000000u;
    struct in6_addr a6{};
    if (inet_pton(AF_INET6, clean.c_str(), &a6) == 1)
        return IN6_IS_ADDR_LOOPBACK(&a6);
    return clean == "localhost";
}

bool is_tailscale_or_loopback(const std::string& ip) {
    return is_loopback_ip(ip) || is_tailscale_ip(ip);
}

// ------------------------------------------------------------ local ifaddrs

std::vector<std::string> local_tailscale_ips() {
    std::vector<std::string> v4, v6;
    struct ifaddrs* ifa = nullptr;
    if (getifaddrs(&ifa) != 0 || !ifa) return {};
    for (struct ifaddrs* p = ifa; p; p = p->ifa_next) {
        if (!p->ifa_addr) continue;
        char buf[INET6_ADDRSTRLEN] = {};
        if (p->ifa_addr->sa_family == AF_INET) {
            auto* sin = (struct sockaddr_in*)p->ifa_addr;
            if (inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf)) && is_tailscale_ipv4(buf))
                v4.emplace_back(buf);
        } else if (p->ifa_addr->sa_family == AF_INET6) {
            auto* sin6 = (struct sockaddr_in6*)p->ifa_addr;
            if (inet_ntop(AF_INET6, &sin6->sin6_addr, buf, sizeof(buf)) && is_tailscale_ipv6(buf))
                v6.emplace_back(buf);
        }
    }
    freeifaddrs(ifa);
    v4.insert(v4.end(), v6.begin(), v6.end());
    return v4;
}

std::string preferred_local_ip() {
    auto ips = local_tailscale_ips();
    if (!ips.empty()) return ips[0];
    return {};
}

} // namespace jr::tailscale
