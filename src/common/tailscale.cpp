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

namespace probeq::tailscale {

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
    // Fallback to CLI if interface scan didn't turn up anything.
    TsStatus st = query_status(1500);
    if (st.available) {
        if (!st.self.ipv4.empty()) return st.self.ipv4;
        if (!st.self.ipv6.empty()) return st.self.ipv6;
    }
    return {};
}

// ---------------------------------------------------------- tiny JSON parser

namespace {

struct JsonVal;
using JsonObj = std::map<std::string, JsonVal>;
using JsonArr = std::vector<JsonVal>;

struct JsonVal {
    std::variant<std::nullptr_t, bool, double, std::string, JsonArr, JsonObj> v = nullptr;

    const JsonObj* as_obj() const { return std::get_if<JsonObj>(&v); }
    const JsonArr* as_arr() const { return std::get_if<JsonArr>(&v); }
    const std::string* as_str() const { return std::get_if<std::string>(&v); }
    const bool* as_bool() const { return std::get_if<bool>(&v); }

    const JsonVal* get(const std::string& key) const {
        auto* o = as_obj();
        if (!o) return nullptr;
        auto it = o->find(key);
        return it == o->end() ? nullptr : &it->second;
    }
    std::string get_str(const std::string& key) const {
        auto* f = get(key);
        return (f && f->as_str()) ? *f->as_str() : std::string{};
    }
    bool get_bool(const std::string& key) const {
        auto* f = get(key);
        return (f && f->as_bool()) ? *f->as_bool() : false;
    }
};

class JsonParser {
public:
    explicit JsonParser(const std::string& s) : s_(s) {}

    bool parse(JsonVal& out) {
        skip_ws();
        if (!parse_val(out, 0)) return false;
        skip_ws();
        return i_ == s_.size();
    }

private:
    const std::string& s_;
    size_t i_ = 0;

    void skip_ws() {
        while (i_ < s_.size() && (s_[i_] == ' ' || s_[i_] == '\t' || s_[i_] == '\r' || s_[i_] == '\n'))
            i_++;
    }

    bool parse_val(JsonVal& out, int depth) {
        if (depth > 32) return false;
        skip_ws();
        if (i_ >= s_.size()) return false;
        char c = s_[i_];
        if (c == '{') return parse_obj(out, depth + 1);
        if (c == '[') return parse_arr(out, depth + 1);
        if (c == '"') {
            std::string str;
            if (!parse_str(str)) return false;
            out.v = std::move(str);
            return true;
        }
        if (c == 't' && s_.compare(i_, 4, "true") == 0) { i_ += 4; out.v = true; return true; }
        if (c == 'f' && s_.compare(i_, 5, "false") == 0) { i_ += 5; out.v = false; return true; }
        if (c == 'n' && s_.compare(i_, 4, "null") == 0) { i_ += 4; out.v = nullptr; return true; }
        if (c == '-' || isdigit((unsigned char)c)) {
            char* end = nullptr;
            double d = strtod(s_.c_str() + i_, &end);
            if (end == s_.c_str() + i_) return false;
            i_ = (size_t)(end - s_.c_str());
            out.v = d;
            return true;
        }
        return false;
    }

    bool parse_str(std::string& out) {
        if (i_ >= s_.size() || s_[i_] != '"') return false;
        i_++;
        out.clear();
        while (i_ < s_.size()) {
            char c = s_[i_++];
            if (c == '"') return true;
            if (c == '\\') {
                if (i_ >= s_.size()) return false;
                char e = s_[i_++];
                switch (e) {
                    case '"': out += '"'; break;
                    case '\\': out += '\\'; break;
                    case '/': out += '/'; break;
                    case 'b': out += '\b'; break;
                    case 'f': out += '\f'; break;
                    case 'n': out += '\n'; break;
                    case 'r': out += '\r'; break;
                    case 't': out += '\t'; break;
                    case 'u':
                        if (i_ + 4 > s_.size()) return false;
                        // Skip unicode escape gracefully (ASCII replacement for non-ASCII)
                        {
                            unsigned int cp = 0;
                            for (int k = 0; k < 4; k++) {
                                char h = s_[i_++];
                                cp <<= 4;
                                if (h >= '0' && h <= '9') cp |= (h - '0');
                                else if (h >= 'a' && h <= 'f') cp |= (h - 'a' + 10);
                                else if (h >= 'A' && h <= 'F') cp |= (h - 'A' + 10);
                                else return false;
                            }
                            if (cp < 0x80) out += (char)cp;
                            else out += '?';
                        }
                        break;
                    default: out += e; break;
                }
            } else {
                out += c;
            }
        }
        return false;
    }

    bool parse_arr(JsonVal& out, int depth) {
        i_++; // '['
        JsonArr arr;
        skip_ws();
        if (i_ < s_.size() && s_[i_] == ']') { i_++; out.v = std::move(arr); return true; }
        for (;;) {
            JsonVal elem;
            if (!parse_val(elem, depth)) return false;
            arr.push_back(std::move(elem));
            skip_ws();
            if (i_ >= s_.size()) return false;
            if (s_[i_] == ']') { i_++; out.v = std::move(arr); return true; }
            if (s_[i_] != ',') return false;
            i_++;
        }
    }

    bool parse_obj(JsonVal& out, int depth) {
        i_++; // '{'
        JsonObj obj;
        skip_ws();
        if (i_ < s_.size() && s_[i_] == '}') { i_++; out.v = std::move(obj); return true; }
        for (;;) {
            skip_ws();
            std::string key;
            if (!parse_str(key)) return false;
            skip_ws();
            if (i_ >= s_.size() || s_[i_] != ':') return false;
            i_++;
            JsonVal val;
            if (!parse_val(val, depth)) return false;
            obj[std::move(key)] = std::move(val);
            skip_ws();
            if (i_ >= s_.size()) return false;
            if (s_[i_] == '}') { i_++; out.v = std::move(obj); return true; }
            if (s_[i_] != ',') return false;
            i_++;
        }
    }
};

TsNode parse_node(const JsonVal& obj, bool is_self) {
    TsNode n;
    n.is_self = is_self;
    n.hostname = obj.get_str("HostName");
    n.dns_name = obj.get_str("DNSName");
    while (!n.dns_name.empty() && n.dns_name.back() == '.') n.dns_name.pop_back();
    if (!n.dns_name.empty()) {
        size_t dot = n.dns_name.find('.');
        n.short_name = dot == std::string::npos ? n.dns_name : n.dns_name.substr(0, dot);
    } else {
        n.short_name = n.hostname;
    }
    n.os = obj.get_str("OS");
    n.relay = obj.get_str("Relay");
    n.online = obj.get_bool("Online") || is_self;

    if (auto* ips = obj.get("TailscaleIPs")) {
        if (auto* arr = ips->as_arr()) {
            for (const auto& iv : *arr) {
                if (!iv.as_str()) continue;
                const std::string& ip = *iv.as_str();
                if (n.ipv4.empty() && is_tailscale_ipv4(ip)) n.ipv4 = ip;
                else if (n.ipv6.empty() && is_tailscale_ipv6(ip)) n.ipv6 = ip;
            }
        }
    }
    if (auto* tags = obj.get("Tags")) {
        if (auto* arr = tags->as_arr()) {
            for (const auto& tv : *arr)
                if (tv.as_str()) n.tags.push_back(*tv.as_str());
        }
    }
    return n;
}

std::string find_tailscale_bin() {
    static const char* kCandidates[] = {
        "/usr/bin/tailscale",
        "/usr/local/bin/tailscale",
        "/opt/homebrew/bin/tailscale",
        "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    };
    // Check explicit paths first
    for (const char* p : kCandidates)
        if (::access(p, X_OK) == 0) return p;
    // Search PATH
    const char* path_env = getenv("PATH");
    if (!path_env) return {};
    std::string paths = path_env;
    size_t st = 0;
    for (;;) {
        size_t col = paths.find(':', st);
        std::string dir = paths.substr(st, col == std::string::npos ? col : col - st);
        if (!dir.empty()) {
            std::string cand = dir + "/tailscale";
            if (::access(cand.c_str(), X_OK) == 0) return cand;
        }
        if (col == std::string::npos) break;
        st = col + 1;
    }
    return {};
}

std::string run_exec_capture(const std::string& bin, const std::vector<const char*>& args, int timeout_ms) {
    int pipefd[2];
    if (::pipe(pipefd) != 0) return {};
    pid_t pid = fork();
    if (pid < 0) {
        ::close(pipefd[0]);
        ::close(pipefd[1]);
        return {};
    }
    if (pid == 0) {
        ::close(pipefd[0]);
        dup2(pipefd[1], STDOUT_FILENO);
        int devnull = ::open("/dev/null", O_WRONLY);
        if (devnull >= 0) { dup2(devnull, STDERR_FILENO); ::close(devnull); }
        ::close(pipefd[1]);
        execv(bin.c_str(), const_cast<char* const*>(args.data()));
        _exit(127);
    }
    ::close(pipefd[1]);
    int flags = ::fcntl(pipefd[0], F_GETFL, 0);
    if (flags >= 0) ::fcntl(pipefd[0], F_SETFL, flags | O_NONBLOCK);

    std::string out;
    int64_t deadline = now_ms() + timeout_ms;
    bool timed_out = false;
    char buf[4096];
    for (;;) {
        int remain = (int)(deadline - now_ms());
        if (remain <= 0) { timed_out = true; break; }
        pollfd pfd{pipefd[0], POLLIN, 0};
        int pr = ::poll(&pfd, 1, remain);
        if (pr < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (pr == 0) { timed_out = true; break; }
        ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
        if (n > 0) {
            out.append(buf, (size_t)n);
            if (out.size() > (4 << 20)) break; // 4 MB safety cap
        } else if (n == 0) {
            break;
        } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
            break;
        }
    }
    ::close(pipefd[0]);
    if (timed_out) {
        ::kill(pid, SIGKILL);
        int st = 0;
        while (waitpid(pid, &st, 0) < 0 && errno == EINTR) {}
        return {};
    }
    int st = 0;
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR) {}
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) return {};
    return out;
}

bool has_tag(const TsNode& n, const std::string& tag) {
    std::string norm = tag;
    if (norm.rfind("tag:", 0) != 0) norm = "tag:" + norm;
    for (const auto& t : n.tags)
        if (t == tag || t == norm) return true;
    return false;
}

} // namespace

// ------------------------------------------------------------ public API

TsStatus parse_status_json(const std::string& json) {
    TsStatus st;
    if (json.empty()) return st;
    JsonVal root;
    JsonParser parser(json);
    if (!parser.parse(root) || !root.as_obj()) return st;

    st.available = true;
    st.backend_state = root.get_str("BackendState");
    if (auto* ct = root.get("CurrentTailnet"))
        st.tailnet_name = ct->get_str("Name");
    if (auto* self = root.get("Self"))
        st.self = parse_node(*self, true);
    if (auto* peers = root.get("Peer")) {
        if (auto* pobj = peers->as_obj()) {
            for (const auto& [_, pval] : *pobj)
                if (pval.as_obj()) st.peers.push_back(parse_node(pval, false));
        }
    }
    std::sort(st.peers.begin(), st.peers.end(), [](const TsNode& a, const TsNode& b) {
        if (a.online != b.online) return a.online > b.online;
        return a.short_name < b.short_name;
    });
    return st;
}

TsStatus query_status(int timeout_ms) {
    std::string bin = find_tailscale_bin();
    if (bin.empty()) return TsStatus{};
    std::string json = run_exec_capture(bin, {bin.c_str(), "status", "--json", nullptr}, timeout_ms);
    if (json.empty()) return TsStatus{};
    return parse_status_json(json);
}

const TsNode* find_node_by_ip(const TsStatus& st, const std::string& ip) {
    if (!st.available || ip.empty()) return nullptr;
    std::string clean = strip_ipv4_mapped(ip);
    if (st.self.ipv4 == clean || st.self.ipv6 == clean) return &st.self;
    for (const auto& p : st.peers)
        if (p.ipv4 == clean || p.ipv6 == clean) return &p;
    return nullptr;
}

std::vector<std::string> auto_labels(const TsNode& node) {
    std::vector<std::string> labels;
    auto push_safe = [&](const std::string& kv) {
        if (!has_reserved_chars(kv)) labels.push_back(kv);
    };
    if (!node.ipv4.empty()) push_safe("ts.ip=" + node.ipv4);
    else if (!node.ipv6.empty()) push_safe("ts.ip=" + node.ipv6);
    if (!node.short_name.empty()) push_safe("ts.host=" + node.short_name);
    if (!node.os.empty()) push_safe("ts.os=" + node.os);
    if (!node.relay.empty()) push_safe("ts.relay=" + node.relay);
    for (const auto& t : node.tags) {
        std::string val = t;
        if (val.rfind("tag:", 0) == 0) val = val.substr(4);
        if (!val.empty()) push_safe("ts.tag=" + val);
    }
    return labels;
}

std::string discover_scheduler(int port, const std::string& tag_filter,
                               int timeout_ms, TsNode* matched) {
    TsStatus st = query_status(2000);
    if (!st.available) return {};

    // Prefer tagged online peers first, then remaining online peers, then self.
    std::vector<const TsNode*> candidates;
    for (const auto& p : st.peers) {
        if (!p.online) continue;
        if (!tag_filter.empty() && !has_tag(p, tag_filter)) continue;
        candidates.push_back(&p);
    }
    if (tag_filter.empty() || has_tag(st.self, tag_filter))
        candidates.push_back(&st.self);

    for (const TsNode* n : candidates) {
        std::vector<std::string> addrs;
        if (!n->ipv4.empty()) addrs.push_back(n->ipv4);
        if (!n->ipv6.empty()) addrs.push_back(n->ipv6);
        if (!n->dns_name.empty()) addrs.push_back(n->dns_name);
        for (const auto& a : addrs) {
            Conn c = tcp_connect(a, port, timeout_ms);
            if (c) {
                if (matched) *matched = *n;
                return a;
            }
        }
    }
    return {};
}

std::string format_status(const TsStatus& st, const std::vector<std::string>& local_ips) {
    std::string out;
    if (!st.available) {
        out += "tailscale CLI: not available or not running\n";
        if (!local_ips.empty()) {
            out += "local tailscale IPs (from interfaces):";
            for (const auto& ip : local_ips) out += " " + ip;
            out += "\n";
        } else {
            out += "local tailscale IPs: none detected\n";
        }
        return out;
    }

    char line[384];
    snprintf(line, sizeof(line), "tailscale: %s | tailnet: %s | self: %s (%s)\n",
             st.backend_state.empty() ? "unknown" : st.backend_state.c_str(),
             st.tailnet_name.empty() ? "-" : st.tailnet_name.c_str(),
             st.self.short_name.empty() ? "-" : st.self.short_name.c_str(),
             st.self.ipv4.empty() ? (st.self.ipv6.empty() ? "-" : st.self.ipv6.c_str())
                                  : st.self.ipv4.c_str());
    out += line;
    if (!st.self.dns_name.empty())
        out += "magicdns:  " + st.self.dns_name + "\n";
    out += "\n";

    snprintf(line, sizeof(line), "%-20s %-16s %-8s %-7s %-6s %s\n",
             "NODE", "IP", "OS", "STATE", "RELAY", "TAGS");
    out += line;
    auto add_row = [&](const TsNode& n) {
        std::string tags;
        for (const auto& t : n.tags) { if (!tags.empty()) tags += ','; tags += t; }
        const std::string& ip = !n.ipv4.empty() ? n.ipv4 : (!n.ipv6.empty() ? n.ipv6 : "-");
        const char* state = n.is_self ? "self" : (n.online ? "online" : "offline");
        snprintf(line, sizeof(line), "%-20s %-16s %-8s %-7s %-6s %s\n",
                 n.short_name.empty() ? "-" : n.short_name.c_str(),
                 ip.c_str(),
                 n.os.empty() ? "-" : n.os.c_str(),
                 state,
                 n.relay.empty() ? "direct" : n.relay.c_str(),
                 tags.c_str());
        out += line;
    };
    add_row(st.self);
    for (const auto& p : st.peers) add_row(p);
    return out;
}

} // namespace probeq::tailscale
