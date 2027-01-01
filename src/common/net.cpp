#include "net.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>

#include "proto.hpp"
#include "tailscale.hpp"
#include "util.hpp"

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

namespace probeq {

static constexpr uint32_t kMaxFrame = 64 << 20;

static void tune_socket(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
#if defined(SO_NOSIGPIPE)
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
    // Prompt detection of dropped Tailscale tunnels / sleeping peers.
#if defined(TCP_KEEPIDLE)
    int idle = 15, intvl = 5, cnt = 3;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof(intvl));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof(cnt));
#elif defined(TCP_KEEPALIVE)
    int idle = 15, intvl = 5, cnt = 3;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &idle, sizeof(idle));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof(intvl));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof(cnt));
#endif
}

std::string format_peer(const std::string& ip, uint16_t port) {
    if (ip.find(':') != std::string::npos)
        return "[" + ip + "]:" + std::to_string(port);
    return ip + ":" + std::to_string(port);
}

Conn::~Conn() { close(); }

Conn::Conn(Conn&& o) noexcept : fd(o.fd), peer(std::move(o.peer)) { o.fd = -1; }

Conn& Conn::operator=(Conn&& o) noexcept {
    if (this != &o) {
        close();
        fd = o.fd;
        peer = std::move(o.peer);
        o.fd = -1;
    }
    return *this;
}

void Conn::close() {
    if (fd >= 0) {
        ::close(fd);
        fd = -1;
    }
}

void Conn::set_timeouts(int recv_ms, int send_ms) const {
    if (fd < 0) return;
    timeval rtv{recv_ms / 1000, (recv_ms % 1000) * 1000};
    timeval stv{send_ms / 1000, (send_ms % 1000) * 1000};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &rtv, sizeof(rtv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &stv, sizeof(stv));
}

void Conn::set_nodelay(bool on) const {
    if (fd < 0) return;
    int v = on ? 1 : 0;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &v, sizeof(v));
}

std::string Conn::peer_ip() const {
    if (peer.empty()) return {};
    std::string host;
    int port = 0;
    if (!parse_host_port(peer, host, port)) return peer;
    return tailscale::strip_ipv4_mapped(host);
}

static bool write_all(int fd, const void* buf, size_t n) {
    const char* p = (const char*)buf;
    while (n > 0) {
        ssize_t r = ::send(fd, p, n, MSG_NOSIGNAL);
        if (r <= 0) {
            if (r < 0 && errno == EINTR) continue;
            return false;
        }
        p += r;
        n -= r;
    }
    return true;
}

static bool read_all(int fd, void* buf, size_t n) {
    char* p = (char*)buf;
    while (n > 0) {
        ssize_t r = ::recv(fd, p, n, 0);
        if (r <= 0) {
            if (r < 0 && errno == EINTR) continue;
            return false;
        }
        p += r;
        n -= r;
    }
    return true;
}

bool Conn::send_msg(uint8_t type, const std::string& payload) const {
    if (fd < 0) return false;
    uint32_t len = htonl((uint32_t)payload.size() + 1);
    char head[5];
    memcpy(head, &len, 4);
    head[4] = (char)type;
    return write_all(fd, head, 5) &&
           (payload.empty() || write_all(fd, payload.data(), payload.size()));
}

bool Conn::recv_msg(uint8_t& type, std::string& payload) const {
    if (fd < 0) return false;
    char head[5];
    if (!read_all(fd, head, 5)) return false;
    uint32_t len;
    memcpy(&len, head, 4);
    len = ntohl(len);
    if (len == 0 || len > kMaxFrame) return false;
    type = (uint8_t)head[4];
    payload.resize(len - 1);
    return payload.empty() || read_all(fd, payload.data(), payload.size());
}

static int listen_any(int port, int* out_port) {
    int fd = ::socket(AF_INET6, SOCK_STREAM, 0);
    if (fd >= 0) {
        int one = 1, zero = 0;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof(zero)); // dual-stack
        sockaddr_in6 addr{};
        addr.sin6_family = AF_INET6;
        addr.sin6_addr = in6addr_any;
        addr.sin6_port = htons(port);
        if (::bind(fd, (sockaddr*)&addr, sizeof(addr)) == 0 && ::listen(fd, 128) == 0) {
            if (out_port) {
                socklen_t len = sizeof(addr);
                if (::getsockname(fd, (sockaddr*)&addr, &len) == 0)
                    *out_port = ntohs(addr.sin6_port);
            }
            return fd;
        }
        ::close(fd);
    }
    // IPv4-only fallback
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);
    if (::bind(fd, (sockaddr*)&addr, sizeof(addr)) < 0 || ::listen(fd, 128) < 0) {
        ::close(fd);
        return -1;
    }
    if (out_port) {
        socklen_t len = sizeof(addr);
        if (::getsockname(fd, (sockaddr*)&addr, &len) == 0)
            *out_port = ntohs(addr.sin_port);
    }
    return fd;
}

int tcp_listen_ephemeral(const std::string& bind_addr, int port, int& out_port) {
    out_port = port;
    std::string target = bind_addr;
    if (target.empty() || target == "*" || target == "any")
        return listen_any(port, &out_port);
    if (target == "tailscale") {
        target = tailscale::preferred_local_ip();
        if (target.empty()) {
            errno = EADDRNOTAVAIL;
            return -1;
        }
    }
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* res = nullptr;
    if (getaddrinfo(target.c_str(), std::to_string(port).c_str(), &hints, &res) != 0)
        return -1;

    int fd = -1;
    for (addrinfo* ai = res; ai; ai = ai->ai_next) {
        fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        if (ai->ai_family == AF_INET6 && target == "::") {
            int zero = 0;
            setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof(zero));
        }
        if (::bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && ::listen(fd, 128) == 0) {
            sockaddr_storage ss{};
            socklen_t slen = sizeof(ss);
            if (::getsockname(fd, (sockaddr*)&ss, &slen) == 0) {
                if (ss.ss_family == AF_INET) out_port = ntohs(((sockaddr_in*)&ss)->sin_port);
                else if (ss.ss_family == AF_INET6) out_port = ntohs(((sockaddr_in6*)&ss)->sin6_port);
            }
            break;
        }
        ::close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

int tcp_listen(const std::string& bind_addr, int port) {
    int actual = port;
    return tcp_listen_ephemeral(bind_addr, port, actual);
}

int tcp_listen(int port) {
    return listen_any(port, nullptr);
}

Conn tcp_accept(int listen_fd) {
    sockaddr_storage ss{};
    socklen_t slen = sizeof(ss);
    int fd = ::accept(listen_fd, (sockaddr*)&ss, &slen);
    if (fd < 0) return Conn{};
    tune_socket(fd);
    char host[INET6_ADDRSTRLEN] = "?";
    uint16_t port = 0;
    if (ss.ss_family == AF_INET6) {
        auto* a = (sockaddr_in6*)&ss;
        inet_ntop(AF_INET6, &a->sin6_addr, host, sizeof(host));
        port = ntohs(a->sin6_port);
    } else if (ss.ss_family == AF_INET) {
        auto* a = (sockaddr_in*)&ss;
        inet_ntop(AF_INET, &a->sin_addr, host, sizeof(host));
        port = ntohs(a->sin_port);
    }
    std::string ip = tailscale::strip_ipv4_mapped(host);
    return Conn(fd, format_peer(ip, port));
}

static bool connect_with_timeout(int fd, const sockaddr* addr, socklen_t len, int timeout_ms) {
    if (timeout_ms <= 0)
        return ::connect(fd, addr, len) == 0;
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        return ::connect(fd, addr, len) == 0;

    int rc = ::connect(fd, addr, len);
    if (rc == 0) {
        ::fcntl(fd, F_SETFL, flags);
        return true;
    }
    if (errno != EINPROGRESS) {
        ::fcntl(fd, F_SETFL, flags);
        return false;
    }

    int64_t deadline = now_ms() + timeout_ms;
    for (;;) {
        int remain = (int)(deadline - now_ms());
        if (remain <= 0) {
            errno = ETIMEDOUT;
            ::fcntl(fd, F_SETFL, flags);
            return false;
        }
        pollfd pfd{fd, POLLOUT, 0};
        int pr = ::poll(&pfd, 1, remain);
        if (pr < 0) {
            if (errno == EINTR) continue;
            ::fcntl(fd, F_SETFL, flags);
            return false;
        }
        if (pr == 0) {
            errno = ETIMEDOUT;
            ::fcntl(fd, F_SETFL, flags);
            return false;
        }
        int err = 0;
        socklen_t elen = sizeof(err);
        if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) < 0 || err != 0) {
            if (err != 0) errno = err;
            ::fcntl(fd, F_SETFL, flags);
            return false;
        }
        ::fcntl(fd, F_SETFL, flags);
        return true;
    }
}

Conn tcp_connect(const std::string& host, int port, int timeout_ms) {
    std::string h = host;
    if (h.size() >= 2 && h.front() == '[' && h.back() == ']')
        h = h.substr(1, h.size() - 2);

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (getaddrinfo(h.c_str(), std::to_string(port).c_str(), &hints, &res) != 0)
        return Conn{};

    int fd = -1;
    int64_t deadline = timeout_ms > 0 ? now_ms() + timeout_ms : 0;
    for (addrinfo* ai = res; ai; ai = ai->ai_next) {
        int remain = timeout_ms;
        if (deadline > 0) {
            remain = (int)(deadline - now_ms());
            if (remain <= 0) break;
        }
        fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        if (connect_with_timeout(fd, ai->ai_addr, ai->ai_addrlen, remain)) {
            tune_socket(fd);
            break;
        }
        ::close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd < 0) return Conn{};
    return Conn(fd, format_peer(h, (uint16_t)port));
}

bool client_auth(const Conn& c, const std::string& token, std::string* err) {
    if (token.empty()) return true;
    if (!c.send_msg((uint8_t)Msg::Auth, token)) {
        if (err) *err = "failed to send auth";
        return false;
    }
    uint8_t rtype = 0;
    std::string body;
    if (!c.recv_msg(rtype, body)) {
        if (err) *err = "auth connection closed";
        return false;
    }
    if ((Msg)rtype == Msg::AuthAck) return true;
    if (err) *err = (Msg)rtype == Msg::Error ? body : "auth rejected";
    return false;
}

} // namespace probeq
