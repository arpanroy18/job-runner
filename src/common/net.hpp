#pragma once

#include <cstdint>
#include <string>

// Minimal framed-TCP helpers. A frame is:
//   [u32be frame_len | u8 type | payload]
// where frame_len = 1 + payload.size(). Max frame 64 MB.

namespace probeq {

struct Conn {
    int fd = -1;
    std::string peer; // "ip:port" or "[ipv6]:port" for diagnostics

    Conn() = default;
    explicit Conn(int fd, std::string peer = {}) : fd(fd), peer(std::move(peer)) {}
    ~Conn();
    Conn(Conn&& o) noexcept;
    Conn& operator=(Conn&& o) noexcept;
    Conn(const Conn&) = delete;
    Conn& operator=(const Conn&) = delete;

    bool send_msg(uint8_t type, const std::string& payload) const;
    // Blocks until a full frame arrives. Returns false on EOF/error/timeout.
    bool recv_msg(uint8_t& type, std::string& payload) const;
    // Sets SO_RCVTIMEO / SO_SNDTIMEO (0 clears timeout).
    void set_timeouts(int recv_ms, int send_ms) const;
    // Enables/disables TCP_NODELAY (low-latency probing).
    void set_nodelay(bool on) const;
    // Returns peer IP stripped of port and IPv4-mapped IPv6 prefix.
    std::string peer_ip() const;
    void close();
    explicit operator bool() const { return fd >= 0; }
};

// Listen on dual-stack all interfaces (port).
int tcp_listen(int port); // -1 on failure
// Listen on specific bind_addr ("", "*", "any", "0.0.0.0", "::", IP, or "tailscale").
int tcp_listen(const std::string& bind_addr, int port); // -1 on failure
// Listen on bind_addr and requested port (0 = ephemeral); writes bound port to out_port.
int tcp_listen_ephemeral(const std::string& bind_addr, int port, int& out_port);

Conn tcp_accept(int listen_fd); // fd < 0 on failure
Conn tcp_connect(const std::string& host, int port, int timeout_ms = 3000);

// Optional shared-secret authentication handshake over a newly established Conn.
// When token is empty, succeeds immediately without sending anything.
bool client_auth(const Conn& c, const std::string& token, std::string* err = nullptr);

// Formats a sockaddr IP + port (brackets IPv6).
std::string format_peer(const std::string& ip, uint16_t port);

} // namespace probeq
