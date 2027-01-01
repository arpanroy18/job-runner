#include "cli.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <unistd.h>

#include "../common/net.hpp"
#include "../common/proto.hpp"
#include "../common/tailscale.hpp"
#include "../common/util.hpp"

namespace probeq {

Addr parse_addr(const std::string& s, const std::string& token_override) {
    Addr a;
    const char* env = getenv("PROBEQ_ADDR");
    std::string v = !s.empty() ? s : (env ? env : "");
    if (!v.empty()) parse_host_port(v, a.host, a.port);
    if (!token_override.empty()) {
        a.token = token_override;
    } else {
        const char* tenv = getenv("PROBEQ_TOKEN");
        if (tenv && *tenv) a.token = tenv;
    }
    return a;
}

static Conn connect_authed(const Addr& a, bool quiet = false) {
    Conn c = tcp_connect(a.host, a.port);
    if (!c) {
        if (!quiet)
            fprintf(stderr, "probeq: cannot reach scheduler at %s\n",
                    format_peer(a.host, (uint16_t)a.port).c_str());
        return Conn{};
    }
    std::string err;
    if (!client_auth(c, a.token, &err)) {
        if (!quiet)
            fprintf(stderr, "probeq: auth failed: %s\n", err.c_str());
        return Conn{};
    }
    return c;
}

// One request -> one reply. Prints the reply body; returns exit code.
int cli_request(const Addr& a, uint8_t type, const std::string& payload) {
    Conn c = connect_authed(a);
    if (!c) return 1;
    if (!c.send_msg(type, payload)) return 1;
    uint8_t rtype;
    std::string body;
    if (!c.recv_msg(rtype, body)) {
        fprintf(stderr, "probeq: connection lost\n");
        return 1;
    }
    if ((Msg)rtype == Msg::Error) {
        fprintf(stderr, "probeq: %s\n", body.c_str());
        return 1;
    }
    fputs(body.c_str(), stdout);
    return 0;
}

static void usage_submit() {
    fputs(
        "usage: probeq submit [opts] <cmd> [args...]\n"
        "       probeq submit [opts] -- <cmd> [args...]\n"
        "  --cpus N        cpus to reserve (default 1)\n"
        "  --mem|--memory V   MB, or K/M/G suffix (default 256M)\n"
        "  --gpu           shorthand for --gpus 1\n"
        "  --gpus N        gpus to reserve (default 0)\n"
        "  -p|--prio N     priority, higher first (default 0)\n"
        "  -r|--retries N  retries on failure/loss (default 0)\n"
        "  --after J[,J..] run only after these jobs finish done\n"
        "  --require K=V   only run on workers carrying this label (repeatable)\n"
        "  --limit         enforce --mem as a hard address-space limit\n"
        "  --name S        display name\n"
        "  --env K=V       extra env var (repeatable)\n"
        "  --cwd P         working directory on the worker\n"
        "  Flags may precede the command; everything after the command is its argv.\n",
        stderr);
}

int cli_submit(const Addr& a, std::vector<std::string> args) {
    std::string name, cwd, mem = "256M";
    std::vector<std::string> env, require, after;
    int cpus = 1, gpus = 0, prio = 0, retries = 0;
    bool limit = false;
    std::vector<std::string> argv;

    for (size_t i = 0; i < args.size(); i++) {
        const std::string& s = args[i];
        auto need = [&](const char* flag) -> std::string {
            if (i + 1 >= args.size()) {
                fprintf(stderr, "probeq: %s needs a value\n", flag);
                exit(2);
            }
            return args[++i];
        };
        if (s == "--" )              { argv.assign(args.begin() + i + 1, args.end()); break; }
        else if (s == "--cpus")      cpus = atoi(need("--cpus").c_str());
        else if (s == "--mem" || s == "--memory") mem = need("--mem");
        else if (s == "--gpu")       gpus = 1;
        else if (s == "--gpus")      gpus = atoi(need("--gpus").c_str());
        else if (s == "-p" || s == "--prio") prio = atoi(need("--prio").c_str());
        else if (s == "-r" || s == "--retries") retries = atoi(need("--retries").c_str());
        else if (s == "--name")      name = need("--name");
        else if (s == "--env")       env.push_back(need("--env"));
        else if (s == "--cwd")       cwd = need("--cwd");
        else if (s == "--require")   require.push_back(need("--require"));
        else if (s == "--limit")     limit = true;
        else if (s == "--after") {
            std::string v = need("--after");
            size_t st = 0;
            for (;;) {
                size_t comma = v.find(',', st);
                after.push_back(v.substr(st, comma == std::string::npos ? comma : comma - st));
                if (comma == std::string::npos) break;
                st = comma + 1;
            }
        }
        else if (s == "-h" || s == "--help") { usage_submit(); return 2; }
        else if (s.size() && s[0] == '-') {
            fprintf(stderr, "probeq: unknown flag %s (put it after -- if it's the command's)\n", s.c_str());
            return 2;
        } else {
            argv.assign(args.begin() + i, args.end());
            break;
        }
    }

    if (argv.empty()) {
        usage_submit();
        return 2;
    }
    int mem_mb = parse_mem_mb(mem);
    if (mem_mb < 0 || cpus < 1 || gpus < 0) {
        fprintf(stderr, "probeq: bad resource request\n");
        return 2;
    }
    for (const auto& s : {cwd, name})
        if (has_reserved_chars(s)) { fprintf(stderr, "probeq: reserved character in argument\n"); return 2; }
    for (const auto& v : argv)
        if (has_reserved_chars(v)) { fprintf(stderr, "probeq: reserved character in argv\n"); return 2; }
    for (const auto& v : env)
        if (has_reserved_chars(v) || v.find('=') == std::string::npos) {
            fprintf(stderr, "probeq: bad --env %s\n", v.c_str());
            return 2;
        }
    for (const auto& v : require)
        if (has_reserved_chars(v) || v.find('=') == std::string::npos) {
            fprintf(stderr, "probeq: bad --require %s (want K=V)\n", v.c_str());
            return 2;
        }

    std::string payload = join_fields({
        name, std::to_string(prio), std::to_string(cpus), std::to_string(mem_mb),
        std::to_string(gpus), std::to_string(retries), cwd,
        join_list(env), join_list(argv), join_list(after), join_list(require),
        limit ? "1" : "0"});
    return cli_request(a, (uint8_t)Msg::Submit, payload);
}

int cli_logs(const Addr& a, const std::string& job_id, bool follow) {
    Conn c = connect_authed(a);
    if (!c) return 1;
    if (!c.send_msg((uint8_t)Msg::SubLogs, join_fields({job_id, follow ? "1" : "0"})))
        return 1;
    for (;;) {
        uint8_t t;
        std::string chunk;
        if (!c.recv_msg(t, chunk)) {
            fprintf(stderr, "\njr: connection lost\n");
            return 1;
        }
        if ((Msg)t == Msg::LogEnd) return 0;
        if ((Msg)t == Msg::Error) {
            fprintf(stderr, "probeq: %s\n", chunk.c_str());
            return 1;
        }
        fwrite(chunk.data(), 1, chunk.size(), stdout);
        fflush(stdout);
    }
}

int cli_wait(const Addr& a, const std::string& job_id) {
    for (;;) {
        Conn c = connect_authed(a);
        if (!c) return 1;
        if (!c.send_msg((uint8_t)Msg::JobState, job_id)) return 1;
        uint8_t t;
        std::string body;
        if (!c.recv_msg(t, body)) return 1;
        if ((Msg)t == Msg::Error) {
            fprintf(stderr, "probeq: %s\n", body.c_str());
            return 1;
        }
        auto f = split_fields(body);
        const std::string& st = f.empty() ? body : f[0];
        if (st == "unknown") {
            fprintf(stderr, "probeq: no such job: %s\n", job_id.c_str());
            return 1;
        }
        if (st == "done" || st == "failed" || st == "cancelled") {
            int code = f.size() > 1 ? atoi(f[1].c_str()) : 1;
            printf("%s %s (exit %d)\n", job_id.c_str(), st.c_str(), code);
            return st == "done" ? (code < 0 ? 0 : code) : 1;
        }
        c.close();
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
}

int cli_top(const Addr& a) {
    while (true) {
        auto get = [&](uint8_t t) -> std::string {
            Conn cc = connect_authed(a, true);
            if (!cc || !cc.send_msg(t, "")) return "";
            uint8_t rt;
            std::string body;
            if (!cc.recv_msg(rt, body)) return "";
            return body;
        };
        std::string stats = get((uint8_t)Msg::Stats);
        if (stats.empty()) {
            fprintf(stderr, "probeq: cannot reach scheduler at %s\n",
                    format_peer(a.host, (uint16_t)a.port).c_str());
            return 1;
        }
        fputs("\033[H\033[J", stdout);
        fputs(stats.c_str(), stdout);
        fputc('\n', stdout);
        fputs(get((uint8_t)Msg::ListWorkers).c_str(), stdout);
        fputc('\n', stdout);
        fputs(get((uint8_t)Msg::ListJobs).c_str(), stdout);
        fflush(stdout);
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    return 0;
}

int cli_tailscale() {
    auto local_ips = tailscale::local_tailscale_ips();
    auto st = tailscale::query_status(2000);
    fputs(tailscale::format_status(st, local_ips).c_str(), stdout);
    return 0;
}

} // namespace probeq
