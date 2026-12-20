// fastkv-cpp — v3 engine
//
// Architecture (identical in fastkv-go / fastkv-rust / fastkv-cpp):
//   * N worker threads (default = CPU count), each with its own SO_REUSEPORT
//     listener and epoll loop (optional --pin 1 pins thread i to core i).
//   * 256 virtual shards (hash & 255). Each shard owns:
//       - a flat open-addressing index of 16-byte slots {hash, offset}:
//         no per-key heap allocation, no pointers. Keys are verified against
//         the record stored in the log, so the index never stores keys.
//       - its own append-only segment file   <data>/shard-NNN.log
//       - a 64 KB group-commit write buffer (one pwrite per ~64 KB)
//       - a read-only mmap of the segment: reads are a memcpy from the OS
//         page cache (no syscall). The page cache is the hot tier and the
//         kernel evicts cold pages when RAM runs short.
//   * Record:   [u16 klen][u32 vlen][key][value]
//   * Request:  [u8 op][u16 klen][u32 vlen][key][value if SET]
//   * Response: [u8 status][u32 len][payload]
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "fastkv assumes a little-endian host");

namespace {

constexpr uint32_t kNumVShards = 256;
constexpr uint64_t kVShardMask = kNumVShards - 1;
constexpr size_t kShardBufBytes = 64 * 1024;
constexpr uint64_t kShardMapReserve = 1ULL << 30;  // 1 GiB of address space per shard
constexpr size_t kRecHdr = 6;
constexpr size_t kInitSlots = 4096;

constexpr uint8_t kOpGet = 1, kOpSet = 2, kOpIncr = 3;
constexpr uint8_t kStatusOK = 0, kStatusNotFound = 1, kStatusErr = 2;

std::atomic<bool> g_running{true};
void on_signal(int) { g_running.store(false, std::memory_order_relaxed); }

inline uint16_t rd16(const uint8_t* p) { uint16_t v; std::memcpy(&v, p, 2); return v; }
inline uint32_t rd32(const uint8_t* p) { uint32_t v; std::memcpy(&v, p, 4); return v; }
inline void wr16(uint8_t* p, uint16_t v) { std::memcpy(p, &v, 2); }
inline void wr32(uint8_t* p, uint32_t v) { std::memcpy(p, &v, 4); }

// FNV-1a + murmur3 finalizer. 0 is reserved for "empty slot".
inline uint64_t hash_key(const uint8_t* p, size_t n) {
    uint64_t h = 14695981039346656037ULL;
    for (size_t i = 0; i < n; ++i) {
        h ^= p[i];
        h *= 1099511628211ULL;
    }
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    return h ? h : 1;
}

// Growable byte buffer without zero-filling (std::vector::resize zero-fills).
class ByteBuf {
public:
    ByteBuf() = default;
    ByteBuf(const ByteBuf&) = delete;
    ByteBuf& operator=(const ByteBuf&) = delete;
    ~ByteBuf() { std::free(data_); }

    void reserve_extra(size_t n) {
        if (len_ + n <= cap_) return;
        size_t nc = cap_ ? cap_ : 4096;
        while (nc < len_ + n) nc *= 2;
        void* p = std::realloc(data_, nc);
        if (!p) std::abort();
        data_ = static_cast<uint8_t*>(p);
        cap_ = nc;
    }
    uint8_t* grow(size_t n) {
        reserve_extra(n);
        uint8_t* p = data_ + len_;
        len_ += n;
        return p;
    }
    uint8_t* data() const { return data_; }
    size_t size() const { return len_; }
    size_t capacity() const { return cap_; }
    void set_size(size_t n) { len_ = n; }
    void clear() { len_ = 0; }

private:
    uint8_t* data_ = nullptr;
    size_t len_ = 0;
    size_t cap_ = 0;
};

struct Slot {
    uint64_t hash;
    uint64_t off;
};

struct StrHash {
    using is_transparent = void;
    size_t operator()(std::string_view s) const noexcept {
        return hash_key(reinterpret_cast<const uint8_t*>(s.data()), s.size());
    }
};
struct StrEq {
    using is_transparent = void;
    bool operator()(std::string_view a, std::string_view b) const noexcept { return a == b; }
};

struct alignas(64) Shard {
    std::shared_mutex mu;
    std::vector<Slot> slots;
    size_t count = 0;
    int fd = -1;
    const uint8_t* map = nullptr;
    uint64_t flushed = 0;
    ByteBuf wbuf;
    std::unordered_map<std::string, int64_t, StrHash, StrEq> counters;

    const uint8_t* rec(uint64_t off) const {
        return off >= flushed ? wbuf.data() + (off - flushed) : map + off;
    }

    size_t probe(uint64_t h, const uint8_t* k, size_t klen, bool& found) const {
        const size_t mask = slots.size() - 1;
        size_t i = (h >> 8) & mask;
        for (;;) {
            const Slot& s = slots[i];
            if (s.hash == 0) {
                found = false;
                return i;
            }
            if (s.hash == h) {
                const uint8_t* r = rec(s.off);
                if (rd16(r) == klen && std::memcmp(r + kRecHdr, k, klen) == 0) {
                    found = true;
                    return i;
                }
            }
            i = (i + 1) & mask;
        }
    }

    void grow_index() {
        std::vector<Slot> next(slots.size() * 2, Slot{0, 0});
        const size_t mask = next.size() - 1;
        for (const Slot& s : slots) {
            if (s.hash == 0) continue;
            size_t i = (s.hash >> 8) & mask;
            while (next[i].hash != 0) i = (i + 1) & mask;
            next[i] = s;
        }
        slots.swap(next);
    }

    bool flush() {
        size_t done = 0;
        while (done < wbuf.size()) {
            ssize_t n = ::pwrite(fd, wbuf.data() + done, wbuf.size() - done,
                                 static_cast<off_t>(flushed + done));
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return false;
            done += static_cast<size_t>(n);
        }
        flushed += wbuf.size();
        wbuf.clear();
        return true;
    }
};

inline void put_status(ByteBuf& out, uint8_t status) {
    uint8_t* p = out.grow(5);
    p[0] = status;
    wr32(p + 1, 0);
}

class Store {
public:
    bool open(const std::string& dir) {
        ::mkdir(dir.c_str(), 0755);
        for (uint32_t i = 0; i < kNumVShards; ++i) {
            Shard& s = shards_[i];
            char path[1024];
            std::snprintf(path, sizeof(path), "%s/shard-%03u.log", dir.c_str(), i);
            s.fd = ::open(path, O_CREAT | O_RDWR | O_TRUNC, 0644);
            if (s.fd < 0) return false;
            void* m = ::mmap(nullptr, kShardMapReserve, PROT_READ, MAP_SHARED, s.fd, 0);
            if (m == MAP_FAILED) return false;
            s.map = static_cast<const uint8_t*>(m);
            s.slots.assign(kInitSlots, Slot{0, 0});
            s.wbuf.reserve_extra(kShardBufBytes + 4096);
            s.counters.reserve(256);
        }
        return true;
    }

    void close_all() {
        for (auto& s : shards_) {
            std::unique_lock lk(s.mu);
            s.flush();
            if (s.fd >= 0) ::close(s.fd);
            s.fd = -1;
        }
    }

    bool set(const uint8_t* k, size_t klen, const uint8_t* v, size_t vlen) {
        const uint64_t h = hash_key(k, klen);
        Shard& s = shards_[h & kVShardMask];
        const size_t rlen = kRecHdr + klen + vlen;
        std::unique_lock lk(s.mu);
        if (s.flushed + s.wbuf.size() + rlen > kShardMapReserve) return false;
        bool found;
        size_t i = s.probe(h, k, klen, found);
        const uint64_t off = s.flushed + s.wbuf.size();
        uint8_t* p = s.wbuf.grow(rlen);
        wr16(p, static_cast<uint16_t>(klen));
        wr32(p + 2, static_cast<uint32_t>(vlen));
        std::memcpy(p + kRecHdr, k, klen);
        std::memcpy(p + kRecHdr + klen, v, vlen);
        if (found) {
            s.slots[i].off = off;
        } else {
            if ((s.count + 1) * 4 > s.slots.size() * 3) {
                s.grow_index();
                i = s.probe(h, k, klen, found);
            }
            s.slots[i] = Slot{h, off};
            ++s.count;
        }
        if (s.wbuf.size() >= kShardBufBytes) s.flush();
        return true;
    }

    // Appends a full response frame to `out`. Returns false if key not found.
    bool get(const uint8_t* k, size_t klen, ByteBuf& out) {
        const uint64_t h = hash_key(k, klen);
        Shard& s = shards_[h & kVShardMask];
        std::shared_lock lk(s.mu);
        bool found;
        const size_t i = s.probe(h, k, klen, found);
        if (!found) return false;
        const uint8_t* r = s.rec(s.slots[i].off);
        const uint32_t vlen = rd32(r + 2);
        uint8_t* p = out.grow(5 + vlen);
        p[0] = kStatusOK;
        wr32(p + 1, vlen);
        std::memcpy(p + 5, r + kRecHdr + klen, vlen);
        return true;
    }

    int64_t incr(const uint8_t* k, size_t klen) {
        const uint64_t h = hash_key(k, klen);
        Shard& s = shards_[h & kVShardMask];
        std::string_view key(reinterpret_cast<const char*>(k), klen);
        std::unique_lock lk(s.mu);
        auto it = s.counters.find(key);
        if (it != s.counters.end()) return ++it->second;
        s.counters.emplace(std::string(key), 1);
        return 1;
    }

private:
    Shard shards_[kNumVShards];
};

struct Conn {
    int fd;
    ByteBuf in;
    ByteBuf out;
    size_t wpos = 0;
    bool want_write = false;
    explicit Conn(int f) : fd(f) {
        in.reserve_extra(64 * 1024);
        out.reserve_extra(64 * 1024);
    }
};

void process(Conn& c, Store& st) {
    const size_t len = c.in.size();
    size_t pos = 0;
    while (len - pos >= 7) {
        const uint8_t* p = c.in.data() + pos;
        const uint8_t op = p[0];
        const size_t klen = rd16(p + 1);
        const size_t vlen = rd32(p + 3);
        const size_t flen = 7 + klen + (op == kOpSet ? vlen : 0);
        if (len - pos < flen) break;
        const uint8_t* k = p + 7;
        switch (op) {
            case kOpGet:
                if (!st.get(k, klen, c.out)) put_status(c.out, kStatusNotFound);
                break;
            case kOpSet:
                put_status(c.out, st.set(k, klen, k + klen, vlen) ? kStatusOK : kStatusErr);
                break;
            case kOpIncr: {
                char tmp[24];
                auto r = std::to_chars(tmp, tmp + sizeof(tmp), st.incr(k, klen));
                const size_t n = static_cast<size_t>(r.ptr - tmp);
                uint8_t* o = c.out.grow(5 + n);
                o[0] = kStatusOK;
                wr32(o + 1, static_cast<uint32_t>(n));
                std::memcpy(o + 5, tmp, n);
                break;
            }
            default:
                put_status(c.out, kStatusErr);
                break;
        }
        pos += flen;
    }
    if (pos == len) {
        c.in.clear();
    } else if (pos > 0) {
        std::memmove(c.in.data(), c.in.data() + pos, len - pos);
        c.in.set_size(len - pos);
    }
}

// Returns true if the connection must be closed.
bool read_all(Conn& c) {
    for (;;) {
        c.in.reserve_extra(64 * 1024);
        const size_t space = c.in.capacity() - c.in.size();
        const ssize_t n = ::recv(c.fd, c.in.data() + c.in.size(), space, 0);
        if (n > 0) {
            c.in.set_size(c.in.size() + static_cast<size_t>(n));
            if (static_cast<size_t>(n) < space) return false;  // drained: skip the EAGAIN syscall
            continue;
        }
        if (n == 0) return true;
        if (errno == EINTR) continue;
        return !(errno == EAGAIN || errno == EWOULDBLOCK);
    }
}

// Returns false if the connection must be closed.
bool flush_out(Conn& c) {
    while (c.wpos < c.out.size()) {
        const ssize_t n = ::send(c.fd, c.out.data() + c.wpos, c.out.size() - c.wpos, MSG_NOSIGNAL);
        if (n > 0) {
            c.wpos += static_cast<size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
        return false;
    }
    c.out.clear();
    c.wpos = 0;
    return true;
}

int create_listen_socket(uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd < 0) return -1;
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0 || ::listen(fd, 4096) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

void worker_loop(int core_id, uint16_t port, bool pin, Store* store) {
    if (pin) {
        cpu_set_t set;
        CPU_ZERO(&set);
        CPU_SET(core_id, &set);
        ::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set);
    }
    const int lfd = create_listen_socket(port);
    if (lfd < 0) {
        std::perror("listen");
        return;
    }
    const int epfd = ::epoll_create1(0);
    epoll_event lev{};
    lev.events = EPOLLIN;
    lev.data.ptr = nullptr;  // nullptr marks the listener
    ::epoll_ctl(epfd, EPOLL_CTL_ADD, lfd, &lev);

    std::vector<epoll_event> events(1024);
    while (g_running.load(std::memory_order_relaxed)) {
        const int n = ::epoll_wait(epfd, events.data(), static_cast<int>(events.size()), 100);
        for (int i = 0; i < n; ++i) {
            Conn* c = static_cast<Conn*>(events[i].data.ptr);
            const uint32_t mask = events[i].events;
            if (c == nullptr) {
                for (;;) {
                    const int cfd = ::accept4(lfd, nullptr, nullptr, SOCK_NONBLOCK);
                    if (cfd < 0) break;
                    int one = 1;
                    ::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
                    Conn* nc = new Conn(cfd);
                    epoll_event cev{};
                    cev.events = EPOLLIN | EPOLLRDHUP;
                    cev.data.ptr = nc;
                    ::epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &cev);
                }
                continue;
            }

            bool dead = false;
            if (mask & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                dead = read_all(*c);
                if (c->in.size() > 0) process(*c, *store);
            }
            if (c->out.size() > c->wpos) {
                if (!flush_out(*c)) {
                    dead = true;
                } else {
                    const bool need_out = c->wpos < c->out.size();
                    if (need_out != c->want_write) {
                        c->want_write = need_out;
                        epoll_event cev{};
                        cev.events = EPOLLIN | EPOLLRDHUP | (need_out ? static_cast<uint32_t>(EPOLLOUT) : 0u);
                        cev.data.ptr = c;
                        ::epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &cev);
                    }
                }
            }
            if (dead) {
                ::epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, nullptr);
                ::close(c->fd);
                delete c;
            }
        }
    }
    ::close(epfd);
    ::close(lfd);
}

}  // namespace

int main(int argc, char** argv) {
    uint16_t port = 6380;
    unsigned threads = std::thread::hardware_concurrency();
    if (threads == 0) threads = 1;
    bool pin = false;
    std::string data_dir = "./data";

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) port = static_cast<uint16_t>(std::atoi(argv[++i]));
        else if (a == "--threads" && i + 1 < argc) threads = static_cast<unsigned>(std::atoi(argv[++i]));
        else if (a == "--data" && i + 1 < argc) data_dir = argv[++i];
        else if (a == "--pin" && i + 1 < argc) pin = std::atoi(argv[++i]) != 0;
    }

    ::signal(SIGINT, on_signal);
    ::signal(SIGTERM, on_signal);
    ::signal(SIGPIPE, SIG_IGN);

    auto* store = new Store();
    if (!store->open(data_dir)) {
        std::fprintf(stderr, "failed to open store in %s\n", data_dir.c_str());
        return 1;
    }
    std::printf("fastkv-cpp v3 on 127.0.0.1:%u | threads=%u | vshards=%u | pin=%d | data=%s\n",
                port, threads, kNumVShards, pin ? 1 : 0, data_dir.c_str());
    std::fflush(stdout);

    std::vector<std::thread> workers;
    for (unsigned t = 0; t < threads; ++t) workers.emplace_back(worker_loop, static_cast<int>(t), port, pin, store);
    for (auto& w : workers) w.join();
    store->close_all();
    return 0;
}
