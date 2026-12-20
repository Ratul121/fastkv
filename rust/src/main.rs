//! fastkv-rust — v3 engine (same architecture as fastkv-go / fastkv-cpp)
//!
//! * N worker threads (default = CPU count), each with its own SO_REUSEPORT
//!   listener and epoll loop (optional `--pin 1` pins thread i to core i).
//! * 256 virtual shards. Each shard owns a flat open-addressing index of
//!   16-byte slots {hash, offset} (no per-key allocation, keys verified against
//!   the log), its own append-only segment file, a 64 KB group-commit write
//!   buffer, and a read-only mmap of the segment (OS page cache = hot tier).
//! * Record:   [u16 klen][u32 vlen][key][value]
//! * Request:  [u8 op][u16 klen][u32 vlen][key][value if SET]
//! * Response: [u8 status][u32 len][payload]
//!
//! Zero external crates: raw Linux syscalls via `extern "C"`.
use std::collections::HashMap;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::thread;

const NUM_VSHARDS: usize = 256;
const VSHARD_MASK: u64 = NUM_VSHARDS as u64 - 1;
const SHARD_BUF_BYTES: usize = 64 * 1024;
const SHARD_MAP_RESERVE: u64 = 1 << 30; // 1 GiB of address space per shard
const REC_HDR: usize = 6;
const INIT_SLOTS: usize = 4096;

const OP_GET: u8 = 1;
const OP_SET: u8 = 2;
const OP_INCR: u8 = 3;
const STATUS_OK: u8 = 0;
const STATUS_NOT_FOUND: u8 = 1;
const STATUS_ERR: u8 = 2;

// Linux x86_64 constants
const AF_INET: i32 = 2;
const SOCK_STREAM: i32 = 1;
const SOCK_NONBLOCK: i32 = 0o4000;
const SOL_SOCKET: i32 = 1;
const SO_REUSEADDR: i32 = 2;
const SO_REUSEPORT: i32 = 15;
const IPPROTO_TCP: i32 = 6;
const TCP_NODELAY: i32 = 1;
const MSG_NOSIGNAL: i32 = 0x4000;
const EINTR: i32 = 4;
const EAGAIN: i32 = 11;
const PROT_READ: i32 = 1;
const MAP_SHARED: i32 = 1;
const EPOLL_CTL_ADD: i32 = 1;
const EPOLL_CTL_DEL: i32 = 2;
const EPOLL_CTL_MOD: i32 = 3;
const EPOLLIN: u32 = 0x001;
const EPOLLOUT: u32 = 0x004;
const EPOLLERR: u32 = 0x008;
const EPOLLHUP: u32 = 0x010;
const EPOLLRDHUP: u32 = 0x2000;
const SIGINT: i32 = 2;
const SIGPIPE: i32 = 13;
const SIGTERM: i32 = 15;
const LISTENER: u64 = u64::MAX;

#[repr(C)]
struct SockAddrIn {
    sin_family: u16,
    sin_port: u16,
    sin_addr: u32,
    sin_zero: [u8; 8],
}

#[repr(C, packed)]
#[derive(Copy, Clone)]
struct EpollEvent {
    events: u32,
    data: u64,
}

#[repr(C)]
struct CpuSet {
    bits: [u64; 16],
}

extern "C" {
    fn socket(domain: i32, ty: i32, protocol: i32) -> i32;
    fn setsockopt(fd: i32, level: i32, name: i32, val: *const u8, len: u32) -> i32;
    fn bind(fd: i32, addr: *const SockAddrIn, len: u32) -> i32;
    fn listen(fd: i32, backlog: i32) -> i32;
    fn accept4(fd: i32, addr: *mut u8, len: *mut u32, flags: i32) -> i32;
    fn recv(fd: i32, buf: *mut u8, len: usize, flags: i32) -> isize;
    fn send(fd: i32, buf: *const u8, len: usize, flags: i32) -> isize;
    fn close(fd: i32) -> i32;
    fn epoll_create1(flags: i32) -> i32;
    fn epoll_ctl(epfd: i32, op: i32, fd: i32, event: *mut EpollEvent) -> i32;
    fn epoll_wait(epfd: i32, events: *mut EpollEvent, maxevents: i32, timeout: i32) -> i32;
    fn mmap(addr: *mut u8, len: usize, prot: i32, flags: i32, fd: i32, off: i64) -> *mut u8;
    fn __errno_location() -> *const i32;
    fn sched_setaffinity(pid: i32, cpusetsize: usize, mask: *const CpuSet) -> i32;
    fn signal(sig: i32, handler: usize) -> usize;
}

static RUNNING: AtomicBool = AtomicBool::new(true);

extern "C" fn on_signal(_: i32) {
    RUNNING.store(false, Ordering::Relaxed);
}

#[inline(always)]
fn errno() -> i32 {
    unsafe { *__errno_location() }
}

/// FNV-1a + murmur3 finalizer. 0 is reserved for "empty slot".
#[inline(always)]
fn hash_key(k: &[u8]) -> u64 {
    let mut h: u64 = 14695981039346656037;
    for &b in k {
        h ^= b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    if h == 0 {
        1
    } else {
        h
    }
}

struct KeyHasher(u64);
impl Hasher for KeyHasher {
    fn write(&mut self, bytes: &[u8]) {
        self.0 ^= hash_key(bytes);
    }
    fn finish(&self) -> u64 {
        self.0
    }
}
#[derive(Clone, Default)]
struct KeyBuildHasher;
impl BuildHasher for KeyBuildHasher {
    type Hasher = KeyHasher;
    fn build_hasher(&self) -> KeyHasher {
        KeyHasher(0)
    }
}

#[derive(Clone, Copy)]
struct Slot {
    hash: u64,
    off: u64,
}

struct ShardState {
    slots: Vec<Slot>,
    count: usize,
    file: File,
    map: *const u8,
    flushed: u64,
    wbuf: Vec<u8>,
    counters: HashMap<Box<[u8]>, i64, KeyBuildHasher>,
}

// `map` is a read-only mapping that lives for the whole process.
unsafe impl Send for ShardState {}
unsafe impl Sync for ShardState {}

impl ShardState {
    #[inline(always)]
    fn rec(&self, off: u64) -> &[u8] {
        if off >= self.flushed {
            &self.wbuf[(off - self.flushed) as usize..]
        } else {
            unsafe { std::slice::from_raw_parts(self.map.add(off as usize), (self.flushed - off) as usize) }
        }
    }

    #[inline(always)]
    fn probe(&self, h: u64, key: &[u8]) -> (usize, bool) {
        let mask = self.slots.len() - 1;
        let mut i = (h >> 8) as usize & mask;
        loop {
            let s = self.slots[i];
            if s.hash == 0 {
                return (i, false);
            }
            if s.hash == h {
                let r = self.rec(s.off);
                let klen = u16::from_le_bytes([r[0], r[1]]) as usize;
                if klen == key.len() && &r[REC_HDR..REC_HDR + klen] == key {
                    return (i, true);
                }
            }
            i = (i + 1) & mask;
        }
    }

    fn grow_index(&mut self) {
        let mut next = vec![Slot { hash: 0, off: 0 }; self.slots.len() * 2];
        let mask = next.len() - 1;
        for s in self.slots.iter().filter(|s| s.hash != 0) {
            let mut i = (s.hash >> 8) as usize & mask;
            while next[i].hash != 0 {
                i = (i + 1) & mask;
            }
            next[i] = *s;
        }
        self.slots = next;
    }

    fn flush(&mut self) -> bool {
        if self.wbuf.is_empty() {
            return true;
        }
        if self.file.write_all_at(&self.wbuf, self.flushed).is_err() {
            return false;
        }
        self.flushed += self.wbuf.len() as u64;
        self.wbuf.clear();
        true
    }
}

#[repr(align(64))]
struct Padded(RwLock<ShardState>);

struct Store {
    shards: Vec<Padded>,
}

impl Store {
    fn open(dir: &str) -> std::io::Result<Self> {
        fs::create_dir_all(dir)?;
        let mut shards = Vec::with_capacity(NUM_VSHARDS);
        for i in 0..NUM_VSHARDS {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(true)
                .open(format!("{}/shard-{:03}.log", dir, i))?;
            let map = unsafe {
                mmap(std::ptr::null_mut(), SHARD_MAP_RESERVE as usize, PROT_READ, MAP_SHARED, file.as_raw_fd(), 0)
            };
            if map as isize == -1 {
                return Err(std::io::Error::last_os_error());
            }
            shards.push(Padded(RwLock::new(ShardState {
                slots: vec![Slot { hash: 0, off: 0 }; INIT_SLOTS],
                count: 0,
                file,
                map: map as *const u8,
                flushed: 0,
                wbuf: Vec::with_capacity(SHARD_BUF_BYTES + 4096),
                counters: HashMap::with_capacity_and_hasher(256, KeyBuildHasher),
            })));
        }
        Ok(Self { shards })
    }

    fn flush_all(&self) {
        for p in &self.shards {
            p.0.write().unwrap().flush();
        }
    }

    #[inline]
    fn set(&self, key: &[u8], val: &[u8]) -> bool {
        let h = hash_key(key);
        let rlen = (REC_HDR + key.len() + val.len()) as u64;
        let mut s = self.shards[(h & VSHARD_MASK) as usize].0.write().unwrap();
        if s.flushed + s.wbuf.len() as u64 + rlen > SHARD_MAP_RESERVE {
            return false;
        }
        let (mut i, found) = s.probe(h, key);
        let off = s.flushed + s.wbuf.len() as u64;
        s.wbuf.extend_from_slice(&(key.len() as u16).to_le_bytes());
        s.wbuf.extend_from_slice(&(val.len() as u32).to_le_bytes());
        s.wbuf.extend_from_slice(key);
        s.wbuf.extend_from_slice(val);
        if found {
            s.slots[i].off = off;
        } else {
            if (s.count + 1) * 4 > s.slots.len() * 3 {
                s.grow_index();
                i = s.probe(h, key).0;
            }
            s.slots[i] = Slot { hash: h, off };
            s.count += 1;
        }
        if s.wbuf.len() >= SHARD_BUF_BYTES {
            s.flush();
        }
        true
    }

    /// Appends a full response frame to `out`. Returns false if not found.
    #[inline]
    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> bool {
        let h = hash_key(key);
        let s = self.shards[(h & VSHARD_MASK) as usize].0.read().unwrap();
        let (i, found) = s.probe(h, key);
        if !found {
            return false;
        }
        let r = s.rec(s.slots[i].off);
        let vlen = u32::from_le_bytes([r[2], r[3], r[4], r[5]]) as usize;
        let start = REC_HDR + key.len();
        out.push(STATUS_OK);
        out.extend_from_slice(&(vlen as u32).to_le_bytes());
        out.extend_from_slice(&r[start..start + vlen]);
        true
    }

    #[inline]
    fn incr(&self, key: &[u8]) -> i64 {
        let h = hash_key(key);
        let mut s = self.shards[(h & VSHARD_MASK) as usize].0.write().unwrap();
        if let Some(v) = s.counters.get_mut(key) {
            *v += 1;
            return *v;
        }
        s.counters.insert(key.into(), 1);
        1
    }
}

struct Conn {
    fd: i32,
    rbuf: Vec<u8>,
    wbuf: Vec<u8>,
    wpos: usize,
    want_write: bool,
}

#[inline(always)]
fn put_status(out: &mut Vec<u8>, status: u8) {
    out.push(status);
    out.extend_from_slice(&0u32.to_le_bytes());
}

fn put_int(out: &mut Vec<u8>, n: i64) {
    let mut buf = [0u8; 24];
    let mut i = buf.len();
    let mut v = n.unsigned_abs();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    if n < 0 {
        i -= 1;
        buf[i] = b'-';
    }
    out.push(STATUS_OK);
    out.extend_from_slice(&((buf.len() - i) as u32).to_le_bytes());
    out.extend_from_slice(&buf[i..]);
}

fn process(c: &mut Conn, store: &Store) {
    let len = c.rbuf.len();
    let mut pos = 0usize;
    while len - pos >= 7 {
        let p = &c.rbuf[pos..];
        let op = p[0];
        let klen = u16::from_le_bytes([p[1], p[2]]) as usize;
        let vlen = u32::from_le_bytes([p[3], p[4], p[5], p[6]]) as usize;
        let flen = 7 + klen + if op == OP_SET { vlen } else { 0 };
        if len - pos < flen {
            break;
        }
        let key = &c.rbuf[pos + 7..pos + 7 + klen];
        match op {
            OP_GET => {
                if !store.get(key, &mut c.wbuf) {
                    put_status(&mut c.wbuf, STATUS_NOT_FOUND);
                }
            }
            OP_SET => {
                let val = &c.rbuf[pos + 7 + klen..pos + flen];
                let ok = store.set(key, val);
                put_status(&mut c.wbuf, if ok { STATUS_OK } else { STATUS_ERR });
            }
            OP_INCR => put_int(&mut c.wbuf, store.incr(key)),
            _ => put_status(&mut c.wbuf, STATUS_ERR),
        }
        pos += flen;
    }
    if pos == len {
        c.rbuf.clear();
    } else if pos > 0 {
        c.rbuf.drain(..pos);
    }
}

/// Returns true if the connection must be closed.
fn read_all(c: &mut Conn) -> bool {
    loop {
        c.rbuf.reserve(64 * 1024);
        let len = c.rbuf.len();
        let space = c.rbuf.capacity() - len;
        let n = unsafe { recv(c.fd, c.rbuf.as_mut_ptr().add(len), space, 0) };
        if n > 0 {
            unsafe { c.rbuf.set_len(len + n as usize) };
            if (n as usize) < space {
                return false; // drained: skip the extra EAGAIN syscall
            }
            continue;
        }
        if n == 0 {
            return true;
        }
        let e = errno();
        if e == EINTR {
            continue;
        }
        return e != EAGAIN;
    }
}

/// Returns false if the connection must be closed.
fn flush_out(c: &mut Conn) -> bool {
    while c.wpos < c.wbuf.len() {
        let n = unsafe { send(c.fd, c.wbuf.as_ptr().add(c.wpos), c.wbuf.len() - c.wpos, MSG_NOSIGNAL) };
        if n > 0 {
            c.wpos += n as usize;
            continue;
        }
        let e = errno();
        if n < 0 && e == EINTR {
            continue;
        }
        if n < 0 && e == EAGAIN {
            return true;
        }
        return false;
    }
    c.wbuf.clear();
    c.wpos = 0;
    true
}

fn create_listen_socket(port: u16) -> i32 {
    unsafe {
        let fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if fd < 0 {
            return -1;
        }
        let one: i32 = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one as *const i32 as *const u8, 4);
        setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one as *const i32 as *const u8, 4);
        let addr = SockAddrIn {
            sin_family: AF_INET as u16,
            sin_port: port.to_be(),
            sin_addr: u32::from_ne_bytes([127, 0, 0, 1]),
            sin_zero: [0; 8],
        };
        if bind(fd, &addr, std::mem::size_of::<SockAddrIn>() as u32) < 0 || listen(fd, 4096) < 0 {
            close(fd);
            return -1;
        }
        fd
    }
}

fn worker_loop(core_id: usize, port: u16, pin: bool, store: Arc<Store>) {
    if pin {
        let mut set = CpuSet { bits: [0; 16] };
        set.bits[core_id / 64] |= 1u64 << (core_id % 64);
        unsafe { sched_setaffinity(0, std::mem::size_of::<CpuSet>(), &set) };
    }
    let lfd = create_listen_socket(port);
    if lfd < 0 {
        eprintln!("worker {core_id}: listen failed");
        return;
    }
    let epfd = unsafe { epoll_create1(0) };
    let mut lev = EpollEvent { events: EPOLLIN, data: LISTENER };
    unsafe { epoll_ctl(epfd, EPOLL_CTL_ADD, lfd, &mut lev) };

    let mut conns: Vec<Option<Conn>> = Vec::new();
    let mut events = vec![EpollEvent { events: 0, data: 0 }; 1024];

    while RUNNING.load(Ordering::Relaxed) {
        let n = unsafe { epoll_wait(epfd, events.as_mut_ptr(), events.len() as i32, 100) };
        for i in 0..n.max(0) as usize {
            let data = events[i].data;
            let mask = events[i].events;

            if data == LISTENER {
                loop {
                    let cfd = unsafe { accept4(lfd, std::ptr::null_mut(), std::ptr::null_mut(), SOCK_NONBLOCK) };
                    if cfd < 0 {
                        break;
                    }
                    let one: i32 = 1;
                    unsafe { setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one as *const i32 as *const u8, 4) };
                    let idx = cfd as usize;
                    if conns.len() <= idx {
                        conns.resize_with(idx + 1, || None);
                    }
                    conns[idx] = Some(Conn {
                        fd: cfd,
                        rbuf: Vec::with_capacity(64 * 1024),
                        wbuf: Vec::with_capacity(64 * 1024),
                        wpos: 0,
                        want_write: false,
                    });
                    let mut cev = EpollEvent { events: EPOLLIN | EPOLLRDHUP, data: cfd as u64 };
                    unsafe { epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &mut cev) };
                }
                continue;
            }

            let idx = data as usize;
            let mut dead = false;
            {
                let c = match conns.get_mut(idx).and_then(|o| o.as_mut()) {
                    Some(c) => c,
                    None => continue,
                };
                if mask & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR) != 0 {
                    dead = read_all(c);
                    if !c.rbuf.is_empty() {
                        process(c, &store);
                    }
                }
                if c.wpos < c.wbuf.len() {
                    if !flush_out(c) {
                        dead = true;
                    } else {
                        let need_out = c.wpos < c.wbuf.len();
                        if need_out != c.want_write {
                            c.want_write = need_out;
                            let mut cev = EpollEvent {
                                events: EPOLLIN | EPOLLRDHUP | if need_out { EPOLLOUT } else { 0 },
                                data: c.fd as u64,
                            };
                            unsafe { epoll_ctl(epfd, EPOLL_CTL_MOD, c.fd, &mut cev) };
                        }
                    }
                }
            }
            if dead {
                unsafe {
                    epoll_ctl(epfd, EPOLL_CTL_DEL, idx as i32, std::ptr::null_mut());
                    close(idx as i32);
                }
                conns[idx] = None;
            }
        }
    }
    unsafe {
        close(epfd);
        close(lfd);
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut port: u16 = 6380;
    let mut threads = thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let mut pin = false;
    let mut data_dir = "./data".to_string();

    let mut i = 1;
    while i + 1 < args.len() {
        match args[i].as_str() {
            "--port" => port = args[i + 1].parse().unwrap_or(port),
            "--threads" => threads = args[i + 1].parse().unwrap_or(threads),
            "--data" => data_dir = args[i + 1].clone(),
            "--pin" => pin = args[i + 1] != "0",
            _ => {
                i += 1;
                continue;
            }
        }
        i += 2;
    }

    unsafe {
        signal(SIGINT, on_signal as *const () as usize);
        signal(SIGTERM, on_signal as *const () as usize);
        signal(SIGPIPE, 1); // SIG_IGN
    }

    let store = Arc::new(Store::open(&data_dir).expect("failed to open store"));
    println!(
        "fastkv-rust v3 on 127.0.0.1:{} | threads={} | vshards={} | pin={} | data={}",
        port, threads, NUM_VSHARDS, pin as u8, data_dir
    );

    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let st = Arc::clone(&store);
            thread::spawn(move || worker_loop(t, port, pin, st))
        })
        .collect();
    for h in handles {
        let _ = h.join();
    }
    store.flush_all();
}
