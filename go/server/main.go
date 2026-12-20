// fastkv-go — v3 engine (same architecture as fastkv-rust / fastkv-cpp)
//
//   - Go's netpoller (epoll) + one goroutine per connection, GOMAXPROCS = --threads.
//     (--pin is accepted for CLI parity but is a no-op: the Go runtime owns threads.)
//   - 256 virtual shards. Each shard owns a flat open-addressing index of
//     16-byte slots {hash, offset} (pointer-free, so the GC never scans it;
//     keys are verified against the log), its own append-only segment file,
//     a 64 KB group-commit write buffer, and a read-only mmap of the segment
//     (OS page cache = hot tier).
//   - Record:   [u16 klen][u32 vlen][key][value]
//   - Request:  [u8 op][u16 klen][u32 vlen][key][value if SET]
//   - Response: [u8 status][u32 len][payload]
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"
)

const (
	numVShards      = 256
	vshardMask      = numVShards - 1
	shardBufBytes   = 64 * 1024
	shardMapReserve = 1 << 30 // 1 GiB of address space per shard
	recHdr          = 6
	initSlots       = 4096

	opGet  byte = 1
	opSet  byte = 2
	opIncr byte = 3

	statusOK       byte = 0
	statusNotFound byte = 1
	statusErr      byte = 2
)

// FNV-1a + murmur3 finalizer. 0 is reserved for "empty slot".
func hashKey(b []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	if h == 0 {
		return 1
	}
	return h
}

type slot struct{ hash, off uint64 }

type shard struct {
	mu       sync.RWMutex
	slots    []slot
	count    int
	file     *os.File
	mm       []byte
	flushed  uint64
	wbuf     []byte
	counters map[string]int64
	_        [64]byte
}

func (s *shard) rec(off uint64) []byte {
	if off >= s.flushed {
		return s.wbuf[off-s.flushed:]
	}
	return s.mm[off:s.flushed]
}

func (s *shard) probe(h uint64, key []byte) (int, bool) {
	mask := uint64(len(s.slots) - 1)
	i := (h >> 8) & mask
	for {
		sl := s.slots[i]
		if sl.hash == 0 {
			return int(i), false
		}
		if sl.hash == h {
			r := s.rec(sl.off)
			kl := int(binary.LittleEndian.Uint16(r[0:2]))
			if kl == len(key) && bytes.Equal(r[recHdr:recHdr+kl], key) {
				return int(i), true
			}
		}
		i = (i + 1) & mask
	}
}

func (s *shard) growIndex() {
	next := make([]slot, len(s.slots)*2)
	mask := uint64(len(next) - 1)
	for _, sl := range s.slots {
		if sl.hash == 0 {
			continue
		}
		i := (sl.hash >> 8) & mask
		for next[i].hash != 0 {
			i = (i + 1) & mask
		}
		next[i] = sl
	}
	s.slots = next
}

func (s *shard) flush() bool {
	if len(s.wbuf) == 0 {
		return true
	}
	if _, err := s.file.WriteAt(s.wbuf, int64(s.flushed)); err != nil {
		return false
	}
	s.flushed += uint64(len(s.wbuf))
	s.wbuf = s.wbuf[:0]
	return true
}

type store struct {
	shards [numVShards]shard
}

func openStore(dir string) (*store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	st := &store{}
	for i := range st.shards {
		s := &st.shards[i]
		f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("shard-%03d.log", i)), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, err
		}
		mm, err := syscall.Mmap(int(f.Fd()), 0, shardMapReserve, syscall.PROT_READ, syscall.MAP_SHARED)
		if err != nil {
			return nil, err
		}
		s.file = f
		s.mm = mm
		s.slots = make([]slot, initSlots)
		s.wbuf = make([]byte, 0, shardBufBytes+4096)
		s.counters = make(map[string]int64, 256)
	}
	return st, nil
}

func (st *store) flushAll() {
	for i := range st.shards {
		s := &st.shards[i]
		s.mu.Lock()
		s.flush()
		s.mu.Unlock()
	}
}

func (st *store) set(key, val []byte) bool {
	h := hashKey(key)
	s := &st.shards[h&vshardMask]
	rlen := uint64(recHdr + len(key) + len(val))
	s.mu.Lock()
	if s.flushed+uint64(len(s.wbuf))+rlen > shardMapReserve {
		s.mu.Unlock()
		return false
	}
	i, found := s.probe(h, key)
	off := s.flushed + uint64(len(s.wbuf))
	var hdr [recHdr]byte
	binary.LittleEndian.PutUint16(hdr[0:2], uint16(len(key)))
	binary.LittleEndian.PutUint32(hdr[2:6], uint32(len(val)))
	s.wbuf = append(s.wbuf, hdr[:]...)
	s.wbuf = append(s.wbuf, key...)
	s.wbuf = append(s.wbuf, val...)
	if found {
		s.slots[i].off = off
	} else {
		if (s.count+1)*4 > len(s.slots)*3 {
			s.growIndex()
			i, _ = s.probe(h, key)
		}
		s.slots[i] = slot{hash: h, off: off}
		s.count++
	}
	if len(s.wbuf) >= shardBufBytes {
		s.flush()
	}
	s.mu.Unlock()
	return true
}

// get copies the value into dst (under the shard read lock) and returns it.
func (st *store) get(key, dst []byte) ([]byte, bool) {
	h := hashKey(key)
	s := &st.shards[h&vshardMask]
	s.mu.RLock()
	i, found := s.probe(h, key)
	if !found {
		s.mu.RUnlock()
		return dst, false
	}
	r := s.rec(s.slots[i].off)
	vlen := int(binary.LittleEndian.Uint32(r[2:6]))
	start := recHdr + len(key)
	dst = append(dst[:0], r[start:start+vlen]...)
	s.mu.RUnlock()
	return dst, true
}

func (st *store) incr(key []byte) int64 {
	h := hashKey(key)
	s := &st.shards[h&vshardMask]
	s.mu.Lock()
	v := s.counters[string(key)] + 1
	s.counters[string(key)] = v
	s.mu.Unlock()
	return v
}

func handleConn(conn net.Conn, st *store) {
	defer conn.Close()
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	br := bufio.NewReaderSize(conn, 64*1024)
	bw := bufio.NewWriterSize(conn, 64*1024)

	var hdr [7]byte
	var resp [5]byte
	keyBuf := make([]byte, 256)
	valBuf := make([]byte, 4096)
	getBuf := make([]byte, 0, 4096)
	numBuf := make([]byte, 0, 24)

	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		op := hdr[0]
		kLen := int(binary.LittleEndian.Uint16(hdr[1:3]))
		vLen := int(binary.LittleEndian.Uint32(hdr[3:7]))
		if kLen > cap(keyBuf) {
			keyBuf = make([]byte, kLen)
		}
		key := keyBuf[:kLen]
		if _, err := io.ReadFull(br, key); err != nil {
			return
		}

		switch op {
		case opGet:
			var ok bool
			getBuf, ok = st.get(key, getBuf)
			if !ok {
				resp[0] = statusNotFound
				binary.LittleEndian.PutUint32(resp[1:5], 0)
				_, _ = bw.Write(resp[:])
			} else {
				resp[0] = statusOK
				binary.LittleEndian.PutUint32(resp[1:5], uint32(len(getBuf)))
				_, _ = bw.Write(resp[:])
				_, _ = bw.Write(getBuf)
			}
		case opSet:
			if vLen > cap(valBuf) {
				valBuf = make([]byte, vLen)
			}
			val := valBuf[:vLen]
			if _, err := io.ReadFull(br, val); err != nil {
				return
			}
			if st.set(key, val) {
				resp[0] = statusOK
			} else {
				resp[0] = statusErr
			}
			binary.LittleEndian.PutUint32(resp[1:5], 0)
			_, _ = bw.Write(resp[:])
		case opIncr:
			b := strconv.AppendInt(numBuf[:0], st.incr(key), 10)
			resp[0] = statusOK
			binary.LittleEndian.PutUint32(resp[1:5], uint32(len(b)))
			_, _ = bw.Write(resp[:])
			_, _ = bw.Write(b)
		default:
			resp[0] = statusErr
			binary.LittleEndian.PutUint32(resp[1:5], 0)
			_, _ = bw.Write(resp[:])
		}

		if br.Buffered() == 0 {
			if err := bw.Flush(); err != nil {
				return
			}
		}
	}
}

func main() {
	port := flag.Int("port", 6380, "listen port")
	threads := flag.Int("threads", runtime.NumCPU(), "GOMAXPROCS")
	dataDir := flag.String("data", "./data", "segment directory")
	_ = flag.Int("pin", 0, "accepted for CLI parity; no-op in Go")
	flag.Parse()

	runtime.GOMAXPROCS(*threads)

	st, err := openStore(*dataDir)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		st.flushAll()
		os.Exit(0)
	}()

	addr := fmt.Sprintf("127.0.0.1:%d", *port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("fastkv-go v3 on %s | threads=%d | vshards=%d | data=%s", addr, *threads, numVShards, *dataDir)

	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		go handleConn(conn, st)
	}
}
