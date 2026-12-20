// fastkv unified edge benchmark driver
// Supports fastkv binary protocol (-proto fastkv) and Redis RESP (-proto redis).
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	opGet  byte = 1
	opSet  byte = 2
	opIncr byte = 3
)

var (
	cmdGET    = []byte("GET")
	cmdSET    = []byte("SET")
	cmdINCR   = []byte("INCR")
	cmdSELECT = []byte("SELECT")
	bio       = strings.Repeat("Scaling social apps to millions of active users every day. ", 5) // ~295B
)

type ResultRow struct {
	Name    string  `json:"name"`
	Clients int     `json:"clients"`
	Pipe    int     `json:"pipe"`
	Ops     int     `json:"ops"`
	OpsSec  float64 `json:"ops_sec"`
	P50Ms   float64 `json:"p50_ms"`
	P95Ms   float64 `json:"p95_ms"`
	P99Ms   float64 `json:"p99_ms"`
	MaxMs   float64 `json:"max_ms"`
}

type RunReport struct {
	Engine   string      `json:"engine"`
	Mode     string      `json:"mode"`
	Users    int         `json:"users"`
	SeedSec  float64     `json:"seed_sec"`
	SeedWps  float64     `json:"seed_wps"`
	Bench    []ResultRow `json:"benchmarks"`
}

type client interface {
	Get(k []byte)
	Set(k, v []byte)
	Incr(k []byte)
	Flush() error
	Read() error
	Close()
}

type fastkvClient struct {
	conn net.Conn
	bw   *bufio.Writer
	br   *bufio.Reader
	hdr  [7]byte
	rh   [5]byte
}

func (c *fastkvClient) frame(op byte, k, v []byte) {
	c.hdr[0] = op
	binary.LittleEndian.PutUint16(c.hdr[1:3], uint16(len(k)))
	binary.LittleEndian.PutUint32(c.hdr[3:7], uint32(len(v)))
	_, _ = c.bw.Write(c.hdr[:])
	_, _ = c.bw.Write(k)
	if len(v) > 0 {
		_, _ = c.bw.Write(v)
	}
}
func (c *fastkvClient) Get(k []byte)    { c.frame(opGet, k, nil) }
func (c *fastkvClient) Set(k, v []byte) { c.frame(opSet, k, v) }
func (c *fastkvClient) Incr(k []byte)   { c.frame(opIncr, k, nil) }
func (c *fastkvClient) Flush() error    { return c.bw.Flush() }
func (c *fastkvClient) Close()          { _ = c.conn.Close() }
func (c *fastkvClient) Read() error {
	if _, err := io.ReadFull(c.br, c.rh[:]); err != nil {
		return err
	}
	if c.rh[0] == 2 {
		return errors.New("fastkv: server error")
	}
	if n := int(binary.LittleEndian.Uint32(c.rh[1:5])); n > 0 {
		_, err := c.br.Discard(n)
		return err
	}
	return nil
}

type redisClient struct {
	conn    net.Conn
	bw      *bufio.Writer
	br      *bufio.Reader
	scratch []byte
}

func (c *redisClient) cmd(args ...[]byte) {
	b := c.scratch[:0]
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, '\r', '\n')
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, '\r', '\n')
		b = append(b, a...)
		b = append(b, '\r', '\n')
	}
	_, _ = c.bw.Write(b)
	c.scratch = b
}
func (c *redisClient) Get(k []byte)    { c.cmd(cmdGET, k) }
func (c *redisClient) Set(k, v []byte) { c.cmd(cmdSET, k, v) }
func (c *redisClient) Incr(k []byte)   { c.cmd(cmdINCR, k) }
func (c *redisClient) Flush() error    { return c.bw.Flush() }
func (c *redisClient) Close()          { _ = c.conn.Close() }
func (c *redisClient) Read() error     { _, err := c.reply(); return err }

func parseInt(b []byte) int64 {
	neg, i, n := false, 0, int64(0)
	if len(b) > 0 && b[0] == '-' {
		neg, i = true, 1
	}
	for ; i < len(b); i++ {
		n = n*10 + int64(b[i]-'0')
	}
	if neg {
		return -n
	}
	return n
}

func (c *redisClient) reply() (int64, error) {
	line, err := c.br.ReadSlice('\n')
	if err != nil {
		return 0, err
	}
	if len(line) < 3 {
		return 0, errors.New("redis: short reply")
	}
	b := line[1 : len(line)-2]
	switch line[0] {
	case '+':
		return 0, nil
	case '-':
		return 0, fmt.Errorf("redis: %s", string(b))
	case ':':
		return parseInt(b), nil
	case '$':
		n := int(parseInt(b))
		if n < 0 {
			return 0, nil
		}
		_, err = c.br.Discard(n + 2)
		return 0, err
	case '*':
		n := int(parseInt(b))
		for i := 0; i < n; i++ {
			if _, err := c.reply(); err != nil {
				return 0, err
			}
		}
		return 0, nil
	}
	return 0, fmt.Errorf("redis: unexpected reply %q", line)
}

func must(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "FATAL: %v\n", err)
		os.Exit(1)
	}
}

func dial(addr, proto string, db int) client {
	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	must(err)
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	br := bufio.NewReaderSize(conn, 64<<10)
	bw := bufio.NewWriterSize(conn, 64<<10)
	if proto == "redis" {
		rc := &redisClient{conn: conn, bw: bw, br: br, scratch: make([]byte, 0, 1024)}
		if db != 0 {
			rc.cmd(cmdSELECT, strconv.AppendInt(nil, int64(db), 10))
			must(rc.Flush())
			must(rc.Read())
		}
		return rc
	}
	return &fastkvClient{conn: conn, bw: bw, br: br}
}

func appendKey(dst []byte, prefix string, id int) []byte {
	return strconv.AppendInt(append(dst[:0], prefix...), int64(id), 10)
}

func userVal(dst []byte, id int) []byte {
	dst = append(dst, `{"id":`...)
	dst = strconv.AppendInt(dst, int64(id), 10)
	dst = append(dst, `,"u":"user_`...)
	dst = strconv.AppendInt(dst, int64(id), 10)
	dst = append(dst, `","bio":"`...)
	dst = append(dst, bio...)
	dst = append(dst, `","f":`...)
	dst = strconv.AppendInt(dst, int64((id*37)%100000), 10)
	return append(dst, '}')
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(float64(len(sorted)-1)*p)]
}

func pickZipf(rng *rand.Rand, n int) int {
	if rng.Intn(100) < 80 {
		hot := n / 20
		if hot < 1 {
			hot = 1
		}
		return int(math.Pow(rng.Float64(), 2.2) * float64(hot))
	}
	return rng.Intn(n)
}

func seedUsers(addr, proto string, db, users int) time.Duration {
	var next atomic.Int64
	var wg sync.WaitGroup
	const workers, batch = 16, 400
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(addr, proto, db)
			defer c.Close()
			k := make([]byte, 0, 32)
			v := make([]byte, 0, 512)
			for {
				end := int(next.Add(batch))
				begin := end - batch
				if begin >= users {
					return
				}
				if end > users {
					end = users
				}
				for id := begin; id < end; id++ {
					k = appendKey(k, "u:", id)
					v = userVal(v[:0], id)
					c.Set(k, v)
				}
				must(c.Flush())
				for id := begin; id < end; id++ {
					must(c.Read())
				}
			}
		}()
	}
	wg.Wait()
	return time.Since(start)
}

func runBench(label, addr, proto string, db, clients, ops, pipe int, fn func(c client, rng *rand.Rand, k, v []byte, seq int64)) ResultRow {
	if ops < clients*pipe {
		ops = clients * pipe
	}
	conns := make([]client, clients)
	for i := range conns {
		conns[i] = dial(addr, proto, db)
	}
	var counter atomic.Int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	all := make([]float64, 0, ops/pipe+clients)
	gate := make(chan struct{})

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int, c client) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id)*65537 + 13))
			k := make([]byte, 0, 64)
			v := make([]byte, 0, 16384)
			local := make([]float64, 0, ops/(clients*pipe)+4)
			<-gate
			for {
				end := counter.Add(int64(pipe))
				batch := pipe
				if end > int64(ops) {
					batch = pipe - int(end-int64(ops))
					if batch <= 0 {
						break
					}
				}
				t0 := time.Now()
				for b := 0; b < batch; b++ {
					fn(c, rng, k, v, end-int64(batch)+int64(b))
				}
				must(c.Flush())
				for b := 0; b < batch; b++ {
					must(c.Read())
				}
				local = append(local, float64(time.Since(t0).Nanoseconds())/1e6)
			}
			mu.Lock()
			all = append(all, local...)
			mu.Unlock()
		}(i, conns[i])
	}
	start := time.Now()
	close(gate)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	for _, c := range conns {
		c.Close()
	}
	sort.Float64s(all)
	row := ResultRow{
		Name:    label,
		Clients: clients,
		Pipe:    pipe,
		Ops:     ops,
		OpsSec:  float64(ops) / elapsed,
		P50Ms:   pct(all, 0.50),
		P95Ms:   pct(all, 0.95),
		P99Ms:   pct(all, 0.99),
		MaxMs:   pct(all, 1.0),
	}
	fmt.Printf("  %-24s | c=%-4d P=%-2d | %9.0f ops/s | p50=%6.2fms p99=%6.2fms max=%7.2fms\n",
		row.Name, row.Clients, row.Pipe, row.OpsSec, row.P50Ms, row.P99Ms, row.MaxMs)
	return row
}

func dropFileCache(dir string) int {
	entries, err := os.ReadDir(dir)
	must(err)
	advise := func() int {
		n := 0
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			f, err := os.Open(filepath.Join(dir, e.Name()))
			if err != nil {
				continue
			}
			// Linux x86_64/arm64 fadvise64: best-effort POSIX_FADV_DONTNEED (4)
			_, _, _ = syscall.Syscall6(syscall.SYS_FADVISE64, f.Fd(), 0, 0, 4, 0, 0)
			_ = f.Close()
			n++
		}
		return n
	}
	syscall.Sync()
	n := advise()
	syscall.Sync()
	advise()
	return n
}

func scaled(base int, scale float64, minVal int) int {
	v := int(float64(base) * scale)
	if v < minVal {
		return minVal
	}
	return v
}

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "server address")
	proto := flag.String("proto", "fastkv", "fastkv | redis")
	engine := flag.String("engine", "fastkv", "engine label for report")
	db := flag.Int("db", 0, "redis logical db")
	mode := flag.String("mode", "full", "full | cold")
	users := flag.Int("users", 5000000, "users to seed")
	scale := flag.Float64("scale", 1.0, "op count multiplier (e.g. 0.2 for quick runs)")
	maxConns := flag.Int("max-conns", 2000, "maximum concurrent connections for connection storm")
	dataDir := flag.String("drop-cache-dir", "", "shard directory to evict page cache from in cold mode")
	jsonOut := flag.String("json-out", "", "optional path to write structured JSON report")
	flag.Parse()

	dbArg := 0
	if *proto == "redis" {
		dbArg = *db
	}

	dt := seedUsers(*addr, *proto, dbArg, *users)
	rep := RunReport{
		Engine:  *engine,
		Mode:    *mode,
		Users:   *users,
		SeedSec: dt.Seconds(),
		SeedWps: float64(*users) / dt.Seconds(),
	}
	fmt.Printf("  %-24s | %d keys in %.2fs = %9.0f writes/s\n", "seed_users", *users, rep.SeedSec, rep.SeedWps)

	add := func(r ResultRow) { rep.Bench = append(rep.Bench, r) }

	if *mode == "cold" {
		n := dropFileCache(*dataDir)
		fmt.Printf("  [evicted OS page cache across %d shard files]\n", n)
		add(runBench("cold_ssd_random_get", *addr, *proto, dbArg, 100, scaled(50000, *scale, 5000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Get(appendKey(k, "u:", rng.Intn(*users)))
			}))
		add(runBench("cold_zipf_80_20", *addr, *proto, dbArg, 100, scaled(100000, *scale, 15000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Get(appendKey(k, "u:", pickZipf(rng, *users)))
			}))
		add(runBench("warmed_zipf_P16", *addr, *proto, dbArg, 100, scaled(200000, *scale, 40000), 16,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Get(appendKey(k, "u:", pickZipf(rng, *users)))
			}))
	} else {
		// 1) Zipfian 80/20 social traffic
		add(runBench("zipf_80_20_social", *addr, *proto, dbArg, 200, scaled(100000, *scale, 20000), 1,
			func(c client, rng *rand.Rand, k, v []byte, _ int64) {
				uid := pickZipf(rng, *users)
				r := rng.Intn(100)
				switch {
				case r < 80:
					c.Get(appendKey(k, "u:", uid))
				case r < 95:
					c.Incr(appendKey(k, "v:", uid%10000))
				default:
					c.Set(appendKey(k, "u:", uid), userVal(v[:0], uid))
				}
			}))
		add(runBench("zipf_80_20_P16", *addr, *proto, dbArg, 100, scaled(200000, *scale, 40000), 16,
			func(c client, rng *rand.Rand, k, v []byte, _ int64) {
				uid := pickZipf(rng, *users)
				r := rng.Intn(100)
				switch {
				case r < 80:
					c.Get(appendKey(k, "u:", uid))
				case r < 95:
					c.Incr(appendKey(k, "v:", uid%10000))
				default:
					c.Set(appendKey(k, "u:", uid), userVal(v[:0], uid))
				}
			}))

		// 2) Connection storm
		for _, conns := range []int{500, 1000, 2000} {
			if conns > *maxConns {
				continue
			}
			add(runBench(fmt.Sprintf("conn_storm_%d", conns), *addr, *proto, dbArg, conns, scaled(40000, *scale, conns*8), 1,
				func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
					uid := pickZipf(rng, *users)
					if rng.Intn(10) < 8 {
						c.Get(appendKey(k, "u:", uid))
					} else {
						c.Incr(appendKey(k, "l:", uid%10000))
					}
				}))
		}

		// 3) Viral hot-key contention
		cHot := 500
		if cHot > *maxConns {
			cHot = *maxConns
		}
		add(runBench("viral_100_hot_incr", *addr, *proto, dbArg, cHot, scaled(100000, *scale, 20000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Incr(appendKey(k, "viral:", rng.Intn(100)))
			}))

		// 4) Peak P=32 saturation
		add(runBench("peak_read_P32", *addr, *proto, dbArg, 100, scaled(300000, *scale, 64000), 32,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Get(appendKey(k, "u:", pickZipf(rng, *users)))
			}))
		add(runBench("peak_write_P32", *addr, *proto, dbArg, 100, scaled(200000, *scale, 48000), 32,
			func(c client, rng *rand.Rand, k, v []byte, seq int64) {
				id := int(seq % 500000)
				c.Set(appendKey(k, "w:", id), userVal(v[:0], id))
			}))

		// 5) Large payloads (4 KB & 16 KB)
		big4k := bytes.Repeat([]byte("T"), 4096)
		big16k := bytes.Repeat([]byte("M"), 16384)
		add(runBench("large_4KB_set", *addr, *proto, dbArg, 100, scaled(20000, *scale, 4000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, seq int64) {
				c.Set(appendKey(k, "b4:", int(seq%5000)), big4k)
			}))
		add(runBench("large_4KB_get", *addr, *proto, dbArg, 100, scaled(20000, *scale, 4000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Get(appendKey(k, "b4:", rng.Intn(5000)))
			}))
		add(runBench("large_16KB_set", *addr, *proto, dbArg, 100, scaled(10000, *scale, 2000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, seq int64) {
				c.Set(appendKey(k, "b16:", int(seq%2000)), big16k)
			}))
		add(runBench("large_16KB_get", *addr, *proto, dbArg, 100, scaled(10000, *scale, 2000), 1,
			func(c client, rng *rand.Rand, k, _ []byte, _ int64) {
				c.Get(appendKey(k, "b16:", rng.Intn(2000)))
			}))
	}

	if *jsonOut != "" {
		raw, err := json.MarshalIndent(rep, "", "  ")
		must(err)
		must(os.WriteFile(*jsonOut, raw, 0644))
	}
}
