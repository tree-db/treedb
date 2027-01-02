package main

import (
	"bufio"
	"bytes"
	"io"
	"math"
	"os"
	"path"
	"runtime/debug"
	"strconv"
	"strings"

	"treedb.dev/collections"
)

const (
	pgwireAutoGoMemLimitPct               int64 = 60
	pgwireAutoGoMemLimitSmallHostPct      int64 = 50
	pgwireAutoGoMemLimitSmallHostMaxRAM   int64 = 10 << 30  // 10 GiB: small hosts use 50% for extra OS/GC headroom
	pgwireAutoGoMemLimitReserveThreshold  int64 = 4 << 30   // 4 GiB
	pgwireAutoGoMemLimitMinHeadroomBytes  int64 = 2 << 30   // 2 GiB OS page-cache/kernel reserve on >= 4 GiB hosts
	pgwireAutoGoMemLimitFloorThreshold    int64 = 512 << 20 // 512 MiB
	pgwireAutoGoMemLimitFloorBytes        int64 = 256 << 20 // 256 MiB
	pgwireCgroupMemoryUnlimitedSentinel   int64 = 1 << 60   // >= 1 EiB treated as unlimited (cgroup v1 sentinel)
	pgwireAutoMaxConcurrentQueriesMinCap        = 16
	pgwireAutoMaxConcurrentQueryBudgetPct int64 = 65      // reserve 35% of GOMEMLIMIT for block cache, GC overshoot, metadata, and buffers
	pgwireSharedPoolGoMemLimitPct         int64 = 68      // shared query memory pool capped at 68% of effective GOMEMLIMIT
	pgwireSharedPoolHostRAMPct            int64 = 55      // and capped at 55% of detected host/cgroup RAM
	pgwireSharedPoolMinGoMemLimitBytes    int64 = 5 << 30 // enable raised auto concurrency only on > 5 GiB GOMEMLIMIT (> 10 GiB RAM) hosts
	pgwireSharedPoolMinAutoCap                  = 4
	pgwireSharedPoolMaxAutoCap                  = 8
)

// resolveSharedQueryMemoryPoolBytes computes the process-wide shared query
// memory pool ceiling from effective GOMEMLIMIT (68%) and optional host/cgroup
// RAM (55%). Returns 0 when effectiveGoMemLimitBytes <= 0.
func resolveSharedQueryMemoryPoolBytes(effectiveGoMemLimitBytes, hostRAM int64) int64 {
	if effectiveGoMemLimitBytes <= 0 {
		return 0
	}
	pool := (effectiveGoMemLimitBytes/100)*pgwireSharedPoolGoMemLimitPct +
		((effectiveGoMemLimitBytes%100)*pgwireSharedPoolGoMemLimitPct)/100
	if hostRAM > 0 {
		hostPool := (hostRAM/100)*pgwireSharedPoolHostRAMPct +
			((hostRAM%100)*pgwireSharedPoolHostRAMPct)/100
		if hostPool < pool {
			pool = hostPool
		}
	}
	return pool
}

// resolveAutoMaxConcurrentQueriesWithPool extends resolveAutoMaxConcurrentQueries
// for large hosts (> 5 GiB GOMEMLIMIT) when a process-wide shared query memory
// pool divides budget dynamically across active workers: if at least 2 static
// queries already fit, auto concurrency rises to min(gomaxprocs, 4..8) so 4
// parallel workers are not serialized to 2 while their combined query budget
// stays bounded by sharedPoolBytes.
func resolveAutoMaxConcurrentQueriesWithPool(effectiveGoMemLimitBytes, maxMemoryBytes, sharedPoolBytes int64, gomaxprocs int) int {
	base := resolveAutoMaxConcurrentQueries(effectiveGoMemLimitBytes, maxMemoryBytes, gomaxprocs)
	if base < 2 || sharedPoolBytes <= 0 || effectiveGoMemLimitBytes <= pgwireSharedPoolMinGoMemLimitBytes || maxMemoryBytes <= 0 || sharedPoolBytes < maxMemoryBytes {
		return base
	}
	target := gomaxprocs
	if target > pgwireSharedPoolMaxAutoCap {
		target = pgwireSharedPoolMaxAutoCap
	}
	if target > pgwireSharedPoolMinAutoCap {
		halfMax := (maxMemoryBytes + 1) / 2
		maxByHalf := int(sharedPoolBytes / halfMax)
		if maxByHalf < pgwireSharedPoolMinAutoCap {
			maxByHalf = pgwireSharedPoolMinAutoCap
		}
		if target > maxByHalf {
			target = maxByHalf
		}
	}
	if target > base {
		return target
	}
	return base
}

func resolvePGWireMaxConcurrentQueriesWithPool(flagVal int, effectiveGoMemLimitBytes, maxMemoryBytes, sharedPoolBytes int64, gomaxprocs int) int {
	if flagVal < 0 {
		return 0
	}
	if flagVal > 0 {
		return flagVal
	}
	return resolveAutoMaxConcurrentQueriesWithPool(effectiveGoMemLimitBytes, maxMemoryBytes, sharedPoolBytes, gomaxprocs)
}

// resolveAutoMaxConcurrentQueries derives a memory-safe query concurrency limit
// from 65% of the effective Go soft memory limit (reserving 35% headroom for
// block cache, GC overshoot, DB metadata, and buffers) divided by the per-query
// memory budget so maxConcurrent * maxMemoryBytes <= 0.65 * effectiveGoMemLimit
// (when >= 1 query fits). Returns 0 (unlimited) when either budget is
// non-positive so existing default configurations without -max-memory-bytes
// remain unchanged.
func resolveAutoMaxConcurrentQueries(effectiveGoMemLimitBytes, maxMemoryBytes int64, gomaxprocs int) int {
	if maxMemoryBytes <= 0 || effectiveGoMemLimitBytes <= 0 {
		return 0
	}
	maxCap := pgwireAutoMaxConcurrentQueriesMinCap
	if gomaxprocs > maxCap {
		maxCap = gomaxprocs
	}
	queryBudget := (effectiveGoMemLimitBytes/100)*pgwireAutoMaxConcurrentQueryBudgetPct +
		((effectiveGoMemLimitBytes%100)*pgwireAutoMaxConcurrentQueryBudgetPct)/100
	q := queryBudget / maxMemoryBytes
	if q < 1 {
		return 1
	}
	if q > int64(maxCap) {
		return maxCap
	}
	return int(q)
}

func resolvePGWireMaxConcurrentQueries(flagVal int, effectiveGoMemLimitBytes, maxMemoryBytes int64, gomaxprocs int) int {
	if flagVal < 0 {
		return 0
	}
	if flagVal > 0 {
		return flagVal
	}
	return resolveAutoMaxConcurrentQueries(effectiveGoMemLimitBytes, maxMemoryBytes, gomaxprocs)
}

func effectivePGWireGoMemLimitBytes() int64 {
	if lim := debug.SetMemoryLimit(-1); lim > 0 && lim < math.MaxInt64 {
		return lim
	}
	return 0
}

// resolveAutoGoMemLimitBytes computes a conservative soft GOMEMLIMIT from the
// effective host/cgroup memory budget: 50% of RAM on small hosts (<= 10 GiB)
// and 60% of RAM on larger hosts (> 10 GiB), clamped to leave at least 2 GiB
// for OS page cache and kernel overhead on >= 4 GiB hosts, with a 256 MiB
// floor on >= 512 MiB hosts. Returns 0 when effectiveHostRAM <= 0.
func resolveAutoGoMemLimitBytes(effectiveHostRAM int64) int64 {
	if effectiveHostRAM <= 0 {
		return 0
	}
	pct := pgwireAutoGoMemLimitPct
	if effectiveHostRAM <= pgwireAutoGoMemLimitSmallHostMaxRAM {
		pct = pgwireAutoGoMemLimitSmallHostPct
	}
	limit := (effectiveHostRAM/100)*pct + ((effectiveHostRAM%100)*pct)/100
	if effectiveHostRAM >= pgwireAutoGoMemLimitReserveThreshold {
		if maxAllowed := effectiveHostRAM - pgwireAutoGoMemLimitMinHeadroomBytes; limit > maxAllowed {
			limit = maxAllowed
		}
	}
	if effectiveHostRAM >= pgwireAutoGoMemLimitFloorThreshold && limit < pgwireAutoGoMemLimitFloorBytes {
		limit = pgwireAutoGoMemLimitFloorBytes
	}
	return limit
}

func parseProcMeminfoTotalBytes(r io.Reader) int64 {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := scanner.Bytes()
		if !bytes.HasPrefix(line, []byte("MemTotal:")) {
			continue
		}
		fields := bytes.Fields(line[len("MemTotal:"):])
		if len(fields) == 0 {
			return 0
		}
		kb, err := strconv.ParseInt(string(fields[0]), 10, 64)
		if err != nil || kb <= 0 {
			return 0
		}
		if kb > math.MaxInt64/1024 {
			return math.MaxInt64
		}
		return kb * 1024
	}
	return 0
}

func parseCgroupMemoryLimitBytes(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "max") {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= pgwireCgroupMemoryUnlimitedSentinel {
		return 0
	}
	return v
}

func detectCgroupMemoryLimitBytesWithReader(readFile func(string) ([]byte, error)) int64 {
	if readFile == nil {
		return 0
	}
	var minLimit int64
	consider := func(p string) {
		data, err := readFile(p)
		if err != nil {
			return
		}
		if v := parseCgroupMemoryLimitBytes(string(data)); v > 0 {
			if minLimit == 0 || v < minLimit {
				minLimit = v
			}
		}
	}

	// Standard container root cgroup v2 and v1 paths.
	consider("/sys/fs/cgroup/memory.max")
	consider("/sys/fs/cgroup/memory/memory.limit_in_bytes")

	// Also inspect /proc/self/cgroup for nested cgroup v2/v1 hierarchies.
	if raw, err := readFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
			if len(parts) != 3 {
				continue
			}
			ctrl, rel := parts[1], strings.TrimSpace(parts[2])
			if rel == "" || rel == "/" {
				continue
			}
			if parts[0] == "0" && ctrl == "" {
				cur := path.Clean("/" + rel)
				for cur != "/" && cur != "." {
					consider(path.Join("/sys/fs/cgroup", cur, "memory.max"))
					next := path.Dir(cur)
					if next == cur {
						break
					}
					cur = next
				}
			} else if ctrl == "memory" || strings.Contains(","+ctrl+",", ",memory,") {
				cur := path.Clean("/" + rel)
				for cur != "/" && cur != "." {
					consider(path.Join("/sys/fs/cgroup/memory", cur, "memory.limit_in_bytes"))
					next := path.Dir(cur)
					if next == cur {
						break
					}
					cur = next
				}
			}
		}
	}
	return minLimit
}

func resolveEffectiveMemoryBytes(hostMemBytes, cgroupLimitBytes int64) int64 {
	if cgroupLimitBytes > 0 && cgroupLimitBytes < pgwireCgroupMemoryUnlimitedSentinel {
		if hostMemBytes <= 0 || cgroupLimitBytes < hostMemBytes {
			return cgroupLimitBytes
		}
	}
	return hostMemBytes
}

func detectHostMemoryBytes() int64 {
	if f, err := os.Open("/proc/meminfo"); err == nil {
		defer func() { _ = f.Close() }()
		if total := parseProcMeminfoTotalBytes(f); total > 0 {
			return total
		}
	}
	return detectPlatformHostRAMBytes()
}

func detectEffectiveMemoryBytes() int64 {
	return resolveEffectiveMemoryBytes(detectHostMemoryBytes(), detectCgroupMemoryLimitBytesWithReader(os.ReadFile))
}

// applyPGWireGoMemLimit configures Go's soft memory limit (GOMEMLIMIT) for
// treedb-pgwire before opening the store:
//   - flagBytes < 0: disabled (no SetMemoryLimit call).
//   - flagBytes > 0: explicitly applies debug.SetMemoryLimit(flagBytes).
//   - flagBytes == 0: respects any pre-existing GOMEMLIMIT env var or
//     debug.SetMemoryLimit value; otherwise auto-sizes from effective host/cgroup
//     memory so Go heap leaves OS page-cache headroom for mmap'd .tca segments.
func applyPGWireGoMemLimit(flagBytes int64) (applied int64, ok bool) {
	return applyPGWireGoMemLimitWithDetector(flagBytes, detectEffectiveMemoryBytes)
}

func applyPGWireGoMemLimitWithDetector(flagBytes int64, detectRAM func() int64) (applied int64, ok bool) {
	if flagBytes < 0 {
		return 0, false
	}
	if flagBytes > 0 {
		debug.SetMemoryLimit(flagBytes)
		collections.RefreshMemoryLimitDefaults()
		return flagBytes, true
	}
	if strings.TrimSpace(os.Getenv("GOMEMLIMIT")) != "" || debug.SetMemoryLimit(-1) < math.MaxInt64 {
		collections.RefreshMemoryLimitDefaults()
		return 0, false
	}
	if detectRAM == nil {
		return 0, false
	}
	limit := resolveAutoGoMemLimitBytes(detectRAM())
	if limit <= 0 {
		return 0, false
	}
	debug.SetMemoryLimit(limit)
	collections.RefreshMemoryLimitDefaults()
	return limit, true
}
