package sink

import (
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
)

// writeRuntimeMetrics appends Go runtime and process metrics in the
// Prometheus exposition format, using the metric names the official Go
// collector uses so existing dashboards and alerts keep working. It is
// hand-written for the same reason as the rest of this exporter: prism
// needs a handful of gauges, not the whole client library.
//
// Process metrics that need /proc (resident memory, open file
// descriptors) are emitted only where they can be read; on other
// platforms they are omitted rather than reported as zero, which would
// look like a leak-free process instead of an unmeasured one.
func writeRuntimeMetrics(b *strings.Builder) {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	gauge := func(name, help string, value float64) {
		fmt.Fprintf(b, "# HELP %s %s\n", name, help)
		fmt.Fprintf(b, "# TYPE %s gauge\n", name)
		fmt.Fprintf(b, "%s %s\n", name, formatFloat(value))
	}

	gauge("go_goroutines", "Number of goroutines that currently exist.",
		float64(runtime.NumGoroutine()))
	gauge("go_threads", "Number of OS threads created.",
		float64(threadCount()))
	gauge("go_memstats_alloc_bytes", "Number of bytes allocated and still in use.",
		float64(mem.Alloc))
	gauge("go_memstats_heap_inuse_bytes", "Number of heap bytes that are in use.",
		float64(mem.HeapInuse))
	gauge("go_memstats_heap_sys_bytes", "Number of heap bytes obtained from the system.",
		float64(mem.HeapSys))
	gauge("go_memstats_heap_objects", "Number of currently allocated heap objects.",
		float64(mem.HeapObjects))
	gauge("go_memstats_next_gc_bytes", "Number of heap bytes when the next garbage collection will take place.",
		float64(mem.NextGC))
	gauge("go_memstats_gc_sys_bytes", "Number of bytes used for garbage collection system metadata.",
		float64(mem.GCSys))
	gauge("go_memstats_stack_inuse_bytes", "Number of bytes in use by the stack allocator.",
		float64(mem.StackInuse))

	fmt.Fprintf(b, "# HELP go_gc_cycles_total Number of completed GC cycles.\n")
	fmt.Fprintf(b, "# TYPE go_gc_cycles_total counter\n")
	fmt.Fprintf(b, "go_gc_cycles_total %d\n", mem.NumGC)

	var pauseTotal uint64
	for _, pause := range mem.PauseNs {
		pauseTotal += pause
	}
	gauge("go_gc_pause_total_seconds", "Total seconds spent in GC stop-the-world pauses (recent window).",
		float64(pauseTotal)/1e9)

	if rss, ok := processResidentMemoryBytes(); ok {
		gauge("process_resident_memory_bytes", "Resident memory size in bytes.", float64(rss))
	}
	if fds, ok := processOpenFDs(); ok {
		gauge("process_open_fds", "Number of open file descriptors.", float64(fds))
	}
	if maxFDs, ok := processMaxFDs(); ok {
		gauge("process_max_fds", "Maximum number of open file descriptors.", float64(maxFDs))
	}
	gauge("process_virtual_memory_bytes", "Virtual memory size in bytes.", float64(mem.Sys))
}

// threadCount returns the number of OS threads, or 0 when the runtime
// profile is unavailable.
func threadCount() int {
	p := pprof.Lookup("threadcreate")
	if p == nil {
		return 0
	}
	return p.Count()
}

// processResidentMemoryBytes reads RSS from /proc/self/statm (Linux).
func processResidentMemoryBytes() (uint64, bool) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return pages * uint64(os.Getpagesize()), true
}

// processOpenFDs counts /proc/self/fd entries (Linux).
func processOpenFDs() (int, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, false
	}
	return len(entries), true
}

// processMaxFDs reads the open-files soft limit from /proc/self/limits.
func processMaxFDs() (uint64, bool) {
	data, err := os.ReadFile("/proc/self/limits")
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "Max open files") {
			continue
		}
		fields := strings.Fields(line)
		// "Max open files            1024                 524288"
		if len(fields) < 4 {
			return 0, false
		}
		limit, err := strconv.ParseUint(fields[3], 10, 64)
		if err != nil {
			return 0, false
		}
		return limit, true
	}
	return 0, false
}
