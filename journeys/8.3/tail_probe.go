// Record complete SSE frame arrivals without putting the high-rate stream on
// the same Python interpreter lock as the HTTP writers and sampled readers.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
	"syscall"
	"time"
	"unsafe"
)

const (
	fnvOffset64 = uint64(14695981039346656037)
	fnvPrime64  = uint64(1099511628211)
)

func fnv64a(b []byte) uint64 {
	h := fnvOffset64
	for _, c := range b {
		h ^= uint64(c)
		h *= fnvPrime64
	}
	return h
}

func clockMonotonic() int64 {
	const clockMonotonic = 1
	var value syscall.Timespec
	_, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockMonotonic, uintptr(unsafe.Pointer(&value)), 0)
	if errno != 0 {
		panic(errno)
	}
	return value.Nano()
}

var (
	prefixTS  = []byte(`{"ts":"`)
	sepLine   = []byte(`","line":"`)
	suffixEnd = []byte(`"}`)
)

// parseRowFast extracts the timestamp (unix microseconds) and decoded line bytes
// without reflection for canonical JSON rows, falling back to json.Unmarshal.
func parseRowFast(data []byte) (tsMicro int64, okSubMicro bool, line []byte, err error) {
	if bytes.HasPrefix(data, prefixTS) && bytes.HasSuffix(data, suffixEnd) {
		rest := data[len(prefixTS):]
		sepIdx := bytes.Index(rest, sepLine)
		if sepIdx > 0 {
			tsBytes := rest[:sepIdx]
			lineRaw := rest[sepIdx+len(sepLine) : len(rest)-len(suffixEnd)]
			if bytes.IndexByte(lineRaw, '\\') < 0 && bytes.IndexByte(lineRaw, '"') < 0 {
				t, terr := time.Parse(time.RFC3339Nano, string(tsBytes))
				if terr == nil {
					return t.UnixMicro(), t.Nanosecond()%1000 == 0, lineRaw, nil
				}
			}
		}
	}
	var row struct {
		TS   time.Time `json:"ts"`
		Line *string   `json:"line"`
	}
	if uerr := json.Unmarshal(data, &row); uerr != nil || row.Line == nil || row.TS.IsZero() {
		return 0, false, nil, fmt.Errorf("malformed row: %.100q", data)
	}
	return row.TS.UnixMicro(), row.TS.Nanosecond()%1000 == 0, []byte(*row.Line), nil
}

// extractLineFast extracts the decoded "line" bytes without parsing timestamps.
func extractLineFast(data []byte) ([]byte, error) {
	if bytes.HasPrefix(data, prefixTS) && bytes.HasSuffix(data, suffixEnd) {
		rest := data[len(prefixTS):]
		sepIdx := bytes.Index(rest, sepLine)
		if sepIdx > 0 {
			lineRaw := rest[sepIdx+len(sepLine) : len(rest)-len(suffixEnd)]
			if bytes.IndexByte(lineRaw, '\\') < 0 && bytes.IndexByte(lineRaw, '"') < 0 {
				return lineRaw, nil
			}
		}
	}
	var row struct {
		Line *string `json:"line"`
	}
	if err := json.Unmarshal(data, &row); err != nil || row.Line == nil {
		return nil, fmt.Errorf("malformed fixture row: %.100q", data)
	}
	return []byte(*row.Line), nil
}

// loadFixtureHashes streams a newline-delimited JSON fixture and hashes each
// decoded "line" field into an 8-byte-per-row table (~8 MiB for 1M rows).
func loadFixtureHashes(path string, count int) ([]uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	hashes := make([]uint64, count)
	reader := bufio.NewReaderSize(f, 256*1024)
	for i := 0; i < count; i++ {
		raw, err := reader.ReadBytes('\n')
		if err != nil && (err != io.EOF || len(raw) == 0) {
			return nil, fmt.Errorf("fixture short read at row %d: %w", i, err)
		}
		raw = bytes.TrimRight(raw, "\r\n")
		line, perr := extractLineFast(raw)
		if perr != nil {
			return nil, fmt.Errorf("fixture row %d: %w", i, perr)
		}
		hashes[i] = fnv64a(line)
	}
	return hashes, nil
}

func drain(ctx context.Context, url string, midnight int64, arrivals []int64, expectedHashes []uint64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	client := &http.Client{
		Transport: &http.Transport{},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	media, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if response.StatusCode != 200 || media != "text/event-stream" {
		return fmt.Errorf("HTTP %d, Content-Type %q", response.StatusCode, media)
	}

	reader := bufio.NewReaderSize(response.Body, 256*1024)
	ready, pendingReady := false, false
	var data []byte
	strict := expectedHashes != nil
	for {
		field, err := reader.ReadSlice('\n')
		if err != nil {
			if err == bufio.ErrBufferFull {
				var full []byte
				full = append(full, field...)
				for err == bufio.ErrBufferFull {
					field, err = reader.ReadSlice('\n')
					full = append(full, field...)
				}
				if err != nil {
					return err
				}
				field = full
			} else {
				return err
			}
		}
		field = bytes.TrimRight(field, "\r\n")
		switch {
		case len(field) == 0:
			if pendingReady && !ready {
				ready = true
				fmt.Println("ready")
			}
			pendingReady = false
			if len(data) == 0 {
				continue
			}
			arrived := clockMonotonic()
			tsMicro, okSubMicro, line, perr := parseRowFast(data)
			if perr != nil {
				return perr
			}
			data = data[:0]
			const day = int64(86_400_000_000)
			delta := tsMicro - midnight
			i := delta
			if delta < 0 {
				i += day
			}
			if i < 0 || i >= int64(len(arrivals)) || (delta >= 0) != (i/1000%32 == 31) || !okSubMicro {
				return fmt.Errorf("out-of-fixture timestamp %d (delta %d)", tsMicro, delta)
			}
			if strict {
				if fnv64a(line) != expectedHashes[i] {
					return fmt.Errorf("altered /tail line for row %d: %.120q", i, line)
				}
				if arrivals[i] != 0 {
					return fmt.Errorf("duplicate /tail row %d", i)
				}
				arrivals[i] = arrived
			} else if arrivals[i] == 0 {
				arrivals[i] = arrived
			}
		case bytes.Equal(field, []byte("event: ready")):
			pendingReady = true
		case bytes.HasPrefix(field, []byte("data:")):
			if len(data) > 0 {
				data = append(data, '\n')
			}
			data = append(data, bytes.TrimPrefix(field[5:], []byte(" "))...)
		}
	}
}

func run() error {
	midnight, err := strconv.ParseInt(os.Args[2], 10, 64)
	if err != nil {
		return err
	}
	count, err := strconv.Atoi(os.Args[3])
	if err != nil {
		return err
	}
	var expectedHashes []uint64
	if len(os.Args) >= 6 && os.Args[5] != "" {
		expectedHashes, err = loadFixtureHashes(os.Args[5], count)
		if err != nil {
			return err
		}
	}
	out, err := os.Create(os.Args[4])
	if err != nil {
		return err
	}
	defer out.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	arrivals := make([]int64, count)
	if err := drain(ctx, os.Args[1], midnight, arrivals, expectedHashes); err != nil && ctx.Err() == nil {
		fmt.Printf("expected /tail to stream fixture rows; observed %v\n", err)
		os.Exit(1)
	}
	return binary.Write(out, binary.LittleEndian, arrivals)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}
