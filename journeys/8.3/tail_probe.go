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

func clockMonotonic() int64 {
	const clockMonotonic = 1
	var value syscall.Timespec
	_, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockMonotonic, uintptr(unsafe.Pointer(&value)), 0)
	if errno != 0 {
		panic(errno)
	}
	return value.Nano()
}

func drain(ctx context.Context, url string, midnight int64, arrivals []int64) error {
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

	reader := bufio.NewReaderSize(response.Body, 64*1024)
	ready, pendingReady := false, false
	var data []byte
	var row struct {
		TS   time.Time `json:"ts"`
		Line *string   `json:"line"`
	}
	for {
		field, err := reader.ReadSlice('\n')
		if err != nil {
			return err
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
			row.TS = time.Time{}
			row.Line = nil
			if err := json.Unmarshal(data, &row); err != nil || row.Line == nil || row.TS.IsZero() {
				return fmt.Errorf("malformed row: %.100q", data)
			}
			data = data[:0]
			const day = int64(86_400_000_000)
			delta := row.TS.UnixMicro() - midnight
			i := delta
			if delta < 0 {
				i += day
			}
			if i < 0 || i >= int64(len(arrivals)) || (delta >= 0) != (i/1000%32 == 31) || row.TS.Nanosecond()%1000 != 0 {
				return fmt.Errorf("out-of-fixture timestamp %s", row.TS.Format(time.RFC3339Nano))
			}
			if arrivals[i] == 0 {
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
	if err := drain(ctx, os.Args[1], midnight, arrivals); err != nil && ctx.Err() == nil {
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
