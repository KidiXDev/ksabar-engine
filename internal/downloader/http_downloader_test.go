package downloader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseContentRangeTotal(t *testing.T) {
	tests := []struct {
		name   string
		header string
		want   int64
		ok     bool
	}{
		{name: "valid", header: "bytes 0-0/1048576", want: 1048576, ok: true},
		{name: "with spaces", header: " bytes 100-200/9999 ", want: 9999, ok: true},
		{name: "unknown total", header: "bytes 0-0/*", want: 0, ok: false},
		{name: "malformed", header: "invalid", want: 0, ok: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseContentRangeTotal(tt.header)
			if ok != tt.ok {
				t.Fatalf("ok mismatch: got %v want %v", ok, tt.ok)
			}
			if got != tt.want {
				t.Fatalf("total mismatch: got %d want %d", got, tt.want)
			}
		})
	}
}

func TestHTTPDownloaderMultipartRangeSuccess(t *testing.T) {
	payload := bytes.Repeat([]byte("abc123xyz"), 1024)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("ETag", "test-etag")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			rangeHeader := r.Header.Get("Range")
			if rangeHeader == "" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
				return
			}
			start, end := mustParseRange(t, rangeHeader, int64(len(payload)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : end+1])
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "file.bin")
	job := &Job{
		URL:         server.URL,
		OutputPath:  outPath,
		TempPath:    outPath + ".part",
		Connections: 4,
	}

	d := NewHTTPDownloader(server.Client(), 64*1024, 4)
	if err := d.Run(context.Background(), job, RunnerHooks{}); err != nil {
		t.Fatalf("Run error: %v", err)
	}

	got, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch")
	}
}

func TestHTTPDownloaderFallsBackWhenRangeNotHonored(t *testing.T) {
	payload := bytes.Repeat([]byte("fallback-data"), 256)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			// Ignore range requests intentionally to trigger fallback.
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "fallback.bin")
	job := &Job{
		URL:         server.URL,
		OutputPath:  outPath,
		TempPath:    outPath + ".part",
		Connections: 4,
	}

	d := NewHTTPDownloader(server.Client(), 64*1024, 4)
	if err := d.Run(context.Background(), job, RunnerHooks{}); err != nil {
		t.Fatalf("Run error: %v", err)
	}

	got, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch")
	}
}

func TestHTTPDownloaderRetriesTransientProbeFailure(t *testing.T) {
	payload := []byte("retry-target")
	var headCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			call := atomic.AddInt32(&headCalls, 1)
			if call < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "retry.bin")
	job := &Job{
		URL:         server.URL,
		OutputPath:  outPath,
		TempPath:    outPath + ".part",
		Connections: 1,
	}

	d := NewHTTPDownloader(server.Client(), 64*1024, 1)
	retried := int32(0)
	err := d.Run(context.Background(), job, RunnerHooks{
		OnRetry: func(stage string, attempt int, err error) {
			if strings.Contains(stage, "probe_head") {
				atomic.AddInt32(&retried, 1)
			}
		},
	})
	if err != nil {
		t.Fatalf("Run error: %v", err)
	}
	if atomic.LoadInt32(&headCalls) < 3 {
		t.Fatalf("expected retries, got head calls=%d", headCalls)
	}
	if atomic.LoadInt32(&retried) < 2 {
		t.Fatalf("expected retry callbacks, got %d", retried)
	}
}

func TestHTTPDownloaderCancellationStopsRun(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "1024")
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, strings.Repeat("x", 1024*1024))
		time.Sleep(2 * time.Second)
	}))
	defer server.Close()

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "cancel.bin")
	job := &Job{
		URL:         server.URL,
		OutputPath:  outPath,
		TempPath:    outPath + ".part",
		Connections: 1,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	d := NewHTTPDownloader(server.Client(), 64*1024, 1)
	err := d.Run(ctx, job, RunnerHooks{})
	if err == nil {
		t.Fatalf("expected cancellation error")
	}
}

func mustParseRange(t *testing.T, rangeHeader string, total int64) (int64, int64) {
	t.Helper()
	if !strings.HasPrefix(rangeHeader, "bytes=") {
		t.Fatalf("invalid range header: %s", rangeHeader)
	}
	spec := strings.TrimPrefix(rangeHeader, "bytes=")
	parts := strings.Split(spec, "-")
	if len(parts) != 2 {
		t.Fatalf("invalid range header: %s", rangeHeader)
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		t.Fatalf("parse range start: %v", err)
	}
	end := total - 1
	if parts[1] != "" {
		end, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			t.Fatalf("parse range end: %v", err)
		}
	}
	if start < 0 || end < start || end >= total {
		t.Fatalf("range out of bounds: %d-%d/%d", start, end, total)
	}
	return start, end
}
