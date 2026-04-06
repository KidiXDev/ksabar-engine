package downloader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

var errRangeNotHonored = errors.New("range not honored by server")

type ProgressFunc func(chunkIndex int, delta int64)

type Runner interface {
	Run(ctx context.Context, job *Job, onProgress ProgressFunc) error
}

type HTTPDownloader struct {
	client     *http.Client
	chunkSize  int64
	connPerJob int
}

func NewHTTPDownloader(client *http.Client, chunkSize int64, connPerJob int) *HTTPDownloader {
	if chunkSize <= 0 {
		chunkSize = 4 * 1024 * 1024
	}
	if connPerJob < 1 {
		connPerJob = 1
	}
	return &HTTPDownloader{
		client:     client,
		chunkSize:  chunkSize,
		connPerJob: connPerJob,
	}
}

func (d *HTTPDownloader) Run(ctx context.Context, job *Job, onProgress ProgressFunc) error {
	probe, err := d.probe(ctx, job.URL)
	if err != nil {
		return err
	}

	if err := ValidateResumeMetadata(job, probe); err != nil {
		return err
	}

	job.TotalSize = probe.ContentLength
	job.RangeSupported = probe.RangeSupported
	if probe.ETag != "" {
		job.ETag = probe.ETag
	}
	if probe.LastModified != "" {
		job.LastModified = probe.LastModified
	}

	if err := os.MkdirAll(filepath.Dir(job.OutputPath), 0o755); err != nil {
		return fmt.Errorf("create output dir: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(job.TempPath), 0o755); err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}

	f, err := os.OpenFile(job.TempPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open temp file: %w", err)
	}
	closed := false
	closeFile := func() error {
		if closed {
			return nil
		}
		closed = true
		return f.Close()
	}
	defer func() {
		_ = closeFile()
	}()

	if job.TotalSize > 0 {
		if err := f.Truncate(job.TotalSize); err != nil {
			return fmt.Errorf("preallocate temp file: %w", err)
		}
	}

	connections := job.Connections
	if connections < 1 {
		connections = d.connPerJob
	}

	if job.RangeSupported && job.TotalSize > 0 && connections > 1 {
		if len(job.Chunks) == 0 {
			chunks, err := PlanChunks(job.TotalSize, connections, d.chunkSize)
			if err != nil {
				return err
			}
			job.Chunks = chunks
		}
		err = d.downloadMultipart(ctx, f, job, onProgress)
		if err == nil {
			if err := closeFile(); err != nil {
				return fmt.Errorf("close temp file before finalize: %w", err)
			}
			return finalizeOutput(job)
		}
		if !errors.Is(err, errRangeNotHonored) {
			return err
		}
		job.Chunks = nil
	}

	if err := d.downloadSingle(ctx, f, job, onProgress); err != nil {
		return err
	}
	if err := closeFile(); err != nil {
		return fmt.Errorf("close temp file before finalize: %w", err)
	}

	return finalizeOutput(job)
}

func (d *HTTPDownloader) probe(ctx context.Context, rawURL string) (ProbeResult, error) {
	probe, err := d.probeWithHead(ctx, rawURL)
	if err == nil {
		if probe.ContentLength > 0 || probe.ETag != "" || probe.LastModified != "" {
			if probe.AcceptRanges == "bytes" {
				probe.RangeSupported = true
			}
			return probe, nil
		}
	}

	return d.probeWithGet(ctx, rawURL)
}

func (d *HTTPDownloader) probeWithHead(ctx context.Context, rawURL string) (ProbeResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, rawURL, nil)
	if err != nil {
		return ProbeResult{}, err
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return ProbeResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return ProbeResult{}, fmt.Errorf("head request failed: %s", resp.Status)
	}

	return readProbe(resp, resp.Request.URL.String()), nil
}

func (d *HTTPDownloader) probeWithGet(ctx context.Context, rawURL string) (ProbeResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return ProbeResult{}, err
	}
	req.Header.Set("Range", "bytes=0-0")

	resp, err := d.client.Do(req)
	if err != nil {
		return ProbeResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return ProbeResult{}, fmt.Errorf("probe get failed: %s", resp.Status)
	}

	probe := readProbe(resp, resp.Request.URL.String())
	if resp.StatusCode == http.StatusPartialContent {
		probe.RangeSupported = true
	}

	return probe, nil
}

func readProbe(resp *http.Response, finalURL string) ProbeResult {
	acceptRanges := strings.ToLower(strings.TrimSpace(resp.Header.Get("Accept-Ranges")))
	res := ProbeResult{
		FinalURL:      finalURL,
		ContentLength: resp.ContentLength,
		AcceptRanges:  acceptRanges,
		ETag:          resp.Header.Get("ETag"),
		LastModified:  resp.Header.Get("Last-Modified"),
	}
	if acceptRanges == "bytes" {
		res.RangeSupported = true
	}
	if resp.StatusCode == http.StatusPartialContent {
		if total, ok := parseContentRangeTotal(resp.Header.Get("Content-Range")); ok {
			res.ContentLength = total
		}
	}
	return res
}

func parseContentRangeTotal(header string) (int64, bool) {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0, false
	}
	parts := strings.Split(header, "/")
	if len(parts) != 2 {
		return 0, false
	}
	totalPart := strings.TrimSpace(parts[1])
	if totalPart == "*" || totalPart == "" {
		return 0, false
	}
	total, err := strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= 0 {
		return 0, false
	}
	return total, true
}

func (d *HTTPDownloader) downloadSingle(ctx context.Context, f *os.File, job *Job, onProgress ProgressFunc) error {
	offset := job.Downloaded
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, job.URL, nil)
	if err != nil {
		return err
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		if job.ETag != "" {
			req.Header.Set("If-Range", job.ETag)
		} else if job.LastModified != "" {
			req.Header.Set("If-Range", job.LastModified)
		}
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if offset > 0 && resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		if job.TotalSize > 0 && job.Downloaded >= job.TotalSize {
			return nil
		}
		return errRangeNotHonored
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("download failed: %s", resp.Status)
	}

	if offset > 0 && resp.StatusCode == http.StatusOK {
		if err := f.Truncate(0); err != nil {
			return fmt.Errorf("truncate after range ignored: %w", err)
		}
		offset = 0
		job.Downloaded = 0
	}

	buf := make([]byte, 64*1024)
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
				return fmt.Errorf("write file: %w", wErr)
			}
			offset += int64(n)
			if onProgress != nil {
				onProgress(-1, int64(n))
			}
		}
		if rErr == io.EOF {
			return nil
		}
		if rErr != nil {
			return rErr
		}
	}
}

func (d *HTTPDownloader) downloadMultipart(ctx context.Context, f *os.File, job *Job, onProgress ProgressFunc) error {
	var (
		wg sync.WaitGroup
	)
	errCh := make(chan error, len(job.Chunks))

	for i := range job.Chunks {
		chunk := &job.Chunks[i]
		if chunk.Downloaded >= chunk.Length() {
			continue
		}

		wg.Add(1)
		go func(ch *ChunkProgress) {
			defer wg.Done()
			if err := d.downloadChunk(ctx, f, job, ch, onProgress); err != nil {
				errCh <- err
			}
		}(chunk)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}

	return nil
}

func (d *HTTPDownloader) downloadChunk(ctx context.Context, f *os.File, job *Job, chunk *ChunkProgress, onProgress ProgressFunc) error {
	start := chunk.Start + chunk.Downloaded
	if start > chunk.End {
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, job.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, chunk.End))
	if job.ETag != "" {
		req.Header.Set("If-Range", job.ETag)
	} else if job.LastModified != "" {
		req.Header.Set("If-Range", job.LastModified)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		return errRangeNotHonored
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		if chunk.Downloaded >= chunk.Length() {
			return nil
		}
		return errRangeNotHonored
	}
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("chunk request failed: %s", resp.Status)
	}

	offset := start
	buf := make([]byte, 64*1024)
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
				return fmt.Errorf("write chunk: %w", wErr)
			}
			offset += int64(n)
			if onProgress != nil {
				onProgress(chunk.Index, int64(n))
			}
		}
		if rErr == io.EOF {
			return nil
		}
		if rErr != nil {
			return rErr
		}
	}
}

func finalizeOutput(job *Job) error {
	if err := os.Rename(job.TempPath, job.OutputPath); err != nil {
		return fmt.Errorf("move temp to output: %w", err)
	}
	job.Status = StatusCompleted
	return nil
}
