package downloader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

var errRangeNotHonored = errors.New("range not honored by server")

type ProgressFunc func(chunkIndex int, delta int64)

type RunnerHooks struct {
	OnProgress ProgressFunc
	OnState    func(snapshot *Job)
	OnRetry    func(stage string, attempt int, err error)
}

type Runner interface {
	Run(ctx context.Context, job *Job, hooks RunnerHooks) error
}

type RetryPolicy struct {
	MaxAttempts int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
}

type HTTPDownloader struct {
	client       *http.Client
	chunkSize    int64
	connPerJob   int
	retryPolicy  RetryPolicy
	requestDelay time.Duration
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
		retryPolicy: RetryPolicy{
			MaxAttempts: 4,
			BaseBackoff: 200 * time.Millisecond,
			MaxBackoff:  2 * time.Second,
		},
		requestDelay: 50 * time.Millisecond,
	}
}

func (d *HTTPDownloader) Run(ctx context.Context, job *Job, hooks RunnerHooks) error {
	probe, err := d.probe(ctx, job.URL, hooks)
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
	emitState(hooks, job)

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
			chunks, planErr := PlanChunks(job.TotalSize, connections, d.chunkSize)
			if planErr != nil {
				return planErr
			}
			job.Chunks = chunks
		}
		emitState(hooks, job)

		err = d.downloadMultipart(ctx, f, job, hooks)
		if err == nil {
			if err := closeFile(); err != nil {
				return fmt.Errorf("close temp file before finalize: %w", err)
			}
			return finalizeOutput(job)
		}
		if !errors.Is(err, errRangeNotHonored) {
			return err
		}

		// Server changed behavior mid-download. Restart in single connection mode safely.
		if truncateErr := f.Truncate(0); truncateErr != nil {
			return fmt.Errorf("truncate temp file after range fallback: %w", truncateErr)
		}
		job.Chunks = nil
		job.Downloaded = 0
		emitState(hooks, job)
	}

	if err := d.downloadSingle(ctx, f, job, hooks); err != nil {
		return err
	}
	if err := closeFile(); err != nil {
		return fmt.Errorf("close temp file before finalize: %w", err)
	}

	return finalizeOutput(job)
}

func (d *HTTPDownloader) probe(ctx context.Context, rawURL string, hooks RunnerHooks) (ProbeResult, error) {
	probe, err := d.probeWithHead(ctx, rawURL, hooks)
	if err == nil {
		if probe.ContentLength > 0 || probe.ETag != "" || probe.LastModified != "" {
			if probe.AcceptRanges == "bytes" {
				probe.RangeSupported = true
			}
			return probe, nil
		}
	}

	return d.probeWithGet(ctx, rawURL, hooks)
}

func (d *HTTPDownloader) probeWithHead(ctx context.Context, rawURL string, hooks RunnerHooks) (ProbeResult, error) {
	resp, err := d.doRequestWithRetry(ctx, "probe_head", hooks, func(reqCtx context.Context) (*http.Request, error) {
		return http.NewRequestWithContext(reqCtx, http.MethodHead, rawURL, nil)
	}, isRetryableHTTPStatus)
	if err != nil {
		return ProbeResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return ProbeResult{}, fmt.Errorf("head request failed: %s", resp.Status)
	}
	return readProbe(resp, resp.Request.URL.String()), nil
}

func (d *HTTPDownloader) probeWithGet(ctx context.Context, rawURL string, hooks RunnerHooks) (ProbeResult, error) {
	resp, err := d.doRequestWithRetry(ctx, "probe_get", hooks, func(reqCtx context.Context) (*http.Request, error) {
		req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
		if reqErr != nil {
			return nil, reqErr
		}
		req.Header.Set("Range", "bytes=0-0")
		return req, nil
	}, isRetryableHTTPStatus)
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

func (d *HTTPDownloader) downloadSingle(ctx context.Context, f *os.File, job *Job, hooks RunnerHooks) error {
	offset := job.Downloaded
	readRetry := 0

	for {
		resp, err := d.doRequestWithRetry(ctx, "single_download_request", hooks, func(reqCtx context.Context) (*http.Request, error) {
			req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, job.URL, nil)
			if reqErr != nil {
				return nil, reqErr
			}
			if offset > 0 {
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
				if job.ETag != "" {
					req.Header.Set("If-Range", job.ETag)
				} else if job.LastModified != "" {
					req.Header.Set("If-Range", job.LastModified)
				}
			}
			return req, nil
		}, isRetryableHTTPStatus)
		if err != nil {
			return err
		}

		if offset > 0 && resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			resp.Body.Close()
			if job.TotalSize > 0 && offset >= job.TotalSize {
				job.Downloaded = offset
				emitState(hooks, job)
				return nil
			}
			return errRangeNotHonored
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			resp.Body.Close()
			return fmt.Errorf("download failed: %s", resp.Status)
		}
		if offset > 0 && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			if err := f.Truncate(0); err != nil {
				return fmt.Errorf("truncate after range ignored: %w", err)
			}
			offset = 0
			job.Downloaded = 0
			emitState(hooks, job)
			continue
		}

		buf := make([]byte, 64*1024)
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
					resp.Body.Close()
					return fmt.Errorf("write file: %w", wErr)
				}
				offset += int64(n)
				job.Downloaded = offset
				if hooks.OnProgress != nil {
					hooks.OnProgress(-1, int64(n))
				}
			}
			if rErr == io.EOF {
				resp.Body.Close()
				return nil
			}
			if rErr != nil {
				resp.Body.Close()
				if !isRetryableReadError(rErr) || !job.RangeSupported || readRetry >= d.retryPolicy.MaxAttempts-1 {
					return rErr
				}
				readRetry++
				if hooks.OnRetry != nil {
					hooks.OnRetry("single_download_read", readRetry, rErr)
				}
				if err := sleepWithContext(ctx, d.backoffDuration(readRetry)); err != nil {
					return err
				}
				break
			}
		}
	}
}

func (d *HTTPDownloader) downloadMultipart(ctx context.Context, f *os.File, job *Job, hooks RunnerHooks) error {
	var wg sync.WaitGroup
	errCh := make(chan error, len(job.Chunks))

	for i := range job.Chunks {
		chunk := &job.Chunks[i]
		if chunk.Downloaded >= chunk.Length() {
			continue
		}

		wg.Add(1)
		go func(ch *ChunkProgress) {
			defer wg.Done()
			if err := d.downloadChunk(ctx, f, job, ch, hooks); err != nil {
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

func (d *HTTPDownloader) downloadChunk(ctx context.Context, f *os.File, job *Job, chunk *ChunkProgress, hooks RunnerHooks) error {
	start := chunk.Start + chunk.Downloaded
	if start > chunk.End {
		return nil
	}

	readRetry := 0
	for start <= chunk.End {
		resp, err := d.doRequestWithRetry(ctx, "chunk_download_request", hooks, func(reqCtx context.Context) (*http.Request, error) {
			req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, job.URL, nil)
			if reqErr != nil {
				return nil, reqErr
			}
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, chunk.End))
			if job.ETag != "" {
				req.Header.Set("If-Range", job.ETag)
			} else if job.LastModified != "" {
				req.Header.Set("If-Range", job.LastModified)
			}
			return req, nil
		}, isRetryableHTTPStatus)
		if err != nil {
			return err
		}

		if resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			return errRangeNotHonored
		}
		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			resp.Body.Close()
			if chunk.Downloaded >= chunk.Length() {
				return nil
			}
			return errRangeNotHonored
		}
		if resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			return fmt.Errorf("chunk request failed: %s", resp.Status)
		}

		offset := start
		buf := make([]byte, 64*1024)
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				if _, wErr := f.WriteAt(buf[:n], offset); wErr != nil {
					resp.Body.Close()
					return fmt.Errorf("write chunk: %w", wErr)
				}
				offset += int64(n)
				chunk.Downloaded += int64(n)
				if hooks.OnProgress != nil {
					hooks.OnProgress(chunk.Index, int64(n))
				}
			}
			if rErr == io.EOF {
				resp.Body.Close()
				start = offset
				readRetry = 0
				if start > chunk.End {
					return nil
				}
				break
			}
			if rErr != nil {
				resp.Body.Close()
				if !isRetryableReadError(rErr) || readRetry >= d.retryPolicy.MaxAttempts-1 {
					return rErr
				}
				readRetry++
				if hooks.OnRetry != nil {
					hooks.OnRetry("chunk_download_read", readRetry, rErr)
				}
				if err := sleepWithContext(ctx, d.backoffDuration(readRetry)); err != nil {
					return err
				}
				start = offset
				break
			}
		}
	}
	return nil
}

func (d *HTTPDownloader) doRequestWithRetry(
	ctx context.Context,
	stage string,
	hooks RunnerHooks,
	newRequest func(ctx context.Context) (*http.Request, error),
	retryableStatus func(int) bool,
) (*http.Response, error) {
	maxAttempts := d.retryPolicy.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := newRequest(ctx)
		if err != nil {
			return nil, err
		}

		retryableFailure := false
		resp, err := d.client.Do(req)
		if err == nil {
			if retryableStatus == nil || !retryableStatus(resp.StatusCode) {
				return resp, nil
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32*1024))
			resp.Body.Close()
			err = fmt.Errorf("transient http status: %s", resp.Status)
			retryableFailure = true
		}

		if !retryableFailure && !isRetryableRequestError(err) {
			return nil, fmt.Errorf("%s failed (attempt %d/%d): %w", stage, attempt, maxAttempts, err)
		}
		if attempt >= maxAttempts {
			if err == nil {
				return nil, fmt.Errorf("request failed at %s", stage)
			}
			return nil, fmt.Errorf("%s failed (attempt %d/%d): %w", stage, attempt, maxAttempts, err)
		}

		lastErr = err
		if hooks.OnRetry != nil {
			hooks.OnRetry(stage, attempt, err)
		}
		if err := sleepWithContext(ctx, d.backoffDuration(attempt)); err != nil {
			return nil, err
		}
	}

	return nil, fmt.Errorf("%s failed after retries: %w", stage, lastErr)
}

func (d *HTTPDownloader) backoffDuration(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := d.retryPolicy.BaseBackoff
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	max := d.retryPolicy.MaxBackoff
	if max <= 0 {
		max = 2 * time.Second
	}
	backoff := base * time.Duration(1<<(attempt-1))
	if backoff > max {
		backoff = max
	}
	if d.requestDelay > 0 {
		backoff += d.requestDelay
	}
	return backoff
}

func isRetryableHTTPStatus(code int) bool {
	return code == http.StatusTooManyRequests ||
		code == http.StatusRequestTimeout ||
		code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout ||
		code >= 500
}

func isRetryableRequestError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return ne.Timeout() || ne.Temporary()
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	return false
}

func isRetryableReadError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	return isRetryableRequestError(err)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func emitState(hooks RunnerHooks, job *Job) {
	if hooks.OnState == nil || job == nil {
		return
	}
	hooks.OnState(cloneJob(job))
}

func finalizeOutput(job *Job) error {
	if err := os.Rename(job.TempPath, job.OutputPath); err == nil {
		return syncDir(filepath.Dir(job.OutputPath))
	} else if !isCrossDeviceErr(err) {
		return fmt.Errorf("move temp to output: %w", err)
	}

	src, err := os.Open(job.TempPath)
	if err != nil {
		return fmt.Errorf("open temp for copy fallback: %w", err)
	}
	defer src.Close()

	dst, err := os.OpenFile(job.OutputPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create output for copy fallback: %w", err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		return fmt.Errorf("copy temp to output: %w", err)
	}
	if err := dst.Sync(); err != nil {
		dst.Close()
		return fmt.Errorf("sync output file: %w", err)
	}
	if err := dst.Close(); err != nil {
		return fmt.Errorf("close output file: %w", err)
	}
	if err := os.Remove(job.TempPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove temp file after copy fallback: %w", err)
	}
	return syncDir(filepath.Dir(job.OutputPath))
}

func isCrossDeviceErr(err error) bool {
	if err == nil {
		return false
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return errors.Is(linkErr.Err, syscall.EXDEV)
	}
	return errors.Is(err, syscall.EXDEV)
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return nil
	}
	return nil
}
