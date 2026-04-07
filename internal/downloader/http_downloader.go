package downloader

import (
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	mrand "math/rand"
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

type HTTPDownloader struct {
	client        *http.Client
	chunkSize     int64
	connPerJob    int
	requestDelay  time.Duration
	retryPolicy   RetryPolicyConfig
	checksumCfg   ChecksumConfig
	bandwidthCfg  BandwidthConfig
	globalLimiter *tokenBucket
	randMu        sync.Mutex
	rand          *mrand.Rand
}

type tokenBucket struct {
	mu       sync.Mutex
	rate     int64
	burst    int64
	tokens   float64
	lastFill time.Time
}

func newTokenBucket(rate int64, burst int64) *tokenBucket {
	if rate <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = rate
	}
	now := time.Now()
	return &tokenBucket{rate: rate, burst: burst, tokens: float64(burst), lastFill: now}
}

func (b *tokenBucket) wait(ctx context.Context, n int) error {
	if b == nil || n <= 0 {
		return nil
	}
	if n > math.MaxInt32 {
		n = math.MaxInt32
	}
	remaining := float64(n)
	maxReq := float64(b.burst)
	if maxReq <= 0 {
		maxReq = remaining
	}
	for remaining > 0 {
		req := remaining
		if req > maxReq {
			req = maxReq
		}
		waitFor := b.take(req)
		if waitFor <= 0 {
			remaining -= req
			continue
		}
		if err := sleepWithContext(ctx, waitFor); err != nil {
			return err
		}
	}
	return nil
}

func (b *tokenBucket) take(req float64) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(b.lastFill)
	if elapsed > 0 {
		b.tokens += elapsed.Seconds() * float64(b.rate)
		if b.tokens > float64(b.burst) {
			b.tokens = float64(b.burst)
		}
		b.lastFill = now
	}

	if b.tokens >= req {
		b.tokens -= req
		return 0
	}

	missing := req - b.tokens
	sec := missing / float64(b.rate)
	if sec < 0 {
		sec = 0
	}
	return time.Duration(sec * float64(time.Second))
}

type classifiedFailure struct {
	Class      ErrorClass
	Err        error
	RetryAfter time.Duration
}

func NewHTTPDownloader(client *http.Client, chunkSize int64, connPerJob int) *HTTPDownloader {
	baseCfg := DefaultConfig()
	if chunkSize <= 0 {
		chunkSize = 4 * 1024 * 1024
	}
	if connPerJob < 1 {
		connPerJob = 1
	}

	return &HTTPDownloader{
		client:       client,
		chunkSize:    chunkSize,
		connPerJob:   connPerJob,
		retryPolicy:  baseCfg.RetryPolicy,
		checksumCfg:  baseCfg.Checksum,
		bandwidthCfg: baseCfg.Bandwidth,
		requestDelay: 50 * time.Millisecond,
		rand:         mrand.New(mrand.NewSource(time.Now().UnixNano())),
	}
}

func (d *HTTPDownloader) ApplyConfig(cfg Config) {
	if cfg.RetryPolicy.Default.MaxAttempts < 1 {
		cfg.RetryPolicy.Default.MaxAttempts = 1
	}
	if cfg.RetryPolicy.Default.BaseBackoff <= 0 {
		cfg.RetryPolicy.Default.BaseBackoff = 200 * time.Millisecond
	}
	if cfg.RetryPolicy.Default.MaxBackoff <= 0 {
		cfg.RetryPolicy.Default.MaxBackoff = 2 * time.Second
	}
	if cfg.Checksum.Algorithm == "" {
		cfg.Checksum.Algorithm = "sha256"
	}
	if cfg.Bandwidth.BurstBytes <= 0 {
		cfg.Bandwidth.BurstBytes = cfg.Bandwidth.GlobalBytesPerSec
		if cfg.Bandwidth.BurstBytes <= 0 {
			cfg.Bandwidth.BurstBytes = cfg.Bandwidth.PerJobBytesPerSec
		}
	}

	d.retryPolicy = cfg.RetryPolicy
	d.checksumCfg = cfg.Checksum
	d.bandwidthCfg = cfg.Bandwidth
	d.globalLimiter = newTokenBucket(d.bandwidthCfg.GlobalBytesPerSec, d.bandwidthCfg.BurstBytes)
}

func (d *HTTPDownloader) Run(ctx context.Context, job *Job, hooks RunnerHooks) error {
	algorithm := normalizeChecksumAlgorithm(job.ChecksumAlgo)
	if algorithm == "" {
		algorithm = normalizeChecksumAlgorithm(d.checksumCfg.Algorithm)
	}
	if algorithm == "" {
		algorithm = "sha256"
	}
	job.ChecksumAlgo = algorithm

	jobLimiter := newTokenBucket(d.bandwidthCfg.PerJobBytesPerSec, d.bandwidthCfg.BurstBytes)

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
	if probe.ChecksumAlgo != "" && probe.ChecksumExpect != "" {
		job.ChecksumAlgo = probe.ChecksumAlgo
		job.ChecksumExpect = probe.ChecksumExpect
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

		err = d.downloadMultipart(ctx, f, job, hooks, jobLimiter)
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

	if err := d.downloadSingle(ctx, f, job, hooks, jobLimiter); err != nil {
		return err
	}
	if err := closeFile(); err != nil {
		return fmt.Errorf("close temp file before finalize: %w", err)
	}

	if d.checksumCfg.Enabled {
		actual, err := computeFileChecksum(job.TempPath, job.ChecksumAlgo)
		if err != nil {
			return err
		}
		job.ChecksumActual = actual
		job.ChecksumOK = true
		if d.checksumCfg.Verify && job.ChecksumExpect != "" {
			job.ChecksumOK = strings.EqualFold(job.ChecksumExpect, actual)
			if !job.ChecksumOK {
				emitState(hooks, job)
				return fmt.Errorf("checksum verification failed: expected=%s actual=%s algo=%s", job.ChecksumExpect, actual, job.ChecksumAlgo)
			}
		}
		emitState(hooks, job)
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
	}, classifyHTTPStatus)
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
	}, classifyHTTPStatus)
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
	algo, checksum := parseExpectedChecksum(resp.Header)
	if algo != "" && checksum != "" {
		res.ChecksumAlgo = algo
		res.ChecksumExpect = checksum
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

func (d *HTTPDownloader) downloadSingle(ctx context.Context, f *os.File, job *Job, hooks RunnerHooks, jobLimiter *tokenBucket) error {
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
		}, classifyHTTPStatus)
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
				if err := d.waitForBandwidth(ctx, n, jobLimiter); err != nil {
					resp.Body.Close()
					return err
				}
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
				failure, retryable := classifyReadFailure(rErr)
				rule := d.retryRuleFor(failure.Class)
				if !retryable || !job.RangeSupported || readRetry >= rule.MaxAttempts-1 {
					return rErr
				}
				readRetry++
				if hooks.OnRetry != nil {
					hooks.OnRetry("single_download_read", readRetry, rErr)
				}
				if err := sleepWithContext(ctx, d.backoffDuration(readRetry, rule)); err != nil {
					return err
				}
				break
			}
		}
	}
}

func (d *HTTPDownloader) downloadMultipart(ctx context.Context, f *os.File, job *Job, hooks RunnerHooks, jobLimiter *tokenBucket) error {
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
			if err := d.downloadChunk(ctx, f, job, ch, hooks, jobLimiter); err != nil {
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

func (d *HTTPDownloader) downloadChunk(ctx context.Context, f *os.File, job *Job, chunk *ChunkProgress, hooks RunnerHooks, jobLimiter *tokenBucket) error {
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
		}, classifyHTTPStatus)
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
				if err := d.waitForBandwidth(ctx, n, jobLimiter); err != nil {
					resp.Body.Close()
					return err
				}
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
				failure, retryable := classifyReadFailure(rErr)
				rule := d.retryRuleFor(failure.Class)
				if !retryable || readRetry >= rule.MaxAttempts-1 {
					return rErr
				}
				readRetry++
				if hooks.OnRetry != nil {
					hooks.OnRetry("chunk_download_read", readRetry, rErr)
				}
				if err := sleepWithContext(ctx, d.backoffDuration(readRetry, rule)); err != nil {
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
	classifyStatus func(int, http.Header) (ErrorClass, bool, time.Duration),
) (*http.Response, error) {
	maxAttempts := d.maxRetryAttempts()
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := newRequest(ctx)
		if err != nil {
			return nil, err
		}

		failure := classifiedFailure{Class: ErrorClassDefault}
		retryableFailure := false
		resp, err := d.client.Do(req)
		if err == nil {
			if classifyStatus == nil {
				return resp, nil
			}
			class, retryable, retryAfter := classifyStatus(resp.StatusCode, resp.Header)
			if !retryable {
				return resp, nil
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32*1024))
			resp.Body.Close()
			failure = classifiedFailure{
				Class:      class,
				Err:        fmt.Errorf("transient http status: %s", resp.Status),
				RetryAfter: retryAfter,
			}
			err = failure.Err
			retryableFailure = true
		} else {
			failure, retryableFailure = classifyRequestFailure(err)
		}

		rule := d.retryRuleFor(failure.Class)
		if !retryableFailure {
			return nil, fmt.Errorf("%s failed (attempt %d/%d): %w", stage, attempt, maxAttempts, err)
		}
		limit := rule.MaxAttempts
		if limit < 1 {
			limit = 1
		}
		if attempt >= limit {
			if err == nil {
				return nil, fmt.Errorf("request failed at %s", stage)
			}
			return nil, fmt.Errorf("%s failed (attempt %d/%d): %w", stage, attempt, limit, err)
		}

		lastErr = err
		if hooks.OnRetry != nil {
			hooks.OnRetry(stage, attempt, err)
		}
		sleepFor := d.backoffDuration(attempt, rule)
		if rule.HonorRetryAfter && failure.RetryAfter > sleepFor {
			sleepFor = failure.RetryAfter
		}
		if err := sleepWithContext(ctx, sleepFor); err != nil {
			return nil, err
		}
	}

	return nil, fmt.Errorf("%s failed after retries: %w", stage, lastErr)
}

func (d *HTTPDownloader) backoffDuration(attempt int, rule RetryRule) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := rule.BaseBackoff
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	max := rule.MaxBackoff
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
	if rule.JitterFraction > 0 {
		scale := rule.JitterFraction
		if scale > 1 {
			scale = 1
		}
		jitterRange := float64(backoff) * scale
		d.randMu.Lock()
		jitter := (d.rand.Float64()*2 - 1) * jitterRange
		d.randMu.Unlock()
		backoff += time.Duration(jitter)
		if backoff < 0 {
			backoff = 0
		}
	}
	return backoff
}

func classifyHTTPStatus(code int, header http.Header) (ErrorClass, bool, time.Duration) {
	switch {
	case code == http.StatusTooManyRequests:
		return ErrorClassHTTP429, true, parseRetryAfter(header.Get("Retry-After"))
	case code == http.StatusRequestTimeout:
		return ErrorClassHTTPTimeout, true, 0
	case code == http.StatusBadGateway || code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout || code >= 500:
		return ErrorClassHTTP5xx, true, 0
	default:
		return ErrorClassDefault, false, 0
	}
}

func classifyRequestFailure(err error) (classifiedFailure, bool) {
	if err == nil {
		return classifiedFailure{Class: ErrorClassDefault}, false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return classifiedFailure{Class: ErrorClassDefault, Err: err}, false
	}
	var ne net.Error
	if errors.As(err, &ne) {
		if ne.Timeout() {
			return classifiedFailure{Class: ErrorClassTransportTimeout, Err: err}, true
		}
		if ne.Temporary() {
			return classifiedFailure{Class: ErrorClassTransportTransient, Err: err}, true
		}
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return classifiedFailure{Class: ErrorClassTransportTransient, Err: err}, true
	}
	return classifiedFailure{Class: ErrorClassDefault, Err: err}, false
}

func classifyReadFailure(err error) (classifiedFailure, bool) {
	if err == nil {
		return classifiedFailure{Class: ErrorClassDefault}, false
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return classifiedFailure{Class: ErrorClassReadUnexpectedEOF, Err: err}, true
	}
	failure, retryable := classifyRequestFailure(err)
	if !retryable {
		return failure, false
	}
	if failure.Class == ErrorClassTransportTimeout || failure.Class == ErrorClassTransportTransient {
		return classifiedFailure{Class: ErrorClassReadTransient, Err: err}, true
	}
	return failure, true
}

func (d *HTTPDownloader) retryRuleFor(class ErrorClass) RetryRule {
	if d.retryPolicy.ByErrorClass != nil {
		if rule, ok := d.retryPolicy.ByErrorClass[class]; ok {
			return normalizedRule(rule)
		}
	}
	return normalizedRule(d.retryPolicy.Default)
}

func (d *HTTPDownloader) maxRetryAttempts() int {
	maxAttempts := d.retryPolicy.Default.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	for _, rule := range d.retryPolicy.ByErrorClass {
		if rule.MaxAttempts > maxAttempts {
			maxAttempts = rule.MaxAttempts
		}
	}
	return maxAttempts
}

func normalizedRule(rule RetryRule) RetryRule {
	if rule.MaxAttempts < 1 {
		rule.MaxAttempts = 1
	}
	if rule.BaseBackoff <= 0 {
		rule.BaseBackoff = 200 * time.Millisecond
	}
	if rule.MaxBackoff <= 0 {
		rule.MaxBackoff = 2 * time.Second
	}
	if rule.JitterFraction < 0 {
		rule.JitterFraction = 0
	}
	return rule
}

func normalizeChecksumAlgorithm(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", "sha256", "sha-256":
		if v == "" {
			return ""
		}
		return "sha256"
	case "sha1", "sha-1":
		return "sha1"
	case "md5":
		return "md5"
	default:
		return ""
	}
}

func newHasher(algorithm string) (hash.Hash, string, error) {
	algo := normalizeChecksumAlgorithm(algorithm)
	switch algo {
	case "sha256":
		return sha256.New(), algo, nil
	case "sha1":
		return sha1.New(), algo, nil
	case "md5":
		return md5.New(), algo, nil
	default:
		return nil, "", fmt.Errorf("unsupported checksum algorithm: %s", algorithm)
	}
}

func computeFileChecksum(path string, algorithm string) (string, error) {
	h, algo, err := newHasher(algorithm)
	if err != nil {
		return "", err
	}

	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open file for checksum: %w", err)
	}
	defer f.Close()

	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("compute %s checksum: %w", algo, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func parseExpectedChecksum(header http.Header) (string, string) {
	if value := strings.TrimSpace(header.Get("X-Checksum-Sha256")); value != "" {
		return "sha256", strings.ToLower(value)
	}
	if value := strings.TrimSpace(header.Get("X-Checksum-Sha1")); value != "" {
		return "sha1", strings.ToLower(value)
	}
	if value := strings.TrimSpace(header.Get("Content-MD5")); value != "" {
		raw, err := base64.StdEncoding.DecodeString(value)
		if err == nil {
			return "md5", hex.EncodeToString(raw)
		}
	}
	if digest := strings.TrimSpace(header.Get("Digest")); digest != "" {
		for _, segment := range strings.Split(digest, ",") {
			parts := strings.SplitN(strings.TrimSpace(segment), "=", 2)
			if len(parts) != 2 {
				continue
			}
			algo := normalizeChecksumAlgorithm(parts[0])
			if algo == "" {
				continue
			}
			value := strings.Trim(parts[1], "\" ")
			raw, err := base64.StdEncoding.DecodeString(value)
			if err != nil {
				continue
			}
			return algo, hex.EncodeToString(raw)
		}
	}
	if value := strings.TrimSpace(header.Get("X-Amz-Checksum-Sha256")); value != "" {
		raw, err := base64.StdEncoding.DecodeString(value)
		if err == nil {
			return "sha256", hex.EncodeToString(raw)
		}
	}
	return "", ""
}

func parseRetryAfter(raw string) time.Duration {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0
	}
	if sec, err := strconv.Atoi(v); err == nil {
		if sec < 0 {
			return 0
		}
		return time.Duration(sec) * time.Second
	}
	when, err := http.ParseTime(v)
	if err != nil {
		return 0
	}
	delta := time.Until(when)
	if delta < 0 {
		return 0
	}
	return delta
}

func (d *HTTPDownloader) waitForBandwidth(ctx context.Context, n int, jobLimiter *tokenBucket) error {
	if d.globalLimiter != nil {
		if err := d.globalLimiter.wait(ctx, n); err != nil {
			return err
		}
	}
	if jobLimiter != nil {
		if err := jobLimiter.wait(ctx, n); err != nil {
			return err
		}
	}
	return nil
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
