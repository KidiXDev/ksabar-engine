package downloader

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type StateStore interface {
	Load() (*ManagerState, error)
	Save(state *ManagerState) error
}

type runState struct {
	cancel       context.CancelFunc
	lastTick     time.Time
	lastTickSize int64
}

type Manager struct {
	mu     sync.Mutex
	cfg    Config
	runner Runner
	store  StateStore
	logger *slog.Logger

	rootCtx    context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup

	jobs   map[string]*Job
	queue  []string
	active map[string]*runState

	shuttingDown    bool
	completedJobs   int64
	failedJobs      int64
	retriedRequests int64
	downloadedBytes int64
	lastPersistErr  error
}

func NewManager(cfg Config, store StateStore, runner Runner) (*Manager, error) {
	if cfg.MaxConcurrent < 1 {
		cfg.MaxConcurrent = 1
	}
	if cfg.Connections < 1 {
		cfg.Connections = 1
	}
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = 4 * 1024 * 1024
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 10 * time.Second
	}

	rootCtx, rootCancel := context.WithCancel(context.Background())
	m := &Manager{
		cfg:        cfg,
		store:      store,
		runner:     runner,
		jobs:       map[string]*Job{},
		active:     map[string]*runState{},
		rootCtx:    rootCtx,
		rootCancel: rootCancel,
		logger:     slog.Default().With("component", "downloader_manager"),
	}

	if err := m.restore(); err != nil {
		return nil, err
	}

	if m.cfg.AutoStart {
		m.mu.Lock()
		m.pumpLocked()
		m.mu.Unlock()
	}

	return m, nil
}

func (m *Manager) SetLogger(logger *slog.Logger) {
	if logger == nil {
		return
	}
	m.mu.Lock()
	m.logger = logger.With("component", "downloader_manager")
	m.mu.Unlock()
}

func (m *Manager) AddJob(rawURL, outputPath string, connections int) (*Job, error) {
	normalizedURL, normalizedOutput, err := validateJobInput(rawURL, outputPath)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.shuttingDown {
		return nil, fmt.Errorf("manager is shutting down")
	}

	id, err := randomID()
	if err != nil {
		return nil, err
	}

	now := time.Now()
	job := &Job{
		ID:          id,
		URL:         normalizedURL,
		OutputPath:  normalizedOutput,
		TempPath:    normalizedOutput + ".part",
		StatePath:   filepath.Join(".ksabar", "jobs", id+".json"),
		Status:      StatusQueued,
		Connections: connections,
		ChunkSize:   m.cfg.ChunkSize,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if job.Connections < 1 {
		job.Connections = m.cfg.Connections
	}

	m.jobs[id] = job
	m.queue = append(m.queue, id)

	if err := m.saveWithTrackingLocked("add_job"); err != nil {
		delete(m.jobs, id)
		m.dequeueLocked(id)
		return nil, err
	}

	m.logger.Info("job_added", "job_id", id, "url", job.URL, "output", job.OutputPath, "connections", job.Connections)
	m.pumpLocked()
	return cloneJob(job), nil
}

func (m *Manager) Start(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[id]
	if !ok {
		return fmt.Errorf("job not found: %s", id)
	}
	if m.shuttingDown {
		return fmt.Errorf("manager is shutting down")
	}

	if job.Status == StatusCompleted || job.Status == StatusRunning {
		return nil
	}

	job.Status = StatusQueued
	job.Error = ""
	job.UpdatedAt = time.Now()
	m.enqueueLocked(id)

	if err := m.saveWithTrackingLocked("start"); err != nil {
		return err
	}

	m.pumpLocked()
	return nil
}

func (m *Manager) Pause(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[id]
	if !ok {
		return fmt.Errorf("job not found: %s", id)
	}

	if job.Status == StatusPaused {
		return nil
	}

	job.Status = StatusPaused
	job.UpdatedAt = time.Now()
	m.dequeueLocked(id)

	if run, running := m.active[id]; running {
		run.cancel()
	}

	if err := m.saveWithTrackingLocked("pause"); err != nil {
		return err
	}
	m.logger.Info("job_paused", "job_id", id)

	return nil
}

func (m *Manager) Resume(id string) error {
	return m.Start(id)
}

func (m *Manager) StartQueued() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.shuttingDown {
		return fmt.Errorf("manager is shutting down")
	}

	now := time.Now()
	for _, id := range m.queue {
		if job, ok := m.jobs[id]; ok {
			job.Status = StatusQueued
			job.Error = ""
			job.UpdatedAt = now
		}
	}
	if err := m.saveWithTrackingLocked("start_queued"); err != nil {
		return err
	}
	m.pumpLocked()
	return nil
}

func (m *Manager) Remove(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, ok := m.jobs[id]
	if !ok {
		return fmt.Errorf("job not found: %s", id)
	}

	if run, running := m.active[id]; running {
		run.cancel()
	}

	m.dequeueLocked(id)
	delete(m.jobs, id)

	if err := m.saveWithTrackingLocked("remove"); err != nil {
		return err
	}

	m.logger.Info("job_removed", "job_id", id)
	m.pumpLocked()
	return nil
}

func (m *Manager) List() []*Job {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]*Job, 0, len(m.jobs))
	for _, job := range m.jobs {
		out = append(out, cloneJob(job))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

func (m *Manager) Metrics() ManagerMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()

	metrics := ManagerMetrics{
		QueuedJobs:      len(m.queue),
		ActiveJobs:      len(m.active),
		TotalJobs:       len(m.jobs),
		CompletedJobs:   m.completedJobs,
		FailedJobs:      m.failedJobs,
		RetriedRequests: m.retriedRequests,
		DownloadedBytes: m.downloadedBytes,
	}
	if m.lastPersistErr != nil {
		metrics.LastPersistErr = m.lastPersistErr.Error()
	}
	return metrics
}

func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
	} else {
		m.shuttingDown = true
		now := time.Now()
		for id, run := range m.active {
			if job, ok := m.jobs[id]; ok && job.Status == StatusRunning {
				job.Status = StatusPaused
				job.UpdatedAt = now
			}
			run.cancel()
		}
		if err := m.saveWithTrackingLocked("shutdown_prepare"); err != nil {
			m.mu.Unlock()
			return err
		}
		m.mu.Unlock()
	}

	waitCh := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(waitCh)
	}()

	select {
	case <-ctx.Done():
		return fmt.Errorf("shutdown wait: %w", ctx.Err())
	case <-waitCh:
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rootCancel != nil {
		m.rootCancel()
	}
	if err := m.saveWithTrackingLocked("shutdown_finalize"); err != nil {
		return err
	}
	m.logger.Info("shutdown_complete", "active_jobs", len(m.active), "queued_jobs", len(m.queue))
	return nil
}

func (m *Manager) restore() error {
	if m.store == nil {
		return nil
	}

	state, err := m.store.Load()
	if err != nil {
		return fmt.Errorf("load state: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.jobs = state.Jobs
	if m.jobs == nil {
		m.jobs = map[string]*Job{}
	}

	type pair struct {
		id string
		t  time.Time
	}
	pending := make([]pair, 0)
	for id, job := range m.jobs {
		if job.Status == StatusRunning {
			job.Status = StatusPaused
		}
		if job.Status == StatusQueued {
			pending = append(pending, pair{id: id, t: job.CreatedAt})
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].t.Before(pending[j].t) })
	m.queue = m.queue[:0]
	for _, p := range pending {
		m.queue = append(m.queue, p.id)
	}

	return m.saveWithTrackingLocked("restore")
}

func (m *Manager) saveLocked() error {
	if m.store == nil {
		return nil
	}
	return m.store.Save(&ManagerState{Jobs: m.jobs})
}

func (m *Manager) saveWithTrackingLocked(where string) error {
	if err := m.saveLocked(); err != nil {
		m.lastPersistErr = err
		m.logger.Error("state_persist_failed", "where", where, "error", err)
		return fmt.Errorf("persist state (%s): %w", where, err)
	}
	m.lastPersistErr = nil
	return nil
}

func (m *Manager) pumpLocked() {
	for len(m.active) < m.cfg.MaxConcurrent && len(m.queue) > 0 {
		id := m.queue[0]
		m.queue = m.queue[1:]
		job, ok := m.jobs[id]
		if !ok {
			continue
		}
		if job.Status != StatusQueued {
			continue
		}
		m.startJobLocked(job)
	}
}

func (m *Manager) startJobLocked(job *Job) {
	ctx, cancel := context.WithCancel(m.rootCtx)
	job.Status = StatusRunning
	job.Error = ""
	job.UpdatedAt = time.Now()
	run := &runState{cancel: cancel, lastTick: time.Now(), lastTickSize: job.Downloaded}
	m.active[job.ID] = run
	if err := m.saveWithTrackingLocked("job_start"); err != nil {
		job.Status = StatusFailed
		job.Error = err.Error()
		job.UpdatedAt = time.Now()
		delete(m.active, job.ID)
		m.failedJobs++
		return
	}

	runtimeJob := cloneJob(job)
	m.logger.Info("job_started", "job_id", job.ID, "url", job.URL, "output", job.OutputPath)

	m.wg.Add(1)
	go func(id string, runtime *Job) {
		defer m.wg.Done()
		err := m.runner.Run(ctx, runtime, RunnerHooks{
			OnState: func(snapshot *Job) {
				m.onRunnerState(id, snapshot)
			},
			OnProgress: func(chunkIndex int, delta int64) {
				m.onProgress(id, chunkIndex, delta)
			},
			OnRetry: func(stage string, attempt int, err error) {
				m.onRetry(id, stage, attempt, err)
			},
		})
		m.onJobFinished(id, err)
	}(job.ID, runtimeJob)
}

func (m *Manager) onRunnerState(id string, state *Job) {
	if state == nil {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[id]
	if !ok {
		return
	}
	if _, running := m.active[id]; !running {
		return
	}

	job.TotalSize = state.TotalSize
	job.RangeSupported = state.RangeSupported
	job.ETag = state.ETag
	job.LastModified = state.LastModified
	job.ChecksumAlgo = state.ChecksumAlgo
	job.ChecksumExpect = state.ChecksumExpect
	job.ChecksumActual = state.ChecksumActual
	job.ChecksumOK = state.ChecksumOK
	job.Downloaded = state.Downloaded
	if len(state.Chunks) == 0 {
		job.Chunks = nil
	} else {
		job.Chunks = make([]ChunkProgress, len(state.Chunks))
		copy(job.Chunks, state.Chunks)
	}
	job.UpdatedAt = time.Now()

	if err := m.saveWithTrackingLocked("state_update"); err != nil {
		job.Status = StatusFailed
		job.Error = err.Error()
		job.UpdatedAt = time.Now()
		if run, running := m.active[id]; running {
			run.cancel()
			delete(m.active, id)
		}
		m.failedJobs++
	}
}

func (m *Manager) onRetry(id string, stage string, attempt int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.retriedRequests++
	m.logger.Warn("request_retry", "job_id", id, "stage", stage, "attempt", attempt, "error", err)
}

func (m *Manager) onProgress(id string, chunkIndex int, delta int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[id]
	if !ok {
		return
	}
	run, ok := m.active[id]
	if !ok {
		return
	}

	job.Downloaded += delta
	if job.Downloaded < 0 {
		job.Downloaded = 0
	}

	if delta > 0 {
		m.downloadedBytes += delta
	}

	if delta > 0 && chunkIndex >= 0 && chunkIndex < len(job.Chunks) {
		chunk := &job.Chunks[chunkIndex]
		chunk.Downloaded += delta
		if chunk.Downloaded > chunk.Length() {
			chunk.Downloaded = chunk.Length()
		}
	}

	now := time.Now()
	deltaT := now.Sub(run.lastTick).Seconds()
	if deltaT <= 0 {
		return
	}
	deltaB := float64(job.Downloaded - run.lastTickSize)
	job.SpeedBytesPerSec = deltaB / deltaT
	if job.SpeedBytesPerSec > 0 && job.TotalSize > 0 {
		remaining := float64(job.TotalSize - job.Downloaded)
		if remaining > 0 {
			job.ETASeconds = int64(remaining / job.SpeedBytesPerSec)
		} else {
			job.ETASeconds = 0
		}
	}

	if now.Sub(job.UpdatedAt) > 900*time.Millisecond {
		job.UpdatedAt = now
		run.lastTick = now
		run.lastTickSize = job.Downloaded
		if err := m.saveWithTrackingLocked("progress_tick"); err != nil {
			job.Status = StatusFailed
			job.Error = err.Error()
			job.UpdatedAt = time.Now()
			run.cancel()
			delete(m.active, id)
			m.failedJobs++
		}
	}
}

func (m *Manager) onJobFinished(id string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[id]
	if !ok {
		delete(m.active, id)
		m.pumpLocked()
		return
	}

	delete(m.active, id)

	if err != nil {
		if job.Status == StatusPaused {
			// Paused intentionally.
		} else if m.shuttingDown && errors.Is(err, context.Canceled) {
			job.Status = StatusPaused
			job.Error = ""
		} else if job.Status != StatusFailed {
			job.Status = StatusFailed
			job.Error = err.Error()
			m.failedJobs++
		}
	} else {
		job.Status = StatusCompleted
		job.Error = ""
		if job.TotalSize > 0 {
			job.Downloaded = job.TotalSize
		}
		m.completedJobs++
	}
	job.UpdatedAt = time.Now()

	if saveErr := m.saveWithTrackingLocked("job_finish"); saveErr != nil {
		job.Status = StatusFailed
		job.Error = saveErr.Error()
		job.UpdatedAt = time.Now()
	}

	m.logger.Info("job_finished", "job_id", id, "status", job.Status, "error", job.Error)
	m.pumpLocked()
}

func (m *Manager) enqueueLocked(id string) {
	for _, cur := range m.queue {
		if cur == id {
			return
		}
	}
	m.queue = append(m.queue, id)
}

func (m *Manager) dequeueLocked(id string) {
	for i, cur := range m.queue {
		if cur == id {
			m.queue = append(m.queue[:i], m.queue[i+1:]...)
			return
		}
	}
}

func cloneJob(j *Job) *Job {
	if j == nil {
		return nil
	}
	cp := *j
	if j.Chunks != nil {
		cp.Chunks = make([]ChunkProgress, len(j.Chunks))
		copy(cp.Chunks, j.Chunks)
	}
	return &cp
}

func randomID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate job id: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func validateJobInput(rawURL string, outputPath string) (string, string, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", "", fmt.Errorf("invalid url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", "", fmt.Errorf("unsupported url scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return "", "", fmt.Errorf("url host is required")
	}
	if strings.TrimSpace(outputPath) == "" {
		return "", "", fmt.Errorf("output path is required")
	}

	clean := filepath.Clean(outputPath)
	if clean == "." || clean == string(filepath.Separator) {
		return "", "", fmt.Errorf("output path must be a file path, got %q", outputPath)
	}

	abs, err := filepath.Abs(clean)
	if err != nil {
		return "", "", fmt.Errorf("resolve output path: %w", err)
	}
	if fi, statErr := os.Stat(abs); statErr == nil && fi.IsDir() {
		return "", "", fmt.Errorf("output path points to a directory: %s", abs)
	}

	return parsed.String(), abs, nil
}
