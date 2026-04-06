package downloader

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"sort"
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

	jobs   map[string]*Job
	queue  []string
	active map[string]*runState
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

	m := &Manager{
		cfg:    cfg,
		store:  store,
		runner: runner,
		jobs:   map[string]*Job{},
		active: map[string]*runState{},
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

func (m *Manager) AddJob(url, outputPath string, connections int) (*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	id, err := randomID()
	if err != nil {
		return nil, err
	}

	now := time.Now()
	job := &Job{
		ID:          id,
		URL:         url,
		OutputPath:  outputPath,
		TempPath:    outputPath + ".part",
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

	if err := m.saveLocked(); err != nil {
		return nil, err
	}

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

	if job.Status == StatusCompleted || job.Status == StatusRunning {
		return nil
	}

	job.Status = StatusQueued
	job.Error = ""
	job.UpdatedAt = time.Now()
	m.enqueueLocked(id)

	if err := m.saveLocked(); err != nil {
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

	if err := m.saveLocked(); err != nil {
		return err
	}

	return nil
}

func (m *Manager) Resume(id string) error {
	return m.Start(id)
}

func (m *Manager) StartQueued() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range m.queue {
		if job, ok := m.jobs[id]; ok {
			job.Status = StatusQueued
			job.Error = ""
			job.UpdatedAt = time.Now()
		}
	}
	if err := m.saveLocked(); err != nil {
		return err
	}
	m.pumpLocked()
	return nil
}

func (m *Manager) Remove(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	job, ok := m.jobs[id]
	if !ok {
		return fmt.Errorf("job not found: %s", id)
	}

	if run, running := m.active[id]; running {
		run.cancel()
	}

	job.Status = StatusCanceled
	m.dequeueLocked(id)
	delete(m.jobs, id)

	if err := m.saveLocked(); err != nil {
		return err
	}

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

	return m.saveLocked()
}

func (m *Manager) saveLocked() error {
	if m.store == nil {
		return nil
	}
	return m.store.Save(&ManagerState{Jobs: m.jobs})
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
	ctx, cancel := context.WithCancel(context.Background())
	job.Status = StatusRunning
	job.UpdatedAt = time.Now()
	run := &runState{cancel: cancel, lastTick: time.Now(), lastTickSize: job.Downloaded}
	m.active[job.ID] = run
	_ = m.saveLocked()

	go func(id string) {
		err := m.runner.Run(ctx, job, func(chunkIndex int, delta int64) {
			m.onProgress(id, chunkIndex, delta)
		})
		m.onJobFinished(id, err)
	}(job.ID)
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
		_ = m.saveLocked()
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
		if job.Status != StatusPaused {
			job.Status = StatusFailed
			job.Error = err.Error()
		}
	} else {
		job.Status = StatusCompleted
		job.Error = ""
		if job.TotalSize > 0 {
			job.Downloaded = job.TotalSize
		}
	}
	job.UpdatedAt = time.Now()

	_ = m.saveLocked()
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
