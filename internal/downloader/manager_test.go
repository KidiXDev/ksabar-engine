package downloader

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeStore struct {
	mu    sync.Mutex
	state *ManagerState
}

func (f *fakeStore) Load() (*ManagerState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.state == nil {
		return &ManagerState{Jobs: map[string]*Job{}}, nil
	}
	copyJobs := map[string]*Job{}
	for k, v := range f.state.Jobs {
		copyJobs[k] = cloneJob(v)
	}
	return &ManagerState{Jobs: copyJobs}, nil
}

func (f *fakeStore) Save(state *ManagerState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	copyJobs := map[string]*Job{}
	for k, v := range state.Jobs {
		copyJobs[k] = cloneJob(v)
	}
	f.state = &ManagerState{Jobs: copyJobs}
	return nil
}

type fakeRunner struct {
	mu      sync.Mutex
	control map[string]chan struct{}
	done    map[string]bool
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{control: map[string]chan struct{}{}, done: map[string]bool{}}
}

func (f *fakeRunner) Run(ctx context.Context, job *Job, _ RunnerHooks) error {
	f.mu.Lock()
	if f.done[job.ID] {
		f.mu.Unlock()
		return nil
	}
	ch, ok := f.control[job.ID]
	if !ok {
		ch = make(chan struct{})
		f.control[job.ID] = ch
	}
	f.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

func (f *fakeRunner) complete(jobID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.done[jobID] = true
	if ch, ok := f.control[jobID]; ok {
		close(ch)
		delete(f.control, jobID)
	}
}

func TestManagerQueueOrderAndAutoStart(t *testing.T) {
	store := &fakeStore{}
	runner := newFakeRunner()
	m, err := NewManager(Config{MaxConcurrent: 1, Connections: 1, ChunkSize: 1024, AutoStart: true}, store, runner)
	if err != nil {
		t.Fatalf("NewManager error: %v", err)
	}

	j1, err := m.AddJob("https://example.com/a.bin", filepath.Join(t.TempDir(), "a.bin"), 1)
	if err != nil {
		t.Fatalf("AddJob 1 error: %v", err)
	}
	j2, err := m.AddJob("https://example.com/b.bin", filepath.Join(t.TempDir(), "b.bin"), 1)
	if err != nil {
		t.Fatalf("AddJob 2 error: %v", err)
	}

	waitForStatus(t, m, j1.ID, StatusRunning)
	waitForStatus(t, m, j2.ID, StatusQueued)

	runner.complete(j1.ID)
	waitForStatus(t, m, j1.ID, StatusCompleted)
	waitForStatus(t, m, j2.ID, StatusRunning)

	runner.complete(j2.ID)
	waitForStatus(t, m, j2.ID, StatusCompleted)
}

func TestManagerShutdownPausesRunningJobs(t *testing.T) {
	store := &fakeStore{}
	runner := newFakeRunner()
	m, err := NewManager(Config{MaxConcurrent: 1, Connections: 1, ChunkSize: 1024, AutoStart: true}, store, runner)
	if err != nil {
		t.Fatalf("NewManager error: %v", err)
	}

	job, err := m.AddJob("https://example.com/shutdown.bin", filepath.Join(t.TempDir(), "shutdown.bin"), 1)
	if err != nil {
		t.Fatalf("AddJob error: %v", err)
	}
	waitForStatus(t, m, job.ID, StatusRunning)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}

	waitForStatus(t, m, job.ID, StatusPaused)
}

func waitForStatus(t *testing.T, m *Manager, id string, want JobStatus) {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		jobs := m.List()
		for _, job := range jobs {
			if job.ID == id && job.Status == want {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach status %s in time", id, want)
}
