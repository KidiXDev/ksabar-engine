package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/kidixdev/ksabar-engine/internal/downloader"
)

type JSONStore struct {
	path string
	mu   sync.Mutex
}

func NewJSONStore(path string) *JSONStore {
	return &JSONStore{path: path}
}

func (s *JSONStore) Load() (*downloader.ManagerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := os.Stat(s.path); err != nil {
		if os.IsNotExist(err) {
			return &downloader.ManagerState{Jobs: map[string]*downloader.Job{}}, nil
		}
		return nil, fmt.Errorf("stat state file: %w", err)
	}

	b, err := os.ReadFile(s.path)
	if err != nil {
		return nil, fmt.Errorf("read state file: %w", err)
	}

	if len(b) == 0 {
		return &downloader.ManagerState{Jobs: map[string]*downloader.Job{}}, nil
	}

	var state downloader.ManagerState
	if err := json.Unmarshal(b, &state); err != nil {
		return nil, fmt.Errorf("decode state: %w", err)
	}
	if state.Jobs == nil {
		state.Jobs = map[string]*downloader.Job{}
	}

	return &state, nil
}

func (s *JSONStore) Save(state *downloader.ManagerState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("mkdir state dir: %w", err)
	}

	b, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode state: %w", err)
	}

	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("write temp state: %w", err)
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("sync temp state: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp state: %w", err)
	}

	if err := os.Rename(tmp, s.path); err != nil {
		if removeErr := os.Remove(s.path); removeErr != nil && !os.IsNotExist(removeErr) {
			return fmt.Errorf("replace state file: remove old: %w", removeErr)
		}
		if retryErr := os.Rename(tmp, s.path); retryErr != nil {
			return fmt.Errorf("replace state file: %w", retryErr)
		}
	}
	if err := syncDir(filepath.Dir(s.path)); err != nil {
		return err
	}

	return nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer dir.Close()

	if err := dir.Sync(); err != nil {
		// Some filesystems do not support directory sync.
		if errors.Is(err, os.ErrInvalid) {
			return nil
		}
		return nil
	}
	return nil
}
