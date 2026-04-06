package downloader

import "time"

type JobStatus string

const (
	StatusQueued    JobStatus = "queued"
	StatusRunning   JobStatus = "running"
	StatusPaused    JobStatus = "paused"
	StatusCompleted JobStatus = "completed"
	StatusFailed    JobStatus = "failed"
	StatusCanceled  JobStatus = "canceled"
)

type ChunkProgress struct {
	Index      int   `json:"index"`
	Start      int64 `json:"start"`
	End        int64 `json:"end"`
	Downloaded int64 `json:"downloaded"`
}

func (c ChunkProgress) Length() int64 {
	return c.End - c.Start + 1
}

type Job struct {
	ID             string          `json:"id"`
	URL            string          `json:"url"`
	OutputPath     string          `json:"output_path"`
	TempPath       string          `json:"temp_path"`
	StatePath      string          `json:"state_path"`
	TotalSize      int64           `json:"total_size"`
	Downloaded     int64           `json:"downloaded"`
	Chunks         []ChunkProgress `json:"chunks"`
	Status         JobStatus       `json:"status"`
	RangeSupported bool            `json:"range_supported"`
	ETag           string          `json:"etag"`
	LastModified   string          `json:"last_modified"`
	Error          string          `json:"error,omitempty"`
	Connections    int             `json:"connections"`
	ChunkSize      int64           `json:"chunk_size"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`

	SpeedBytesPerSec float64 `json:"-"`
	ETASeconds       int64   `json:"-"`
}

type ManagerState struct {
	Jobs map[string]*Job `json:"jobs"`
}

type ProbeResult struct {
	FinalURL       string
	ContentLength  int64
	AcceptRanges   string
	RangeSupported bool
	ETag           string
	LastModified   string
}

type Config struct {
	MaxConcurrent int
	ChunkSize     int64
	Connections   int
	AutoStart     bool
	ShutdownGrace time.Duration
}

func DefaultConfig() Config {
	return Config{
		MaxConcurrent: 2,
		ChunkSize:     4 * 1024 * 1024,
		Connections:   4,
		AutoStart:     true,
		ShutdownGrace: 10 * time.Second,
	}
}

type ManagerMetrics struct {
	QueuedJobs      int
	ActiveJobs      int
	TotalJobs       int
	CompletedJobs   int64
	FailedJobs      int64
	RetriedRequests int64
	DownloadedBytes int64
	LastPersistErr  string
}
