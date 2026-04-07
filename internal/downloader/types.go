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
	ChecksumAlgo   string          `json:"checksum_algo,omitempty"`
	ChecksumExpect string          `json:"checksum_expected,omitempty"`
	ChecksumActual string          `json:"checksum_actual,omitempty"`
	ChecksumOK     bool            `json:"checksum_ok"`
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
	ChecksumAlgo   string
	ChecksumExpect string
}

type ErrorClass string

const (
	ErrorClassDefault            ErrorClass = "default"
	ErrorClassHTTP429            ErrorClass = "http_429"
	ErrorClassHTTPTimeout        ErrorClass = "http_timeout"
	ErrorClassHTTP5xx            ErrorClass = "http_5xx"
	ErrorClassTransportTimeout   ErrorClass = "transport_timeout"
	ErrorClassTransportTransient ErrorClass = "transport_transient"
	ErrorClassReadUnexpectedEOF  ErrorClass = "read_unexpected_eof"
	ErrorClassReadTransient      ErrorClass = "read_transient"
)

type RetryRule struct {
	MaxAttempts     int
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	JitterFraction  float64
	HonorRetryAfter bool
}

type RetryPolicyConfig struct {
	Default      RetryRule
	ByErrorClass map[ErrorClass]RetryRule
}

type ChecksumConfig struct {
	Enabled   bool
	Algorithm string
	Verify    bool
}

type BandwidthConfig struct {
	GlobalBytesPerSec int64
	PerJobBytesPerSec int64
	BurstBytes        int64
}

type Config struct {
	MaxConcurrent int
	ChunkSize     int64
	Connections   int
	Checksum      ChecksumConfig
	Bandwidth     BandwidthConfig
	RetryPolicy   RetryPolicyConfig
	AutoStart     bool
	ShutdownGrace time.Duration
}

func DefaultConfig() Config {
	return Config{
		MaxConcurrent: 2,
		ChunkSize:     4 * 1024 * 1024,
		Connections:   4,
		Checksum: ChecksumConfig{
			Enabled:   true,
			Algorithm: "sha256",
			Verify:    true,
		},
		Bandwidth: BandwidthConfig{},
		RetryPolicy: RetryPolicyConfig{
			Default: RetryRule{
				MaxAttempts:    4,
				BaseBackoff:    200 * time.Millisecond,
				MaxBackoff:     2 * time.Second,
				JitterFraction: 0.1,
			},
			ByErrorClass: map[ErrorClass]RetryRule{
				ErrorClassHTTP429: {
					MaxAttempts:     6,
					BaseBackoff:     500 * time.Millisecond,
					MaxBackoff:      8 * time.Second,
					JitterFraction:  0.15,
					HonorRetryAfter: true,
				},
				ErrorClassHTTPTimeout: {
					MaxAttempts:    4,
					BaseBackoff:    250 * time.Millisecond,
					MaxBackoff:     3 * time.Second,
					JitterFraction: 0.1,
				},
				ErrorClassHTTP5xx: {
					MaxAttempts:    4,
					BaseBackoff:    300 * time.Millisecond,
					MaxBackoff:     3 * time.Second,
					JitterFraction: 0.1,
				},
				ErrorClassTransportTimeout: {
					MaxAttempts:    4,
					BaseBackoff:    200 * time.Millisecond,
					MaxBackoff:     2 * time.Second,
					JitterFraction: 0.1,
				},
				ErrorClassTransportTransient: {
					MaxAttempts:    4,
					BaseBackoff:    200 * time.Millisecond,
					MaxBackoff:     2 * time.Second,
					JitterFraction: 0.1,
				},
				ErrorClassReadUnexpectedEOF: {
					MaxAttempts:    3,
					BaseBackoff:    150 * time.Millisecond,
					MaxBackoff:     1500 * time.Millisecond,
					JitterFraction: 0.1,
				},
				ErrorClassReadTransient: {
					MaxAttempts:    3,
					BaseBackoff:    150 * time.Millisecond,
					MaxBackoff:     1500 * time.Millisecond,
					JitterFraction: 0.1,
				},
			},
		},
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
