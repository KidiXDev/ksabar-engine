package downloader

import "testing"

func TestValidateResumeMetadata(t *testing.T) {
	baseJob := &Job{Downloaded: 100, ETag: "a", LastModified: "Mon, 01 Jan 2024 00:00:00 GMT", TotalSize: 1000}

	tests := []struct {
		name    string
		probe   ProbeResult
		wantErr bool
	}{
		{
			name:    "same etag is valid",
			probe:   ProbeResult{ETag: "a", ContentLength: 1000},
			wantErr: false,
		},
		{
			name:    "etag mismatch fails",
			probe:   ProbeResult{ETag: "b", ContentLength: 1000},
			wantErr: true,
		},
		{
			name:    "size mismatch fails",
			probe:   ProbeResult{ETag: "a", ContentLength: 1200},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateResumeMetadata(baseJob, tt.probe)
			if tt.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}
}
