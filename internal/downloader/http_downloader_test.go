package downloader

import "testing"

func TestParseContentRangeTotal(t *testing.T) {
	tests := []struct {
		name   string
		header string
		want   int64
		ok     bool
	}{
		{name: "valid", header: "bytes 0-0/1048576", want: 1048576, ok: true},
		{name: "with spaces", header: " bytes 100-200/9999 ", want: 9999, ok: true},
		{name: "unknown total", header: "bytes 0-0/*", want: 0, ok: false},
		{name: "malformed", header: "invalid", want: 0, ok: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parseContentRangeTotal(tt.header)
			if ok != tt.ok {
				t.Fatalf("ok mismatch: got %v want %v", ok, tt.ok)
			}
			if got != tt.want {
				t.Fatalf("total mismatch: got %d want %d", got, tt.want)
			}
		})
	}
}
