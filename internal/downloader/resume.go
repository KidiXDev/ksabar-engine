package downloader

import "fmt"

func ValidateResumeMetadata(existing *Job, probe ProbeResult) error {
	if existing == nil {
		return nil
	}

	if existing.Downloaded <= 0 {
		return nil
	}

	if existing.ETag != "" && probe.ETag != "" && existing.ETag != probe.ETag {
		return fmt.Errorf("remote file changed (etag mismatch): old=%q new=%q", existing.ETag, probe.ETag)
	}

	if existing.ETag == "" && existing.LastModified != "" && probe.LastModified != "" && existing.LastModified != probe.LastModified {
		return fmt.Errorf("remote file changed (last-modified mismatch): old=%q new=%q", existing.LastModified, probe.LastModified)
	}

	if existing.TotalSize > 0 && probe.ContentLength > 0 && existing.TotalSize != probe.ContentLength {
		return fmt.Errorf("remote file changed (size mismatch): old=%d new=%d", existing.TotalSize, probe.ContentLength)
	}

	return nil
}
