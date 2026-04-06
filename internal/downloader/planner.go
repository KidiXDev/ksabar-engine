package downloader

import "fmt"

func PlanChunks(totalSize int64, connections int, minChunkSize int64) ([]ChunkProgress, error) {
	if totalSize <= 0 {
		return nil, fmt.Errorf("total size must be > 0")
	}
	if connections < 1 {
		connections = 1
	}
	if minChunkSize <= 0 {
		minChunkSize = 1
	}

	maxBySize := int(totalSize / minChunkSize)
	if totalSize%minChunkSize != 0 {
		maxBySize++
	}
	if maxBySize < 1 {
		maxBySize = 1
	}
	if connections > maxBySize {
		connections = maxBySize
	}

	base := totalSize / int64(connections)
	remainder := totalSize % int64(connections)

	chunks := make([]ChunkProgress, 0, connections)
	start := int64(0)
	for i := 0; i < connections; i++ {
		length := base
		if int64(i) < remainder {
			length++
		}
		end := start + length - 1
		chunks = append(chunks, ChunkProgress{
			Index:      i,
			Start:      start,
			End:        end,
			Downloaded: 0,
		})
		start = end + 1
	}

	return chunks, nil
}
