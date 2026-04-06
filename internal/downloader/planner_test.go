package downloader

import "testing"

func TestPlanChunksCoversWholeFile(t *testing.T) {
	chunks, err := PlanChunks(100, 4, 1)
	if err != nil {
		t.Fatalf("PlanChunks error: %v", err)
	}

	if len(chunks) != 4 {
		t.Fatalf("expected 4 chunks, got %d", len(chunks))
	}

	if chunks[0].Start != 0 {
		t.Fatalf("first chunk must start at 0")
	}
	if chunks[len(chunks)-1].End != 99 {
		t.Fatalf("last chunk must end at 99, got %d", chunks[len(chunks)-1].End)
	}

	for i := 1; i < len(chunks); i++ {
		if chunks[i-1].End+1 != chunks[i].Start {
			t.Fatalf("chunks are not contiguous at index %d", i)
		}
	}
}

func TestPlanChunksRespectsMinChunkSize(t *testing.T) {
	chunks, err := PlanChunks(10, 10, 4)
	if err != nil {
		t.Fatalf("PlanChunks error: %v", err)
	}

	if len(chunks) != 3 {
		t.Fatalf("expected chunk count capped by min chunk size, got %d", len(chunks))
	}
}
