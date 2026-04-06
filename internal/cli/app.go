package cli

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/kidixdev/ksabar-engine/internal/downloader"
	"github.com/kidixdev/ksabar-engine/internal/downloader/store"
)

type App struct {
	manager *downloader.Manager
}

func NewApp() (*App, error) {
	cfg := downloader.DefaultConfig()

	statePath := filepath.Join(".ksabar", "state.json")
	stateStore := store.NewJSONStore(statePath)

	httpClient := &http.Client{
		Timeout: 0,
		Transport: &http.Transport{
			DisableCompression: true,
		},
	}

	runner := downloader.NewHTTPDownloader(httpClient, cfg.ChunkSize, cfg.Connections)
	mgr, err := downloader.NewManager(cfg, stateStore, runner)
	if err != nil {
		return nil, err
	}

	return &App{manager: mgr}, nil
}

func (a *App) Run(ctx context.Context) error {
	fmt.Println("ksabar-engine CLI")
	fmt.Println("Commands: add <url> <output> [connections], start <id|all>, pause <id>, resume <id>, remove <id>, list, status <job-id>, help, quit")

	reader := bufio.NewScanner(os.Stdin)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		fmt.Print("> ")
		if !reader.Scan() {
			return nil
		}

		line := strings.TrimSpace(reader.Text())
		if line == "" {
			continue
		}

		if err := a.handle(line); err != nil {
			fmt.Printf("error: %v\n", err)
		}
	}
}

func (a *App) handle(line string) error {
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return nil
	}

	switch strings.ToLower(parts[0]) {
	case "help":
		fmt.Println("add <url> <output> [connections]")
		fmt.Println("start <job-id|all>")
		fmt.Println("pause <job-id>")
		fmt.Println("resume <job-id>")
		fmt.Println("remove <job-id>")
		fmt.Println("list")
		fmt.Println("status <job-id>")
		fmt.Println("quit")
		return nil
	case "add":
		if len(parts) < 3 {
			return fmt.Errorf("usage: add <url> <output> [connections]")
		}
		conn := 0
		if len(parts) >= 4 {
			c, err := strconv.Atoi(parts[3])
			if err != nil {
				return fmt.Errorf("invalid connections: %w", err)
			}
			conn = c
		}
		job, err := a.manager.AddJob(parts[1], parts[2], conn)
		if err != nil {
			return err
		}
		fmt.Printf("added job: %s\n", job.ID)
		return nil
	case "start":
		if len(parts) < 2 {
			return fmt.Errorf("usage: start <job-id|all>")
		}
		if parts[1] == "all" {
			return a.manager.StartQueued()
		}
		return a.manager.Start(parts[1])
	case "pause":
		if len(parts) < 2 {
			return fmt.Errorf("usage: pause <job-id>")
		}
		return a.manager.Pause(parts[1])
	case "resume":
		if len(parts) < 2 {
			return fmt.Errorf("usage: resume <job-id>")
		}
		return a.manager.Resume(parts[1])
	case "remove":
		if len(parts) < 2 {
			return fmt.Errorf("usage: remove <job-id>")
		}
		return a.manager.Remove(parts[1])
	case "list":
		a.printJobs()
		return nil
	case "status":
		if len(parts) < 2 {
			return fmt.Errorf("usage: status <job-id>")
		}
		a.watchJobStatus(parts[1])
		return nil
	case "quit", "exit":
		os.Exit(0)
	default:
		return fmt.Errorf("unknown command: %s", parts[0])
	}

	return nil
}

func (a *App) watchJobStatus(id string) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		job := a.findJob(id)
		if job == nil {
			fmt.Printf("job not found: %s\n", id)
			return
		}

		line := formatStatusLine(job)
		fmt.Printf("\r\033[K%s", line)

		if isTerminal(job.Status) || job.Status == downloader.StatusPaused {
			fmt.Print("\n")
			if job.Status == downloader.StatusCompleted {
				fmt.Printf("completed in: %s\n", formatElapsed(job))
			}
			if job.Error != "" {
				fmt.Printf("error: %s\n", job.Error)
			}
			return
		}

		<-ticker.C
	}
}

func (a *App) findJob(id string) *downloader.Job {
	for _, job := range a.manager.List() {
		if job.ID == id {
			return job
		}
	}
	return nil
}

func formatStatusLine(job *downloader.Job) string {
	const width = 30

	percent := 0.0
	if job.TotalSize > 0 {
		percent = (float64(job.Downloaded) / float64(job.TotalSize)) * 100
		if percent > 100 {
			percent = 100
		}
	}

	filled := 0
	if job.TotalSize > 0 {
		filled = int(math.Round((percent / 100) * width))
		if filled > width {
			filled = width
		}
	}

	bar := strings.Repeat("=", filled) + strings.Repeat(" ", width-filled)

	eta := "-"
	if job.ETASeconds > 0 {
		eta = (time.Duration(job.ETASeconds) * time.Second).Truncate(time.Second).String()
	}

	return fmt.Sprintf(
		"[%-30s] %6.2f%% | %s / %s | %s | ETA %s | %s",
		bar,
		percent,
		humanBytes(job.Downloaded),
		humanBytes(job.TotalSize),
		humanSpeed(job.SpeedBytesPerSec),
		eta,
		strings.ToUpper(string(job.Status)),
	)
}

func isTerminal(status downloader.JobStatus) bool {
	return status == downloader.StatusCompleted ||
		status == downloader.StatusFailed ||
		status == downloader.StatusCanceled
}

func humanBytes(n int64) string {
	if n <= 0 {
		return "0 B"
	}
	units := []string{"B", "KB", "MB", "GB", "TB"}
	v := float64(n)
	idx := 0
	for v >= 1024 && idx < len(units)-1 {
		v /= 1024
		idx++
	}
	return fmt.Sprintf("%.2f %s", v, units[idx])
}

func humanSpeed(bps float64) string {
	if bps <= 0 {
		return "0 B/s"
	}
	return fmt.Sprintf("%s/s", humanBytes(int64(bps)))
}

func formatElapsed(job *downloader.Job) string {
	if job == nil || job.UpdatedAt.IsZero() || job.CreatedAt.IsZero() || job.UpdatedAt.Before(job.CreatedAt) {
		return "-"
	}
	d := job.UpdatedAt.Sub(job.CreatedAt).Round(time.Second)
	if d < 0 {
		return "-"
	}
	return d.String()
}

func (a *App) printJobs() {
	jobs := a.manager.List()
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tSTATUS\tDOWNLOADED\tTOTAL\tSPEED\tETA\tOUTPUT\tERROR")
	for _, job := range jobs {
		speed := fmt.Sprintf("%.1f KB/s", job.SpeedBytesPerSec/1024)
		eta := "-"
		if job.ETASeconds > 0 {
			eta = (time.Duration(job.ETASeconds) * time.Second).String()
		}
		_, _ = fmt.Fprintf(
			w,
			"%s\t%s\t%d\t%d\t%s\t%s\t%s\t%s\n",
			job.ID,
			job.Status,
			job.Downloaded,
			job.TotalSize,
			speed,
			eta,
			job.OutputPath,
			job.Error,
		)
	}
	_ = w.Flush()
}
