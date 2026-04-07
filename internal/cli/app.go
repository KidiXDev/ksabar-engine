package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/kidixdev/ksabar-engine/internal/downloader"
	"github.com/kidixdev/ksabar-engine/internal/store"
)

var errQuitRequested = errors.New("quit requested")

type App struct {
	manager       *downloader.Manager
	shutdownGrace time.Duration
}

func NewApp() (*App, error) {
	cfg := downloader.DefaultConfig()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	statePath := filepath.Join(".ksabar", "state.json")
	stateStore := store.NewJSONStore(statePath)

	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   16,
		DisableCompression:    true,
	}
	httpClient := &http.Client{
		Timeout:   6 * time.Hour,
		Transport: transport,
	}

	runner := downloader.NewHTTPDownloader(httpClient, cfg.ChunkSize, cfg.Connections)
	runner.ApplyConfig(cfg)
	mgr, err := downloader.NewManager(cfg, stateStore, runner)
	if err != nil {
		return nil, err
	}
	mgr.SetLogger(logger)

	return &App{
		manager:       mgr,
		shutdownGrace: cfg.ShutdownGrace,
	}, nil
}

func (a *App) Run(ctx context.Context) error {
	fmt.Println("ksabar-engine CLI")
	fmt.Println("Commands: add <url> <output> [connections], start <id|all>, pause <id>, resume <id>, remove <id>, list, status <job-id>, metrics, help, quit")

	lines := make(chan string)
	readErr := make(chan error, 1)
	go readInput(lines, readErr)

	fmt.Print("> ")
	for {
		select {
		case <-ctx.Done():
			return a.shutdown()
		case err := <-readErr:
			if err != nil {
				return a.shutdown()
			}
			return a.shutdown()
		case line, ok := <-lines:
			if !ok {
				return a.shutdown()
			}
			line = strings.TrimSpace(line)
			if line == "" {
				fmt.Print("> ")
				continue
			}
			if err := a.handle(line); err != nil {
				if errors.Is(err, errQuitRequested) {
					return a.shutdown()
				}
				fmt.Printf("error: %v\n", err)
			}
			fmt.Print("> ")
		}
	}
}

func readInput(lines chan<- string, readErr chan<- error) {
	defer close(lines)
	reader := bufio.NewScanner(os.Stdin)
	reader.Buffer(make([]byte, 0, 64*1024), 1*1024*1024)

	for reader.Scan() {
		lines <- reader.Text()
	}
	readErr <- reader.Err()
	close(readErr)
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
		fmt.Println("metrics")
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
	case "metrics":
		a.printMetrics()
		return nil
	case "quit", "exit":
		return errQuitRequested
	default:
		return fmt.Errorf("unknown command: %s", parts[0])
	}
}

func (a *App) shutdown() error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.shutdownGrace)
	defer cancel()
	return a.manager.Shutdown(shutdownCtx)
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

func (a *App) printMetrics() {
	m := a.manager.Metrics()
	fmt.Printf("jobs: total=%d queued=%d active=%d completed=%d failed=%d\n", m.TotalJobs, m.QueuedJobs, m.ActiveJobs, m.CompletedJobs, m.FailedJobs)
	fmt.Printf("transfer: downloaded=%s retries=%d\n", humanBytes(m.DownloadedBytes), m.RetriedRequests)
	if m.LastPersistErr != "" {
		fmt.Printf("persistence_error: %s\n", m.LastPersistErr)
	}
}
