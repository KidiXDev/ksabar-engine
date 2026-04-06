# ksabar-engine

CLI-based HTTP/HTTPS download engine in Go.

## Features

- HTTP/HTTPS file download
- Pause / resume
- Multipart range download when server supports byte ranges
- Graceful fallback to single-connection download when range is not supported
- Bounded retry with backoff for transient network/server failures
- HTTP client hardening (dial/TLS/header/idle/request timeouts)
- Queue manager with configurable max concurrent jobs
- Multiple jobs managed by a central manager
- Progress fields per job (downloaded bytes, total bytes, speed, ETA)
- Persistent JSON job state (`.ksabar/state.json`) to restore unfinished jobs across restarts
- Structured JSON operational logs and runtime metrics command

## Run

```bash
go run .
```

## CLI commands

- `add <url> <output> [connections]`
- `start <job-id|all>`
- `pause <job-id>`
- `resume <job-id>`
- `remove <job-id>`
- `status <job-id>`
- `metrics`
- `list`
- `help`
- `quit`

## Test

```bash
go test ./...
```
