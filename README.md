# gTimerWheel

gTimerWheel is a lightweight, high-performance hierarchical timing wheel for Go. It supports both a delay-queue driven scheduler and a ticker-based scheduler for low-latency timer execution and efficient timer management.

## Features

- Hierarchical timing wheel for efficient timer scheduling
- `AfterFunc` API for delayed function execution
- Optional `WithTickerMode()` for ticker-driven scheduling
- Custom clock support via `WithClock()` for deterministic tests or game/server time
- Built-in delay queue scheduler for efficient idle behavior

## Installation

```shell
go get github.com/reoden/gTimerWheel@latest
```

## Usage

```go
package main

import (
    "fmt"
    "time"

    "github.com/reoden/gTimerWheel"
)

func main() {
    timer := gtimerwheel.NewTimerWheel(time.Millisecond, 512)
    timer.Start()
    defer timer.Stop()

    timer.AfterFunc(100*time.Millisecond, func() {
        fmt.Println("task fired")
    })

    time.Sleep(200 * time.Millisecond)
}
```

### Options

- `gtimerwheel.WithClock(clock)` - provide a custom clock function returning milliseconds
- `gtimerwheel.WithTickerMode()` - use ticker-driven scheduling instead of the default delay queue scheduler

## Testing

Run the full test suite with:

```shell
go test ./... -race -v -count=1 -timeout=300s
```

Run benchmark targets:

```shell
go test ./... -run='^$' -bench 'BenchmarkAddAtScale|BenchmarkConcurrentAddCancel|BenchmarkBulkCancel|BenchmarkAddCancel' -benchmem -count=1 -timeout=120s
```

## GitHub Actions

A GitHub Actions workflow is included at `.github/workflows/go.yml` to:

- checkout the repository
- set up Go 1.25
- download module dependencies
- run `gofmt`
- run unit tests
- execute selected benchmark commands

## License

This project is licensed under the MIT License.
