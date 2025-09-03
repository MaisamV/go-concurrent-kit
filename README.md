# go-concurrent-utils

A production-ready Go library for concurrent utilities: thread-safe channels, worker pools, and keyed worker registries with automatic cleanup.

## Features
- **AtomicChannel**: Thread-safe, panic-safe, generic channel wrapper
- **Worker**: Goroutine pool for processing items from a channel
- **WorkerPool**: Keyed registry of workers with automatic idle cleanup
- **Configurable**: Buffer size, idle timeout, and cleanup cycle
- **Extensive tests and benchmarks**

## Installation
```sh
go get github.com/MaisamV/go-concurrent-kit
```

## Usage

### AtomicChannel
```go
ch, err := channel.NewAtomicChannel[int](10)
if err != nil {
    log.Fatal(err)
}
ch.Write(42)
value, ok := ch.Read()
fmt.Println(value, ok)
```

### Worker
```go
w, err := worker.NewWorker[int](10, 2, func(val int) {
    fmt.Println(val)
})
if err != nil {
    log.Fatal(err)
}
w.Start()
w.Write(42)
w.CloseAndWait()
```

### WorkerPool
```go
wp, err := pool.NewWorkerPool[string, int](10, time.Second, time.Second, func(key string, val int) {
    fmt.Println(key, val)
})
if err != nil {
    log.Fatal(err)
}
wp.Write("foo", 42)
```

## Configuration
- **Buffer Size**: Channel buffer for each worker
- **Idle Time**: Duration after which a worker is considered idle
- **Cleanup Cycle**: How often to check for idle workers

## Contributing
1. Fork the repo
2. Create a feature branch
3. Add tests for your feature or bugfix
4. Open a pull request

## License
MIT 