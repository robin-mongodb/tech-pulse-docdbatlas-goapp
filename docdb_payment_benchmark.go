package main

import (
    "context"
    "crypto/tls"
    "crypto/x509"
    "fmt"
    "log"
    "math"
    "math/rand"
    "os"
    "sort"
    "strings"
    "sync"
    "time"

    "go.mongodb.org/mongo-driver/bson"
    "go.mongodb.org/mongo-driver/mongo"
    "go.mongodb.org/mongo-driver/mongo/options"
)

type batchJob struct {
    start int64
    count int
}

type batchResult struct {
    docs    int
    latency time.Duration
    err     error
}

type summary struct {
    Label              string
    TotalDocs          int
    TotalOperations    int
    Workers            int
    JobChunkSize       int
    IndexCount         int
    SuccessfulDocs     int64
    FailedDocs         int64
    Elapsed            time.Duration
    DocsPerSecond      float64
    AvgInsertLatencyMs float64
    MinInsertLatencyMs float64
    P50InsertLatencyMs float64
    P95InsertLatencyMs float64
    P99InsertLatencyMs float64
    MaxInsertLatencyMs float64
    AvgObjSizeBytes    float64
    StorageSizeBytes   int64
    CollDocCount       int64
}

type BenchmarkConfig struct {
    Label          string
    URI            string
    CAFile         string
    Database       string
    Collection     string
    Workers        int
    TotalDocs      int
    BatchSize      int
    ConnectTimeout time.Duration
    OpTimeout      time.Duration
    MaxPoolSize    uint64
    DropCollection bool
    Seed           int64
    Schema         *Schema
}

func RunBenchmark(cfg BenchmarkConfig) (summary, error) {
    if cfg.Workers <= 0 || cfg.TotalDocs <= 0 || cfg.BatchSize <= 0 {
        return summary{}, fmt.Errorf("workers, docs, and batch must all be > 0")
    }
    if cfg.Schema == nil {
        return summary{}, fmt.Errorf("schema is required")
    }

    client, err := connect(cfg.URI, cfg.CAFile, cfg.ConnectTimeout, cfg.MaxPoolSize)
    if err != nil {
        return summary{}, fmt.Errorf("connect failed: %w", err)
    }
    defer func() {
        ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
        defer cancel()
        _ = client.Disconnect(ctx)
    }()

    coll := client.Database(cfg.Database).Collection(cfg.Collection)

    if cfg.DropCollection {
        ctx, cancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
        err := coll.Drop(ctx)
        cancel()
        if err != nil && !isNamespaceNotFound(err) {
            return summary{}, fmt.Errorf("drop collection failed: %w", err)
        }
        log.Printf("[%s] dropped collection %s.%s", cfg.Label, cfg.Database, cfg.Collection)
    }

    if len(cfg.Schema.Indexes) > 0 {
        models := make([]mongo.IndexModel, len(cfg.Schema.Indexes))
        for i, keys := range cfg.Schema.Indexes {
            models[i] = mongo.IndexModel{Keys: keys}
        }
        ctx, cancel := context.WithTimeout(context.Background(), 2*cfg.OpTimeout)
        names, err := coll.Indexes().CreateMany(ctx, models)
        cancel()
        if err != nil {
            return summary{}, fmt.Errorf("create indexes failed: %w", err)
        }
        log.Printf("[%s] created %d index(es): %v", cfg.Label, len(names), names)
    }

    results, totalElapsed := runBenchmark(coll, cfg.Workers, cfg.TotalDocs, cfg.BatchSize, cfg.OpTimeout, cfg.Seed, cfg.Label, cfg.Schema)
    s := summarize(results, cfg.Workers, cfg.TotalDocs, cfg.BatchSize, totalElapsed)
    s.Label = cfg.Label
    s.IndexCount = len(cfg.Schema.Indexes)

    statsCtx, statsCancel := context.WithTimeout(context.Background(), cfg.OpTimeout)
    var stats struct {
        AvgObjSize  float64 `bson:"avgObjSize"`
        StorageSize int64   `bson:"storageSize"`
        Count       int64   `bson:"count"`
    }
    if err := client.Database(cfg.Database).RunCommand(statsCtx, bson.D{{Key: "collStats", Value: cfg.Collection}}).Decode(&stats); err != nil {
        log.Printf("[%s] collStats failed: %v", cfg.Label, err)
    } else {
        s.AvgObjSizeBytes = stats.AvgObjSize
        s.StorageSizeBytes = stats.StorageSize
        s.CollDocCount = stats.Count
    }
    statsCancel()

    return s, nil
}

func connect(uri, caFile string, timeout time.Duration, maxPoolSize uint64) (*mongo.Client, error) {
    opts := options.Client().ApplyURI(uri).
        SetMaxPoolSize(maxPoolSize).
        SetAppName("docdb-go-payment-benchmark")

    if caFile != "" {
        pem, err := os.ReadFile(caFile)
        if err != nil {
            return nil, fmt.Errorf("read CA bundle: %w", err)
        }

        pool := x509.NewCertPool()
        if !pool.AppendCertsFromPEM(pem) {
            return nil, fmt.Errorf("failed to parse certificates from CA bundle")
        }

        tlsConfig := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
        opts.SetTLSConfig(tlsConfig)
    }

    ctx, cancel := context.WithTimeout(context.Background(), timeout)
    defer cancel()

    client, err := mongo.Connect(ctx, opts)
    if err != nil {
        return nil, err
    }
    if err := client.Ping(ctx, nil); err != nil {
        _ = client.Disconnect(context.Background())
        return nil, err
    }
    return client, nil
}

func runBenchmark(coll *mongo.Collection, workers, totalDocs, batchSize int, opTimeout time.Duration, seed int64, label string, schema *Schema) ([]batchResult, time.Duration) {
    jobs := make(chan batchJob, workers*2)
    resultsCh := make(chan batchResult, workers*4)

    var wg sync.WaitGroup

    startWall := time.Now()

    for w := 0; w < workers; w++ {
        wg.Add(1)
        go func(workerID int) {
            defer wg.Done()
            r := rand.New(rand.NewSource(seed + int64(workerID)*7919))
            for job := range jobs {
                for i := 0; i < job.count; i++ {
                    doc := schema.Document(r)

                    ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
                    t0 := time.Now()
                    _, err := coll.InsertOne(ctx, doc)
                    latency := time.Since(t0)
                    cancel()

                    resultsCh <- batchResult{docs: 1, latency: latency, err: err}
                }
            }
        }(w)
    }

    go func() {
        for start := 0; start < totalDocs; start += batchSize {
            count := batchSize
            remaining := totalDocs - start
            if remaining < batchSize {
                count = remaining
            }
            jobs <- batchJob{start: int64(start), count: count}
        }
        close(jobs)
    }()

    go func() {
        wg.Wait()
        close(resultsCh)
    }()

    results := make([]batchResult, 0, totalDocs)
    var successDocs int64
    nextReport := int64(1000)
    for res := range resultsCh {
        results = append(results, res)
        if res.err != nil {
            log.Printf("insert failed latency=%s err=%v", res.latency, res.err)
            continue
        }

        successDocs += int64(res.docs)
        for successDocs >= nextReport {
            fmt.Printf("[%s progress] inserted=%d elapsed=%s\n", label, nextReport, time.Since(startWall).Round(time.Millisecond))
            nextReport += 1000
        }
    }

    return results, time.Since(startWall)
}

func summarize(results []batchResult, workers, totalDocs, batchSize int, elapsed time.Duration) summary {
    latencies := make([]float64, 0, len(results))

    var successDocs int64
    var failedDocs int64
    var totalLatencyMs float64
    minMs := math.MaxFloat64
    maxMs := 0.0

    for _, res := range results {
        if res.err != nil {
            failedDocs += int64(res.docs)
            continue
        }
        successDocs += int64(res.docs)
        ms := float64(res.latency.Microseconds()) / 1000.0
        latencies = append(latencies, ms)
        totalLatencyMs += ms
        if ms < minMs {
            minMs = ms
        }
        if ms > maxMs {
            maxMs = ms
        }
    }

    sort.Float64s(latencies)

    if len(latencies) == 0 {
        minMs = 0
    }

    docsPerSecond := 0.0
    if elapsed > 0 {
        docsPerSecond = float64(successDocs) / elapsed.Seconds()
    }

    avgInsert := 0.0
    if len(latencies) > 0 {
        avgInsert = totalLatencyMs / float64(len(latencies))
    }

    return summary{
        TotalDocs:          totalDocs,
        TotalOperations:    len(results),
        Workers:            workers,
        JobChunkSize:       batchSize,
        SuccessfulDocs:     successDocs,
        FailedDocs:         failedDocs,
        Elapsed:            elapsed,
        DocsPerSecond:      docsPerSecond,
        AvgInsertLatencyMs: avgInsert,
        MinInsertLatencyMs: minMs,
        P50InsertLatencyMs: percentile(latencies, 50),
        P95InsertLatencyMs: percentile(latencies, 95),
        P99InsertLatencyMs: percentile(latencies, 99),
        MaxInsertLatencyMs: maxMs,
    }
}

func percentile(sorted []float64, p float64) float64 {
    if len(sorted) == 0 {
        return 0
    }
    if len(sorted) == 1 {
        return sorted[0]
    }
    rank := (p / 100.0) * float64(len(sorted)-1)
    lo := int(math.Floor(rank))
    hi := int(math.Ceil(rank))
    if lo == hi {
        return sorted[lo]
    }
    w := rank - float64(lo)
    return sorted[lo]*(1-w) + sorted[hi]*w
}

func printSummary(s summary) {
    fmt.Println(strings.Repeat("=", 72))
    if s.Label != "" {
        fmt.Printf("Payment Insert Benchmark — %s\n", s.Label)
    } else {
        fmt.Println("Payment Insert Benchmark")
    }
    fmt.Println(strings.Repeat("=", 72))
    fmt.Printf("Total docs requested      : %d\n", s.TotalDocs)
    fmt.Printf("Successful docs inserted  : %d\n", s.SuccessfulDocs)
    fmt.Printf("Failed docs               : %d\n", s.FailedDocs)
    fmt.Printf("Workers                   : %d\n", s.Workers)
    fmt.Printf("Job chunk size            : %d\n", s.JobChunkSize)
    fmt.Printf("Indexes created           : %d\n", s.IndexCount)
    fmt.Printf("Total insert operations   : %d\n", s.TotalOperations)
    fmt.Printf("Elapsed                   : %s\n", s.Elapsed)
    fmt.Printf("Throughput docs/sec       : %.2f\n", s.DocsPerSecond)
    fmt.Printf("Avg insert latency ms     : %.2f\n", s.AvgInsertLatencyMs)
    fmt.Printf("Min insert latency ms     : %.2f\n", s.MinInsertLatencyMs)
    fmt.Printf("P50 insert latency ms     : %.2f\n", s.P50InsertLatencyMs)
    fmt.Printf("P95 insert latency ms     : %.2f\n", s.P95InsertLatencyMs)
    fmt.Printf("P99 insert latency ms     : %.2f\n", s.P99InsertLatencyMs)
    fmt.Printf("Max insert latency ms     : %.2f\n", s.MaxInsertLatencyMs)
    fmt.Printf("Avg document size (bytes) : %.2f\n", s.AvgObjSizeBytes)
    fmt.Printf("Storage size (bytes)      : %d\n", s.StorageSizeBytes)
    fmt.Printf("Collection doc count      : %d\n", s.CollDocCount)
    fmt.Println(strings.Repeat("=", 72))
}

func isNamespaceNotFound(err error) bool {
    if err == nil {
        return false
    }
    return strings.Contains(err.Error(), "NamespaceNotFound")
}
