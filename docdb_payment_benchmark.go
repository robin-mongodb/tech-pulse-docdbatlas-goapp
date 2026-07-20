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
    "sync/atomic"
    "time"

    "go.mongodb.org/mongo-driver/mongo"
    "go.mongodb.org/mongo-driver/mongo/options"
)

type Party struct {
    Name        string `bson:"name"`
    AccountIBAN string `bson:"account_iban"`
    AccountID   string `bson:"account_id"`
    BankCode    string `bson:"bank_code"`
    Country     string `bson:"country"`
}

type Routing struct {
    Scheme       string `bson:"scheme"`
    ServiceLevel string `bson:"service_level"`
    LocalClearing string `bson:"local_clearing"`
    Priority     string `bson:"priority"`
}

type Compliance struct {
    ScreeningStatus string `bson:"screening_status"`
    SanctionsHit    bool   `bson:"sanctions_hit"`
    AmlRiskScore    int    `bson:"aml_risk_score"`
    KycLevel        string `bson:"kyc_level"`
}

type PaymentMessage struct {
    ID                    string     `bson:"_id"`
    MessageID             string     `bson:"message_id"`
    PaymentID             string     `bson:"payment_id"`
    InstructionID         string     `bson:"instruction_id"`
    EndToEndID            string     `bson:"end_to_end_id"`
    TxnRef                string     `bson:"txn_ref"`
    PaymentType           string     `bson:"payment_type"`
    Channel               string     `bson:"channel"`
    Direction             string     `bson:"direction"`
    Status                string     `bson:"status"`
    Scheme                string     `bson:"scheme"`
    Currency              string     `bson:"currency"`
    Amount                float64    `bson:"amount"`
    FeeAmount             float64    `bson:"fee_amount"`
    ExchangeRate          float64    `bson:"exchange_rate"`
    ValueDate             time.Time  `bson:"value_date"`
    BookingDate           time.Time  `bson:"booking_date"`
    CreatedAt             time.Time  `bson:"created_at"`
    UpdatedAt             time.Time  `bson:"updated_at"`
    Debtor                Party      `bson:"debtor"`
    Creditor              Party      `bson:"creditor"`
    DebtorAgentBIC        string     `bson:"debtor_agent_bic"`
    CreditorAgentBIC      string     `bson:"creditor_agent_bic"`
    DebtorCountry         string     `bson:"debtor_country"`
    CreditorCountry       string     `bson:"creditor_country"`
    RemittanceInfo        string     `bson:"remittance_info"`
    PurposeCode           string     `bson:"purpose_code"`
    CategoryPurpose       string     `bson:"category_purpose"`
    SettlementMethod      string     `bson:"settlement_method"`
    SettlementAccount     string     `bson:"settlement_account"`
    ReconciliationKey     string     `bson:"reconciliation_key"`
    BatchID               string     `bson:"batch_id"`
    SequenceInBatch       int        `bson:"sequence_in_batch"`
    RetryCount            int        `bson:"retry_count"`
    DuplicateCheckKey     string     `bson:"duplicate_check_key"`
    Routing               Routing    `bson:"routing"`
    Compliance            Compliance `bson:"compliance"`
    IsHighValue           bool       `bson:"is_high_value"`
    IsInternational       bool       `bson:"is_international"`
    ProcessingNode        string     `bson:"processing_node"`
    SourceSystem          string     `bson:"source_system"`
    TenantID              string     `bson:"tenant_id"`
}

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
}

func RunBenchmark(cfg BenchmarkConfig) (summary, error) {
    if cfg.Workers <= 0 || cfg.TotalDocs <= 0 || cfg.BatchSize <= 0 {
        return summary{}, fmt.Errorf("workers, docs, and batch must all be > 0")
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

    results, totalElapsed := runBenchmark(coll, cfg.Workers, cfg.TotalDocs, cfg.BatchSize, cfg.OpTimeout, cfg.Seed, cfg.Label)
    s := summarize(results, cfg.Workers, cfg.TotalDocs, cfg.BatchSize, totalElapsed)
    s.Label = cfg.Label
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

func runBenchmark(coll *mongo.Collection, workers, totalDocs, batchSize int, opTimeout time.Duration, seed int64, label string) ([]batchResult, time.Duration) {
    jobs := make(chan batchJob, workers*2)
    resultsCh := make(chan batchResult, workers*4)

    var idCounter int64
    var wg sync.WaitGroup

    startWall := time.Now()

    for w := 0; w < workers; w++ {
        wg.Add(1)
        go func(workerID int) {
            defer wg.Done()
            r := rand.New(rand.NewSource(seed + int64(workerID)*7919))
            for job := range jobs {
                batchID := fmt.Sprintf("BATCH-%06d", job.start/int64(batchSize))
                for i := 0; i < job.count; i++ {
                    seq := atomic.AddInt64(&idCounter, 1)
                    doc := makePaymentMessage(r, seq, batchID, i+1)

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
            fmt.Printf("[%s progress] inserted=%d latest_insert_latency=%s elapsed=%s\n", label, nextReport, res.latency.Round(time.Millisecond), time.Since(startWall).Round(time.Millisecond))
            nextReport += 1000
        }
    }

    return results, time.Since(startWall)
}

func makePaymentMessage(r *rand.Rand, seq int64, batchID string, seqInBatch int) PaymentMessage {
    currencies := []string{"GBP", "EUR", "USD"}
    channels := []string{"API", "MOBILE", "ONLINE_BANKING", "FILE_GATEWAY"}
    statuses := []string{"RECEIVED", "VALIDATED", "ROUTED"}
    schemes := []string{"FPS", "SEPA_CT", "SWIFT_MT103"}
    priorities := []string{"NORMAL", "HIGH", "URGENT"}
    purposes := []string{"SALA", "SUPP", "TAXS", "GDSV", "CASH"}
    systems := []string{"payments-hub", "mobile-banking", "erp-adapter", "partner-gateway"}
    tenants := []string{"tenant-uk-retail", "tenant-eu-corp", "tenant-global-treasury"}
    countries := []string{"GB", "DE", "FR", "NL", "US", "ES", "IE"}
    nodes := []string{"node-a", "node-b", "node-c", "node-d"}
    paymentTypes := []string{"CREDIT_TRANSFER", "CUSTOMER_PAYMENT", "TREASURY_PAYMENT"}
    settlementMethods := []string{"CLRG", "INDA", "INGA"}
    serviceLevels := []string{"SEPA", "URGP", "NURG"}
    localClearings := []string{"FPS", "STEP2", "TARGET2", "CHAPS"}
    kycLevels := []string{"standard", "enhanced", "simplified"}

    amount := math.Round((10+r.Float64()*20000)*100) / 100
    isInternational := r.Intn(100) < 35
    isHighValue := amount >= 10000
    created := time.Now().UTC().Add(time.Duration(-r.Intn(3600)) * time.Second)
    valueDate := created.Add(time.Duration(r.Intn(180)) * time.Second)

    debtorCountry := countries[r.Intn(len(countries))]
    creditorCountry := countries[r.Intn(len(countries))]
    if !isInternational {
        creditorCountry = debtorCountry
    }

    scheme := schemes[r.Intn(len(schemes))]
    priority := priorities[r.Intn(len(priorities))]

    return PaymentMessage{
        ID:                fmt.Sprintf("pm_%d", seq),
        MessageID:         fmt.Sprintf("MSG-%012d", seq),
        PaymentID:         fmt.Sprintf("PMT-%012d", seq),
        InstructionID:     fmt.Sprintf("INS-%012d", seq),
        EndToEndID:        fmt.Sprintf("E2E-%012d", seq),
        TxnRef:            fmt.Sprintf("TXN-%012d", seq),
        PaymentType:       paymentTypes[r.Intn(len(paymentTypes))],
        Channel:           channels[r.Intn(len(channels))],
        Direction:         "OUTBOUND",
        Status:            statuses[r.Intn(len(statuses))],
        Scheme:            scheme,
        Currency:          currencies[r.Intn(len(currencies))],
        Amount:            amount,
        FeeAmount:         math.Round(r.Float64()*15*100) / 100,
        ExchangeRate:      math.Round((0.8+r.Float64()*0.4)*1000000) / 1000000,
        ValueDate:         valueDate,
        BookingDate:       valueDate,
        CreatedAt:         created,
        UpdatedAt:         created,
        Debtor: Party{
            Name:        fmt.Sprintf("Debtor %06d", seq),
            AccountIBAN: fmt.Sprintf("GB29NWBK601613319%04d", seq%10000),
            AccountID:   fmt.Sprintf("DBT%010d", seq),
            BankCode:    fmt.Sprintf("D%05d", seq%100000),
            Country:     debtorCountry,
        },
        Creditor: Party{
            Name:        fmt.Sprintf("Creditor %06d", seq),
            AccountIBAN: fmt.Sprintf("DE8937040044053201%04d", seq%10000),
            AccountID:   fmt.Sprintf("CDT%010d", seq),
            BankCode:    fmt.Sprintf("C%05d", (seq*7)%100000),
            Country:     creditorCountry,
        },
        DebtorAgentBIC:    fmt.Sprintf("DEBTGB2L%03d", seq%1000),
        CreditorAgentBIC:  fmt.Sprintf("CREDDEFF%03d", (seq*3)%1000),
        DebtorCountry:     debtorCountry,
        CreditorCountry:   creditorCountry,
        RemittanceInfo:    fmt.Sprintf("Invoice settlement %06d", seq),
        PurposeCode:       purposes[r.Intn(len(purposes))],
        CategoryPurpose:   "CASH",
        SettlementMethod:  settlementMethods[r.Intn(len(settlementMethods))],
        SettlementAccount: fmt.Sprintf("STL%012d", seq%1000000),
        ReconciliationKey: fmt.Sprintf("RECON-%08d", seq%100000000),
        BatchID:           batchID,
        SequenceInBatch:   seqInBatch,
        RetryCount:        0,
        DuplicateCheckKey: fmt.Sprintf("%s|%.2f|%s", fmt.Sprintf("E2E-%012d", seq), amount, created.Format("20060102")),
        Routing: Routing{
            Scheme:        scheme,
            ServiceLevel:  serviceLevels[r.Intn(len(serviceLevels))],
            LocalClearing: localClearings[r.Intn(len(localClearings))],
            Priority:      priority,
        },
        Compliance: Compliance{
            ScreeningStatus: "CLEAR",
            SanctionsHit:    false,
            AmlRiskScore:    r.Intn(100),
            KycLevel:        kycLevels[r.Intn(len(kycLevels))],
        },
        IsHighValue:     isHighValue,
        IsInternational: isInternational,
        ProcessingNode:  nodes[r.Intn(len(nodes))],
        SourceSystem:    systems[r.Intn(len(systems))],
        TenantID:        tenants[r.Intn(len(tenants))],
    }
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
    fmt.Printf("Total insert operations   : %d\n", s.TotalOperations)
    fmt.Printf("Elapsed                   : %s\n", s.Elapsed)
    fmt.Printf("Throughput docs/sec       : %.2f\n", s.DocsPerSecond)
    fmt.Printf("Avg insert latency ms     : %.2f\n", s.AvgInsertLatencyMs)
    fmt.Printf("Min insert latency ms     : %.2f\n", s.MinInsertLatencyMs)
    fmt.Printf("P50 insert latency ms     : %.2f\n", s.P50InsertLatencyMs)
    fmt.Printf("P95 insert latency ms     : %.2f\n", s.P95InsertLatencyMs)
    fmt.Printf("P99 insert latency ms     : %.2f\n", s.P99InsertLatencyMs)
    fmt.Printf("Max insert latency ms     : %.2f\n", s.MaxInsertLatencyMs)
    fmt.Println(strings.Repeat("=", 72))
}

func isNamespaceNotFound(err error) bool {
    if err == nil {
        return false
    }
    return strings.Contains(err.Error(), "NamespaceNotFound")
}
