package main

import (
	"bufio"
	"context"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	schemaFile = "config.json"
	docdbCA    = "global-bundle.pem"
)

var requiredEnv = []string{
	"TOTAL_DOCS", "WORKERS", "BATCH_SIZE", "MAX_POOL_SIZE", "DROP_COLLECTION",
	"DOCDB_URI", "DOCDB_DB", "DOCDB_COLLECTION", "DOCDB_INSTANCE_CLASS",
	"ATLAS_URI", "ATLAS_DB", "ATLAS_COLLECTION",
}

func main() {
	if err := loadDotEnv(".env"); err != nil {
		log.Fatalf("failed to load .env: %v", err)
	}
	requireEnv(requiredEnv)

	totalDocs := mustInt("TOTAL_DOCS")
	workers := mustInt("WORKERS")
	batchSize := mustInt("BATCH_SIZE")

	schema, err := LoadSchema(schemaFile)
	if err != nil {
		log.Fatalf("failed to load schema from %s: %v", schemaFile, err)
	}
	log.Printf("loaded schema from %s: fields=%d indexes=%d",
		schemaFile, len(schema.Fields), len(schema.Indexes))

	docdbSpec := LookupDocDBSpec(os.Getenv("DOCDB_INSTANCE_CLASS"))
	if docdbSpec.VCPUPerNode == 0 {
		log.Fatalf("DOCDB_INSTANCE_CLASS=%q not in lookup table (see specs.go). %s",
			os.Getenv("DOCDB_INSTANCE_CLASS"), docdbSpec.Note)
	}
	PrintHostSpec(docdbSpec)

	atlasSpec := fetchAtlasSpec(os.Getenv("ATLAS_URI"))
	PrintHostSpec(atlasSpec)

	seed := time.Now().UnixNano()

	docdbCfg := BenchmarkConfig{
		Label:          "DocumentDB",
		URI:            os.Getenv("DOCDB_URI"),
		CAFile:         docdbCA,
		Database:       os.Getenv("DOCDB_DB"),
		Collection:     os.Getenv("DOCDB_COLLECTION"),
		Workers:        workers,
		TotalDocs:      totalDocs,
		BatchSize:      batchSize,
		ConnectTimeout: 20 * time.Second,
		OpTimeout:      30 * time.Second,
		MaxPoolSize:    uint64(mustInt("MAX_POOL_SIZE")),
		DropCollection: mustBool("DROP_COLLECTION"),
		Seed:           seed,
		Schema:         schema,
	}

	atlasCfg := BenchmarkConfig{
		Label:          "Atlas",
		URI:            os.Getenv("ATLAS_URI"),
		CAFile:         "", // Atlas uses public CAs; no bundle needed
		Database:       os.Getenv("ATLAS_DB"),
		Collection:     os.Getenv("ATLAS_COLLECTION"),
		Workers:        workers,
		TotalDocs:      totalDocs,
		BatchSize:      batchSize,
		ConnectTimeout: 20 * time.Second,
		OpTimeout:      30 * time.Second,
		MaxPoolSize:    uint64(mustInt("MAX_POOL_SIZE")),
		DropCollection: mustBool("DROP_COLLECTION"),
		Seed:           seed,
		Schema:         schema,
	}

	log.Printf("running DocumentDB benchmark: docs=%d workers=%d batch=%d", totalDocs, workers, batchSize)
	docdbSum, err := RunBenchmark(docdbCfg)
	if err != nil {
		log.Fatalf("DocumentDB benchmark failed: %v", err)
	}
	printSummary(docdbSum)

	log.Printf("running Atlas benchmark: docs=%d workers=%d batch=%d", totalDocs, workers, batchSize)
	atlasSum, err := RunBenchmark(atlasCfg)
	if err != nil {
		log.Fatalf("Atlas benchmark failed: %v", err)
	}
	printSummary(atlasSum)

	if err := postResult(docdbSum, docdbSpec); err != nil {
		log.Printf("failed to post DocumentDB result: %v", err)
	} else {
		log.Printf("posted DocumentDB result")
	}
	if err := postResult(atlasSum, atlasSpec); err != nil {
		log.Printf("failed to post Atlas result: %v", err)
	} else {
		log.Printf("posted Atlas result")
	}
}

func fetchAtlasSpec(uri string) HostSpec {
	client, err := connect(uri, "", 20*time.Second, 4)
	if err != nil {
		return HostSpec{Label: "Atlas", Source: "hostInfo", Note: "connect for hostInfo failed: " + err.Error()}
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Disconnect(ctx)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return FetchAtlasSpec(ctx, client)
}

// ponytail: minimal .env loader — no expansion, no quoting rules beyond trim
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			log.Printf("no .env file found at %s, using process environment only", path)
			return nil
		}
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			continue
		}
		key := strings.TrimSpace(line[:eq])
		val := line[eq+1:]
		if hash := strings.Index(val, " #"); hash >= 0 {
			val = val[:hash]
		}
		val = strings.TrimSpace(val)
		val = strings.Trim(val, `"'`)
		if _, exists := os.LookupEnv(key); !exists {
			os.Setenv(key, val)
		}
	}
	return sc.Err()
}

func requireEnv(keys []string) {
	var missing []string
	for _, k := range keys {
		if os.Getenv(k) == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		log.Fatalf("missing required .env keys: %s", strings.Join(missing, ", "))
	}
}

func mustInt(key string) int {
	v := os.Getenv(key)
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("invalid int for %s=%q: %v", key, v, err)
	}
	return n
}

func mustBool(key string) bool {
	switch strings.ToLower(os.Getenv(key)) {
	case "1", "true", "yes", "y":
		return true
	case "0", "false", "no", "n":
		return false
	}
	log.Fatalf("invalid bool for %s=%q", key, os.Getenv(key))
	return false
}

