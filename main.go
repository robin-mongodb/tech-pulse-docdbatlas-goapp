package main

import (
	"bufio"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	if err := loadDotEnv(".env"); err != nil {
		log.Fatalf("failed to load .env: %v", err)
	}

	totalDocs := envInt("TOTAL_DOCS", 100000)
	workers := envInt("WORKERS", 32)
	batchSize := envInt("BATCH_SIZE", 500)

	docdbURI := os.Getenv("DOCDB_URI")
	atlasURI := os.Getenv("ATLAS_URI")
	if docdbURI == "" || atlasURI == "" {
		log.Fatal("DOCDB_URI and ATLAS_URI must be set in .env")
	}

	schemaPath := envStr("SCHEMA_FILE", "config.json")
	schema, err := LoadSchema(schemaPath)
	if err != nil {
		log.Fatalf("failed to load schema from %s: %v", schemaPath, err)
	}
	log.Printf("loaded schema from %s: fields=%d indexes=%d",
		schemaPath, len(schema.Fields), len(schema.Indexes))

	seed := time.Now().UnixNano()

	docdbCfg := BenchmarkConfig{
		Label:          "DocumentDB",
		URI:            docdbURI,
		CAFile:         envStr("DOCDB_CA_FILE", "global-bundle.pem"),
		Database:       envStr("DOCDB_DB", "bench"),
		Collection:     envStr("DOCDB_COLLECTION", "payments_load_test"),
		Workers:        workers,
		TotalDocs:      totalDocs,
		BatchSize:      batchSize,
		ConnectTimeout: 20 * time.Second,
		OpTimeout:      30 * time.Second,
		MaxPoolSize:    uint64(envInt("MAX_POOL_SIZE", 128)),
		DropCollection: envBool("DROP_COLLECTION", true),
		Seed:           seed,
		Schema:         schema,
	}

	atlasCfg := BenchmarkConfig{
		Label:          "Atlas",
		URI:            atlasURI,
		CAFile:         "", // Atlas uses public CAs; no bundle needed
		Database:       envStr("ATLAS_DB", "bench"),
		Collection:     envStr("ATLAS_COLLECTION", "payments_load_test"),
		Workers:        workers,
		TotalDocs:      totalDocs,
		BatchSize:      batchSize,
		ConnectTimeout: 20 * time.Second,
		OpTimeout:      30 * time.Second,
		MaxPoolSize:    uint64(envInt("MAX_POOL_SIZE", 128)),
		DropCollection: envBool("DROP_COLLECTION", true),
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
		val := strings.TrimSpace(line[eq+1:])
		val = strings.Trim(val, `"'`)
		if _, exists := os.LookupEnv(key); !exists {
			os.Setenv(key, val)
		}
	}
	return sc.Err()
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("invalid int for %s=%q: %v", key, v, err)
	}
	return n
}

func envBool(key string, def bool) bool {
	v := strings.ToLower(os.Getenv(key))
	if v == "" {
		return def
	}
	switch v {
	case "1", "true", "yes", "y":
		return true
	case "0", "false", "no", "n":
		return false
	}
	log.Fatalf("invalid bool for %s=%q", key, v)
	return def
}

