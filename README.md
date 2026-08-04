# tech-pulse-docdbatlas-goapp

Go benchmark that inserts synthetic documents into **Amazon DocumentDB** and
**MongoDB Atlas** back-to-back, using the same schema against both. Captures
per-insert latency (avg / p50 / p95 / p99 / max) and throughput, then POSTs
each summary to a central results endpoint.

## Prerequisites on the EC2 host

- Network reach to your DocDB cluster
- Network reach to your Atlas cluster
- A DocumentDB user with `readWrite` on the target DB
- An Atlas user with `readWrite` on the target DB (and `clusterMonitor` if you
  want the Atlas host spec to be picked up automatically)
- The DocumentDB CA bundle `global-bundle.pem`

## First-time setup

```bash
# 1. Clone
git clone https://github.com/robin-mongodb/tech-pulse-docdbatlas-goapp.git
cd tech-pulse-docdbatlas-goapp

# 2. Move the CA bundle into the repo folder
# AWS usually leaves it in /home/ec2-user/ or /root/ after download.
# The Go script looks for it in the current working directory.
mv ~/global-bundle.pem .

# 3. Fetch Go deps
go mod tidy

# 4. Create .env from the template and fill in the REQUIRED section
cp .env.example .env
vi .env
```

`.env` REQUIRED keys — the script refuses to start without them:

| Key                    | Example                                                                                                                                   |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `SA_NAME`              | `robin`                                                                                                                                   |
| `DOCDB_URI`            | `mongodb://user:pass@your-cluster.docdb.amazonaws.com:27017/?tls=true&replicaSet=rs0&readPreference=secondaryPreferred&retryWrites=false` |
| `ATLAS_URI`            | `mongodb+srv://user:pass@your-cluster.mongodb.net/?retryWrites=true&w=majority`                                                           |
| `DOCDB_INSTANCE_CLASS` | `db.r6g.large` (must exist in `specs.go` lookup)                                                                                          |

Everything else has sensible defaults in `.env.example` — change if needed.

## Run

```bash
go run .
```

Order of operations:

1. Loads `.env` and validates every required key
2. Reads `config.json`, validates the schema, and reports the shape
3. Prints host specs for both clusters
4. Runs DocumentDB benchmark (drops collection → creates indexes → inserts)
5. Runs the same against Atlas
6. Reads `collStats` on each collection and includes `avgObjSize`,
   `storageSize`, and `count` in the summary

Progress prints every 1000 successful inserts. Final summary prints latency
percentiles, throughput, and index count.

## Changing what gets benchmarked

**Volume / concurrency** — edit `.env`:

```
TOTAL_DOCS=1000000   # more documents
WORKERS=64           # more concurrent goroutines
BATCH_SIZE=1000      # documents assigned per worker job
```

**Document shape and indexes** — edit `config.json`. See
`config.schema-guide.json` for the full grammar. Quick example:

```json
{
  "fields": {
    "_id": { "type": "string", "size": 24 },
    "status": { "type": "enum", "values": ["A", "B", "C"] },
    "amount": { "type": "float", "min": 0, "max": 10000, "decimals": 2 },
    "created_at": { "type": "timestamp", "within_last": "24h" },
    "tags": { "type": "array", "of": "string", "values": ["x", "y", "z"] }
  },
  "indexes": [{ "status": 1, "amount": -1 }, { "created_at": 1 }]
}
```

Supported field types: `string`, `int`, `float`, `bool`, `enum`, `constant`,
`timestamp`, `object`, `array` (of string or number). Supported index values:
`1` (ascending), `-1` (descending). Compound indexes: multiple keys in one
object.

`config.json` is validated at startup — the run aborts before touching either
cluster if:

- a field name is duplicated
- an index references a field that doesn't exist (use dotted paths like
  `parent.child` for keys inside an `object`)
- an index has no keys
- a generated sample document can't be marshalled to BSON

## Troubleshooting

- **`missing required .env keys: ...`** — fill them in `.env`.
- **`read CA bundle: no such file`** — `global-bundle.pem` isn't in the repo
  directory. Move it there.
- **`DOCDB_INSTANCE_CLASS=... not in lookup table`** — add the class to
  `docdbSpecs` in `specs.go`, or use one already listed.
- **Atlas duplicate key errors** — the run's `_id` collided with a prior run;
  set `DROP_COLLECTION=true` in `.env` (this is the default).
