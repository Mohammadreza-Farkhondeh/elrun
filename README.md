# ELRun — A Portable Data Extract & Load CLI

**ELRun** is a lightweight, single-binary tool for **high-performance data extraction and loading** between
heterogeneous systems.

It’s inspired by the simplicity of GNU CLI tools (`tar`, `cp`, `curl`) and the configurability of **CloudConvert**,
balancing **ease of use** with **deep, connector-specific options**.

---

## Features

* **Single Go binary**, cross-platform (Linux, macOS, Windows).
* **Resumable transfers** via checkpoint files.
* **Chunking, compression, checksums** built in.
* **Configurable via CLI, ENV, or config file** (YAML/JSON).
* **Structured logging** (console or JSON).
* **Self-documenting** (`--dump-config`, `--generate-config`, `--help`).

### Connector Model

* **Sources** (read): Postgres, MySQL, local file, Kafka, S3.
* **Sinks** (write): S3, Kafka, local file, Postgres.
* Each connector exposes:

    * **Standard options** (dsn, uri, auth).
    * **Specific options** (CSV delimiter, Kafka partitioning, etc.).
* Connectors **self-describe their schema**, so ELRun can auto-generate config templates and help text.

---

## Use Cases

### 1. CSV → JSON (local)

```bash
elrun --source ./data.csv --source-type csv \
      --sink ./out.json --sink-type json \
      --csv-delimiter "," --json-pretty
```

### 2. Postgres → S3

```bash
elrun --source postgres://user:pass@host/db \
      --source-type postgres \
      --source-query "SELECT * FROM orders" \
      --sink s3://bucket/orders --sink-type s3 \
      --chunk-size 16MB --resume ./resume.json
```

### 3. Kafka → Postgres

```bash
elrun --source kafka://broker/topic --source-type kafka \
      --sink postgres://user:pass@host/db --sink-type postgres \
      --kafka-consumer-group elrun-transfer
```

---

## Architecture

* **Main process**

    * Loads config (CLI > ENV > config file > defaults).
    * Initializes source & sink connectors.
    * Runs pipeline (extract → chunk → compress → checksum → load).
    * Persists resumable state.

* **Connector interfaces**

    * `SourceConnector`: `ListStreams`, `ReadStream`.
    * `SinkConnector`: `WriteChunk`, `CommitStream`.

* **Pipeline manager**

    * Goroutine-based with streaming channels.
    * Supports batching, retry, and backpressure.

* **Resume manager**

    * Local JSON manifest updated on each acknowledged chunk.

* **Observability**

    * Structured logging.
    * Optional Prometheus endpoint.
    * Exit codes aligned with GNU conventions.

---

## Installation

Download the latest release (coming soon) or build from source:

```bash
git clone https://github.com/your-org/elrun
cd elrun
go build -o elrun ./cmd/elrun
```

---

## 🛠Roadmap

### Phase 1 — MVP

* File → File transfer.
* Resume support, chunking, checksum, compression.
* CLI + config loader.
* Logs + help/version.

### Phase 2 — First real connectors

* Postgres source (snapshot query).
* S3 sink (multipart upload).
* Error handling + retries.

### Phase 3 — Config & standards polish

* `--dump-config`, `--generate-config`.
* ENV var overrides.
* Dry run (`--validate-only`).

### Phase 4 — Observability & UX

* JSON logs, progress bar, Prometheus metrics.
* Strict GNU exit codes.

### Phase 5 — Extensibility

* More sources/sinks (Kafka, MySQL, warehouses).
* Continuous mode (`--follow`).
* Plugin support (`--plugin ./path/to.so`).

---

## Success Criteria

* **Developer experience**: simple one-liner, advanced config when needed.
* **Reliability**: resumable, handles large data.
* **Performance**: 100s MB/s per binary with low overhead.
* **Portability**: single binary, cross-platform.
* **Adoption**: easy migration from `pg_dump`, `aws s3 cp`, or ad-hoc scripts.

---

## License

MIT [License](./LICENSE)

---
