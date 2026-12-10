# Contributing to Sparks

Thanks for your interest in contributing to Sparks!

## Prerequisites

- **Rust** `1.88+` (workspace uses Rust Edition 2024)
- **Protocol Buffers compiler** (`protoc` / `protobuf-compiler`)
- **RTL-SDR & libusb development headers** (`librtlsdr-dev`, `libusb-1.0-0-dev`, `pkg-config` on Debian/Ubuntu; `rtl-sdr`, `libusb` on Arch) — required to compile and test `sparks-node`
- **Docker + Docker Compose** (optional, for running the containerized stack or PostgreSQL 17 integration tests)

## Local Verification

Before opening a pull request, please verify:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### Running PostgreSQL 17 Integration Tests

Integration tests in `crates/sparks-core/tests/` run automatically when `SPARKS_TEST_DATABASE_URL` points to a PostgreSQL 17 instance where the role can create temporary databases:

```bash
docker run --rm -d --name sparks-pg-test \
  -e POSTGRES_USER=sparks \
  -e POSTGRES_PASSWORD=sparks \
  -e POSTGRES_DB=postgres \
  -p 127.0.0.1:54329:5432 \
  postgres:17-alpine

SPARKS_TEST_DATABASE_URL=postgres://sparks:sparks@127.0.0.1:54329/postgres \
  cargo test --workspace

docker rm -f sparks-pg-test
```

### End-to-End Stack Verification

```bash
docker compose up --build -d
cargo run --release -p sparks-eval -- --core-url http://127.0.0.1:8080
```

## Guidelines

- **Keep the LLM out of the DSP loop:** Sample ingestion, demodulation, detection, squelch, scheduling, and trigger math belong in deterministic Rust/C code.
- **Treat all over-the-air RF data as untrusted:** Never interpolate RF-derived text into shell commands, SQL, unescaped HTML, or agent instructions.
- **No TX paths or band-policy bypasses:** Sparks V1 is strictly receive-only and enforces whole-span band denylists on both core and node.
- **No personal hardware configs or captures in git:** Keep local `.env`, `config/receivers.json`, and captured `.cu8`/`.iq`/`.wav`/`.sigmf-*` files untracked.
