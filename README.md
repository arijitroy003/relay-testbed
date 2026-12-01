# relay-testbed

`relay` is a small asynchronous message-relay pipeline written in Rust on top of
Tokio. It generates a deterministic synthetic workload of structured log lines,
pushes them through a producer → transform → sink pipeline built from `mpsc`
channels, and reports throughput and per-message latency.

This repository exists as an integration-test fixture for internal tooling: it
is a self-contained, single-binary workload that measures itself in a few
seconds, with no network or filesystem dependencies. That makes it a convenient
target to wrap a measurement harness around.

## Building and running

```console
$ cargo run --release
RESULT msgs=1000000 producers=2 workers=4 elapsed_ms=... throughput=... p50_us=... p99_us=...

relay pipeline summary
  messages            1000000
  producers           2
  workers             4
  ...
```

The first line (prefixed `RESULT`) is stable and machine-readable; the block
below it is a human-friendly report of the same numbers.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-m`, `--messages` | `1000000` | Total messages to push through the pipeline |
| `-p`, `--producers` | `2` | Concurrent producer tasks |
| `-w`, `--workers` | `4` | Concurrent transform workers |
| `-s`, `--seed` | fixed | Seed for the deterministic workload generator |

The workload is fully deterministic: the same flags produce the same corpus on
every run and every platform.

## Layout

- `gen` — deterministic synthetic message generation
- `parse` — parsing of the `key=value;...` log format into typed records
- `relay` — the pipeline: producers, transform workers, sink, channels
- `stats` — latency histogram and the shared run stats registry

## Tests

```console
$ cargo test
```

Unit tests cover the parser and the latency/percentile math.

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
