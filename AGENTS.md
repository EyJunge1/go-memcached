# AGENTS.md

## Repository overview

- `memcached/` is the core Go client. For features and usage, see the [docs index](docs/README.md).
- `memcachedotel/` is the separate [OpenTelemetry module](docs/otel.md). It uses a local replacement for the core during development; published versions are released in lockstep, core first.

### Working on the core

- For public API conventions, see [`memcached/doc.go`](memcached/doc.go). Consult only the guides relevant to the task: [errors](docs/errors.md), [batching and ownership](docs/batching.md), [Meta](docs/meta.md), or [routing and failover](docs/cluster.md).
- When changing a shared operation, check its routed, pinned, and session variants where they exist. For batch changes, check one-shot and prepared execution. Keep shared contracts aligned without erasing intentional differences: text `NoReply` discards the connection and is not supported on a held session.
- Changes to protocol framing, cancellation, or retries must preserve connection reuse and result-buffer ownership. Do not retry a mutation after an uncertain send.

## Privacy

- Use generic, synthetic data in code, tests, examples, documentation, and configuration. Never include personal names, local usernames, machine-specific paths, internal hostnames or addresses, or real credentials. Prefer `key` and `value`, `example.com`, loopback or documentation addresses, and relative paths or temporary directories.

## Validation

- Run `make check` from the repository root. It must pass before a pull request is marked ready for review or merged.
- Add or update focused regression tests for behavior changes. For changes that affect 32-bit behavior, verify that the Linux/386 CI job passes.

## Commits and pull requests

- Follow the [Conventional Commits specification](https://www.conventionalcommits.org/en/v1.0.0/) for commit messages and PR titles.
- Use a draft PR for changes that are not ready for review.
- When opening a PR, follow the [pull request template](.github/PULL_REQUEST_TEMPLATE.md).
