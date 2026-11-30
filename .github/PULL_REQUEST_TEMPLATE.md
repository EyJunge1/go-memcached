## Summary

<!-- What changed and why. Link related issues if any. -->

## Type

- [ ] Bug fix
- [ ] Feature
- [ ] Docs
- [ ] Refactor
- [ ] CI
- [ ] Chore

## Module(s)

- [ ] `memcached`
- [ ] `memcachedotel`
- [ ] `benchmark`
- [ ] docs
- [ ] workflows

## Test plan

- [ ] `cd memcached && go test -race ./...`
- [ ] (if OTel touched) `cd memcachedotel && go test -race ./...`
- [ ] (optional) `make lint`
- [ ] (optional) `make fmt-check` / `make imports-check`
- [ ] (if exported API changed) `make gorelease` — no unexpected SemVer break

## Docs

- [ ] English guide updated under `docs/` (if user-facing)
- [ ] Chinese mirror under `docs/zh/` updated when applicable

## Breaking change?

- [ ] No
- [ ] Yes — describe migration / SemVer impact below

<!-- Migration notes (if any): -->
