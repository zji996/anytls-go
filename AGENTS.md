# Repository Instructions

## Layout

- `cmd/server`, `cmd/client`: AnyTLS proxy server/client (`SIGUSR2` hot-reload, session pooling).
- `cmd/dedup`: HTTP request-body deduplication & compression (`front`/`back` over AnyTLS, `encode`/`decode` over TCP/FRP, `EDG1`/`EDG2` auto-negotiation, optional WebP transcoding via `internal/webpnative`). See `docs/dedup.md`.
- `cmd/blobcache`: Encrypted edge blob cache for signed file links.
- `proxy/`, `util/`: Core AnyTLS session, padding, and pipe primitives.
- `scripts/`: Transactional server/dedup installers and isolated tests (`scripts/test-installation.sh`).

## Tools

- Prefer `rg` for content search, `fd` for file discovery, and `bat` for file reading.
- Prefer `sg` for structured search and refactoring.
- Use `fzf` when interactive selection is needed.

## Verification & Build

- Standard tests: `go vet ./... && go test -race -count=1 ./...`
- Native WebP tests: `CGO_ENABLED=1 go test -race -count=1 -tags dedupimages,nodynamic,webpnative ./cmd/dedup ./internal/webpnative`
- Installer tests: `bash scripts/test-installation.sh`
- Release builds of `cmd/dedup` should use `GOTOOLCHAIN=go1.27.2` (minimum Go 1.26+) so `godebug*.go` keeps native TLS defaults.
- Upgrade order for `cmd/dedup`: always upgrade/resize decoders (`back`/`decode`) before encoders (`front`/`encode`), keeping `index-mib <= 0.90 * cache-mib`.

## Commits

- After completing one clearly scoped task and verifying it, create a commit without asking for additional confirmation.
- Keep each commit limited to that task; do not mix unrelated changes.
- Before committing, run the checks relevant to the changed behavior and report any check that could not be run.
