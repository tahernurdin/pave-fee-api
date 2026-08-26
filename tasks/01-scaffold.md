# 01 — Clear the scaffold, add dependencies

**Status:** ✅ done

## Goal

Turn the `encore app create --example=hello-world` scaffold into an empty, buildable Encore app with
the Temporal SDK available and a local Temporal dev server installed.

## Steps

- [x] `rm -rf hello/` — takes `hello.go`, `hello_test.go`, the generated `encore.gen.go`, and
      critically `index.go`, which declared `//encore:api public raw path=/!path`. That is a
      **fallback route**: left in place it swallows every request that no other endpoint matches.
- [x] `go get go.temporal.io/sdk@v1.48.0`.
- [x] Install the Temporal CLI dev server to `~/.local/bin/temporal` (v1.8.2, server 1.31.2).
      Temporalite is archived; `temporal server start-dev` is its successor.
- [x] `.gitignore` — add `/.mcp.json`; it pins `--app=s8nig`, this machine's local Encore app id.

## Notes / deviations

`go.mod` ended up on **`go 1.25.4`**, not the `go 1.24` the plan first suggested: Temporal SDK v1.48.0
declares `go >= 1.25.4`. Not a problem — Encore bundles go1.26.6 (`~/.encore/encore-go`), and a
reviewer on stock Go gets the toolchain auto-downloaded by the default `GOTOOLCHAIN=auto`.

`encore.app` keeps `{"id": ""}` so the app stays unlinked and a reviewer can clone and `encore run`
without an Encore Platform account.

## Acceptance

- `go build ./...` succeeds with no service packages present.
- No `/!path` fallback route anywhere in the tree.
