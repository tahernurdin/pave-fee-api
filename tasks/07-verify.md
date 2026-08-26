# 07 — End-to-end verification and code review

**Status:** ⬜ todo

## Steps

- [ ] `encore test ./...` — money, workflow and validation suites green.
- [ ] Confirm `go test ./billing/workflow/` passes with **no Temporal server running**. This is the
      real check that no Encore coupling leaked into the deterministic core.
- [ ] `temporal server start-dev` in the background, then `encore check` — compiles, boots, healthy.
- [ ] End-to-end, via `encore check 'curl ...'` or the `call_endpoint` MCP tool:
  - [ ] create USD bill → **201**
  - [ ] add 3 items → **202** each
  - [ ] add a GEL item → **400 `invalid_argument`** (req 6)
  - [ ] `GET /bills/:id` → running total correct (req 5)
  - [ ] close → **200**, invoice carries total + all items (reqs 3a, 3b)
  - [ ] add another item → **409 `aborted`** (req 4)
  - [ ] create the same customer+period again → **409 `already_exists`**
  - [ ] `GET /bills?status=closed` lists it (req 5)
- [ ] Temporal Web UI at :8233 — completed workflow, signals visible in history.
- [ ] Restart resilience: kill and restart `encore run` mid-bill; state survives.
- [ ] Run `/code-review` over the branch — the challenge explicitly asks for a critical AI review
      before submission.
- [ ] Final commit.
