# s3-cas-checker

Read `README.md` for what this is.

- `script/test` is the whole test suite; `S3CAS_INTEGRATION=1 script/test` adds the MinIO end-to-end run. Both must pass before a change is done.
- Any change to a checker in `internal/check` must keep `-sabotage drop-conditions` failing end to end, and should come with a hand-built history in `check_test.go` that it must reject.
- Never point a run at a bucket that holds real data: runs write under `<prefix>/<run id>/` but nothing cleans them up.
- Work that outlives a session is a plan in `plans/`; see `plans/README.md`.
