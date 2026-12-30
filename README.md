# s3-cas-checker

Does an S3-compatible store really enforce conditional writes? `If-Match` and `If-None-Match: *` on PUT are what make compare-and-swap possible on a bucket, and with it things like a git remote or a lock that lives only in object storage. Some stores accept the headers and ignore them, which turns every race into a silently lost update. This tool finds out, the way a Jepsen test would.

## How it tests

It runs three workloads against throwaway keys in a bucket you name.

- **basic** checks each rule once, from one client, each on its own key so one wrong answer cannot skew the next: a stale ETag is refused, the current one is applied, quoted and unquoted; an ETag never issued and `If-Match` on a missing key are refused (412, or 404 for the missing key); `If-None-Match: *` is refused on an existing object and applied on a missing one.
- **register** has many clients hammer one object. Each reads, then writes with `If-Match` set to the ETag it read; now and then one tries `If-None-Match: *`, which must be refused. Every write carries a value no other write uses. Every operation is recorded with its start and end on one monotonic clock and an outcome: acknowledged, refused (412), or unknown (timeout, lost response, 5xx, a closed connection). Porcupine then checks that the whole history is linearizable for a compare-and-swap register. A 412 is checked as strictly as a 200: refusing a write whose ETag was still current is a violation too. A second, direct check flags any two acknowledged writes against the same ETag.
- **append** is the failure that matters to a real user. Each client reads a list, appends a fresh ID and writes it back with `If-Match`, retrying on 412. At the end every acknowledged ID must be in the final list, no refused ID may be, and none may appear twice.

`-faults net` adds client-side faults, since a hosted store's servers are out of reach: random delays, responses thrown away after the request was sent, and requests sent twice the way a retrying client would. Those operations become unknown and the checker allows them to have happened or not. The SDK's own retries are off, so every attempt is recorded as itself.

`-sabotage drop-conditions` sends the writes without their conditions. A run with it must fail; that is how the end-to-end test proves the checks bite.

## Use

`script/bootstrap` installs what is needed, `script/test` runs the tests, and `S3CAS_INTEGRATION=1 script/test` adds the end-to-end run against a local MinIO: honest, honest under faults, and sabotaged.

To check a store, build the binary with `go install ./cmd/s3-cas-checker` and point it at a throwaway bucket. Keys come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

    s3-cas-checker -endpoint https://nyc3.digitaloceanspaces.com -region us-east-1 -bucket my-throwaway-bucket -faults net

`-recheck <dir>` re-runs the register checks on a finished run with a new `-check-timeout`, for histories the search could not settle in time.

It writes `report.json`, the register history, and, when the history is not linearizable, an HTML timeline of the operations involved, into `-out` (a new temp directory by default). Exit status is 0 when every check passes, 1 when the store broke a rule, and 2 on usage or setup errors. `-help` lists every flag.

## Results so far

| Store | Version | basic | register | append | Notes |
|---|---|---|---|---|---|
| MinIO, local | RELEASE.2025-10-15T17-29-55Z, 2026-12-30 | pass | linearizable | no anomaly | also passes under `-faults net` and with unquoted ETags |
| DigitalOcean Spaces, 10 regions | 2026-12-30 06:07–06:25 UTC | pass | linearizable | no anomaly | nyc3 sfo2 sfo3 ams3 fra1 lon1 tor1 atl1 ric1 syd1, quoted and unquoted, with and without faults |
| DigitalOcean Spaces, sgp1 | 2026-12-30 06:07–06:25 UTC | fails 1 of 8 | quoted: not linearizable; unquoted: linearizable | unquoted: no anomaly | refuses `If-Match` with the current ETag quoted; unquoted works |

Each dated folder under `results/` states the conditions of its runs and keeps their reports: [Spaces, 2026-12-30](results/2026-12-30-digitalocean-spaces/README.md).
