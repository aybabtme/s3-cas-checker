# DigitalOcean Spaces, 2026-12-30

Every Spaces region that let this account create a bucket, tested with throwaway buckets that were deleted right after, with both temporary keys.

## Conditions

- **When:** concurrent workloads 2026-12-30 06:07–06:18 UTC; independent basic probes 2026-12-30 06:22–06:25 UTC.
- **From:** one client machine over an ordinary internet connection, testing all regions at once.
- **Buckets:** one per region, created for the test, endpoint `https://<region>.digitaloceanspaces.com`, signing region `us-east-1`. blr1 refused bucket creation (AccessDenied) and is not tested.
- **Keys:** a full-access key only to create and delete the buckets, and a key scoped read-write to the test buckets for the runs.
- **Concurrent runs:** four per region, 30 s each, 20 clients, 5 s per-request deadline: faults none and net, each with the ETag quoted and unquoted. `-faults net` is 20% of requests delayed up to 300 ms, 5% with the response thrown away after sending, 5% sent twice.
- **Basic probes:** three runs per region of the eight rules, each on its own key (the probe layout from the second session; the first session's probes shared one key and are superseded).
- **Checker:** this repo, uncommitted working tree of 2026-12-30; aws-sdk-go-v2 s3 v1.119.5 with retries off; porcupine v1.3.1 with a 2 min search budget. Six histories the search could not settle in 2 min were rechecked offline with 20 min (`-recheck`); all six are linearizable.

## Results

| Region | Basic probes (3 runs) | Register, 4 runs | Append, 4 runs | Verdict |
|---|---|---|---|---|
| nyc3 | 8/8 pass | linearizable | no lost, phantom or duplicate IDs | correct |
| sfo2 | 8/8 pass | linearizable | none | correct |
| sfo3 | 8/8 pass | linearizable | none | correct |
| ams3 | 8/8 pass | linearizable | none | correct |
| fra1 | 8/8 pass | linearizable | none | correct |
| lon1 | 8/8 pass | linearizable | none | correct |
| tor1 | 8/8 pass | linearizable | none | correct |
| atl1 | 8/8 pass | linearizable | none | correct |
| ric1 | 8/8 pass | linearizable | none | correct |
| syd1 | 8/8 pass | linearizable | none | correct |
| sgp1 | 7/8: `If-Match` with the current ETag **quoted** gets 412 | quoted: not linearizable, every CAS refused; unquoted: linearizable | quoted: 0 appends accepted; unquoted: none lost | quoted ETags refused, unquoted correct |

No region applied a write it should have refused: no double CAS against one ETag, no lost acknowledged append, no 412-refused append that showed up anyway, in any run. sgp1's fault is the safe direction: it refuses a write it should accept, so a client that sends the ETag quoted, as S3 returns it, can never write there. A client that strips the quotes works. This matches the newest public report before this test (zerobull dagger PR #66, 2026-11-03), which saw exactly this split without naming a region.

`summary.jsonl` has one line per concurrent run. `runs/<region>/<n>-<faults>-<etag>/` keeps each run's `report.json`, `meta.json` (start, end, exit status) and output, plus the timeline when a history was not linearizable; sgp1's register histories are kept as evidence. `runs/<region>/basic-<n>/` holds the probe runs.
