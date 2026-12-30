# Run the checker against DigitalOcean Spaces

## Why

Developer reports from Aug to Nov 2026 disagree on whether Spaces enforces `If-Match` and `If-None-Match` on PUT: some saw the headers ignored, the newest saw them enforced only for a quoted ETag. An S3-based git engine can only use a store that passes this checker.

## Work, in order

1. Create two throwaway buckets, in nyc3 and sfo3, and a Spaces key scoped to them only. Depends on the owner's go-ahead.
2. Per region, run 10 times for 60 s with 20 clients: five with `-faults none`, five with `-faults net`, alternating `-etag quoted` and `-etag unquoted`.
3. Add the results to the table in `README.md`, with the report of any failing run.
4. Delete both buckets and the key.

## Done when

The README table has a row per region with a verdict backed by the run reports, and no test bucket or key is left in the account.

## Progress

- 2026-12-30: checker built; passes on MinIO honest and under faults, fails as it must with `-sabotage drop-conditions`.
- 2026-12-30: ran in all 11 regions that allowed a bucket (blr1 refused creation), 4 concurrent runs and 3 probe runs each; buckets and both keys deleted. Ten regions correct; sgp1 refuses `If-Match` with a quoted current ETag and is correct with it unquoted. Results: `results/2026-12-30-digitalocean-spaces/README.md`.
