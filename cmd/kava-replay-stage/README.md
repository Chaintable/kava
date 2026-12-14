# Kava v0.28 split replay

Run the archive RPC with `kava replay-serve`. For a single height or block hash,
pass `"onlyblockfile"` or `"onlystatediff"` as the second parameter of
`trace_debankBlock`. For `trace_debankBlockSegment`, set `mode` on the
existing segment descriptor. Omitting the mode returns the complete legacy result.

The BlockFile projection contains the header, validation hash and BlockFile with
trace-derived storage contracts. The stateDiff projection contains the block
identity, the original RLP and the account/storage addresses needed to finish the
BlockFile. The two projections can be generated independently.

Build the staging service with `go build ./cmd/kava-replay-stage`. Set
`MINIO_ACCESS_KEY_ID` and `MINIO_SECRET_ACCESS_KEY` for a dedicated local
bucket. Run the service with `-writer`, `-minio`, `-bucket` and `-listen`.
v0.28 has no successor release, so `-last` is required and fixes the end of the
backfill. It must not exceed the `eth_blockNumber` of the archive RPC. Keep it
unchanged across restarts to reuse the final, possibly shorter, range.
It creates the bucket if missing. Each requested height schedules both projections
for its 32-block range. Each producer checks its MinIO key before replaying.
The merge reads both stored ranges, validates each block's identity, and takes
the sorted union of storage contracts. Objects under `2222/v028/split-v1/`
are retained across restarts. Use a fresh bucket or key namespace if changing
the semantics of either projection.

Point the existing background-tracer bundle job's RPC address at the staging
service. Its S3 credentials, bundle boundaries, canonical header checks and
checkpoint continue to control final publication.
