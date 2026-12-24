# Check bulk ingestion through six transforms

From the repository root, choose an unused output directory.

```sh
uv run --locked python -m benchmarks.bulk_ingest.run --output /tmp/acquirium-bulk --days 2 --interval 60 --filler-columns 2
```

The benchmark starts a local server, checks the active instance counts
on all six transform handles, then moves two days of generated CSV files
into a watched directory. The files include a short gap that should be
filled and a longer gap that should remain empty. The timer includes
source publication, live evaluation and eligible historical builds.
Every output timestamp and value is checked against an independent
calculation. See `summary.json` in the output directory for measurements
and mismatches.
