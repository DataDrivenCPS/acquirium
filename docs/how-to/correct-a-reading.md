---
title: Correct one reading and check the result
---

A probe reported 210 degrees at noon. The correct reading was 21.
Keep the original timestamp and write 21 to the same source and stream.
Acquirium will revisit any deployed calculations that read that observation.

## Try it in an empty store

Run this as a standalone script. It starts a local server in a temporary
directory, reads back each change, then shuts down and removes the example data.
It needs no plant model or existing server.

```python
from tempfile import TemporaryDirectory
import acquirium as aq

with TemporaryDirectory() as directory:
    acq = aq.init(data_dir=directory, exact_only=True)
    try:
        acq.register_streams([
            {"source_id": "lab", "stream_name": "temperature", "value_kind": "numeric"}
        ])
        stream = acq.stream("lab", "temperature")
        noon = "2026-01-01T12:00:00Z"
        later = "2026-01-01T12:05:00Z"
        acq.insert_timeseries("lab", "temperature", [(noon, 210), (later, 22)])
        print(stream.dataframe()["value"].to_list())

        change = acq.insert_timeseries("lab", "temperature", [(noon, 21)], wait=0)
        status = acq.wait(change["receipts"][-1])
        print(stream.dataframe()["value"].to_list())
        print(status["failures"])

        receipt = acq.delete_timeseries("lab", "temperature", [noon])
        acq.wait(receipt)
        print(stream.dataframe()["value"].to_list())
    finally:
        aq.shutdown()
```

The first two reads print `[210.0, 22.0]` and `[21.0, 22.0]`. The correction
replaces just the noon reading. This store has no transforms, so the status
prints `{}`. The final read prints `[22.0]`. Deleting noon leaves the
registration and the later observation intact.

## What if an alarm depends on that reading?

Suppose a transform averages five-minute buckets and an alarm reads those
averages. Noon belongs to the bucket starting at 12:00. The 12:05 reading
belongs to the next bucket. Correcting noon can change the first average.
If the average changes, the alarm can run again. If the alarm stays off,
readers of the alarm have no change to process.

On a running system, check `acq.inspect_transform(name)` for the affected
scope. A successful write can coexist with an unfinished build or a failed
calculation. See [Wait for a write](../reference/client/transforms.md#wait-for-a-write).

## Choose the smallest change

| What happened? | Action |
|---|---|
| The probe recorded the wrong number | Upsert the corrected value at its original timestamp. |
| The probe recorded the right number at the wrong time | Write it at the right time and delete the old timestamp. These are separate requests. Check the destination for a reading first. |
| The annotation is wrong for the entire history | [Correct the unit](../reference/client/metadata.md#acquiriumcorrect_unit) with `relabel=True` after confirming how the instrument reported the numbers. |
| The source unit is correct but the report needs another unit | [Convert on read](../explanation/units.md) or install a canonical transform for a reusable cleaned series. |
| The calculation needs another pass over a known interval | [Preview and recompute](check-deploy-transforms.md#recompute-history) the installed calculation. |
| The entire source should stop reporting | [Preview stream deletion](../reference/client/streams.md#acquiriumpreview_stream_deletion) before retiring it. Undelete allows fresh collection without restoring old values. |

Avoid `replace=True` for a single correction. It removes timestamps omitted
from the replacement, including valid observations outside the edited period.
