---
title: Getting started
---

## Install

Use Python 3.11 or newer and a fresh project directory. For a published
release, install Acquirium in a virtual environment.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install acquirium
acquirium --version
```

On Windows PowerShell, activate with `.venv\Scripts\Activate.ps1`.
For a checkout of this book's revision, run `uv sync --locked` at the
repository root instead. Activate its environment before changing into
an empty directory for the example. The lock selects Escapement
`0.5.0b2`. The Acquirium version alone cannot identify a source revision.

Use the documentation that shipped with your installation. Before opening
existing data, follow [Storage upgrades and backups](reference/server/storage-migrations.md).

## Running Acquirium

Here's a short script to check that the installation works.
We'll explain what each line does in the following pages of tutorial.

Save it as `check.py`:

```python
from datetime import datetime, timezone

import acquirium as aq

acq = aq.init(exact_only=True)    # start Acquirium

# write one temperature reading
t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
acq.register_streams([
    {"source_id": "check", "stream_name": "temperature", "value_kind": "numeric"}
])
acq.insert_timeseries("check", "temperature", [(t0, 21.5)])

# read it back
stream = acq.stream("check", "temperature")
print(stream.dataframe()["value"].to_list())

# correct the reading at the same timestamp and read again
acq.insert_timeseries("check", "temperature", [(t0, 22.0)])
print(stream.dataframe()["value"].to_list())

aq.shutdown()                     # stop Acquirium
```

Then run it:

```bash
python check.py
```
The server prints its local address. The script prints `[21.5]`, then `[22.0]`,
and stops the server. The data remains in the local `.acquirium` directory.

## Moving on with the tutorial

Follow the numbered tutorials for streams, metadata, and plant queries, or jump
ahead to [Build your first soft sensor](tutorials/advanced/first-soft-sensor.md)
to calculate a derived stream from live readings.

```{button-ref} tutorials/fundamentals
:ref-type: doc
:color: primary
:outline:
:align: right

Next: Fundamentals →
```
