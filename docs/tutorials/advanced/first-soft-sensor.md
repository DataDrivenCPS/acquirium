---
title: Build your first soft sensor
---

A soft sensor uses existing readings to calculate a new stream. Here you'll
build a threshold detector that records a sine-wave reading whenever it
exceeds 0.5. The driver generates the input, a transform class checks each
reading, and the server configuration installs an instance of it.

You'll need a checkout of the [Acquirium repository](https://github.com/DataDrivenCPS/acquirium)
and uv. Run the commands from the repository root.

## Start the server

In the first terminal, start Acquirium with the example configuration.

```sh
uv run --locked acquirium server --config examples/transformation/acquirium.toml
```

The configuration starts the sine-wave driver in `examples/transformation/publish.py`.
Wait for `Started config driver 'SineWaveDriver'` in the server log. The
driver writes one reading per second. Leave the server running while you work.

## Read the input signal

In a second terminal, run `uv run --locked python` and connect to the server.

```python
import acquirium as aq

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
wave = client.query().measurement(alias="wave", uri="urn:example:sine-wave")
print(wave.dataframe().tail(8))
```

Once the driver has collected eight readings, you should see the signal rise
above 0.5 and fall again. If the table has fewer rows, wait a few seconds
and run the last two lines again. The timestamps below are from one run.

```text
shape: (8, 2)
┌────────────────────────────────┬─────────────────────┐
│ time                           ┆ wave__ns1:sine-wave │
│ ---                            ┆ ---                 │
│ datetime[ns, UTC]              ┆ f64                 │
╞════════════════════════════════╪═════════════════════╡
│ 2026-11-27 22:37:46.337206 UTC ┆ 0.0                 │
│ 2026-11-27 22:37:47.365859 UTC ┆ 0.707107            │
│ 2026-11-27 22:37:48.385850 UTC ┆ 1.0                 │
│ 2026-11-27 22:37:49.409411 UTC ┆ 0.707107            │
│ 2026-11-27 22:37:50.432213 UTC ┆ 1.2246e-16          │
│ 2026-11-27 22:37:51.453819 UTC ┆ -0.707107           │
│ 2026-11-27 22:37:52.477383 UTC ┆ -1.0                │
│ 2026-11-27 22:37:53.497894 UTC ┆ -0.707107           │
└────────────────────────────────┴─────────────────────┘
```

## Define the threshold

Open `examples/transformation/sine_threshold.py`. This file contains the
calculation the server will run.

```{literalinclude} ../../../examples/transformation/sine_threshold.py
:language: python
:pyobject: Threshold
```

The class declares one input label, `wave`, and one output port, `high`.
`calculate` receives a frame for each input; its `value` column holds the
numeric reading. It returns that reading on `high` when it exceeds 0.5.
Returning `None` leaves the output empty at that timestamp. `Pointwise()`
runs `calculate` at each input timestamp and publishes any result at that
same time.

## Connect the calculation to the stream

The class says what to calculate, not which streams to read. An instance
binds it to the plant. The same file creates one:

```{literalinclude} ../../../examples/transformation/sine_threshold.py
:language: python
:start-at: wave = aq.Query()
```

The `wave` query is the one you just ran, built with `aq.Query()` instead of
`client.query()`: the server runs it when it installs the transform. `for_each=wave` makes one instance
per stream the query matches; here there is one. `inputs` binds the class's
`wave` label to that same query.

The class must live in a `.py` file rather than be typed into the session.
Installing captures that whole file, so the server keeps running the
calculation after you exit Python, and editing the file changes nothing
until you install it again.

## Install and read the output

The server installs the transforms its configuration lists. Add the `high_wave`
instance to the end of `examples/transformation/acquirium.toml`; the path is
relative to that file:

```toml
[[transforms]]
spec = "sine_threshold.py:high_wave"
```

In a third terminal, ask the running server to read its configuration again:

```sh
uv run --locked acquirium reload --config examples/transformation/acquirium.toml
```

```text
added: transform high-wave
Installed.
```

Back in Python, query the new stream by transform name.

```python
high = client.query().measurement(alias="high", transform="high-wave")
print(high.dataframe().tail(4))
```

```text
shape: (3, 2)
┌────────────────────────────────┬──────────────────────┐
│ time                           ┆ high__high-wave high │
│ ---                            ┆ ---                  │
│ datetime[ns, UTC]              ┆ f64                  │
╞════════════════════════════════╪══════════════════════╡
│ 2026-11-27 22:37:47.365859 UTC ┆ 0.707107             │
│ 2026-11-27 22:37:48.385850 UTC ┆ 1.0                  │
│ 2026-11-27 22:37:49.409411 UTC ┆ 0.707107             │
└────────────────────────────────┴──────────────────────┘
```

Compare the timestamps with the input table. The three readings above 0.5
appear at their original times. Installing checks the readings already stored,
and the server keeps evaluating new readings after you exit Python, and
installs the transform again whenever it restarts. Run the
last Python line again a few seconds later to see new results.

## See the derived stream update

The driver starts at `0.0`, below the threshold. Read the first sample
from the source stream and reuse its timestamp to correct the value.
The driver can keep writing new samples while you work.

```python
signal = client.stream("sine-wave", "signal")
first = signal.dataframe(limit=1)
t0 = first["time"][0]

change = client.insert_timeseries("sine-wave", "signal", [(t0, 0.9)])
client.wait(change)
print(high.dataframe(start=t0, end=t0))
```

```text
shape: (1, 2)
┌────────────────────────────────┬──────────────────────┐
│ time                           ┆ high__high-wave high │
│ ---                            ┆ ---                  │
│ datetime[ns, UTC]              ┆ f64                  │
╞════════════════════════════════╪══════════════════════╡
│ 2026-11-27 22:37:46.337206 UTC ┆ 0.9                  │
└────────────────────────────────┴──────────────────────┘
```

`client.wait(...)` waits until live evaluation finishes for that write so the
next read reflects the update. Correct the reading back to `0.0`, wait again,
and `high-wave` retracts that output row:

```python
change = client.insert_timeseries("sine-wave", "signal", [(t0, 0.0)])
client.wait(change)
print(high.dataframe(start=t0, end=t0).height)  # 0
```

When you're finished, stop the server with Ctrl-C in the first terminal, and
remove the `[[transforms]]` entry if you want to start the tutorial over.

## Next steps

- [Build a turbidity alarm pipeline](../turbidity.md) and trace how late samples change the alarm.
- [Write a soft sensor](../../how-to/write-soft-sensors.md) to use this server to calculate a windowed mean and chain another detector.
