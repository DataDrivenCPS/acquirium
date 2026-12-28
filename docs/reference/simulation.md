# Try a calculation before deployment

A trial runs your local Python class and returns one Polars frame per output.
It never installs code, writes results or runs downstream transforms. Use an
independent calculation. A sequential calculation needs the previous state
from an actual deployment.

```text
Sensor history ──► Proposed calculation ──► Local results
                   simulate                 No writes

Sensor history ──► Installed calculation ──► Published scores ──► Readers
                   recompute                                    If scores change
```

## Start with a frame

```python
import polars as pl
import acquirium as aq

class Hourly(aq.Transform):
    inputs = ("probe",)
    outputs = {"mean": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"mean": inputs["probe"]["value"].mean()}

sample = pl.DataFrame({"time": [0, 1_000_000_000], "value": [10.0, 12.0]})
trial = Hourly.simulate(inputs={"probe": sample}, ranges=[(0, 1)])
assert trial["mean"]["value"].to_list() == [11.0]
```

Integer times are UTC nanoseconds. The half-open range selects the bucket
starting at zero. Its second reading still contributes to the mean because
the range selects anchors, leaving the bucket intact. Supply any earlier
training rows and later lookahead rows your windows require. Offline trials
use only your frames, parameters and ranges. They have no installed activity
bounds or server unit lookup. Supply values in the calculation's units.

## Compare with stored results

With an existing client, replace the URI below with a registered probe.
For comparison, use the name of an installed transform with matching ports.

```python
proposal = Hourly(name="hourly", inputs={"probe": client.stream(uri="urn:probe")})
print(client.scopes(proposal, ready_only=True))
changes = client.simulate(proposal, ranges=[("2025-10-01", "2025-10-02")],
                          compare=True)
print(changes["mean"].filter(pl.col("status") != "unchanged"))
```

Read `stored` and `simulated` side by side. The `difference` column gives
the simulated value minus the stored value for numeric pairs. A timestamp
on only one side appears as `added` or `removed`.

Choose one `scope=` if several match. The server resolves bindings and
applies activity bounds to anchors. It streams physical inputs and, for a
comparison, stored results from the same snapshot. A warning means the
baseline may be incomplete. Check build progress before interpreting missing
results. Pass `parameters=` to override scope defaults for just this call.

The client accumulates the output frames. One timestamp or one wide training
window can also exceed the transfer page size. Start with a small period.
For a custom batch implementation, test agreement with the scalar method
used by trials. A calculation error stops the trial and identifies the
failing window.

Use [deployment preview](transform-deployment.md) to check the full graph
before installing. To replace stored history with the installed calculation,
see [Recompute installed history](transform-deployment.md#recompute-installed-history).
