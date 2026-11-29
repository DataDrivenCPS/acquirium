---
title: App outputs
---

## Outputs

`aq.Output(unit=None, quantity_kind=None, label=None, value_kind="numeric")`
describes a new measurement. The port name is the key in the app's `outputs`
mapping and in the function's returned dict. A text port sets
`value_kind="text"`.

Each group gets its own output stream per port. Its reference depends on the
app name, the group, and the port, so a group whose membership changes keeps
its output; the whole stored history follows the current membership. See
[Derived stream updates](../../explanation/apps.md). Derived source IDs are
reserved as `derived:<app-name>`.

## Where outputs attach

An output's point is linked to the group it was calculated for, so a query
finds it the way it found the inputs:

| Grouped by | The output point | Find it with |
| --- | --- | --- |
| An entity | is a property of the entity (`s223:hasProperty`) | `.entity(...).measurement(app=..., port=...)` |
| A measurement | links to the source point (`acq:outputGroup`) | `.measurement(alias="t", ...).measurement(frm="t", app=..., port=...)` |
| `aq.ALL` | attaches to nothing | `.measurement(app=..., port=...)` |

An entity group must be a URI. Every output point also carries
`acq:producedBy` (the app name) and `acq:outputPort` (the port).

```python
counts = aq.App(name="counts", group="turbidity", inputs={"turbidity": turbidity}, ...)

# Each analyser's count, found from the analyser's point.
found = (client.query().measurement(alias="turbidity", quantity_kind=TURBIDITY)
         .measurement(frm="turbidity", alias="count", app="counts", port="count"))
```

A query like `found` can be another app's input: grouped by `"turbidity"`, it
gets one call per analyser with that analyser's count. The measurement the
chain starts from locates the output and is not read itself.

An app that another app reads must be deployed before it, or with it, and
cannot be removed while the reader is deployed.

## Canonical measurements

An `aq.Canonical` makes its cleaned series the canonical version of the
measurement its query selects. Ordinary reads of that measurement, and apps
whose queries match it, then see the canonical values, whenever they were
deployed.

```python
cleaner = aq.Canonical(
    name="turbidity-clean",
    measurement=client.query().measurement(alias="turbidity", quantity_kind=TURBIDITY),
    function=calculations.clean,
    window=aq.Rolling(lookback="5m", step="1m", lookahead="5m"),
)
```

Each stream the query matches gets its own calls, and the group is the
stream's point, so `group_parameters` are keyed by point URI. The function
returns the cleaned series as a frame; only its row at the output time is
kept, and a window without one has no canonical reading.

The canonical inherits its measurement's quantity kind and value kind. It
inherits the unit too, unless `unit=` names another unit of the same
dimension: each stream is converted to that unit before the function sees it,
and readers then see the new unit. A canonical can convert degrees Fahrenheit
to Celsius, but not to NTU. Converting streams that arrive in different units
to one unit lets an `aq.App` read them as one input.

A later stage passes the earlier canonical as its `measurement`. Each stage
reads the one before it, and everyone else reads the last:

```python
calibrated = aq.Canonical(name="calibrate", measurement=cleaner,
                          function=calibrate, window=aq.Pointwise())
```

```text
raw ──> turbidity-clean ──> calibrate      (what readers see)
```

A measurement has one chain. A second canonical of the same measurement fails
deployment. Removing the last stage makes the stage before it canonical again;
a stage another stage reads cannot be removed alone.

### Reading stages

Reads take a view. `canonical` is the default and follows the chain to its
last stage; `raw` reads the original readings:

```python
measurement.dataframe()                       # The last stage.
measurement.view("raw").dataframe()           # The original readings.
client.stream("turbidity-analysers", "filter-3").dataframe(view="raw")
client.query().measurement(app="turbidity-clean").dataframe()  # This stage.
```

A query that names an app, a stream, or a point reads exactly that stage.
Normal discovery collapses the stages into one logical measurement per query
node and entity context. An app input reads the same way: canonical by
default, the original readings with `.view("raw")`, and an exact stage when
its query names one.

The active plan chooses the last stage. If it fails, its last successful
values remain visible with the app's stale status. A new stage that has never
succeeded has no values, and a successful empty result is authoritative too.
Historical reads resolve the chain from the plan active at their epoch.
