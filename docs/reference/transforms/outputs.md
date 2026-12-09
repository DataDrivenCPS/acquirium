---
title: Transform outputs
---

## Outputs

`aq.Output(unit=None, quantity_kind=None, label=None, value_kind="numeric")`
describes a new measurement. The port name is the key in the class's
`outputs` mapping and in the dict `calculate` returns. A text port sets
`value_kind="text"`.

Each instance gets its own output stream per port. Its reference depends on
the transform name, the scope, and the port, so a scope whose matches change keeps
its output; the whole stored history follows the current bindings. See
[Derived stream updates](../../explanation/transforms.md). Derived source IDs are
reserved as `derived:<transform-name>`.

## Where outputs attach

An output's point is linked to the scope it was calculated for, so a query
finds it the way it found the inputs:

| `for_each` ends at | The output point | Find it with |
| --- | --- | --- |
| An entity | is a property of the entity (`s223:hasProperty`) | `.entity(...).measurement(transform=..., port=...)` |
| A measurement | links to the source point (`acq:outputScope`) | `.measurement(alias="t", ...).measurement(frm="t", transform=..., port=...)` |
| No `for_each` | attaches to nothing | `.measurement(transform=..., port=...)` |

An entity scope must be a URI. Every output point also carries
`acq:producedBy` (the transform name), `acq:outputPort` (the port) and
`acq:outputScope` (the scope).

```python
import acquirium as aq

TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"


class Count(aq.Transform):
    inputs = ("turbidity",)
    outputs = {"count": aq.Output()}
    window = aq.FixedBucket("1h")

    def calculate(self, inputs, context):
        return {"count": inputs["turbidity"].height}


analysers = aq.Query().measurement(alias="turbidity", quantity_kind=TURBIDITY)
counts = Count(name="counts", for_each=analysers, inputs={"turbidity": analysers})

# Each analyser's count, found from the analyser's point.
found = analysers.measurement(frm="turbidity", alias="count", transform="counts", port="count")
```

A query like `found` can be another transform's input: with `for_each=analysers`,
each instance reads that analyser's count. The measurement the chain starts
from locates the output and is not read itself. Within one configuration,
`counts.output("count")` reads the same streams and pins the `counts` stage;
see [Reading another transform's output](inputs.md#reading-another-transforms-output).

A transform that another transform reads is installed before it. A reload that removes
a transform another listed transform still reads fails, and changes nothing.

## Canonical measurements

An `aq.CanonicalTransform` makes its cleaned series the canonical version of the
measurement its query selects. Ordinary reads of that measurement, and transforms
whose queries match it, then see the canonical values, whenever they were
installed.

```python
import polars as pl

import acquirium as aq

TURBIDITY = "http://qudt.org/vocab/quantitykind/Turbidity"


class TurbidityClean(aq.CanonicalTransform):
    window = aq.Rolling(lookback="5m", step="1m", lookahead="5m")

    def calculate(self, readings, context):
        # readings has time, value, text and stream; return the cleaned series.
        return readings.select("time", "value").filter(pl.col("value") >= 0)


turbidity = aq.Query().measurement(alias="turbidity", quantity_kind=TURBIDITY)
cleaner = TurbidityClean(name="turbidity-clean", measurement=turbidity)
```

Each stream the query matches is its own instance, and its scope is the
stream's point, so `scope_parameters` are keyed by point URI. `calculate`
returns the cleaned series as a frame; only its row at the output time is
kept, and a window without one has no canonical reading.

The canonical inherits its measurement's quantity kind and value kind. It
inherits the unit too, unless `unit=` names another unit of the same
dimension: each stream is converted to that unit before `calculate` sees it,
and readers then see the new unit. A canonical can convert degrees Fahrenheit
to Celsius, but not to NTU. Converting streams that arrive in different units
to one unit lets an `aq.Transform` read them as one input.

A later stage passes the earlier canonical's `output()` as its `measurement`.
Each stage reads the one before it, and everyone else reads the last. Added to
the same file, this stage subtracts a zero offset from the cleaned series;
`scope_parameters` can set a different offset for each analyser:

```python
class TurbidityOffset(aq.CanonicalTransform):
    window = aq.Pointwise()

    def calculate(self, readings, context):
        offset = context["parameters"]["offset"]
        return readings.select("time", pl.col("value") - offset)


offset = TurbidityOffset(
    name="turbidity-offset",
    measurement=cleaner.output(),
    parameters={"offset": 0.0},
)
transforms = [cleaner, offset]
```

```text
raw ──> turbidity-clean ──> turbidity-offset      (what readers see)
```

A measurement has one chain. A second canonical of the same measurement fails
the reload. Removing the last stage makes the stage before it canonical
again; a stage another listed stage reads cannot be removed alone.

### Reading stages

Reads take a view. `canonical` is the default and follows the chain to its
last stage; `raw` reads the original readings; and, for a query, `exact`
reads the stage the query names:

```python
client = aq.init()
measurement = client.query().measurement(quantity_kind=TURBIDITY)

measurement.dataframe()                       # The last stage.
measurement.view("raw").dataframe()           # The original readings.
client.stream("turbidity-analysers", "filter-3").dataframe(view="raw")
client.query().measurement(transform="turbidity-clean").view("exact").dataframe()  # This stage.
```

A query reads the last stage however it names the measurement: by
discovery, by stream (`stream=`), by point (`uri=`), or by an earlier stage's
transform (`transform=`), so a stage added later reaches every reader.
Discovery collapses the stages into one logical measurement per query node and
entity context. Transform inputs take the same views, and an input bound to
`upstream.output()` always reads that transform's stage.

The active plan chooses the last stage, and historical reads resolve the chain
from the plan active at their epoch. If the last stage fails, its last
successful values remain visible while it reports
[`failed`](deploying.md#transform-status). A new stage that has never
succeeded has no values, and a successful empty result is authoritative too.
