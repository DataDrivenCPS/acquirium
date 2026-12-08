# Temperature normalization

`temperature_normalization.py:temperature_normalization` is an
`aq.CanonicalTransform`. Every temperature measurement then reads in degrees
Celsius: its `unit=` converts each stream before its function runs, and
readers and transforms that query the measurement see the converted values.
`view("raw")` still reads the originals.

Install it by listing it in `acquirium.toml`, then start the server or run
`acquirium reload`:

```toml
[[transforms]]
spec = "scripts/transforms/temperature_normalization.py:temperature_normalization"
```

For a rolling gap-fill calculation, see the
[turbidity tutorial](../../docs/tutorials/turbidity.md).
