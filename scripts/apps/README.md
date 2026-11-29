# Temperature normalization

`temperature_normalization.py:temperature_normalization` is a factory accepting
`(client, parameters)` and returning an `aq.Canonical`. Every temperature
measurement then reads in degrees Celsius: the canonical's `unit=` converts
each stream before its function runs, and readers and apps that query the
measurement see the converted values. `view("raw")` still reads the originals.

Deploy with `acquirium app deploy scripts/apps/temperature_normalization.py:temperature_normalization`
or call the factory and pass the result to `client.deploy()`.

For a rolling gap-fill calculation, see the
[turbidity tutorial](../../docs/tutorials/turbidity.md).
