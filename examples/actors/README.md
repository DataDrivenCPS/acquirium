# Soft sensor actors

From the repository root, start the example with:

```sh
cd examples/actors
uv run --locked acquirium server
```

The server reads [acquirium.toml](acquirium.toml) in this folder. It starts
[driver.py](driver.py) to publish synthetic readings, then starts the
`alarm` actor from [turbidity_alarm.py](turbidity_alarm.py) and the
`fit` actor from [membrane_fit.py](membrane_fit.py), each in its own
process. Each file defines an `aq.Actor` class and the instance its
`[[actors]]` entry names.

From another terminal in this folder, `uv run --locked acquirium actor list` shows
each actor process and `uv run --locked acquirium actor logs turbidity-alarm -f` follows one's
output. If an actor crashes, `uv run --locked acquirium reload` restarts it.
The membrane file also defines the prediction transform, which its `[[transforms]]` entry
installs after the server registers the fitting actor's output.

Both actors run every four seconds in this example. The driver publishes
turbidity readings of 0.8 NTU, so the alarm fires once readings are available.
The driver also changes the simulated membrane's permeability from 2 to 4
after 20 seconds. A training window that spans the change may yield an
intermediate fit. Predictions follow as each new fit becomes effective.

The fitting actor reads both inputs with
`tick.snapshot.read(["pressure", "flux"], start=start, end=end)`.
Only pairs with the same timestamp contribute to the fit. If the interval
contains no complete pairs, the actor keeps its previous state.

While the server runs, inspect the streams in a Python session.

```python
import acquirium as aq

client = aq.Acquirium(server_url="127.0.0.1", server_port=8000)
pressure = client.stream("membrane", "pressure")
flux = client.stream("membrane", "flux")
print(client.read([pressure, flux], shape="wide", order="desc", limit=5))
print(client.stream("actor:turbidity-alarm", "alarm").dataframe().tail(5))
print(client.stream("actor:membrane-fit", "permeability").dataframe().tail(10))
print(client.query().measurement(transform="predict-membrane-flux").dataframe().tail(10))
```

Stop the server with Ctrl-C. Readings and actor state persist in `.acquirium/`
inside this folder.
