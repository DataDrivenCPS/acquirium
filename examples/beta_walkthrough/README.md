# Monitor a tank and forecast its level

Publish noisy tank readings, clean them in place, set an alarm on the cleaned
stream, then train a small forecast on a timer. Keep the server running as you
add each stage.

## 1. Set up the walkthrough

Use a fresh copy of this directory inside the checkout so your changes to
`acquirium.toml` stay separate from any existing deployment. Run the commands
in that copy. Use the repository's locked Python environment.

```sh
uv run --locked acquirium --version
```

## 2. Start with a driver

Open [level_driver.py](level_driver.py). `setup()` declares one numeric stream,
`level`, under the source named in [acquirium.toml](acquirium.toml). The server
calls `read()` once a second. The simulated level rises from 8 m, then resets
every 24 samples. Each reading includes a little noise, and every seventh
sample also has a false spike.

Run [show_level.py](show_level.py) in an interactive Python session.
`aq.init("acquirium.toml")` starts the server and its driver. Keep this session
open throughout the walkthrough.

```sh
uv run --locked python -i show_level.py
```

If the server is already running, pass its URL to the same script. For a server
listening locally on port 8000, run:

```sh
uv run --locked python -i show_level.py --address http://127.0.0.1:8000
```

This calls `aq.init(address=...)` to attach to the existing server. Use the URL
printed by the server, or `plant.address` from the Python session that started it.
The server needs the tutorial driver configured to provide the `demo-tank` stream.

Give the driver a few seconds to collect readings, then use the Python prompt.

```python
show_level()
```

Both tables show readings from the same stream. At this point the default view
and the raw view show the same values. The script prints fewer rows from the
default view to keep the tables short when the next stage starts.

## 3. Make the cleaned values canonical

Open [clean_level.py](clean_level.py). Each call gets a four-second bucket.
The calculation drops readings above 14 m and returns the mean of the remaining
values at the bucket timestamp. The instance selects the stream by source
and name with `aq.Stream.from_source("demo-tank", "level")`.

Append this entry to `acquirium.toml`.

```toml
[[transforms]]
spec = "clean_level.py:clean_level"
```

At the same Python prompt, reload the edited configuration and compare the views.

```python
changes = plant.reload()
assert changes.installed and not changes.failed_actors
assert changes.wait(timeout=60)["state"] == "caught_up"
print(changes.added)
show_level()
```

The default read now shows one cleaned value at the start of each four-second
bucket. The latest mean can change as more samples arrive for that bucket.
The raw read still shows the one-second samples, including spikes. Both reads use
`stream("demo-tank", "level")`.

## 4. Chain an alarm onto the cleaned level

Open [level_alarm.py](level_alarm.py). Its input query selects the original
stream by source and name. That query reads the canonical values, so the alarm
evaluates the four-second means. The separate `high` output is `1` above
10.5 m and `0` otherwise.

Append a second transform entry to the same file.

```toml
[[transforms]]
spec = "level_alarm.py:high_level"
```

At the Python prompt, reload and read the alarm. Let the tank run through a
full cycle to see both values.

```python
changes = plant.reload()
assert changes.installed and not changes.failed_actors
assert changes.wait(timeout=60)["state"] == "caught_up"
print(changes.added)
alarm = plant.query().measurement(transform="high-level", port="high")
print(alarm.dataframe().tail(12))
```

## 5. Fit a forecast on a timer

Keep the Python prompt open and look at [forecast_level.py](forecast_level.py).
Every 12 seconds the actor reads the previous 24 seconds of cleaned levels
from its snapshot. Once there are at least three samples, it fits a straight
line against time and publishes predictions for 4, 8, and 12 seconds after
the tick. Each successful transition also saves the fit count.

The driver writes independently of the timer. The fit uses the published data
available at the tick, and its forecast goes to a separate stream. The straight
line is here to make the code easy to follow. Watch what it does when the
simulated tank resets.

Append the actor entry to the config.

```toml
[[actors]]
spec = "forecast_level.py:forecast_level"
```

```python
changes = plant.reload()
assert changes.installed and not changes.failed_actors
print(changes["actors"]["added"])
```

After the actor sees at least three buckets on a timer tick, read the latest forecast.

```python
forecast = plant.stream("actor:forecast-level", "forecast")
print(forecast.dataframe().tail(3))
```

Repeat after the next tick to see a new horizon. Use `plant.status()` to
check for a failed process if the forecast stays empty.

## Optional. Remove outliers from every stream

[hourly_outliers.py](hourly_outliers.py) is a canonical soft sensor that runs
once per stream per UTC clock hour. It keeps the original timestamp of each
retained reading. It drops numeric readings more than two population
standard deviations from that stream's hourly mean. Text values pass through.

Replace the `clean_level.py:clean_level` entry with this one, then review
`plant.reload(dry_run=True)` before calling `plant.reload()`.
Each input stream can have one direct canonical replacement.

```toml
[[transforms]]
spec = "hourly_outliers.py:hourly_outliers"
```

Normal reads and the alarm use the filtered data. `view="raw"` shows the
original samples. New or corrected readings repair their hour's output.

## Stop the walkthrough

Call `aq.shutdown()` or exit the Python session. A session that started the
server also stops it. An attached session only closes its connection.
The data directory retains the readings and actor checkpoint. Restart with
the same configuration to resume, or start again in a fresh copy.
