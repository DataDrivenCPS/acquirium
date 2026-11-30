# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

While the version is `0.y.z`, the public API is considered unstable and may
change in any release.

## [Unreleased]

### Removed
- **Breaking:** `aq.Selection`, `aq.PythonFunction`, `aq.ReplacementOutput`,
  `Output(on_group=)`, as-of inputs, `target_unit`, batch functions, pandas
  frames, the `emit`/`empty`/`emit_windows`/`previous_value`/`same_period`
  helpers, the reserved `group` parameter, `deploy_app`, `remove_app`,
  `PUT /apps/{name}`, `DELETE /apps/{name}`, `POST /apps` and
  `POST /apps/remove`. A rolling window takes the
  latest value of a slower input; an `aq.Canonical` with `unit=` converts
  units; `aq.Canonical` replaces a measurement. `examples/bulk_ingest` loses
  `--batch`.
- **Breaking:** apps are no longer deployed from a client. `client.deploy`,
  `client.remove` and `acquirium app deploy` are removed; the configuration's
  `[[apps]]` entries and `acquirium reload` install apps. Data directories
  with apps declared by an earlier version cannot be upgraded; start from a
  new one. `aq.Native` declarations and Python functions are replaced by app
  classes, and actor `handler=` classes by `aq.Actor` subclasses.
- The legacy materializer and its `check_app()`, `reprocess_app()`, and
  `app_dag()` interfaces. Preview a change with `client.preview(*instances)`.
  Escapement repairs affected windows as readings or definitions change.
- Upgrades of experiment ledgers from earlier releases. The ledger schema is
  now a single baseline migration. Earlier stores require a fresh data
  directory and database locations. Startup rejects legacy storage settings
  and legacy DuckDB stores in the data directory.
- **Breaking:** `acquirium.functions.previous_rows` and
  `context["previous"]["rows"]`. Escapement does not keep a window's input
  rows; a sequential calculation reads its earlier results from `previous`,
  and stores any input state it needs on an output port.
- **Breaking:** the `python_pool_size` server setting and
  `ACQUIRIUM_PYTHON_POOL_SIZE`. `engine_workers` sets the Python worker count.
- **Breaking:** the `instances`, `desired_plan` and `graph_revision` fields of
  `inspect_app`. `operators` describes each instance, and `active_plan` is the
  plan the app runs under.
- The `examples/profiling` and `examples/model_workload` benchmarks, which
  measured the previous engine's Python worker pool. Their recorded results
  link to revision `8ae4694`, which still has them.
- The `--batch-requests` option of the sustained-ingest harness. Concurrent
  senders still share admission transactions.

### Fixed
- Historical reads use the stream catalog saved at their epoch. Arrow
  responses keep their epoch readable while open.
- Migration preserves inferred numeric kinds and every property link, while
  copying each physical stream once.
- Experiment ledger recreation clears recording intents. Recordings validate
  artifact references before persisting an intent and admit batches as a
  single grouped write.
- Deferred MQTT acknowledgments stay tied to their broker delivery across
  reconnects. Default client IDs distinguish deployments sharing a broker.
- Calculation artifacts and stream catalogs persist on Windows.
- `inspect_app` and `list_apps` no longer wait up to 30 seconds while an
  installation is still publishing; they report the app as `pending`. A server
  restarting with accepted requests still to publish starts without waiting
  for them.
- Deleting experiment runs no longer holds the experiment ledger lock while
  waiting for their samples to publish.
- `retry_engine()` after a failed calculation never reached a corrected
  deployment accepted more than `epoch_requests` writes behind the failure.
- `AcquiriumClient` inserts without a `request_id` failed with
  `NameError: name 'uuid' is not defined`, which broke every driver insert.
- A driver's `source_id` from its `[[drivers]]` config is set before `setup()`
  runs, as the error for a missing `source_id` said. Drivers had to read it
  from `self.config` themselves. A value assigned in `setup()` still wins.

### Added
- An app's class is captured with its whole file, the local modules it
  imports, and the versions of the installed distributions it imports. The
  worker checks the runtime and the pinned versions on load.
- Canonical measurements: a subclass of `aq.Canonical` sets `window` and
  `calculate(self, readings, context)`, and an instance
  `Canonical(name, measurement, parameters=, scope_parameters=, unit=None)`
  cleans a measurement in place instead of describing a new one.
  Normal reads, and app inputs whose queries match that measurement, return
  the last stage of its chain; `view("raw")` returns the original readings and
  `view("exact")` the stage a query names. A canonical inherits its
  measurement's quantity kind, value kind and unit, and `unit=` converts to a
  compatible one before `calculate` runs. A later stage passes the earlier
  canonical's `output()` as its `measurement`. Adding or removing the last stage rebinds
  consumers and recalculates their history. The turbidity tutorial's cleaner
  is a canonical, and its alarm reads it.
- `examples/streaming/alarm_webhook.py`, a short change-feed consumer that posts
  to a webhook when an alarm is raised or cleared.
- Sequential apps: a `calculate` with a fourth parameter, `previous`, runs
  once per window in time order, with the previous window's outputs as
  `previous.value(port)`, for filters and recursive estimators. Escapement
  evaluates runs of windows in one worker call, so a 3,000-window rebuild of
  a simple filter takes about half a second.
  `examples/membrane_monitoring` smooths conductivity, detects its drift with
  a CUSUM, and re-estimates membrane permeability by recursive least squares.
- Text values are back on the Escapement core. Each reading is a number or
  text, stored as its stream's `value_kind`: a fault code such as `"Bad"` on a
  numeric stream is kept as text. `value_mode` takes `numeric`, `text` and
  `coalesce` again. App input frames have `value` and `text` columns, and
  `calculate` can return text on a port declared with
  `Output(value_kind="text")`. Null, blank and non-finite values are dropped.
- `[server] engine_path` accepts a `postgres://` URL to keep the engine's store
  in PostgreSQL; the tables go in the URL's `search_path` schema.
  `examples/bulk_ingest` takes `--engine-path` to benchmark it.
- `client.preview(*instances)` (`POST /apps/preview`) and
  `acquirium reload --dry-run` report what installing would do, per app: every
  instance with its scope and status (`ready`, `waiting` or `ambiguous`), what
  each input matched and the stage it reads, whether it is new, redefined,
  rebound or unchanged, the windows to re-evaluate, input rows read, rows
  cleared, and apps downstream of a change. Nothing is published or
  activated. Uses Escapement `Engine.preview`.
- `[server] drain_timeout` (default 10 seconds, `ACQUIRIUM_DRAIN_TIMEOUT`)
  bounds how long shutdown waits for Escapement to publish pending writes. A
  function still running at the deadline is left to the process's exit, and
  the unpublished writes are processed at the next start.
- `engine_status()` includes Escapement's per-operator totals under
  `stats.operators` and rolls them up per app under `apps` (windows, input rows,
  changed rows, compute time).
- `examples/bulk_ingest`: a CSV backfill through a six-app turbidity chain, with
  throughput, per-app work, and a full recomputation check.
- Queries find one output port of an app with `.measurement(app=..., port=...)`.
  A reload rejects an input naming an app the configuration does not list,
  and removing an upstream app whose dependents stay listed. Output points
  record `acq:producedBy`, `acq:outputPort` and `acq:outputScope`.
- App state lists every instance with its scope, status and `matches`
  (streams selected per input), and a warning for each instance that is
  waiting for an input.
- `parameters=` and `scope_parameters={scope: {name: value}}` give each
  instance typed JSON parameters, read as `context["parameters"]`.
  Parameters are part of the instance's version, so a new value repairs that
  instance's history.
- `acquirium reload` (`client.reload()`, `POST /reload`) installs exactly the
  `[[apps]]` and `[[actors]]` the server's configuration lists, all or
  nothing: entries no longer listed are removed, changed ones reinstalled,
  and a failing entry leaves everything as it was. `aq.init` waits for the
  configured apps to install at startup (`GET /startup`).
- Actors may set `state_codec` (such as `aq.PickleCodec`) to keep any object
  as state. The encoded bytes are written under `actor-state/<name>/` in the
  data directory before the checkpoint naming them publishes, so the state
  and the outputs still commit together. A state over
  `actor_state_max_bytes` (64 MiB by default) fails its callback, and a
  checkpoint written by another codec, Python or library version stops the
  actor instead of decoding it.
- Apps accept `aq.Rolling(lookback, step, lookahead=timedelta(0), origin=0)`
  windows. Each output at `t` on the fixed grid reads
  `[t - lookback, t + lookahead]` and a correction repairs every window that
  read it. Requires the Escapement rolling-window release.

### Changed
- A stream registered without a `value_kind` is numeric, as is an MQTT
  stream when `mqtt_value_kind` is not set. A numeric stream still keeps
  values that are not numbers, such as fault codes, as text. Before, such a
  stream read as text until its first number arrived, and the server then
  recorded an inferred kind. Declare `value_kind="text"` for text streams.
  `acquirium migrate` registers a legacy stream that held text with
  `value_kind="text"`.
- **Breaking:** one rule decides which stage a measurement is read at, for
  client query reads, app inputs and actor inputs. A query reads the
  canonical stage however it names the measurement, so a canonical added
  later reaches every reader. `Query.view("exact")` reads the stage the query
  names, such as an intermediate app's own output, and `view("raw")` the
  original readings, now in actor inputs too. Before, a client query that
  named an app (`app=`) or a stream (`stream=`) read exactly that stage, and
  actors ignored the view.
- **Breaking:** a query node given a class URI and no `alias=` is named by
  the URI's local name (`Pump`), as a query declared with `aq.Query()`
  already was; before, a query built with a client used its CURIE
  (`s223:Pump`). In an `aq.Query()`, a `where(id=...)` value that looks like
  a CURIE now also matches the URI it expands to once the server installs
  the query, as it does in a query built with a client.
- Installing the configuration, at startup or with `acquirium reload`,
  resolves the text in its queries and registers actor outputs in process,
  instead of through a client of the server's own HTTP API.
- Drivers send booleans as booleans, and the server stores each by its
  stream's kind. A boolean a driver sends to a text stream that another
  registration declared is now stored as "True" instead of 1.0.
- Driver specs and the WaterTAP `watertap_build_spec`,
  `watertap_solve_spec` and `watertap_change_inputs_spec` load files as
  `[[apps]]` entries do. A file name must be a Python module name, and a file
  named like an installed module is refused instead of shadowing it.
- Experiment endpoints map errors as the readings endpoints do: a bad
  request is still 400, a busy server or a database failure is 503, which the
  client retries, and a server fault is 500 instead of 400.
- Stream registration runs on the server, in one request to the new
  `POST /streams/register`. The server checks the whole call before writing,
  so a conflict changes nothing, then applies the writes under one lock and
  recompiles apps once. Before, the client sent up to six graph writes, each
  of which recompiled apps. Actor outputs register the same way at reload.
- **Breaking:** apps are classes. A subclass of `aq.App` declares `inputs`
  (labels that read exactly one stream), `collection_inputs` (labels that read
  every match), `outputs`, `window` and `freshness`, and defines
  `calculate(self, inputs, context)` or `calculate(self, inputs, context,
  previous)`, which returns a dict with every declared port. `inputs` maps
  each label to a frame with `time`, `value`, `text` and `stream`; a
  collection input's frame adds a column per query alias. The worker builds
  the class without running `__init__`. An instance,
  `App(name, inputs, for_each=None, parameters=, scope_parameters=)`, binds
  each label to a query, a named stream, or another app's
  `upstream.output(port)`, and `for_each` is a query whose matches are the
  instances' scopes. An input with no match makes its instance wait; one with
  several is an error. Outputs attach to an entity scope with
  `s223:hasProperty`, link to a measurement scope's point through
  `acq:outputScope`, and attach to nothing without `for_each`. The context
  holds `output_time`, `window_start`, `window_end`, `scope` and `parameters`.
  Instances are declared at module level with `aq.Query()` and installed
  from `[[apps]]`, whose `spec` names an instance or a list of them. `spec`
  is an entry's only key; an entry with any other key fails the reload. A query
  built without a client keeps text such as `entity("pump")` or
  `quantity_kind="power"` until the server resolves it at install, or
  `client.preview` with the caller's client (`Query.bind`). An input whose streams
  have different units is rejected; normalize them with an `aq.Canonical`
  that sets `unit=`. The examples and the apps documentation use classes.
- **Breaking:** actors are classes. A subclass of `aq.Actor` declares
  `inputs` (labels), `outputs` (`{port: aq.Output()}`), `timers`
  (`{name: "15m"}`) and optionally `state_codec`, and an instance
  `Actor(name, inputs)` binds the labels. `acquirium reload` starts, restarts
  and stops actors to match `[[actors]]`; removing an actor deletes its saved
  state, and a failing entry no longer just logs and skips.
- **Breaking:** The `current` read view is now `canonical`, the default. Readers
  choose `canonical` or `raw`; a query that names an app or a stream reads that
  stage. `stored` is no longer a public view.
- **Breaking:** Timestamp text must be ISO 8601: a date, optionally a time
  after `T` or a space, and optionally an offset. Text without an offset is
  still UTC. Other forms that were inferred before, such as `2026/01/01` or
  `01/02/2026`, are rejected. The client converts timestamps to nanoseconds
  before sending, so an invalid one fails the call before any request.
- Escapement enforces `history_epochs` and the shutdown drain timeout itself,
  and filters reads by value kind before their row limit. Retention advances
  as epochs publish, so history a closed read held is freed by the next write.
- Acquirium requires Escapement 0.2.0 and uses its catalog publication,
  snapshot pinning, module attachment, and grouped writes. The engine
  requires [layout 6 storage](docs/reference/server/storage-migrations.md).
- **Breaking:** app windows take durations as strings such as `"5m"` or as
  `datetime.timedelta` values, instead of integer nanoseconds.
  `FixedBucket(width, origin=0)` and `Rolling(lookback, step, lookahead, origin)`
  replace the `_ns` parameters.
- `aq.Query()` no longer needs `client=None` in an actor or app declaration.
- Plant and property logbook entries use the same SQL store as experiment
  records. Logbook client methods and HTTP endpoints stay available.
- Acquirium depends on `escapement-db`, imported as `escapement`, in place of
  `escapement-next`.
- Acquirium requires DuckDB 2.0 (`duckdb>=2.0.0`) for the experiment ledger. An
  new DuckDB ledger uses the 2.0 storage format.
- `examples/transformation` is a sine-wave polling driver and a Python
  threshold app, installed from `[[apps]]` in the config. The
  first-app tutorial builds it step by step.
- The MQTT driver no longer loses messages it had received but not stored. It
  connects with MQTT 5 and a persistent session under a client ID that stays
  the same across restarts, subscribes at QoS 1 by default (was 0), and
  acknowledges each message only once the server has accepted it. A crash or
  restart redelivers the rest. New settings: `mqtt_client_id`,
  `mqtt_receive_maximum` (default 65535, the protocol's maximum, so one
  driver keeps up with about 20,000 messages a second) and
  `mqtt_session_expiry` (default 7 days).
- The MQTT driver logs `mqtt falling behind` when a broker's receive window
  stays full for most of 30 seconds, meaning the broker is queueing its
  messages, and `mqtt caught up` once it recovers.
- `max_pending_requests` defaults to 100,000 instead of 10,000, so the inbox
  absorbs a longer stall in publication before inserts get 503.
- The bundled Mosquitto config saves its queues every 60 s instead of every
  30 min, and holds up to a million messages or 256 MiB per session instead of
  1000 messages. The driver reference lists the broker settings to check.
- Driver inserts return once the server accepts them, without waiting for
  publication. Event drivers send readings within 0.1 s of arrival instead of
  at the next tick. `IngestDriver.when_accepted(callback)` runs a callback once
  everything added before it is accepted.
- Reads take readings from Escapement as Arrow batches (`query_arrow`) instead
  of one Python object per reading. Reading 1M numbers over HTTP takes 0.08 s
  instead of 0.41 s. Requires the Escapement Arrow-query release.
- Drivers send the requests of a large insert without waiting for each to
  publish; only the last waits. Escapement can then apply many requests in one
  epoch: the bulk-ingest example drops from 102 epochs to 4 (25.5 requests per
  epoch). Requests refused at engine capacity (HTTP 503) are resent after
  `Retry-After` for up to 5 minutes.
- `insert_timeseries`, `insert_timeseries_batch`, `insert_timeseries_arrow` and
  `delete_timeseries` resend a request refused with 503 after `Retry-After`,
  for up to `retry_for` seconds (default 60), as experiment recordings do.
- **Drivers run as plain child processes; Ray is no longer a dependency.**
  Each `[[drivers]]` entry runs as `python -m acquirium.Drivers.runner`, which
  imports the driver itself and reports setup success or failure back to the
  server. A driver stops when its server stops, including when the server is
  killed. `/drivers/list` now includes each driver's `pid`. The `[ray]`
  config section is gone.
- A write request carries at most 10,000 rows. `insert_timeseries_batch`,
  `insert_timeseries_arrow` and driver inserts split larger inputs into
  requests in order, each atomic, and list every request's receipt; only the
  last waits for publication.
- `insert_timeseries(replace=True)` keeps only the supplied rows, removing the
  stream's readings at other timestamps, in the same request as the new rows.
- Client HTTP errors include the server's error message for every endpoint
  (previously some, including `insert_timeseries_arrow`, reported only the
  status code).
- `_import_driver_class` returns only the class.
- Experiments keep their records (Studies, variables, runs, observations,
  artifact bytes, and the graph-metadata outbox) in a SQL ledger, DuckDB or
  PostgreSQL, set with `[server] experiments_path`; it defaults to the engine's
  PostgreSQL database, or `data_dir/experiments.duckdb`. Samples a run records
  are Escapement streams, published before the observations that point at
  them; deleting runs clears their samples after the deletion commits.
  Experiment data recorded with development builds of main, which kept
  samples in SQL, is not migrated.
- Time-series observations record the Escapement epoch they were recorded
  at, as `observation.epoch`; it includes everything written to Escapement
  before the recording. `observation.dataframe(epoch=observation.epoch)`
  reads the samples as recorded, after later corrections.
- Recording samples does not wait for Escapement to publish them: the
  observation commits with the receipt, and reading observations waits for
  it instead. Runs record without waiting on each other.
- `GET /timeseries` accepts `after=<sequence>` to wait for a receipt; a
  stream handle returned by `add()` uses it to read its own samples.
- A recording refused because Escapement's inbox is full returns 503 before
  anything commits, and the client resends it.
- Deleting runs reports only their own samples and clears them with one
  Escapement range delete per stream; `usage()` counts samples without
  reading them. A failed clear at
  server start is logged and retried later instead of stopping the server.
- `Stream.dataframe(end=...)` and stream intervals include samples at `end`
  again; reads are half-open underneath, so the client reads up to just after
  it.
- Query and `DataObject` reads include readings at `end` again, and read a
  bound without an offset as UTC, as `Stream.dataframe` does.
- The test suite runs with plain `pytest`, starting servers in-process with
  `aq.init()`; `compose.testing.yaml`, `acquirium.testing.toml` and the
  `testing-up`, `testing-down` and `integration-test` Make targets are gone.

## [0.4.1] - 2026-11-25

### Added

- `Acquirium` and `AcquiriumClient` take `token=`. The token is sent as
  `Authorization: Bearer <token>` on every request, for a server that sits
  behind a proxy checking access tokens. Acquirium itself does not check
  tokens. A token sent over plain `http` to a host other than the local
  machine raises a warning.
- `server_url` accepts a full address such as `https://example.org/api`, for
  a server reached under a path or through a proxy. `server_port` and
  `use_ssl` are ignored for a full address. A host name with `server_port`
  works as before.

### Fixed

- `insert_metadata()` no longer fails with "unknown node(s), not in any data
  graph" on a node written a moment ago, such as a run that was just started.
  The server updates its query view in the background after a write, and the
  check for the node read the view before the update finished.
- `insert_metadata()` refuses to change a Study variable's unit, quantity kind,
  medium or substance, and says to declare a new variable. A medium change was
  accepted but never reached the variable's run streams; the others failed with
  "does not apply to a entity node".

## [0.4.0] - 2026-11-18

### Added

- Metadata can be written on a stream without looking up its property:
  `acq.stream(source_id, stream_name).insert_metadata({...})`, or
  `acq.insert_metadata(stream, {...})` with the stream handle in place of
  the URI.

- **`acquirium clear`** erases the stored data of a data folder without
  starting a server, and keeps the embeddings of the text matcher.
  `--all` removes the whole folder. It asks for confirmation (`--yes` skips
  it) and refuses while a server is using the folder. With the `timescale`
  backend the readings in Postgres are kept.
- `Query` objects display themselves. `repr(q)` is a summary of the pattern,
  one line per node, and does not contact the server. `print(q)` adds the
  number of matches and the first five rows of `q.metadata()`; a notebook
  cell ending in `q` shows the same. `q.summary()` returns the summary text.
- A stream registered without a `property_uri` can be connected to a plant
  property later: register it again with `property_uri`. The property
  Acquirium generated for the stream is replaced by the given one, and its
  metadata moves along. Its unit, quantity kind, medium, substance and data
  source are added where the plant property has none; a unit that differs
  but is convertible is kept on the stream as the unit its rows are stored
  in, and reads convert. A unit that is not convertible, or a different
  quantity kind or medium, raises `ValueError` and nothing is written, as
  when a stream is registered with a `property_uri` from the start. The keys
  of its own are written on the plant property. For any other key both have
  with different values, the plant property keeps its own and a warning says
  so; use `insert_metadata()` to change it. The label of the generated
  property moves only when the plant property has none.
- `Query.property()` selects properties whether or not a stream holds their
  data. `acq.query().property(has_stream=False)` lists the properties of the
  plant model no stream is connected to; after an entity it selects that
  entity's properties, as in `entity("Pump").property()`.
- `acquirium example init` creates a folder with the example plant: its
  model (`model.ttl`) and the year 2025 of its data (`data.csv`, one row per
  hour by default, `--step` to change it). It does not start a server.
- `property_uri` in `register_streams()` accepts a CURIE with a prefix the
  server binds, such as `"wbs:P1-out-pressure-pa"`, as `metadata()` prints
  them. Before, a CURIE was taken as a URI of its own.
- The property generated for a stream registered without a `property_uri`
  carries `acq:isDisconnected true`, queryable as `is_disconnected`:
  `acq.query().measurement().where(is_disconnected=True)` lists the streams
  not connected to a plant property. Streams registered before this version
  get the mark when they are registered again.

### Changed
- `reprocess_app()` takes its `start` and `end` as text such as
  `"2025-01-01"` as well as `datetime`, like `dataframe(start=...)`. The
  tutorial writes every timestamp as text.
- Registering a connected stream again without a `property_uri` describes
  the property it is connected to. Before, it generated a second property
  for the stream.
- `value_kind` is optional in `register_streams()` and `Driver.declare()`. A
  stream registered without it becomes numeric when it receives its first
  numeric value (a number, or a string that parses as one); until then its
  values are stored and returned as text. Before, such a stream was a text
  stream and stored numbers as text. A declared `value_kind` is never
  changed. Streams already registered keep the kind they have.
- `Driver` no longer infers `value_kind` from the first observed values; the
  server does.

- Acquirium requires DuckDB 2.0 (`duckdb>=2.0.0`). An existing database file
  opens as is and keeps its storage format. A database created by DuckDB 2.0
  uses the 2.0 storage format, which DuckDB 1.x cannot open.
- The DuckDB `timeseries` table no longer has the `UNIQUE (ref_id, ts)`
  constraint. Writes still keep one row per stream and timestamp by deleting
  colliding rows before inserting. Opening an existing database rebuilds the
  table once to drop the constraint; allow space for the replacement table
  when upgrading a large database.
- "Point" is now "property" and "ref" is now "stream", following the WaTr
  ontology and the rest of the interface: `point_uri` → `property_uri`,
  `point_id` → `property_id`, `ref_uri` → `stream_uri`, `ref_name` →
  `stream_name`, `measurement(ref=)` → `measurement(stream=)`, `include_ref` →
  `include_stream`, `include_ref_uris` → `include_stream_uris`,
  `resolve_point_metadata` → `resolve_property_metadata`, `compute_ref_uri` →
  `compute_stream_uri`.
  - The client, driver and app interfaces still accept the old names as
    arguments, as `register_streams` keys, as the `ref_name` column of a
    driver's observations, and as attributes of stream handles. `point` names
    are plain aliases. `ref` names emit a `FutureWarning` and will be removed.
  - Returned dataframes use the new names only: `property_uri`, `property_id`,
    `stream_uri`, `stream_name`, and `stream` in place of the `ref` column.
  - The HTTP API uses the new names only.
  - Opening an existing database renames the columns in place (timeseries
    schema version 3 on DuckDB and 2 on Timescale, experiment schema version
    4). No data is rewritten.
  - Identifiers already stored in graphs keep their form: the placeholder
    `<stream_uri>__point`, `urn:acquirium:derived-point:…` and the `ref_uri`
    field of experiment stream annotations.

### Removed
- **Breaking:** `register_datasource()` on `Acquirium` and `AcquiriumClient`,
  and the `POST /register_datasource` endpoint. The node it wrote was never
  read, and registering streams never required it. Drop the call;
  `register_streams()` is the only registration step.

### Fixed

- The bundled water ontology is registered under its own IRI,
  `https://watermetadata.org/ontology/watr`, in place of
  `urn:nawi-water-ontology`. A model that imports the public IRI, as the
  example plant does, now gets the class hierarchy: `entity("Equipment")`
  returns every piece of equipment, where it returned only two sensors.
  **A model that imports `urn:nawi-water-ontology` has to import the new
  IRI.**
- `entity(type=Not(...))` returns the nodes of every other type. It returned
  nothing when the negated type was the only filter.
- `entity(uri=...)` and the other `uri=` filters match nothing when the URI
  is not in the graph. A mistyped URI used to count as one match.
- A boolean is stored as `1.0`/`0.0` in a numeric or undeclared stream and
  as "True"/"False" in a text stream, on every insert path. Before, the
  client stored `1.0` (and "1.0" in a text stream) while a driver stored the
  text "True", which a numeric stream returned as null.
- A wrong `value_mode` raises a `ValueError` in the client, and the server
  answers 400. Before, the read returned an empty table and the next
  request failed with a connection error.
- A stream registered without a `property_uri` holds one `unit`,
  `quantity_kind`, `medium` and `substance`. Registering it again with
  another value replaces the old one, as it already did for the label.
  Before, the new value was added next to the old one and the unit was not
  checked.
- `insert_metadata()` follows the same rule for these keys. On a generated
  property the new value replaces the one `register_streams()` wrote. On a
  property of the plant model a value that differs from the one the model
  or a stream registration wrote raises `ValueError`. Before, both cases
  left the property with two values.
- The prefixes a plant model declares (`wbs:`) are kept across a restart.
  They used to be lost, so results showed `ns1:P1` and
  `entity(uri="wbs:P1")` failed with "Prefix "wbs" not bound to any
  namespace" in the next session.
- The `acquirium driver` and `acquirium app` commands find the server of a
  config that only sets `[server] port`. They used to read the port from
  `[driver] server_port` alone and fall back to 8000.
- Registering a stream again with a `label` replaces its label. Before, the
  new label was added next to the old one, and `metadata()` listed the stream
  once per label. Registering again without a `label` keeps the label the
  stream has.

## [0.4.0a9] - 2026-11-09

### Removed
- The legacy query builder (`acquirium.Q`, `acq.find_entity()` and the
  `find_related` / `find_data` / `filter_by_*` family). `acq.find_all_data()`
  stays and now builds an explore `Query`; see "Coming from the old
  interface" in the client API reference for the verb-by-verb mapping.
- The Grafana dashboard helpers (`generate_grafana_dashboard()`,
  `add_gauge_panel()`, `add_time_series_panel()`) and the `grafanalib`
  dependency. The Grafana service in `compose.yaml` is unchanged.
- The ignored `lexicon_path` argument of `Acquirium()`.

### Added
- `Query.measurement(uri=...)` pins a measurement node to one point.
- `Query.measurement(ref=...)` keeps only the given streams: a reference
  URI, a `Stream` from `ac.stream(source_id, ref_name)`, or a list of
  either (an empty list matches nothing).
- `Query.insert_log()` and `Query.read_logs()` write and read logbook notes
  on the entities a query matches, as the legacy builder did.
- `DataObject` supports `alias in data`, `iter(data)` and `len(data)`;
  `data["typo"]` raises `KeyError`.
- `DataObject.stream_info()` lists the streams behind an object with the
  `source_id` and `ref_name` their driver registered, and
  `dataframe(streams=...)` / `latest(streams=...)` read only the listed
  streams, by number from that table, by ref URI, or by the `Stream` handle
  `ac.stream(source_id, ref_name)` returns. `ref_info()` is removed.
- `object` experiment variables save any Python object through a codec class
  and rebuild it with `observation.load()`. A codec has a `media_type`,
  `dumps(value) -> bytes`, and `loads(data)`; the declaration stores its
  import path and the server never decodes the bytes. `PickleCodec`,
  `CloudpickleCodec`, `JsonCodec`, and `BytesCodec` are built in, and model
  adapters declare object components with `adapter.object(label, read=...,
  codec=...)`.
- Recording a batch of experiment values is one request and one transaction:
  if any value is rejected, nothing from the batch is saved.
- Experiment metadata is stored in the graph and keeps its exact form: nested
  JSON, nulls, empty containers, dates, and the text of semantic values such as
  units. `variable.metadata` holds only user metadata; the unit, `observed`
  property, and other semantic fields are their own properties. A metadata
  write interrupted by a crash completes when the server restarts. Back up the
  SQL store and the graph together.
- Model adapters declare a model's scalar, text, JSON, table, and time-series
  values with reader functions, under `input` and `output`.
  `sample(at=..., model_time=...)` records the time series and
  `record_values()` the rest; `preview()` shows what would be recorded. The
  optional Pyomo wrapper takes units and descriptions from the selected
  components and refuses a unit override that would need a conversion.
- `insert_metadata()` attaches a value map to a node: on `Acquirium` for one
  node, on a `Query` for every matched node, and as the `metadata` key of a
  stream in `register_streams()`. Built-in keys write their own predicate
  after text resolution, and any other key becomes a user attribute under
  `urn:acquirium:attr#`, nested values and lists flattened to one predicate
  per leaf path. Writing a key replaces it; `None` removes it. The update
  runs in the reserved `metadata` source graph, which the server prunes of
  triples about nodes no other graph mentions.
- User attributes are discovered from the graph and accepted wherever an
  attribute name is: `where()`, `include()` (including `"all"`), `options()`
  and `facets()`, by key or dotted path (`product_info.year`).
- `acq.attr` builds attribute expressions for `where()`: the six comparison
  operators, `.is_in()` and `.exists()` on a path, combined with `&`, `|`
  and `~`. Bound to the server, so `dir(acq.attr)` lists the attributes and
  an unknown name raises where it is written.
- `hide()` and `unhide()` accept a namespace (a string ending in `#` or `/`);
  `urn:acquirium:attr#` is hidden from `via="any"` traversal by default.
- Text resolution has a `role` kind: the s223 role enumeration, the NAWI roles
  that extend it, and whatever a loaded model uses with `s223:hasRole`. A role
  is found by its bare name, so `resolve_text("backwash", kind="role")` returns
  `nawi:Role-Backwash`.
- Studies and Experiments record a calculation's inputs, results, and events.
  `ac.study.define(name)` declares a reusable Study. `study.input(label)`,
  `study.output(label)`, and `study.log(label)` declare variables whose type
  selects storage: `.scalar(unit=...)`, `.text()`, `.json()`, `.file()`,
  `.table()` (Parquet, read back as Polars), and `.timeseries(observed=...)`.
  `study.start(metadata)` starts a run, `variable.record(value)` writes to it,
  and `finish()`, `fail(error)`, and `study.resume(run_id)` manage it. Studies
  need a server, which `aq.init()` starts. Records live in a SQL ledger beside
  the time-series storage, and files, tables, and objects are stored there too,
  saved and deleted with their run. Studies, variables,
  runs, and annotations also get graph nodes, so `study.experiments.where()`
  and `study.variables.where()` take the same filters and `acq.attr`
  expressions as plant queries.
- `record()` converts NumPy values, tuples, and dates to JSON and rejects NaN.
  `aq.register_value_handler(cls, handler)` adds other types. Each variable
  type accepts one kind of value, such as a finite number or boolean for a
  scalar and a string for text; the client and the server both check.
- Each run's time-series output is a stream under source `experiment/<run_id>`
  with its own point carrying `study_id`, `run_id`, and `variable_id`, so
  `ac.query().measurement(run_id=...)` finds it. A declared `observed`
  property is an attribute of that point; plant queries on the property
  return site data only.
- `ac.stream(source_id, name)` and `ac.stream(ref_uri)` return a `Stream`
  handle, and `stream.between(start, end)` selects a range. Recording a range
  to a time-series variable stores a reference whose reads see later data;
  recording its `.dataframe()` stores a copy with the run.
- `.frame()` lists declarations, runs, or observations. `runs.scalars()`
  returns one row per run and one column per scalar variable.
  `observation.dataframe()` reads samples or a table, and
  `observation.read_bytes()` a file.
- `run.annotate_stream(ref_uri, start=..., end=None)` associates an existing
  stream interval with a run, open-ended if needed, and
  `ac.study.stream_annotations()` finds annotations by stream and overlapping
  time.
- `run.delete()`, `runs.delete()`, and `study.delete()` remove runs with
  their observations, samples, and unshared files. `ac.study.clear(confirm=True)`
  removes every Study and nothing else. Running runs, and runs whose streams
  another run uses, are refused. `usage()` reports counts and estimated bytes.
- HTTP endpoints for experiments under `/experiments/`.
- Docs: the "Your first experiment" tutorial, how-to guides for recording
  experiments and comparing runs, and the `examples/pump-tank` example.
- Currency codes such as `USD` resolve as units (`unit:CCY_USD`).

### Fixed
- App outputs keep their timestamps on TimescaleDB when the PostgreSQL
  session's time zone isn't UTC. They were shifted by the session's offset.
- Inserting a TriX graph stores its triples. They were parsed into a plain
  graph, which drops TriX's named graphs, so the insert succeeded and stored
  nothing.
- `validate_graph()` on a server with no ontology shapes, such as one
  `aq.init()` started without a plant model, reports a conforming graph
  instead of failing on an empty shapes graph.

### Changed
- `Query.data()` no longer fetches stream statistics. The `DataObject`
  fetches them in one batch request the first time `total_rows`,
  `time_range` or `bindings` needs them, so `dataframe()`, `latest()` and
  `Query.dataframe()` skip the server-side count of every matched stream.
  That one request covers every stream of the `data()` call and is shared
  with the sub-objects `by()` and `convert_to()` return, so a `by()` loop
  that checks each entity makes one request, not one per entity, and all of
  them read the same snapshot. `refresh_stats()` fetches it again. The repr
  of a lazy object shows its stream count until the statistics are loaded.
- `DataObject.is_empty()`, before the values are fetched, asks the server
  only which streams have a row (`POST /timeseries_exists`, shared the same
  way) instead of counting them, unless the statistics are already loaded.
  On TimescaleDB this stops at each stream's first row: for 100 streams
  holding 30M rows it takes about 5 ms instead of 2 s.
- `cast_value` is validated (`"float"`, `"int"`, `"str"` or `None`) and
  defaults to `None`; `"float"` parses numeric text into `value_numeric`
  without logging, `"int"` returns `Int64` columns and warns when it
  truncates.
- `DataObject.units()` lists the distinct units of each alias's points,
  `metadata()` has a per-point `unit` column, and `convert_to()` converts each
  point from its own unit. `latest()` fetches each point's newest reading and
  takes no alias to report every point. `iter()` is gone; split `d["alias"]`
  on `point_uri` instead.
- A unit conversion that cannot be done is no longer only logged: the
  automatic one raises a `UserWarning` and returns the values as stored, and a
  `convert_to()` that fails at fetch time raises `ValueError`.
- DuckDB and TimescaleDB databases from earlier releases upgrade in place the
  first time the server opens them. A large DuckDB database briefly needs room
  for a second copy of its samples table.
- A SPARQL update no longer forces the ontology closure to be recomputed
  unless it changed the graph's `owl:imports` or `owl:Ontology` triples.
- The query compiler renders `int`, `float`, `bool`, `date` and `datetime`
  filter values as typed literals, so a numeric attribute compares as a number.
- Roles are no longer part of `kind="class"`. `resolve_text("condenser",
  kind="class")` returns the equipment class only; the role needs
  `kind="role"`.

## [0.4.0a8] - 2026-09-17

### Added
- `aq.init()` returns a client and starts a local server when none is running
  for the resolved data directory. With no arguments it loads
  `./acquirium.toml` if present; otherwise it uses a zero-config profile:
  DuckDB and Oxigraph storage under `./.acquirium`, loopback on an ephemeral
  port, one worker, persistent data, and exact-only resolution. `config=`
  takes a TOML path, `data_dir=` selects the local defaults for another
  directory, and `exact_only=` overrides the resolution mode. `recreate = true`,
  `enabled = false` and more than one worker are refused.
- Scripts that resolve to the same data directory share one server. The first
  caller owns it: `aq.shutdown()`, which also runs at normal interpreter exit,
  stops a server this process started and only closes the client otherwise.
  A second `init()` with a different config or `exact_only` setting raises
  instead of attaching. The server log is `<data_dir>/.runtime/server.log`.
- `aq.init(address="https://...")` connects to a separately managed server
  without starting or stopping it.
- `Acquirium.address` and `AcquiriumClient.address`: the URL of the connected
  server.
- `include("all")` adds every metadata attribute that applies to the node.
  `type` and `cp_type` are left out, and on measurement nodes `app` and
  `label` as well. `all` is now a reserved alias: `alias("all")` and
  `alias="all"` raise, and a derived alias of that name is renamed.
- A `label` attribute for `where()`, `include()`, `options()` and the inline
  keywords. It matches the `rdfs:label` of an entity or a stream verbatim.
- `ACQUIRIUM_SELF_HOST` sets the host driver actors use to reach the server,
  ahead of `[driver] server_url`.

### Changed
- A stream registered without a point and without a `label` gets a point
  labeled with its `ref_name` (the CSV column name, for example) instead of
  `{source_id}__{ref_name}`. Note that graphs written by earlier versions are
  not relabeled.
- `aq.init()` prints its progress to stderr. When the server is started
  without `exact_only` and an embedding index is not cached, the wait is
  raised to at least one hour, since building both indexes takes about 15
  minutes and a timeout discards the unfinished index.
- `AcquiriumClient.health()` defaults to a 30 s request timeout instead of
  3 s, and the `health_timeout` wait of `Acquirium(...)` no longer overruns
  its deadline.
- Startup extracts the text-matching concepts with SPARQL inside Oxigraph
  instead of copying the water, s223 and QUDT ontologies into rdflib, which
  took about 25 s on every start. The concept lists are unchanged, so cached
  embedding indexes stay valid.
- Configuration loading is shared by the CLI, the server and `aq.init()`
  (`acquirium.Server.config.load_config`). An empty `ACQUIRIUM_CONFIG` means
  no config file, and suppresses the lookup of `./acquirium.toml`.
- `acquirium server --port 0` is passed through to uvicorn instead of falling
  back to the configured port.
- The shipped `acquirium.toml` sets `exact_only = true`.
- New dependency: `filelock`.

### Changed
- Building the text-matching indexes from scratch is several times faster.
  The default `embedding_model` is now `BAAI/bge-small-en-v1.5-fp32`, the FP32
  export of the same model. The export fastembed ships under
  `BAAI/bge-small-en-v1.5` stores FP16 weights, which ONNX Runtime runs slowly
  on CPU. Surfaces are also embedded once each and in length order, so batches
  are not padded to their longest member. Scores differ from the previous
  default by less than 0.001 and existing embedding caches stay valid. The
  model download grows from 66 MB to 133 MB.

### Fixed
- CURIEs such as `watr:UltrafiltrationUnit` or `quantitykind:Pressure` given as
  a class, relation or attribute value are expanded with the server's prefix
  table, in `client.resolve()` as well. They were sent to text matching
  instead, which fails in exact-only mode and can pick a similar concept
  (`PressureBasedQuantity`) otherwise.
- `GET /namespace/list` serves a stable prefix table. The bundled ontologies are
  loaded as N-Triples, which carries no `@prefix` declarations, so `unit:`,
  `quantitykind:`, `g36:` and acquirium's own namespaces were never bound:
  clients fell back to rdflib's generated `ns1`, `ns2` names, which are assigned
  in whatever order URIs happen to be serialized. The same URI compacted to a
  different CURIE in two clients, and to another one after a restart. The store
  now seeds its namespace manager from a canonical set on every open, and never
  binds a generated name, whether it arrives from rdflib or in an inserted
  model. An inserted model keeps the prefixes it declares for its own
  vocabulary but cannot rename a canonical namespace.
- `measurement(alias=...)` on an empty query accepted an alias that was already
  in use.

## [0.4.0a7] - 2026-09-14

### Added
- Read-only `acquirium app list` and `acquirium app inspect NAME` commands,
  with JSON output and matching HTTP/Python APIs. Inspection includes declared
  output schemas, units, settings, resolved streams, progress, and errors,
  including deployments with no matches or planning failures.
- `Query.context()`: from a measurement, the entity it is about, following a
  named relation (`entity`, `upstream`, `downstream`, or one added with
  `register_relation`). Points on pipes reach the equipment feeding them.
- `max_depth=0` is unbounded on every edge form; `direction=` edges and
  predicate lists compile to transitive property paths.
- Incremental materialization apps on DuckDB and PostgreSQL/TimescaleDB.
  Apps select streams with a semantic query and implement
  `transform(inputs, output, context)`. Grouping is explicitly `per_match`
  or `all_matches`; `aq.output.stream(...)` and `aq.output.named(...)`
  select generated or explicit stream identities independently.
- Correction-aware output replacement. Assigned output windows include removals
  that propagate downstream. Complete buckets (`every`), trailing dependencies
  (`lookback`), and leading dependencies (`lookahead`) determine which input
  and output intervals are recomputed from the latest available readings.
- One bounded materialization executor with per-binding failure isolation,
  coherent database snapshots, transactional output/progress publication, and
  active-generation checks. Long finite work ranges and explicit
  `reprocess_app(name, start, end)` requests use durable cursors.
- App deployment through `client.deploy_app(...)` or `[[apps]]` configuration.
  Source definitions are validated before activation. Query-match changes
  schedule retained output repair; code edits preserve progress and use explicit
  reprocessing to update history.
- App scheduling attributes `backfill`, `batch_delay`, and `min_interval`.
  Durations accept `timedelta` or strings using `ms`, `s`, `m`, `h`, or `d`.
- `StreamSet.in_unit(...)` for unit conversion and `aq.align(inputs)` for
  resampling onto the app's declared clock. Stream descriptors, individual
  matches, the full query result, and calculation windows are available to
  transforms.
- App checks through `client.check_app(...)` and
  `acquirium app check module:Class`. The `--local` option executes in the
  caller's terminal for debugging. `aq.console()` opens an interactive console
  inside a transform.
- Derived stream metadata, generated labels, and producer selection through
  `measurement(app="producer-name")`. The materialization DAG endpoint exposes
  progress, execution status, and errors.

### Changed
- `measurement()` follows a fixed set of attach predicates (`hasProperty`,
  directly or through a connection point, and `actuatedByProperty`), the
  `entity` relation of `context()` read forwards, instead of any predicate.
  Points a sensor `observes` are no longer returned for the sensor; they are
  reached through the equipment or connection point that has them. The query
  no longer scans the whole dataset (two seconds down to milliseconds on the
  DPR model). A deployment attaching points by another predicate adds it with
  `register_relation("entity", ...)`.
- `measurement(direction=...)` searches the flow in places: the source's own
  outlet (or inlet) connection points, then alternately the pipe and the next
  entity with all of its connection points. `nearest` now defaults to `True`
  with a direction, so each source keeps the first place holding a match and
  filters walk past places without one; pass `nearest=False` for every point
  within `max_depth`. The old form filtered the next entity's outlet or inlet
  points only and skipped the source's own connection points.
- `related(direction=..., nearest=True)` is supported the same way instead of
  raising.
- Preserve `insert_timeseries(..., replace=True)` ingestion compatibility on
  DuckDB and TimescaleDB: replacement keeps exactly the supplied rows, including
  clearing with an empty list or inserting into an unwritten stream. One revision
  atomically records the physical replacement and a durable stream reset.
  Downstream apps fully rebuild and propagate resets without retaining deleted
  timestamps for replacement. Ordinary upserts retain omitted timestamps.
  Reset rebuilds supersede pending backfills atomically and retry after failure
  or restart; they load full inputs and can require more time and memory.

## [0.4.0a6] - 2026-09-09

### Changed
- **Timescale timeseries keyed by integer `ref_id`**, matching the DuckDB
  backend. A new `ref_ids` table maps reference URIs to ids; the unique index
  and compression `segmentby` use `ref_id`, and the `timeseries_streams` view
  joins the URI back in. A store whose `timeseries` table is still keyed by
  `ref_uri` is refused at startup; recreate it.
- **One Timescale write path.** Rows become a Polars frame, are COPYed into a
  temporary staging table on the store's own connection, and one
  `INSERT ... SELECT ... ON CONFLICT` merges them into the hypertable, all in a
  single transaction. `upsert_rows` and `replace_rows` both route through it,
  so replace is atomic and the `executemany` loop is gone. The merge input is
  sorted by `(ref_id, ts)` so inserts stay sequential per stream.
- The Timescale hypertable is created without the default `ts` index; every
  store query filters by `ref_id` first, which the unique `(ref_id, ts)` index
  serves. Existing stores keep the old index until recreated or dropped by
  hand.
- `AcquiriumClient` owns one `requests.Session`, so consecutive calls reuse
  the TCP connection instead of opening a new one per request. The Arrow
  streaming reads drain the response to end of stream so the connection
  returns to the pool.
- The client, the `[driver]` self-connect default, the CLI fallback, and the
  shipped `acquirium.toml` files use `127.0.0.1` instead of `localhost` as the
  server host.
- `Manager.timescale` is renamed `Manager.timeseries_store`; it holds
  whichever timeseries backend is configured.

### Fixed
- Windows clients paid about 2 s per request against a local server (#85).
  The server listens on IPv4 only and `localhost` resolves to `::1` first;
  Windows refuses that connection only after ~2 s, and every request opened a
  new connection. The session reuse and the `127.0.0.1` default above remove
  both halves. Configs that set `server_url = "localhost"` explicitly should
  switch to `127.0.0.1` on Windows.
- `watertap_build_spec` with a Windows file path (`C:\path\build.py:fn`) was
  split at the drive-letter colon and failed to import a module named `C`.

### Removed
- The `adbc-driver-postgresql` dependency. The Timescale write path COPYs into
  a staging table on the store's own psycopg connection and no longer needs
  it.

## [0.4.0a5] - 2026-09-02

### Added
- **Exact-only text resolution.** `[server] exact_only = true` (or
  `ACQUIRIUM_EXACT_ONLY=true`) builds the graph and QUDT concept indexes
  without embedding them. Exact matches on names, units, and symbols keep
  resolving; fuzzy text resolves to nothing. No embedding model is downloaded
  or loaded, and nothing is written under `embedding_cache/`, so a server can
  start offline and without the FastEmbed weights.
- `GET /embeddings/status` gains a top-level `semantic` flag, `false` in
  exact-only mode. Both indexes still report `ready` there.

### Changed
- Client-side QUDT resolution (`unit`, `quantity_kind`, and similar fields on
  registration) skips a value that does not resolve, with a warning, instead
  of storing the raw text as a literal.
- Text matcher log lines are prefixed with the index name (`[graph]`,
  `[qudt]`) so the two matchers can be told apart in the server log.

## [0.4.0a4] - 2026-09-01

### Fixed
- Dependency bounds. `pyshifty`, `pyontoenv`, `numpy`, and `ipykernel` were
  declared as either exact pins or open-ended ranges. Published releases
  carried `pyshifty>=0.3.0`, so a fresh `pip install acquirium` pulled
  pyshifty 0.4.x, whose API change crashed the server at startup. All four
  now use compatible-release ranges (`pyshifty>=0.3.0,<0.4`,
  `pyontoenv>=0.6.0,<0.7`, `numpy>=2.3,<3`, `ipykernel>=7.0.1,<8`), so new
  installs stay on tested majors without forcing exact versions on
  downstream environments.

## [0.4.0a3] - 2026-08-30

### Fixed
- CSV ingestion no longer types columns from a 100-row sample; every cell is
  read as text (values were cast to text downstream regardless). Files where a
  numeric column carries a status word (`LOW`, `OK`) past the sample window, or
  holds `0` for hundreds of rows before its first decimal reading, previously
  failed to read.
- `Query.metadata()` (explore and `Q`) infers its result-table column types
  from all rows. A sparse column — a point label bound on few rows — was
  previously typed from the first 100 rows and the first real value failed the
  build.

### Removed
- The `infer_schema_length` CSV driver key: with every cell read as text it
  has no effect.

## [0.4.0a2] - 2026-08-27

### Added
- **Explicit driver-author contract.** Ingest drivers declare streams with
  `declare()` before reporting observations; the platform owns datasource and
  stream registration, value-kind inference, lossless buffering, retry
  retention, and final shutdown flushes. File reads return `FileBatch`, whose
  cursor advances only after successful insertion.
- Public `to_timestamp()` and `to_observations()` driver helpers, including
  native/ISO/common timestamp parsing, split date/time columns, Unix epochs,
  timezone handling, conservative column-name discovery, and explicit
  `date_format` / `day_first` controls.
- `CSVIngestDriver` customization hooks: `prepare_frame(df, path)` runs on the
  raw frame before reshaping and `declare_stream(ref_name)` attaches metadata
  per discovered stream. New config keys `null_values` and
  `infer_schema_length` pass through to the CSV reader.
- **Point labels in displays.** Placeholder points minted at registration get
  a default `rdfs:label` (`<source_id>__<ref_name>`); explore queries fetch
  each data node's label, `DataObject.metadata()` gains a `point_label`
  column, `Query.metadata()` shows `<alias>.label` columns, and wide
  dataframe columns use the label instead of the URI where it is unique.
- Explore query aliases are checked for uniqueness: duplicate explicit
  aliases raise, derived aliases are uniquified.
- Documentation reorganized into tutorials, how-to guides, reference, and
  explanation (`docs/_index.md`), with a query cookbook and driver tutorials.

### Changed
- File-driver configuration is centralized under `[[drivers]]`: `source_id`,
  `watch_dir`, and `glob` are explicit and required. CSV/XLSX/Parquet layout is
  also explicit; stream names are preserved exactly rather than sanitized.
- Driver graph polling has its own cadence, independent of data ticks. Graph
  content and graph-file insertion use separate APIs.
- **Stream registration checks point metadata.** `register_streams()` and
  `resolve_point_metadata()` now live on `AcquiriumClient` (the `Acquirium`
  facade delegates). A stream registered against an existing `point_uri` is
  checked against the graph: missing metadata fields are added, conflicting
  values raise `ValueError` before anything is inserted. A stream without a
  `point_uri` mints a placeholder point (`<ref_uri>__point`); a stream with
  neither `point_uri` nor `ref_name` is rejected.
- A stream unit that differs from its point's unit is accepted when the server
  reports the two convertible; it is recorded on the external reference as the
  storage unit and converted on read. Unconvertible units still raise.
- `Query.dataframe()` and `DataObject.dataframe()` share
  `shape/start/end/limit/order/include_ref/compact` with identical defaults
  (`"wide"`, `compact=True`), so `q.dataframe(...)` equals
  `q.data(...).dataframe(...)`. On `DataObject` the window applies client-side
  to the fetched frame.

### Fixed
- Warm start re-registers any bundled ontology (water, s223, QUDT quantity
  kinds, ref-schema) missing from an existing store instead of skipping
  registration whenever the store held any graph.
- Concurrent `/resolve_record` and `insert_graph` calls could deadlock the
  server on ontoenv's store-backed graph view (GIL/mutex inversion).
  `named_graph()` now returns a cached in-memory copy built under the store
  lock.
- The explore query cache key distinguishes queries run with and without
  ontology dependencies.

### Removed
- **Breaking:** `TabularIngestBase`, implicit per-file datasource identity,
  automatic wide/narrow layout selection, and implicit graph path detection.
  Specialized file drivers now implement `read(path, cursor)` explicitly and
  may call the plain tabular conversion helpers.

## [0.4.0a1] - 2026-08-14

### Added
- **Source-owned graph writes.** Every deployment graph write names its owner: `insert_graph(..., source_id=...)` and `sparql_update(..., source_id=...)` on both `Acquirium` and `AcquiriumClient`, and a `source_id` field on `POST /insert_graph` / `POST /sparql_update`. `"plant"` is the reserved owner of the shared plant model; every other source writes its own graph, whose URI is a pure function of the source ID (`urn:acquirium:graph:data:source:<id>`). Components do not pass an owner themselves: `Driver.insert_graph()` / `Driver.sparql_update()` and `App.insert_graph()` / `App.sparql_update()` always write the component's own graph, and an app's graph owner is `app:<name>` (`acquirium.Apps.base.app_source_id`).
- **Derived query cache with explicit freshness.** The server keeps the inferred graph and the resolved ontology/shape closure in a separate, disposable query dataset. A graph write marks it stale and schedules a single-flight background rebuild; reads return the last complete published generation instead of blocking. `wait_for_fresh=true` (on `/sparql`, `/sparql_json`, and `AcquiriumClient.sparql_query`) waits for pending inference instead.
- **Graph freshness status.** `GET /graph_version` returns `{version, source_version, published_version, is_current, rebuild_in_progress}`; `version` is retained for existing pollers and equals `source_version`. New `Acquirium.graph_status()` / `AcquiriumClient.graph_status()` return the whole document; `graph_version()` still returns the counter.
- **Read-only SPARQL 1.1 Protocol endpoint** `GET /sparql`, accepting SELECT, ASK, CONSTRUCT, and DESCRIBE. The response serialization comes from the `Accept` header (SPARQL Results JSON/XML, CSV, TSV; Turtle, N-Triples, RDF/XML, JSON-LD), defaulting to Results JSON for SELECT/ASK and Turtle for CONSTRUCT/DESCRIBE. Dataset-selection and update protocol parameters are deliberately not exposed.
- `POST /validate_graph`, with `Acquirium.validate_graph()` / `AcquiriumClient.validate_graph()` — SHACL validation of all registered deployment data against the ontology shape closure.
- `docs/graph-backend-architecture.md` and `docs/http-api.md`.
- `make test-timing` — the compose-backed suite plus the slowest test cases (`PYTEST_DURATIONS=0` lists all).
- **Explore query interface.** `acq.explore()` builds the new `Query`: `entity()` / `related()` / `measurement()` pattern verbs; one attribute vocabulary (type, process, cp_type, medium, substance, quantity_kind, unit, enumeration_kind, data_source) shared by `where()` filtering (with `Not()` exclusion and lists-as-OR), `include()` / `drop()` / `with_columns()` column controls (invertible, dotted `"alias.attr"` targeting, `required=`), and `options()` / `facets()` faceted exploration; `alias()` / `refocus()` pointer control; `to_sparql()` / `execute()` / `metadata()` / `data()` / `dataframe()` terminals. Attribute tables are generated into the docstrings of every attribute-taking method.
- **Client-side multi-hop traversal.** `related`/`measurement` traversal runs as client-side BFS instead of join-explosive SPARQL property paths. `via=` takes a predicate, a predicate list, `"any"`/`"all"`, or a step-pattern constant; `direction="upstream"/"downstream"` maps to inspectable constants (`UPSTREAM_EQUIPMENT`, `DOWNSTREAM_EQUIPMENT`, `UPSTREAM_PROPERTY`, `DOWNSTREAM_PROPERTY`); `nearest=` returns closest matches per source; `max_depth` defaults to 3 (`0` = unbounded). Attribute predicates plus `rdfs:subClassOf`, `s223:hasProperty`, `ref:hasExternalReference`, and `s223:cnx` are hidden from `via="any"` by default (`hide()` / `unhide()` / `hidden_predicates()`).
- **Multi-measurement UNION compilation.** Queries with several measurement nodes compile as UNION branches: M+N rows with nulls where a node has no data, instead of a cross product that empties the whole result.
- `kind="process"` resolution: the process taxonomy is its own resolver kind and is excluded from `kind="class"`.
- `POST /sparql_json` accepting a JSON body (resolved traversal queries exceed URL limits); the client always POSTs.
- `POST /resolve_conversion`: joint source/target unit resolution that picks the best *convertible* pair; `DataObject.convert_to` uses it.
- `Acquirium()` waits for `/health` (default 60 s, `health_timeout=None` to skip) and raises `ConnectionError` when the server is unreachable.
- `include(required=True)` drops rows lacking the attribute instead of binding null.

### Changed
- **Breaking: `use_union` / `include_union` renamed to `include_dependencies`** everywhere it selects the ontology/shape closure — `Query.execute()`, `metadata()`, `dataframe()`, `data()`, `options()`, `facets()`, `AcquiriumClient.sparql_query()`, `GET`/`POST /sparql_json`, `GET /sparql`, and `GET /export_graph`. The default stays `True`.
- **Breaking: `source_id` is required on graph writes.** `insert_graph()` and `sparql_update()` take it as a keyword-only argument with no default, and each entry passed to `register_streams()` must carry a non-empty `source_id`.
- **Public graph read views.** Reads expose the deployment graph — the inferred union of every registered source graph — with or without ontology/shape dependencies. Neither view is the plant graph alone; `export_graph(include_dependencies=False)` returns all deployment data rather than just the plant graph.
- App and driver runners poll `graph_status()["source_version"]` instead of `graph_version()` to decide when to rebuild their queries.
- **DuckDB timeseries rows are keyed by an `INTEGER ref_id`** resolved through a new `ref_ids` table, instead of the `ref_uri` string (integer columns prune far better on min-max zonemaps, and the rows are narrower). The API still speaks `ref_uri` and the `timeseries_streams` view joins the string back in, so SQL against the view is unaffected. **Breaking on disk:** a database whose `timeseries` table is keyed by `ref_uri` cannot be opened by this version — recreate it.
- **DuckDB opens a connection per operation** against the shared in-process database instance, so reads no longer wait on writes. Writes are serialised by a lock and each runs in its own transaction; `begin()` / `commit()` / `rollback()` spans use a dedicated transaction connection, and their uncommitted writes are invisible to reads.
- DuckDB keeps no secondary indexes on the `timeseries` table: the `UNIQUE (ref_id, ts)` constraint already serves the point lookups, and ART index maintenance cost every insert and bloated the WAL.
- An explicit `value_mode` now wins over the stream's registered `value_kind`, so a numeric read of a text-kind stream returns the numeric column it filtered on rather than an all-NULL text column.
- The numeric/text value split is vectorized in `acquirium.Storage.values` (`typed_value_series`) instead of running per row — 27–54× faster on bulk insert. Mixed-type batches and ints outside Int64 still take the row-wise path, which preserves their exact semantics.
- Derived-cache publication uses Oxigraph's low-latency `load` for payloads up to 8 MiB and `bulk_load` above it, avoiding SST-file creation for small caches.
- The dependency closure is published as its own query graph unioned at query time, instead of being duplicated into a second combined graph.
- The explore query cache key accounts for `include_dependencies`, so results from the two views no longer collide.
- Explore aliases must be unique: a duplicate explicit `alias()` is rejected, and derived aliases are uniquified.
- The explore builder is the main `Query` interface; the legacy query class is renamed to `Q`.
- `stop_app` takes a required `app_id=`; the never-implemented `run_id=` parameter is gone.
- `Output.event` requires `point_uri` in its signature (it always raised without one).
- Wide dataframes order value columns alphabetically (case-insensitive) after `time`; `metadata()` returns real nulls instead of `"None"` strings; attribute columns interleave directly after their node's column.
- `--verbose` scopes DEBUG to `acquirium.*` loggers; root logging stays at INFO so solver libraries don't flood logs.
- `client.insert_log` defaults `log_time` to timezone-aware UTC.
- pyontoenv upgraded to 0.6.0.

### Fixed
- Derived-cache rebuild race: publication released the store lock before retiring the rebuild owner, so a write landing in that window scheduled no follow-up and left the cache a generation behind for every later read (or raised "derived cache remained stale after rebuild" on a read-only query).
- `validate()` snapshots its inputs under the store lock and runs SHACL outside it; holding the lock across a full validation stalled every concurrent query and write.
- Ontology-graph exclusion is now a live check on graph-URI shape rather than a set frozen at construction, so a source graph registered after startup can no longer be catalogued by OntoEnv as an ontology.
- The value column's type could flip between batches of a single DuckDB read; it is now resolved once per read, probed over the queried range and independent of `LIMIT`.
- `DataObject` alias access returns a stable row order: deduplication maintains order and rows sort on `(time, point_uri)`, which is total. Deployment reads union every source graph, so an alias can cover points registered by several components, and the old time-only sort let a text-valued point land on any row.
- `Driver.source_id` raises a clear error when read before it is set, instead of Python's generic attribute message.
- `AcquiriumClient.insert_graph` raised `NameError` for multi-line RDF text not starting with `<`, `@`, or `#`.
- The embedding model cache honors `FASTEMBED_CACHE_PATH`, so a pre-warmed cache (e.g. in the Docker image) is actually used.
- BENICIA deployment config: `model` and `watch_dir` resolved against the wrong base and the committed historical parquet sat outside the watched directory; the shipped config now replays it.
- Empty `DataObject` keeps its client; `convert_to` on an empty result is a no-op.
- Traversal pruning crash when `include()` was combined with a traversal edge.

### Removed
- The `via=` shortcut system; direction step patterns became inspectable constants.
- `App.docker_image` / `App.entrypoint` / `App.command` (dead since apps moved to Ray actors) and the stale `python -m acquirium.Apps.worker` references in example apps.
- `scripts/benchmark/` (stale; cited files that no longer exist).

## [0.4.0a0] - 2026-07-22

### Added
- **Ray driver backend.** `[[drivers]]` now run as Ray actors managed by the server instead of background threads in the CLI process. New driver-management HTTP endpoints — `POST /drivers/start`, `POST /drivers/stop`, `GET /drivers/list` — and a matching `acquirium driver` CLI group: `acquirium driver start CONFIG`, `acquirium driver list`, and `acquirium driver stop --name X` (each accepting `--server-url` / `--server-port`, or `--config` for the server address).
- **SPARQL UPDATE support.** `AcquiriumClient.sparql_update(update)` and the backing `POST /sparql_update` endpoint run an INSERT/DELETE against the graph store and bump the graph version.
- **App build phase.** New `App.build_app(ctx)` hook, run once during registration, plus an `AppContext.state` field and `AppContext.params`. `Acquirium.register_app(...)` gained a `params=` argument (stored with the app and passed to `build_app` via `ctx.params`) and a `replace=False` argument; `POST /apps/register` gained a `replace` query parameter that gracefully tears down an existing app of the same name before re-registering (otherwise the endpoint returns `409`).
- **App deletion / teardown.** `Acquirium.delete_app(app_id)` and `AcquiriumClient.delete_app(app_id)`, backed by a new `POST /apps/delete` endpoint, which stops the app, strips its registration triples from the graph, kills its actor, and removes its persisted source.
- **App restore after restart.** Apps registered by a previous server run are rebuilt from the persistent graph on startup and their actors respawned (build phase re-run; run phase can rebuild on failure).
- `ParquetIngestDriver` (`acquirium.Drivers.BuiltInDrivers.parquet_ingest:ParquetIngestDriver`) — watches a directory for `*.parquet` / `*.pq` files and ingests new rows, supporting the same wide/narrow/`auto` formats as `CSVIngestDriver` and preserving native column dtypes.
- `CSVIngestDriver` is now exported from the top-level `acquirium` package.
- `Driver.data_dir()` — resolves the Acquirium data directory (env `ACQUIRIUM_DATA_DIR` > `[server] data_dir` > `<config_dir>/.acquirium`) so driver state lands inside the data dir.
- **Python 3.11–3.14 support** (`requires-python` lowered from `>=3.12` to `>=3.11`, with classifiers for 3.11–3.14).
- `streamlit` added to the `watertap` optional extra (for the model-agnostic input GUI in the WaterTAP deployment).
- `Query.metadata()` gained a `use_union` keyword (default `True`).

### Changed
- **Driver execution model.** Drivers no longer run as in-process background threads. `acquirium server` submits `[[drivers]]` to the server to run as Ray actors that connect back over HTTP; `[server] enabled = false` now *submits* the config's `[[drivers]]` to the remote server in `[driver]` (equivalent to `acquirium driver start`) instead of running a local thread loop. File-based driver specs must therefore resolve on the server host.
- **App execution model.** Apps run inside Ray `AppRunner` actors rather than Docker containers. The app's Python source is shipped to the server and loaded by the actor.
- **Package restructure into dedicated packages.** Driver code moved under `acquirium.Drivers`: `acquirium.Driver` → `acquirium.Drivers.Driver`, and `acquirium.BuiltinDrivers.*` → `acquirium.Drivers.BuiltInDrivers.*` (note the capitalization change `Builtin` → `BuiltIn`). This changes `[[drivers]]` `spec` strings — e.g. `acquirium.BuiltinDrivers.system_metrics:SystemMetricsDriver` becomes `acquirium.Drivers.BuiltInDrivers.system_metrics:SystemMetricsDriver` (**Breaking:** existing configs and imports must be updated).
- **`--workers` must be 1.** `acquirium server` now refuses `workers > 1` on every timeseries backend (previously allowed on the timescale backend), because the embedded Oxigraph graph store is single-process (one RocksDB writer). The `-w/--workers` help text and behavior reflect this.
- **App status/listing semantics.** `Acquirium.list_app_runs(app_id=...)` now lists *registered apps*, or one app's build/run status when `app_id` is given (previously listed active keep-alive runs). `run_app`, `stop_app`, `list_app_runs`, and `delete_app` return a rich `AppsResponse` display object.
- **WaterTAPDriver rewritten to a mapping-JSON contract.** The shipped `acquirium.Drivers.BuiltInDrivers.watertap:WaterTAPDriver` is now fully config-driven: it reads points from a model's `watertap-mapping.json` (`properties` → Pyomo variables) and resolves `watertap_build_spec` / `watertap_change_inputs_spec` / `watertap_solve_spec` callables, driving a `build -> change_inputs -> solve` cycle each tick. New config keys include `watertap_mapping_path`, `watertap_build_spec`, `watertap_solve_spec`, `watertap_change_inputs_spec`, `watertap_build_kwargs`, and `watertap_result_attr`.
- **Default driver state location** moved from `<config_dir>/.acquirium/drivers/` to `<data_dir>/drivers/` (see `Driver.data_dir()`), so state lives inside the resolved data directory rather than beside the config file.
- **Graph-store and DuckDB concurrency model** reworked for consistent concurrent querying (DuckDB now follows the vendor-recommended connection model), plus added locking around shared state.
- **Batched stream-ref registration** on the server (new batch registration paths in the DuckDB and TimescaleDB stores) for faster bulk stream registration.
- `pyproject.toml`: added `ray>=2.56.0` to runtime dependencies; pinned `py-rust-stemmers>=0.1.7` via `constraint-dependencies` so `fastembed` installs wheel-only on Python 3.14.

### Removed
- **`docker>=7.1.0`** runtime dependency.
- **Breaking:** `docker_image`, `entrypoint`, and `command` parameters on `Acquirium.register_app(...)`, and the `docker_image`, `module`, `entrypoint`, and `command` fields on the `AppSpec` model / `POST /apps/register` request body. App execution no longer goes through Docker.
- Internal driver-only thread machinery in the CLI (`_run_driver_only_mode`, `_run_driver_loop`) — replaced by the Ray submission path described above.

### Fixed
- **`Query.filter_by_medium`** now filters on the correct predicate (`OF_MEDIUM` instead of `HAS_MEDIUM`), so medium filters match the model's actual property.
- **Class-membership query performance.** `rdf:type` / `subClassOf*` traversals are now anchored at the target class inside a sub-`SELECT`, so Oxigraph evaluates the subclass path backward from the class instead of forward from every typed individual — roughly `~6s → ~0.03s` when a deep-hierarchy vocabulary (e.g. QUDT, ~16k individuals) is in the union graph.
- `Query.metadata()` now de-duplicates its result rows.

## [0.3.1] - 2026-05-29

### Added
- Bundled default ontologies inside the `acquirium` package
  (`acquirium/_ontologies/`): NAWI Water, ASHRAE 223P, QUDT units +
  quantity kinds, and Brick's `ref-schema`. They ship inside the wheel
  and load at server startup — no separate `ontologies/` directory or
  HTTP fetch required.
- Versionless canonical IRIs for QUDT: bundled QUDT 3.2.1 is rewritten
  on load to `https://qudt.org/vocab/unit` and
  `https://qudt.org/vocab/quantitykind`. `owl:versionIRI` is preserved
  so the original version is still recorded in the graph.
- `[ontologies] sources` in `acquirium.toml`: a list of strings (load
  as-is) or `{ source = "...", as = "<canonical IRI>" }` tables (parse,
  rewrite declared ontology IRI to the canonical key, replace any
  pre-existing graph at that IRI). Use this to override a bundled
  ontology with a different file or URL.
- `AcquiriumClient.compact_uri` / `expand_uri` for round-tripping
  between full URIs and `prefix:local` CURIEs, plus
  `AcquiriumClient.namespace_manager` exposing the server's bound
  prefixes as an rdflib `NamespaceManager`.
- `tests/unit/test_bundled_ontologies.py`,
  `tests/unit/test_embedding_cache.py`, and tests covering CURIE
  prefix conversion and namespace transfer on graph insert.

### Changed
- The QUDT converter is now built lazily from the in-store QUDT graph
  (`graph_store.named_graph(QUDT_UNIT_IRI)`) instead of re-parsing the
  bundled TTL. User overrides at the canonical QUDT IRI are honored
  automatically.
- Client URI/CURIE handling now uses rdflib's `NamespaceManager`
  instead of manual longest-prefix string matching; query results and
  metadata render identifiers as compact `prefix:local` CURIEs.
- Prefix bindings declared in inserted Turtle/RDF (`@prefix`) are now
  propagated into the query dataset, so they survive into the
  `/namespace/list` endpoint. `OxigraphGraphStore.namespace_manager`
  now returns the query dataset's manager.
- Query result assembly is unified in the client `DataObject` and the
  wide→long reshape uses native Polars expressions instead of nested
  Python loops.
- Bumped `pyontoenv` to `0.6.0a2`.

### Removed
- `ACQUIRIUM_ONTOLOGY_IRIS`, `ACQUIRIUM_ONTOLOGY_DEPENDENCIES`, and
  `ACQUIRIUM_GRAPH_NAME` environment variables; the legacy
  `[ontologies]` name-to-IRI map and `[server] ontology_dependencies`
  /`graph_name` keys. The bundled IRIs are fixed by the package and
  overrides go through `[ontologies] sources` only.
- `OxigraphGraphStore.qualify_uri`, `_uri`, `register_ontology`,
  `ensure_ontology_root`, and the `qudt_converter` / `base_namespace`
  / `ontologies_dir` constructor parameters on `OxigraphGraphStore` —
  all unused after the refactor. (`Manager.__init__` still accepts
  `qudt_converter` and `qudt_graph` for callers who want to inject a
  pre-built converter.)
- `AcquiriumClient.list_namespaces` and `strip_namespace`, replaced by
  `namespace_manager` / `compact_uri` / `expand_uri`.

## [0.3.0] - 2026-05-27

### Added
- `Driver.state` — a persistent key-value store (`DriverState`) scoped per
  driver instance, surviving restarts. Tabular ingest drivers use it to
  persist per-file row offsets so already-ingested rows are not re-read.
- `acquirium server -v` / `--verbose` (and `ACQUIRIUM_VERBOSE=1`) to enable
  DEBUG logging across `acquirium.*` (server, storage, drivers).
- Backend namespace service: new endpoint exposing the configured
  namespace map; the client now resolves URIs against the server's
  namespace list instead of hardcoding them.
- Public tabular ingest hooks on `TabularIngestBase`: subclassable
  `read_frame`, `ensure_streams_registered`, `skip_cols`, and a
  `_is_timeseries_frame` fast path for drivers that already produce a
  normalized `(ts, ref_name, value)` frame.
- `CSVIngestDriver`: per-column ignore filter (`skip_cols`), applied
  before parsing so excluded columns never enter the polars frame.
- `XLSXIngestDriver`: `skip_cols` is applied to the merged sheet frame
  before slicing.
- `acquirium.internals._log` module with `configure_logging()` and a
  `timed_debug` context manager; FastAPI middleware emits one DEBUG line
  per HTTP request with elapsed ms.

### Changed
- Graph store is now split into separate Oxigraph source and query
  datasets; ontoenv state is persisted under `env_root` and reused across
  restarts so cold startup avoids the full directory crawl.
- Closure-cache invalidation is decoupled from source writes — ordinary
  instance-data inserts no longer trigger an owl:imports closure rebuild.
- Embedding indexes are now deterministic: graph-concept and QUDT-concept
  extraction sort and dedupe their inputs, so successive builds over the
  same vocabulary produce identical embeddings.
- Bundled QUDT ontologies upgraded to **3.2.1** (`qudt_unit.ttl`,
  `qudt_qk.ttl`); the default `_ONTOLOGY_IRIS` map in `OxigraphGraphStore`
  was updated to match the new versioned IRIs.
- `Query` / `DataObject`: `ref_uri` is hidden from results and
  visualisations by default; pass `include_ref_uri=True` to opt back in.
- Tabular driver base module renamed from `_tabular_base` to public
  `tabular_base`; `TabularIngestBase` (no leading underscore) is the
  supported subclass entry point.
- No-op graph-change notifications are now skipped, avoiding spurious
  driver `on_graph_change()` ticks.

### Removed
- **Breaking:** `acquirium.BuiltinDrivers._tabular_base` and
  `_TabularIngestBase` — import from
  `acquirium.BuiltinDrivers.tabular_base` and subclass
  `TabularIngestBase` instead. The compatibility shim has been deleted.
- Bundled `ontologies/Brick.ttl` — no longer referenced by the default
  ontology set.

## [0.2.0] - 2026-05-19

### Added
- `Acquirium.resolve_point_metadata()` — joint resolution of a point's
  semantic fields (`unit`, `quantity_kind`, `medium`, `substance`) so
  related siblings disambiguate each other.
- `AcquiriumClient.resolve_record()` / `resolve_record_uris()` and the
  matching `POST /resolve_record` server endpoint for joint, context-aware
  record resolution.
- `resolve_text` / `Query` text-matching now accepts a `context` argument
  for context-based reranking.
- `ConceptResolver`: a single declarative tiered cascade
  (graph → converter → qudt) that replaces the previous ad-hoc resolution
  paths, with case-sensitive and case-insensitive exact-match tiers before
  semantic fallback.
- `[ontologies]` table in `acquirium.toml` (and `ACQUIRIUM_ONTOLOGY_IRIS`
  env var) to override the ontology IRIs that feed the embedding indexes.

### Changed
- Graph store is now backed by Oxigraph through ontoenv and serves a
  cached data-graph closure; ontoenv's `.ontoenv` metadata lives under the
  configured `env_root`.
- Embedding indexes are built from the ontoenv-loaded vocabulary graphs
  rather than scanning the merged dataset.
- Graph index updates are synchronous and incremental; the async
  freshness / `wait_for_embedding` machinery has been removed and
  `AcquiriumClient.insert_graph()` returns once the indexes reflect the
  new triples.
- Exact matches in `resolve_text` are no longer demoted by a later
  semantic tier.

### Removed
- **Breaking:** `Acquirium.register_stream()`. Use the batched
  `Acquirium.register_streams([{...}])` for a single stream as well.
- **Breaking:** `wait_for_embedding` parameter on
  `AcquiriumClient.insert_graph()` and the `/insert_graph` request body —
  insertion now always waits for index readiness.

## [0.1.1] - 2026-05-19

### Changed
- Default `timeseries_backend` is now `duckdb` when no `acquirium.toml` is
  present, so `pip install acquirium && acquirium server` starts a working
  server with no external services. Set
  `ACQUIRIUM_TIMESERIES_BACKEND=timescale` (or configure it in
  `acquirium.toml`) to opt back into Postgres/TimescaleDB.
- `ipykernel` moved out of the runtime dependency set into a `notebook`
  optional extra; install with `pip install "acquirium[notebook]"`.

## [0.1.0] - 2026-05-19

### Added
- Initial public release on PyPI.
- `acquirium` CLI entry point.
- Client API (`Acquirium`, `Query`, `DataObject`).
- Apps framework (`App`, `Output`, `AppContext`).
- Driver framework (`Driver`, `IngestDriver`, `EventIngestDriver`, `PollingIngestDriver`).
- Built-in drivers and WaterTAP integration (optional `watertap` extra).
- Text matcher backed by FastEmbed with QUDT and graph indexes.
- Grafana dashboard helpers.

[Unreleased]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.1...HEAD
[0.4.1]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a9...v0.4.0
[0.4.0a9]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a8...v0.4.0a9
[0.4.0a8]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a7...v0.4.0a8
[0.4.0a7]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a6...v0.4.0a7
[0.4.0a6]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a5...v0.4.0a6
[0.4.0a5]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a4...v0.4.0a5
[0.4.0a4]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a3...v0.4.0a4
[0.4.0a3]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a2...v0.4.0a3
[0.4.0a2]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a1...v0.4.0a2
[0.4.0a1]: https://github.com/DataDrivenCPS/acquirium/compare/v0.4.0a0...v0.4.0a1
[0.4.0a0]: https://github.com/DataDrivenCPS/acquirium/compare/v0.3.1...v0.4.0a0
[0.3.1]: https://github.com/DataDrivenCPS/acquirium/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/DataDrivenCPS/acquirium/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/DataDrivenCPS/acquirium/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/DataDrivenCPS/acquirium/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/DataDrivenCPS/acquirium/releases/tag/v0.1.0
