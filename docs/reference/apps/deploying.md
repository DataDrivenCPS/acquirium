---
title: Deploying apps
---

## Deployment

`client.deploy_app(app)` creates or updates an app. `list_apps()` lists them;
`inspect_app(name)` reports its state and compiled operators. Each deployment
keeps the other apps and validates the full set, rejecting cycles or outputs
with conflicting owners.

Deployment and inspection report input `matches` and `warnings`. Zero matches
are valid, for example before a driver registers its streams.

`deploy_app(app, dry_run=True)` previews work without activating the change.
Its `instances` entry reports each group's change, estimated windows and input
rows, and stored output rows that may be replaced or retracted. `may_change`
flags a dependency that could change the group's inputs. `within_limits`
checks the counted work against engine limits.

Pass `compare_dependencies=True` with `dry_run=True` to audit saved unscoped
SPARQL selections. `dependency_comparison` reports added and removed groups
and bindings if those selections used the plant graph. An `error` field
means the proposed plan failed validation. Follow the [migration steps](../../how-to/check-deploy-apps.md#audit-saved-app-dependencies)
to declare any derived inputs the comparison identifies.

`client.remove_app(name)` removes an app after its dependants are removed. Its
current outputs are retracted; historical versions remain. Output ownership
stays reserved. For operating steps and failure recovery, see
[deploy and inspect apps](../../how-to/check-deploy-apps.md).

### Deployment files

Paths name files available to the server at deployment. `PythonFunction.from_file`
hashes the calculation and any declared helper sources. Deployment verifies
the hashes and captures the source. The running app continues to use those
bytes if the originals change or are removed. Rebuild the declaration and
redeploy to pick up edits.

Use `helpers={...}` for standalone local Python modules that the worker
should import from captured source. Installed libraries come from the worker's
Python environment. New deployments record the interpreter, Acquirium's
calculation adapter, and the versions of Acquirium, pandas, Polars, PyArrow,
and any additional distributions named in `dependencies=(...)`. This checks
the runtime when a worker loads the calculation. Manage package installation
and external assets such as models as part of the deployment environment.

After a runtime change, explicitly redeploy the app to record the new
environment and recompute history. A dry run can show the work involved.
See [Python functions](app-class.md#python-functions) for the declaration options.

Complete any work spawned by a function before returning.

### Background refresh

Set `freshness="asynchronous"` on `aq.App` to run an expensive calculation,
such as a rolling aggregate over a long history, on Escapement's background
workers. Apps default to `freshness="synchronous"` and evaluate as part of the
epoch that changed their inputs.

The refresher reads a published snapshot and computes the affected windows.
Source writes continue publishing, and readers use the results already
published while the refresh runs. A successful refresh publishes its results
together with updates to synchronous apps that read them.

Window declarations set the event-time calculation intervals. The refresher
runs when work is due. Publishing a deployment or write receipt can precede
the first results from an asynchronous app.

For soft sensors that decide when to train and activate a model, see the
[soft sensor actor examples](../../explanation/soft-sensor-actors.md).

### App status

`inspect_app(name)["app"]` includes `freshness` and `status`. The status can
be `active`, `refreshing` while a background refresh is due or in progress,
`failed` for an evaluation error or a rejected refresh, or `blocked` by an
upstream failure. `pending` describes a plan publication in progress. The
inspection describes the currently published plan.

`stale` indicates that at least one operator is behind. `failures` maps those
operators to the epoch their output reflects and the reason they are behind.
`engine_snapshot()["failures"]` reports the same information by output stream.

Failed calculations retain their last successful outputs. Readers of a failed
synchronous app wait for recovery. Readers of an asynchronous app can continue
using its last published output, including after a failed refresh. Failure
status survives restart. A corrected deployment, changed input, or
`retry_engine()` requests another attempt. Recovery recomputes the affected
branch from current inputs, including missed deletions, before clearing its
failure status. A database commit failure still stops publication globally.

Worker-pool settings and limits are in [server configuration](../server/configuration.md).
