---
title: Deploying apps
---

## Deployment

`client.deploy(*declarations)` creates or updates apps and canonicals
together. They activate as one plan, ordered so each comes after the apps it
reads; deploying an app whose query names an undeployed app fails. Each
deployment keeps the other deployed apps and validates the full set,
rejecting cycles or outputs with conflicting owners. It returns each app's
inspection, in the order given, with its input `matches` and `warnings`.

`client.preview(*declarations)` reports what the same deployment would do
without changing anything. Each report lists `groups`, the streams each group
binds per input, and `instances`, each group's change with its estimated
windows, input rows, and stored output rows that may be replaced or
retracted. `may_change` flags a dependency that could change the group's
inputs, and `within_limits` checks the counted work against engine limits.

`client.remove(*declarations_or_names)` removes apps together. An app that
another remaining app reads cannot be removed alone. Current outputs are
retracted; historical versions remain, and output ownership stays reserved.

`client.list_apps()` lists the deployed apps and `client.inspect_app(name)`
reports one app's state and compiled operators. For operating steps and
failure recovery, see [deploy and inspect apps](../../how-to/check-deploy-apps.md).

### What deploying captures

Deploying captures each function's file, the local modules it imports, and
pins the installed distributions it imports; see
[What a function is](app-class.md#what-a-function-is). Deploying the same
declaration again changes nothing. Deploying after editing a captured file,
or after upgrading a pinned distribution, recalculates that app's history,
and a preview shows how much work that is. If the worker reports a runtime
mismatch after an upgrade, redeploy the app to accept the current runtime.

Installed libraries come from the worker's Python environment. Manage package
installation, and external assets such as models, as part of the deployment
environment. Complete any work a function spawns before it returns.

### Background refresh

Set `freshness="asynchronous"` on an `aq.App` to run an expensive calculation,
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
