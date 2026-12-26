---
title: How-to guides
---

Each guide in this section shows how to do one task with Acquirium.
The guides assume that you followed the [tutorial](../tutorials/_index.md), and most of them use the plant of [5 - A Full Example](../tutorials/a-full-example.md).

## Corrections

- [Correct one reading and check the result](correct-a-reading.md) in a disposable store. Choose between editing a value, removing a timestamp, changing a unit and replaying a calculation.

## Querying

- [Explore a plant model](explore-a-model.md): build a query step by step, and list the values that occur in a model.
- [Debug an empty or unexpected query result](debug-an-empty-query.md): the common causes, each with a way to check it.
- [Query cookbook](query-cookbook.md): queries for common questions about a plant.

## Shared servers

- [Check a server and follow a deployment](observe.md) with the CLI or a notebook.

- [Access data on a shared server](access-a-shared-server.md): connect with an address and an access token, and read data from a server that someone else runs.

## Soft sensors and transforms

- [Take a calculation from analysis to live monitoring](from-analysis-to-monitoring.md) with the building and membrane examples.

- [Write a soft sensor](write-soft-sensors.md) by choosing inputs, windows, outputs, and per-scope settings.
- [Try a transform before deployment](simulate-transforms.md) on local frames or stored readings and compare scores.
- [Install, inspect, and repair transforms](check-deploy-transforms.md) to preview changes, inspect status, and recover a failed calculation.

## Troubleshooting

- Run `acquirium doctor` to check versions, health and what needs attention, and `acquirium doctor --report` to write a bug report. See [Command line](../reference/server/cli.md#acquirium-doctor).

## Experiments

- [Record experiments](record-experiments.md): text, tables, files, objects and logs as variables, failed runs and resuming a run.
- [Record a whole model](record-a-whole-model.md): declare and record every value of a model in one call.
- [Compare experiment runs](compare-experiment-runs.md): one row per run, formulas over the results, selecting and deleting runs.
