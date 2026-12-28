---
title: Acquirium documentation
---

:::{div} version-warning
Acquirium is under rapid development. This documentation only explains version **{{ acquirium_version }}**.
:::

Acquirium is a data-metadata management platform for water treatment plants. It
pairs with [WaTr](https://github.com/DataDrivenCPS/water-ontology), an
ontology for water treatment operations that extends ASHRAE 223P with
treatment processes, substance flows, chemical media and references to
external data sources.

:::{div} sd-text-center sd-fs-2 sd-font-weight-bold sd-mt-5 sd-mb-3
New to Acquirium?
:::

```{button-ref} getting-started
:ref-type: doc
:color: primary
:shadow:
:align: center
:class: sd-fs-4 sd-px-5 sd-py-3 sd-mb-5

Get started
```

## Choose a starting point

A **stream** holds readings over time. A **property** describes what a
stream measures, such as the temperature of a particular tank. If you know
the source and stream name, you can read directly. If you want the
temperature of *every* tank, use the graph to find the matching streams.

| I want to… | Start here |
|---|---|
| Write, read, and correct readings | [Get started](getting-started.md) and [correct a reading](how-to/correct-a-reading.md) |
| Learn streams, metadata, and queries step by step | [Follow the tutorials](tutorials/_index.md) |
| Calculate a derived stream on live data | [Build your first soft sensor](tutorials/advanced/first-soft-sensor.md) |
| Build a multi-stage turbidity alarm | [Build a turbidity alarm pipeline](tutorials/turbidity.md) |
| Write a transform with custom windows and parameters | [Write a soft sensor](how-to/write-soft-sensors.md) |
| Try a transform locally before deploying | [Try a transform before deployment](how-to/simulate-transforms.md) |
| Find sensors by equipment, location, or units | [Explore a model](how-to/explore-a-model.md) and [build a query](reference/query/building.md) |
| Collect readings continuously | [Write a driver](tutorials/advanced/writing-a-driver.md) |
| Monitor a model as readings arrive | [Compare scores and follow a live actor](how-to/from-analysis-to-monitoring.md) |
| Run on a timer and keep state | [Define an actor](reference/actors.md) |
| Compare repeated runs of a model | [Record experiments](how-to/record-experiments.md) |
| Diagnose a server or follow a deployment | [Check a server](how-to/observe.md) and [interpret status](reference/server/cli.md#acquirium-status) |
| Upgrade a server | [Back up, rehearse, and cut over](reference/server/storage-migrations.md) |
| Look up a method, CLI command, or endpoint | [Client methods](reference/client/_index.md#all-items) · [CLI](reference/server/cli.md) · [HTTP](reference/server/http-api.md) |

## Get help and contribute

1. Found a bug or a performance issue? Open a [GitHub issue](https://github.com/DataDrivenCPS/acquirium/issues).
2. Feel free to fork the repo and open a [pull request](https://github.com/DataDrivenCPS/acquirium/pulls).
3. Join our community on [Slack](https://join.slack.com/t/acquirium/shared_invite/zt-4ek0gz21f-M~3mwGxSC1VgyPrzjyq9wQ)

## About this documentation

This documentation follows [Diátaxis](https://diataxis.fr):

- [Tutorials](tutorials/_index.md) are lessons. Start here if you are learning Acquirium.
- [How-to guides](how-to/_index.md) are steps for a specific task.
- [Reference](reference/_index.md) describes every method, config key and endpoint.
- [Explanation](explanation/_index.md) covers how Acquirium works and why.

## Citation

The design is described in [Acquirium: Toward Interoperable Data Driven
Applications in Water Treatment Systems](https://dl.acm.org/doi/abs/10.1145/3744256.3812557)
(BuildSys '26). If you use Acquirium in your work, cite:

```bibtex
@inproceedings{saka2026acquirium,
  title     = {Acquirium: Toward Interoperable Data Driven Applications in Water Treatment Systems},
  author    = {Saka, Umut Mete and Chapin, Fletcher T. and Paul, Lazlo and Anwar, Avia and Struck, Scott and Mauter, Meagan S. and Fierro, Gabe},
  booktitle = {Proceedings of the 13th ACM International Conference on Systems for Energy-Efficient Buildings, Cities, and Transportation (BuildSys '26)},
  year      = {2026},
  publisher = {ACM},
  address   = {Banff, AB, Canada},
  doi       = {10.1145/3744256.3812557}
}
```
