# Try a PCA score before changing the deployment

From this directory in a checkout, run the example in the locked environment.

```sh
uv run --locked python run.py
```

[PCAScore](declarations.py) fits principal components to four building sensors
over the previous 30 days, holding out the last hour. It reports how badly the
model reconstructs that hour. At noon UTC on 1 October 2025, the power meter
stops following the flow. The two-component score climbs from 0.022 at 11:00
to 1.570 at 13:00.

[The script](run.py) first calls `PCAScore.simulate` on a wide Polars frame.
It then starts a temporary server with the two-component reference in
[acquirium.toml](acquirium.toml), loads two years of fifteen-minute readings
and finds the building with `client.scopes`. It checks that both trials match
the deployed timestamps and scores exactly. Only the 24 hourly anchors on
October 1 are active. Each gets its full training history.

The last two steps answer different questions.

- `client.simulate(score, parameters={"components": 1}, compare=True)` shows
  the values the one-component model would produce and their differences
  from the installed scores. It leaves the reference unchanged.
- `client.preview(unbounded)` estimates the work that removing the
  [active bounds](../../docs/reference/transforms/transform-class.md#active-bounds)
  would cause without running the model.

For a notebook walkthrough, including debugging a single window and moving a
candidate into configuration, see [Try a transform](../../docs/how-to/simulate-transforms.md).

## Rehearse corrections and recovery

Run from this directory on Linux. Keep Python assertions enabled. Record
`git rev-parse HEAD` with the JSON result so the exact checkout can be
recreated even if several revisions share a package version.

```sh
POLARS_MAX_THREADS=4 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 uv run --locked python workshop.py
```

The script starts its own loopback server with one live worker and one
build worker. It copies the configuration inputs to a temporary directory,
loads the synthetic archive before installing any transform, and destroys
the directory after shutdown. It needs no credentials or existing server.

1. Inspect the scores near noon. The local frame and one day of stored
   inputs must agree exactly. The script counts incoming Arrow rows and
   checks that each sensor's overlapping training history crosses once.
2. Follow the deployment preview, sampled build progress and first output.
   Correct the power meter and check both the score and its downstream
   double. Edit a spare function and then the scaling helper. Only the
   latter changes the installed calculation. Compare the original model
   against the doubled scores.
3. Recompute two disjoint ranges. Pause, correct and resume. An intentional
   error in the sibling model should leave scoring active. Remove both
   branches, verify raw history remains and reinstall the healthy branch.
4. Watch the paired polling driver keep its right channel running while its
   left channel is deleted. The next delivery starts a fresh history. Restart with a
   pause, a correction and a recomputation outstanding, then resume and
   verify the reader and both request receipts.

The final JSON reports Python and package versions, elapsed seconds, transferred rows and peak resident
memory in MiB. Load time includes registration. The first deployment time runs from the reload call until the affected calculations catch up.
`build_samples` contains progress samples for the whole pass, including
the reader. Do not sum them. `background_write_s` is one admission timed
after observing a building pass and is absent if polling misses the build.
`write_s` times correction acknowledgments before waiting for evaluation.
The server peak is the larger of the two server process peaks. Driver and
worker children are excluded. Total time includes startup and restart up
to the last check, excluding final shutdown.
