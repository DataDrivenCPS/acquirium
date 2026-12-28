# Documentation examples

The code of the tutorial pages, as Python scripts and Jupyter notebooks.

Start in an empty folder. Run pages 1 to 4 in order using either the
scripts or the notebooks. Page 1 writes lab readings. Page 2 uses
`acq.read([tds, ph])` to get four readings and `shape="wide"` to line
them up at three timestamps.

For page 5, start in a **second empty folder** and run
`acquirium example init` there. This keeps the lab and plant stores separate.

| page | script | notebook |
|---|---|---|
| 1 - Inserting Data | `1_inserting_data.py` | `1_inserting_data.ipynb` |
| 2 - Querying Data | `2_querying_data.py` | `2_querying_data.ipynb` |
| 3 - Inserting Metadata | `3_inserting_metadata.py` | `3_inserting_metadata.ipynb` |
| 4 - Inserting a Plant Model | `4_inserting_plant_model.py` | `4_inserting_plant_model.ipynb` |
| 5 - A Full Example | `5_a_full_example.py` | `5_a_full_example.ipynb` |

## Advanced topics

| page | files |
|---|---|
| Writing a driver | the `driver/` folder, with its own README |
| Installing a transform | `plant_transforms.py`, `advanced_transforms.py`, `advanced_transforms.ipynb` |
| Running experiments | `advanced_experiments.py`, `advanced_experiments.ipynb` |

- Run the transform and experiments pages in the plant folder after page 5.
  For the transform page, copy `plant_transforms.py` there and add the
  `[[transforms]]` entry shown in the script or notebook to `acquirium.toml`.
  The example writes 1,200,000 W for pump P1 and reads 1,200 kW with
  `kw.dataframe(after=result)`.
- The driver page uses a server of its own. Run it in the `driver/` folder.
