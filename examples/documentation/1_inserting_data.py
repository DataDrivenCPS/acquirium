"""1 - Inserting Data

The code of the tutorial page "1 - Inserting Data".
Start in an empty folder. Keep it for pages 2 to 4.
"""

import acquirium as aq

acq = aq.init()

# Stream registration

acq.register_streams([
    {
        "source_id": "lab-import",
        "stream_name": "effluent-tds",
        "value_kind": "numeric",    # optional
    },
    {
        "source_id": "lab-import",
        "stream_name": "effluent-ph",
        "value_kind": "numeric",    # optional
    },
])

# Insert timeseries data

rows = [("2026-08-08 10:00", 412.0),
        ("2026-08-08 10:05", 415.3)]

result = acq.insert_timeseries("lab-import", "effluent-tds", rows)
print(result.rows_inserted)

# Several streams at once:

batch = {
    "effluent-tds": [("2026-08-08 10:10", 418.1)],
    "effluent-ph":  [("2026-08-08 10:10", 7.2)],
}

result = acq.insert_timeseries_batch("lab-import", batch)
print(result.rows_inserted)

# Wait for this batch before reading the matching samples.
ph = acq.stream("lab-import", "effluent-ph")
print(ph.dataframe(after=result)["value"].to_list())

# Inserting the same data twice
#
# With replace=True the stream contains exactly the rows you supply.

result = acq.insert_timeseries("lab-import", "effluent-tds", rows, replace=True)
print(result.rows_inserted)

# An empty list with replace=True clears the stream.

result = acq.insert_timeseries("lab-import", "effluent-tds", [], replace=True)
print(result.rows_inserted)

# Insert the rows again, so the next pages have their data.

acq.insert_timeseries("lab-import", "effluent-tds", rows)

result = acq.insert_timeseries_batch("lab-import", batch)
print(result.rows_inserted)

# Stop Acquirium.

aq.shutdown()
