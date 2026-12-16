# Replayable source example

[WorkloadDriver](producer.py) records each request before sending it.
If a reply is lost, the next tick resends the same request ID and data.
Retry while the engine still remembers the request identity. Store the
driver's [checkpoint files](state.py) separately from the engine directory.

The signed change feed and webhook consumer were removed in this beta.
