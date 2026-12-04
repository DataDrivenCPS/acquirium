# Streaming examples

Deploy the high-mean alarm from the
[soft sensor calculation guide](../../docs/how-to/write-soft-sensors.md#chain-transforms), then
run the webhook consumer:

```sh
WEBHOOK=https://example.com/hook uv run --locked python -m examples.streaming.alarm_webhook
```

[alarm_webhook.py](alarm_webhook.py) posts when the alarm is raised or cleared.
The [streaming guide](../../docs/how-to/consume-streaming-changes.md) walks
through the change feed, retractions, and cursor checkpoints.

[consumer.py](consumer.py) buffers partial epochs and saves the last complete
epoch's visible rows and cursor together. Restarting rereads uncommitted
pages. Use a checkpoint with the engine database that issued it.
