# Consume the change feed

Run this from the repository root with an Acquirium server on port 8000. The
consumer starts with the published history and prints the current readings
once it catches up.

```python
from pathlib import Path

from acquirium import Acquirium
from examples.streaming.consumer import ChangeConsumer

consumer = ChangeConsumer(Acquirium(), Path("stream-checkpoint.json"))
while consumer.poll()["has_more"]:
    pass

print(consumer.values())
```

Call `poll()` again to read new changes. The cursor and the current rows are
saved together after a complete epoch. If the consumer stops partway through
an epoch, it rereads those changes on restart. Keep the checkpoint with the
engine database that issued it.
