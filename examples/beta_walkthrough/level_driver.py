"""Publish a synthetic tank level once per second."""

from random import Random

import acquirium as aq


class TankLevelDriver(aq.PollingIngestDriver):
    def setup(self):
        """Declare the stream and start a repeatable simulation."""
        # The source ID comes from acquirium.toml. Declare the stream by name.
        self.declare(
            "level",
            label="Tank level",
            unit="http://qudt.org/vocab/unit/M",
            value_kind="numeric",
        )
        self.sample_number = 0
        self.random = Random(42)

    def read(self):
        """Add one reading with noise and an occasional false spike."""
        # Rise for 24 samples, then start filling the tank again.
        level = 8.0 + 0.2 * (self.sample_number % 24)
        level += self.random.uniform(-0.15, 0.15)
        # Simulate an analyser spike that the canonical transform can remove.
        if self.sample_number % 7 == 6:
            level += 8.0

        # add() timestamps this reading with the current UTC time.
        self.add("level", level)
        self.sample_number += 1
