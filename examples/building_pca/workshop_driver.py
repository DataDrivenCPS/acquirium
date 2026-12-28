"""Two independent channels for the workshop's driver suspension check."""

import acquirium as aq


class Pair(aq.PollingIngestDriver):
    """Report both channels on every poll, even during deletion."""

    def setup(self):
        """Register the channels once at startup."""
        self.declare("left")
        self.declare("right")

    def read(self):
        """Offer both samples to the driver suspension policy."""
        self.add("left", 1.0)
        self.add("right", 2.0)
