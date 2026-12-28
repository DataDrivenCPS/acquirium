"""Python views of write replies. Keep the HTTP fields available as dictionary keys."""

from collections.abc import Iterable, Mapping
from typing import Any


class Receipt(dict):
    """One admitted request. Publication and error describe the original reply."""

    def __init__(self, fields, *, server: str):
        super().__init__(fields)
        # Sequences are local to one engine. Keep the address out of serialized replies.
        self._server = server

    @property
    def sequence(self) -> int:
        """Sequence to pass as the lower bound of an after= read."""
        return self["sequence"]

    @property
    def published(self) -> bool:
        """Whether the server confirmed publication when it replied."""
        return self["published"]

    @property
    def error(self) -> str | None:
        """Any fault or timeout reported while waiting for publication."""
        return self["error"]


class WriteResult(dict):
    """One insert call, possibly split into several independently admitted requests."""

    @property
    def rows_inserted(self) -> int:
        """Total rows across requests."""
        return self["rows_inserted"]

    @property
    def receipts(self) -> list[Receipt]:
        """Receipts in submission order, including any deduplicated retries."""
        return self["receipts"]

    @property
    def published(self) -> bool:
        """Whether the replies confirm publication of the entire write.

        Earlier chunks can still say pending because only the last waits.
        Publication through the largest sequence covers every earlier one.
        An empty write has nothing to publish.
        """
        latest = max(self.receipts, key=lambda r: r.sequence, default=None)
        return latest is None or latest.published


Write = Receipt | WriteResult | Mapping[str, Any]


def wait_sequence(writes: Write | Iterable[Write], server: str) -> int:
    """Reduce one write or a collection to a single evaluation barrier.

    Plain dictionaries from saved JSON have no address. Their caller must
    ensure they belong to the same store. Zero selects the latest snapshot
    without waiting when the collection is empty.
    """
    if isinstance(writes, (str, bytes)):
        raise TypeError("wait expects write results or receipts")
    if isinstance(writes, Mapping):
        writes = (writes,)
    highest = 0
    for write in writes:
        if not isinstance(write, Mapping):
            raise TypeError("wait expects write results or receipts")
        for receipt in write.get("receipts", (write,)):
            if isinstance(receipt, Receipt) and receipt._server != server:
                raise ValueError("cannot wait for a receipt from another server")
            sequence = receipt.get("sequence") if isinstance(receipt, Mapping) else None
            if type(sequence) is not int or sequence < 0:
                raise ValueError("a receipt needs a nonnegative integer sequence")
            highest = max(highest, sequence)
    return highest


def read_sequence(after, server: str) -> int | None:
    """Accept the same writes as wait(), as well as a saved sequence number."""
    if after is None or type(after) is int:
        return after
    return wait_sequence(after, server)
