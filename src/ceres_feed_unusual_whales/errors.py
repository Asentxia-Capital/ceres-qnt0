"""Reason codes for the Unusual Whales read. Values are never included."""

from __future__ import annotations


class FlowError(ValueError):
    """A stable reason code. The message is the code and nothing else."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)
