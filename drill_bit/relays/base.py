"""Base interface for drill-bit relay adapters."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from ..source import SourceTarget


@dataclass
class ProbeInfo:
    relay: str
    target: str
    size: int | None
    ranged: bool
    note: str = ""


class RelayAdapter:
    """Common interface implemented by every relay module."""

    name: str = "base"

    def probe(self, target: SourceTarget) -> ProbeInfo:
        raise NotImplementedError

    def pull(
        self,
        target: SourceTarget,
        output: Path,
        *,
        chunk_mib: int | None = None,
        concurrency: int = 4,
        retries: int = 2,
    ) -> dict:
        raise NotImplementedError
