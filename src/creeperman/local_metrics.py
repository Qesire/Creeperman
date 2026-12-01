"""Per-invocation accounting for directory scans. No measurements enter artifact identities."""
from dataclasses import dataclass
from typing import NamedTuple


class ProjectionWork(NamedTuple):
    source_bytes: int
    indexed_rows: int | None  # None when the existing projection was reused.
    rejected_rows: int = 0


@dataclass
class DirectoryScan:
    parsed_shards: int = 0
    parsed_bytes: int = 0
    indexed_rows: int = 0
    rejected_rows: int = 0
    reused_projections: int = 0
    reused_projection_bytes: int = 0

    def add(self, work):
        for item in work:
            if item.indexed_rows is None:
                self.reused_projections += 1
                self.reused_projection_bytes += item.source_bytes
            else:
                self.parsed_shards += 1
                self.parsed_bytes += item.source_bytes
                self.indexed_rows += item.indexed_rows
                self.rejected_rows += item.rejected_rows

    def report(self, unique_shards, unique_bytes, seconds):
        parsed_rows = self.indexed_rows + self.rejected_rows
        measured = self.parsed_shards > 0 and seconds > 0
        return {
            "wall_seconds": seconds,
            "parsed_shards": self.parsed_shards,
            "parsed_source_bytes": self.parsed_bytes,
            "parsed_rows": parsed_rows,
            "indexed_rows": self.indexed_rows,
            "quarantined_rows": self.rejected_rows,
            "projection_reused_shards": self.reused_projections,
            "projection_reused_source_bytes": self.reused_projection_bytes,
            "receipt_only_shards": unique_shards - self.parsed_shards - self.reused_projections,
            "receipt_only_source_bytes": unique_bytes - self.parsed_bytes - self.reused_projection_bytes,
            "parsed_rows_per_second": parsed_rows / seconds if measured else None,
            "parsed_mib_per_second": self.parsed_bytes / (1024**2 * seconds) if measured else None,
        }
