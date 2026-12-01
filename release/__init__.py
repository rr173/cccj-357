"""Batched rolling release on top of the local merge queue.

Independent instance processes perform the real version switches; this package
orchestrates batches, health-gated promotion, rollback and crash recovery.
"""

from .engine import ReleaseEngine, ReleaseError

__all__ = ["ReleaseEngine", "ReleaseError"]
__version__ = "0.1.0"
