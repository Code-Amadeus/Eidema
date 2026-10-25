"""Explicit memory with host-owned authority and SQLite-owned durability."""
from .embeddings import Embedder, LocalE5Embedder
from .models import (
    AccessScope, MemoryScope, SourceSpan, SourceRetirement, Memory, MemoryDetail, OperationResult,
    RecallCandidate, RecallCoverage, RecallResult, StoreStatus, IndexResult,
    MemoryError, MemoryConflict, MemoryNotFound, MemoryValidationError, ForgetTarget, ForgetPreview,
)
from .store import MemoryStore

__all__ = [
    "MemoryStore", "Embedder", "LocalE5Embedder", "AccessScope", "MemoryScope",
    "SourceSpan", "SourceRetirement", "Memory", "MemoryDetail", "OperationResult", "RecallCandidate",
    "RecallCoverage", "RecallResult", "StoreStatus", "IndexResult", "MemoryError",
    "MemoryConflict", "MemoryNotFound", "MemoryValidationError", "ForgetTarget", "ForgetPreview",
]
