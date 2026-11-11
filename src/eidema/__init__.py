"""Explicit memory with host-owned authority and SQLite-owned durability."""
from .embeddings import Embedder, LocalE5Embedder, prepare_embedding_query
from .models import (
    AccessScope, MemoryScope, SourceSpan, SourceRetirement, Memory, MemoryDetail, OperationResult,
    RecallReference, RecallCandidate, RecallCoverage, RecallResult, StoreStatus, IndexResult,
    MemoryError, MemoryConflict, MemoryNotFound, MemoryValidationError, ForgetTarget, ForgetPreview,
    MutationPreview, SourcePolicySnapshot,
)
from .store import MemoryStore, source_policy_recovery_owner
from .sources import locate_source_quote

__all__ = [
    "MemoryStore", "Embedder", "LocalE5Embedder", "AccessScope", "MemoryScope",
    "SourceSpan", "SourceRetirement", "Memory", "MemoryDetail", "OperationResult", "RecallReference", "RecallCandidate",
    "RecallCoverage", "RecallResult", "StoreStatus", "IndexResult", "MemoryError",
    "MemoryConflict", "MemoryNotFound", "MemoryValidationError", "ForgetTarget", "ForgetPreview",
    "MutationPreview", "SourcePolicySnapshot",
    "prepare_embedding_query", "source_policy_recovery_owner", "locate_source_quote",
]
