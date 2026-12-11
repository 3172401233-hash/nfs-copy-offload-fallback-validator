"""Machine-readable errors for the NFS copy validator."""

from __future__ import annotations


class NfsCopyValidatorError(Exception):
    """Base class for all deterministic validator failures."""

    code = "nfs_copy_validator_error"


class ResourceLimitExceeded(NfsCopyValidatorError):
    """A hard cardinality or byte-memory cap was reached."""

    code = "resource_limit_exceeded"

    def __init__(
        self,
        resource: str,
        limit: int,
        current: int | None = None,
        requested: int = 1,
    ) -> None:
        self.resource = resource
        self.limit = limit
        self.current = current
        self.requested = requested
        detail = f"{resource} hard limit {limit} exceeded"
        if current is not None:
            detail += f" (current={current}, requested={requested})"
        super().__init__(detail)


class TokenError(NfsCopyValidatorError):
    """Base class for copy-token validation failures."""

    code = "token_error"


class UnknownToken(TokenError):
    code = "unknown_token"


class TokenNotActive(TokenError):
    code = "token_not_active"


class TokenReused(TokenError):
    """A token bound to one task was presented by another task."""

    code = "token_reused"


class AuthorityViolation(NfsCopyValidatorError):
    """An operation used a stale epoch or committed outside the authority."""

    code = "authority_violation"


class LockConflict(NfsCopyValidatorError):
    """A range lock conflicts with another active owner."""

    code = "lock_conflict"


class LockOwnershipError(NfsCopyValidatorError):
    """A lock or lease was released by a different owner."""

    code = "lock_ownership_error"


class SnapshotMismatch(NfsCopyValidatorError):
    """A switched source or target did not present the pinned snapshot."""

    code = "snapshot_mismatch"


class TargetVersionConflict(NfsCopyValidatorError):
    """The destination changed before the explicit target version was used."""

    code = "target_version_conflict"


class StagingError(NfsCopyValidatorError):
    """A private destination staging area is closed or inconsistent."""

    code = "staging_error"


class CopyOperationFailed(NfsCopyValidatorError):
    """A copy attempt could not complete and no safe commit is possible."""

    code = "copy_operation_failed"
