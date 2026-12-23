from __future__ import annotations


class PoisonPillError(Exception):
    """Non-retryable document error (encrypted, corrupt, decompression bomb, sha256 mismatch)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class TransientError(Exception):
    """Retryable infrastructure error (MinIO 503/timeout, Postgres operational error, network reset)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
