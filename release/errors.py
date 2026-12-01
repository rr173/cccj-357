"""Shared error type for the rolling-release service.

Kept in its own module so the package-custody layer and the release engine can
raise the same error without importing each other.
"""

from __future__ import annotations


class ReleaseError(Exception):
    def __init__(self, status: int, code: str, message: str,
                 details: dict | None = None):
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}
        super().__init__(message)

    def body(self) -> dict:
        payload = {"code": self.code, "message": self.message}
        payload.update(self.details)
        return payload
