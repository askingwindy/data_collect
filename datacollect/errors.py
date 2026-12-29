"""Failures carrying the original per-item rejection evidence."""


class SourceRejected(ValueError):
    """Confirmed source-unit rejection, not a retrieval failure to retry."""
    def __init__(self, reason, message=None):
        super().__init__(message or reason)
        self.reason = reason


class AssemblyRejected(ValueError):
    """Complete materials are ineligible under the content and filtering rules."""

    def __init__(self, message, *, reason_code=None, diagnostics=None):
        super().__init__(message)
        self.reason_code = reason_code
        self.diagnostics = diagnostics or {}


class BodyBelowTokenMinimum(AssemblyRejected):
    """The fully rendered UTF-8 body cannot reach the token minimum."""

    def __init__(self, body_bytes):
        super().__init__('Reference quality: bytes<token_min')
        self.body_bytes = body_bytes


class MissingPRFile(ValueError):
    """A non-deleted patch is absent from the platform's net change list."""
