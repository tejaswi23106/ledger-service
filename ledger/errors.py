"""API errors with a stable machine-readable code. Every error response has the shape
{"error": {"type": ..., "code": ..., "message": ...}}."""

from __future__ import annotations


class APIError(Exception):
    status = 400
    type = "invalid_request_error"
    code = "invalid_request"

    def __init__(self, message: str, code: str | None = None, status: int | None = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code
        if status:
            self.status = status

    def body(self) -> dict:
        return {"error": {"type": self.type, "code": self.code, "message": self.message}}


class InvalidRequest(APIError):
    pass


class Unauthorized(APIError):
    status, type, code = 401, "authentication_error", "invalid_api_key"


class Forbidden(APIError):
    status, type, code = 403, "permission_error", "missing_scope"


class NotFound(APIError):
    status, type, code = 404, "invalid_request_error", "resource_missing"


class Conflict(APIError):
    status, type, code = 409, "conflict_error", "conflict"


class BusinessRuleError(APIError):
    """A valid request that the ledger refuses, e.g. insufficient funds."""

    status, type, code = 422, "ledger_error", "rule_violation"


class RateLimited(APIError):
    status, type, code = 429, "rate_limit_error", "rate_limited"

    def __init__(self, retry_after: float):
        super().__init__("Too many requests; retry later.")
        self.retry_after = retry_after


class OptimisticConflict(Exception):
    """A balance row changed between read and write; the transaction is retried."""
