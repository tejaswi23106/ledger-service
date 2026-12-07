"""HTTP API (FastAPI). Run with:  uvicorn ledger.api:app

Writes that move money (transfers, holds, captures) REQUIRE an Idempotency-Key header."""

from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager, contextmanager

from fastapi import FastAPI, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg_pool import PoolTimeout
from pydantic import BaseModel, Field, StrictBool, StrictInt

from . import ledger, metrics
from .auth import authenticate
from .config import Settings, get_settings
from .db import close_pool, get_pool
from .errors import APIError, InvalidRequest, RateLimited
from .logging_setup import request_id_var, setup_logging
from .ratelimit import RateLimiter
from .service import Result, execute_write

log = logging.getLogger("ledger.api")


# ---------------------------------------------------------------- request bodies

class AccountIn(BaseModel):
    currency: str = Field(min_length=3, max_length=3)
    name: str = Field(default="", max_length=200)
    allow_overdraft: StrictBool = False


class TransferIn(BaseModel):
    from_account: str
    to_account: str
    amount: StrictInt = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    description: str = Field(default="", max_length=500)


class HoldIn(BaseModel):
    account_id: str
    amount: StrictInt = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    expires_in_seconds: StrictInt | None = Field(default=None, gt=0)


class CaptureIn(BaseModel):
    to_account: str
    amount: StrictInt | None = Field(default=None, gt=0)
    description: str = Field(default="", max_length=500)


class WebhookEndpointIn(BaseModel):
    url: str = Field(max_length=2000)


# ---------------------------------------------------------------- app

def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    setup_logging(settings.log_level)
    limiter = RateLimiter(settings.redis_url, settings.rate_limit_capacity, settings.rate_limit_refill_per_sec)
    @asynccontextmanager
    async def lifespan(_app):
        yield
        close_pool()  # return database connections cleanly on shutdown

    app = FastAPI(title="Ledger", version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.limiter = limiter

    @app.middleware("http")
    async def observe(request: Request, call_next):
        rid = request.headers.get("x-request-id") or uuid.uuid4().hex
        token = request_id_var.set(rid)
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-Id"] = rid
            return response
        finally:
            elapsed = time.perf_counter() - start
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            metrics.HTTP_REQUESTS.labels(request.method, path, str(status)).inc()
            metrics.HTTP_LATENCY.labels(request.method, path).observe(elapsed)
            if path not in ("/metrics", "/health"):
                log.info("request", extra={"fields": {"method": request.method, "path": path,
                                                      "status": status, "ms": round(elapsed * 1000, 2)}})
            request_id_var.reset(token)

    @app.exception_handler(APIError)
    async def api_error(_, exc: APIError):
        headers = {}
        if isinstance(exc, RateLimited):
            headers["Retry-After"] = str(max(1, round(exc.retry_after)))
        return JSONResponse(exc.body(), status_code=exc.status, headers=headers)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_, exc: RequestValidationError):
        first = exc.errors()[0] if exc.errors() else {}
        field = ".".join(str(p) for p in first.get("loc", []) if p != "body")
        err = InvalidRequest(f"{field}: {first.get('msg', 'invalid value')}" if field else "Invalid request body.",
                             code="invalid_parameter")
        return JSONResponse(err.body(), status_code=400)

    @app.exception_handler(PoolTimeout)
    async def overloaded(_, exc: PoolTimeout):
        # Backpressure: every database connection is busy. Answer fast instead of hanging.
        metrics.OVERLOADED.inc()
        return JSONResponse({"error": {"type": "api_error", "code": "overloaded",
                                       "message": "The service is busy; retry shortly."}},
                            status_code=503, headers={"Retry-After": "1"})

    @app.exception_handler(Exception)
    async def unexpected(_, exc: Exception):
        log.exception("unhandled error")
        return JSONResponse({"error": {"type": "api_error", "code": "internal_error",
                                       "message": "Something went wrong on our side."}}, status_code=500)

    # ------------------------------------------------------------ connection + auth
    #
    # Each request borrows a database connection, authenticates and does its work INSIDE ONE
    # synchronous function, so the borrow and the return happen in the same worker thread.
    # (An earlier version borrowed the connection in a FastAPI dependency. Under load every
    # worker thread ended up waiting to borrow a connection while the requests holding the
    # connections waited for a free thread to finish: no progress until a 30 s pool timeout.)
    pool_timeout = settings.db_pool_timeout_seconds

    @contextmanager
    def connection():
        with get_pool(settings).connection(timeout=pool_timeout) as conn:
            yield conn

    @contextmanager
    def session(authorization: str | None):
        """A connection plus the authenticated, rate-limited merchant."""
        with connection() as conn:
            merchant = authenticate(conn, authorization)
            allowed, _tokens, retry_after = limiter.check(merchant.id)
            if not allowed:
                metrics.RATE_LIMITED.inc()
                raise RateLimited(retry_after)
            yield conn, merchant

    def respond(result: Result) -> JSONResponse:
        headers = {"Idempotent-Replayed": "true"} if result.replayed else {}
        return JSONResponse(result.body, status_code=result.status, headers=headers)

    def write(authorization, request: Request, body: dict, op, *, key: str | None, required: bool,
              strategy: str = "pessimistic", status: int = 201) -> JSONResponse:
        with session(authorization) as (conn, merchant):
            merchant.require("write")
            if required and not key:
                raise InvalidRequest("This endpoint requires an Idempotency-Key header.",
                                     code="idempotency_key_required")
            return respond(execute_write(
                conn, merchant.id, lambda c: op(c, merchant), status=status, idem_key=key,
                method=request.method, path=request.url.path, request_body=body,
                lock_seconds=settings.idempotency_lock_seconds,
                max_retries=settings.optimistic_max_retries, strategy=strategy))

    def read(authorization, fn):
        with session(authorization) as (conn, merchant):
            merchant.require("read")
            return fn(conn, merchant)

    # ------------------------------------------------------------ routes

    @app.get("/health")
    def health():
        with connection() as conn:
            conn.execute("SELECT 1")
        return {"status": "ok"}

    @app.get("/metrics")
    def prometheus_metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v1/accounts", status_code=201)
    def create_account(body: AccountIn, request: Request, authorization: str | None = Header(default=None),
                       idempotency_key: str | None = Header(default=None)):
        return write(authorization, request, body.model_dump(),
                     lambda c, m: ledger.create_account(c, m.id, body.currency, body.name, body.allow_overdraft),
                     key=idempotency_key, required=False)

    @app.get("/v1/accounts/{account_id}")
    def get_account(account_id: str, authorization: str | None = Header(default=None)):
        return read(authorization, lambda c, m: ledger.get_account(c, m.id, account_id))

    @app.get("/v1/accounts/{account_id}/balance")
    def get_balance(account_id: str, authorization: str | None = Header(default=None)):
        acc = read(authorization, lambda c, m: ledger.get_account(c, m.id, account_id))
        return {k: acc[k] for k in ("id", "currency", "posted", "pending", "available")}

    @app.get("/v1/accounts/{account_id}/entries")
    def list_entries(account_id: str, limit: int = Query(50, ge=1, le=100),
                     starting_after: int | None = Query(None, ge=1),
                     authorization: str | None = Header(default=None)):
        return read(authorization, lambda c, m: ledger.list_entries(c, m.id, account_id, limit, starting_after))

    @app.post("/v1/transfers", status_code=201)
    def create_transfer(body: TransferIn, request: Request, authorization: str | None = Header(default=None),
                        idempotency_key: str | None = Header(default=None)):
        strategy = settings.lock_strategy
        return write(authorization, request, body.model_dump(),
                     lambda c, m: ledger.post_transfer(c, m.id, body.from_account, body.to_account,
                                                       body.amount, body.currency, body.description, strategy),
                     key=idempotency_key, required=True, strategy=strategy)

    @app.get("/v1/transfers/{transfer_id}")
    def get_transfer(transfer_id: str, authorization: str | None = Header(default=None)):
        return read(authorization, lambda c, m: ledger.get_transfer(c, m.id, transfer_id))

    @app.post("/v1/holds", status_code=201)
    def create_hold(body: HoldIn, request: Request, authorization: str | None = Header(default=None),
                    idempotency_key: str | None = Header(default=None)):
        ttl = body.expires_in_seconds or settings.hold_default_ttl_seconds
        return write(authorization, request, body.model_dump(),
                     lambda c, m: ledger.create_hold(c, m.id, body.account_id, body.amount, body.currency, ttl),
                     key=idempotency_key, required=True)

    @app.get("/v1/holds/{hold_id}")
    def get_hold(hold_id: str, authorization: str | None = Header(default=None)):
        return read(authorization, lambda c, m: ledger.get_hold(c, m.id, hold_id))

    @app.post("/v1/holds/{hold_id}/capture", status_code=201)
    def capture_hold(hold_id: str, body: CaptureIn, request: Request,
                     authorization: str | None = Header(default=None),
                     idempotency_key: str | None = Header(default=None)):
        return write(authorization, request, body.model_dump(),
                     lambda c, m: ledger.capture_hold(c, m.id, hold_id, body.to_account, body.amount,
                                                      body.description),
                     key=idempotency_key, required=True)

    @app.post("/v1/holds/{hold_id}/void")
    def void_hold(hold_id: str, request: Request, authorization: str | None = Header(default=None),
                  idempotency_key: str | None = Header(default=None)):
        return write(authorization, request, {}, lambda c, m: ledger.void_hold(c, m.id, hold_id),
                     key=idempotency_key, required=False, status=200)

    @app.get("/v1/events")
    def list_events(limit: int = Query(50, ge=1, le=100), starting_after: int | None = Query(None, ge=1),
                    authorization: str | None = Header(default=None)):
        return read(authorization, lambda c, m: ledger.list_events(c, m.id, limit, starting_after))

    @app.post("/v1/webhook_endpoints", status_code=201)
    def create_webhook_endpoint(body: WebhookEndpointIn, authorization: str | None = Header(default=None)):
        with session(authorization) as (conn, merchant):
            merchant.require("write")
            return ledger.create_webhook_endpoint(conn, merchant.id, body.url)

    return app


app = create_app()
