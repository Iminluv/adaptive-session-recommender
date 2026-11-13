"""FastAPI HTTP service for serving recommendations and accepting events."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager
import logging
import os
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncGenerator

# Ensure src/ takes precedence for imports
_SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from fastapi import FastAPI, HTTPException, Query, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from adaptive_recommender.common.logging import get_logger, setup_logging
from adaptive_recommender.common.validation import validate_event
from adaptive_recommender.serving.repositories import (
    BaseServingRepository,
    CassandraServingRepository,
    InMemoryServingRepository,
    ParquetServingRepository,
    resolve_serving_repository,
)
from adaptive_recommender.serving.reranker import RecommenderService

logger = get_logger("adaptive_recommender.api")


# ---------------------------------------------------------
# Prometheus Metrics Accumulator (F-11)
# ---------------------------------------------------------

class PrometheusMetrics:
    """Thread-safe Prometheus plain-text metrics collector."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # Key: (method, handler, status_code) -> count
        self.request_counts: dict[tuple[str, str, str], int] = defaultdict(int)
        # Latency samples for percentile calculations
        self.latencies: list[float] = []
        self.total_duration_seconds: float = 0.0
        self.total_requests_count: int = 0
        self.requests_in_progress: int = 0
        self.max_latency_samples: int = 5000

    def record_request(self, method: str, handler: str, status_code: int, duration_seconds: float) -> None:
        with self._lock:
            self.request_counts[(method, handler, str(status_code))] += 1
            self.total_duration_seconds += duration_seconds
            self.total_requests_count += 1
            self.latencies.append(duration_seconds)
            if len(self.latencies) > self.max_latency_samples:
                self.latencies.pop(0)

    def generate_metrics_text(self, storage_healthy: bool) -> str:
        with self._lock:
            lines: list[str] = [
                "# HELP recommender_http_requests_total Total number of HTTP requests processed by method, handler, and status code.",
                "# TYPE recommender_http_requests_total counter",
            ]
            if self.request_counts:
                for (method, handler, status_code), count in sorted(self.request_counts.items()):
                    safe_handler = handler.replace("\\", "\\\\").replace('"', '\\"')
                    lines.append(
                        f'recommender_http_requests_total{{handler="{safe_handler}",method="{method}",status="{status_code}"}} {count}'
                    )
            else:
                lines.append('recommender_http_requests_total{handler="all",method="all",status="200"} 0')

            lines.extend(
                [
                    "# HELP recommender_http_requests_in_progress Current number of HTTP requests being processed.",
                    "# TYPE recommender_http_requests_in_progress gauge",
                    f"recommender_http_requests_in_progress {max(0, self.requests_in_progress)}",
                    "# HELP recommender_http_request_duration_seconds HTTP request latency summary in seconds.",
                    "# TYPE recommender_http_request_duration_seconds summary",
                ]
            )

            p50 = self._quantile(self.latencies, 0.5)
            p90 = self._quantile(self.latencies, 0.9)
            p99 = self._quantile(self.latencies, 0.99)
            lines.append(f'recommender_http_request_duration_seconds{{quantile="0.5"}} {p50:.6f}')
            lines.append(f'recommender_http_request_duration_seconds{{quantile="0.9"}} {p90:.6f}')
            lines.append(f'recommender_http_request_duration_seconds{{quantile="0.99"}} {p99:.6f}')
            lines.append(f"recommender_http_request_duration_seconds_sum {self.total_duration_seconds:.6f}")
            lines.append(f"recommender_http_request_duration_seconds_count {self.total_requests_count}")

            lines.extend(
                [
                    "# HELP recommender_storage_healthy Serving storage backend health status (1 = healthy, 0 = unhealthy).",
                    "# TYPE recommender_storage_healthy gauge",
                    f"recommender_storage_healthy {1 if storage_healthy else 0}",
                    "",  # Trailing newline required by Prometheus text format
                ]
            )
            return "\n".join(lines)

    @staticmethod
    def _quantile(values: list[float], q: float) -> float:
        if not values:
            return 0.0
        sorted_vals = sorted(values)
        idx = int(round(q * (len(sorted_vals) - 1)))
        return sorted_vals[max(0, min(idx, len(sorted_vals) - 1))]


# ---------------------------------------------------------
# Pydantic Response Models (F-10)
# ---------------------------------------------------------

class HealthResponse(BaseModel):
    status: str = Field(..., description="Operational status of the serving service", example="ok")
    version: str = Field(..., description="Application semantic version", example="0.1.0")
    storage: str = Field(..., description="Status and storage backend description")
    timestamp: str = Field(..., description="UTC ISO-8601 timestamp of health evaluation")


class ProductItemResponse(BaseModel):
    product_id: int = Field(..., description="Unique product identifier")
    category_code: str | None = Field(default=None, description="Taxonomy category code")
    brand: str | None = Field(default=None, description="Manufacturer brand name")
    event_count: int = Field(default=0, description="Total aggregated interaction events")
    unique_users: int = Field(default=0, description="Count of distinct users who interacted")
    average_price: float | None = Field(default=None, description="Average product price")
    popularity_score: float = Field(default=0.0, description="Normalized global popularity score")


class ProductListResponse(BaseModel):
    products: list[ProductItemResponse] = Field(default_factory=list, description="List of product records")
    count: int = Field(..., description="Number of products in the payload")


class EventAcceptedResponse(BaseModel):
    status: str = Field(default="accepted", description="Ingestion acceptance status")
    event_id: str = Field(..., description="Canonical event identifier")
    event_type: str = Field(..., description="Canonical event action type")
    ingest_time: str = Field(..., description="UTC ISO-8601 timestamp when received by serving API")


class RecommendationItemResponse(BaseModel):
    product_id: int = Field(..., description="Product identifier")
    rank: int = Field(..., description="Ordinal recommendation rank (1-based)")
    score: float = Field(..., description="Composite re-ranking score")
    score_components: dict[str, float] = Field(
        default_factory=dict,
        description="Detailed score component weights (als, intent, popularity, brand)",
    )
    category_code: str | None = Field(default=None, description="Product category hierarchy")
    brand: str | None = Field(default=None, description="Product brand")
    price: float | None = Field(default=None, description="Product average price")
    reason: str = Field(..., description="Explainability tag, e.g. long_term_preference or popular_fallback")


class RecommendationResponse(BaseModel):
    user_id: str = Field(..., description="Target user identifier")
    recommendations: list[RecommendationItemResponse] = Field(
        default_factory=list,
        description="Ordered list of recommended products",
    )
    count: int = Field(..., description="Total count of recommendations returned")
    fallback: bool = Field(..., description="True if cold-start popularity fallback was used")


class ErrorResponse(BaseModel):
    code: str = Field(..., description="Machine-readable error identifier")
    message: str = Field(..., description="Human-readable error explanation")
    fix: str = Field(..., description="Actionable remediation guidance")
    recovery: str = Field(..., description="System recovery fallback instructions")
    request_id: str = Field(..., description="Correlation ID for request tracing")
    errors: list[dict[str, Any]] | None = Field(default=None, description="Schema validation failure details")


def create_error_response(
    status_code: int,
    code: str,
    message: str,
    fix: str = "Check request parameters and try again",
    recovery: str = "Contact system operator or verify service health",
    request_id: str | None = None,
    extra: dict[str, Any] | None = None,
) -> JSONResponse:
    content: dict[str, Any] = {
        "code": code,
        "message": message,
        "fix": fix,
        "recovery": recovery,
        "request_id": request_id or str(uuid.uuid4()),
    }
    if extra:
        content.update(extra)
    return JSONResponse(status_code=status_code, content=content)


def create_app(
    repository: BaseServingRepository | None = None,
    kafka_producer: Any | None = None,
    allowed_origins: list[str] | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        yield
        # Graceful shutdown: flush any pending messages without blocking request routes
        producer = getattr(app.state, "producer", None)
        if producer is not None and hasattr(producer, "flush"):
            try:
                producer.flush(timeout=5)
            except Exception as exc:
                logger.warning("Error flushing Kafka producer during shutdown: %s", exc)

    app = FastAPI(
        title="Adaptive Session-Aware Recommender API",
        version="0.1.0",
        description="Serving API exposing ALS candidates, real-time re-ranking, and cold-start fallbacks.",
        lifespan=lifespan,
    )

    # Configure CORS (F-07)
    if allowed_origins is None:
        raw_origins = os.environ.get("ALLOWED_ORIGINS", "*")
        if raw_origins.strip() == "*":
            origins = ["*"]
        else:
            origins = [o.strip() for o in raw_origins.split(",") if o.strip()]
            if not origins:
                origins = ["*"]
    else:
        origins = allowed_origins

    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    data_dir = os.environ.get("DATA_DIR", "data/generated")
    repo = repository or resolve_serving_repository(data_dir=Path(data_dir))
    recommender = RecommenderService(repository=repo, adaptive_enabled=True)
    app.state.repo = repo
    app.state.recommender = recommender

    producer = kafka_producer
    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if producer is None and kafka_bootstrap:
        try:
            import json
            from kafka import KafkaProducer

            producer = KafkaProducer(
                bootstrap_servers=[s.strip() for s in kafka_bootstrap.split(",")],
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=2,
                request_timeout_ms=2000,
            )
        except Exception as exc:
            logger.error("Failed to initialize KafkaProducer with bootstrap %s: %s", kafka_bootstrap, exc)
            producer = None
    app.state.producer = producer

    # Initialize Prometheus metrics collector (F-11)
    metrics_collector = PrometheusMetrics()
    app.state.metrics = metrics_collector

    @app.middleware("http")
    async def request_lifecycle_middleware(request: Request, call_next: Any) -> Any:
        req_id = request.headers.get("X-Request-ID", str(uuid.uuid4()))
        request.state.request_id = req_id
        metrics_collector.requests_in_progress += 1
        start_time = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Request-ID"] = req_id
            return response
        except Exception:
            status_code = 500
            raise
        finally:
            duration = time.perf_counter() - start_time
            metrics_collector.requests_in_progress = max(0, metrics_collector.requests_in_progress - 1)
            route = request.scope.get("route")
            handler = getattr(route, "path", None) or request.url.path
            metrics_collector.record_request(
                method=request.method,
                handler=handler,
                status_code=status_code,
                duration_seconds=duration,
            )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        req_id = getattr(request.state, "request_id", str(uuid.uuid4()))
        return create_error_response(
            status_code=422,
            code="REQUEST_VALIDATION_ERROR",
            message="Request body or query parameter failed validation",
            fix="Correct the payload schema or parameter types",
            recovery="Review the API documentation at /docs",
            request_id=req_id,
            extra={"errors": exc.errors()},
        )

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
        req_id = getattr(request.state, "request_id", str(uuid.uuid4()))
        code = "HTTP_ERROR"
        if exc.status_code == 400:
            code = "BAD_REQUEST"
        elif exc.status_code == 404:
            code = "NOT_FOUND"
        elif exc.status_code == 503:
            code = "SERVICE_UNAVAILABLE"
        return create_error_response(
            status_code=exc.status_code,
            code=code,
            message=str(exc.detail),
            request_id=req_id,
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        req_id = getattr(request.state, "request_id", str(uuid.uuid4()))
        logger.exception("Unhandled server exception: %s", exc)
        return create_error_response(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            code="INTERNAL_SERVER_ERROR",
            message=f"An unexpected internal error occurred: {str(exc) or type(exc).__name__}",
            fix="Check server logs and verify parameter types",
            recovery="Contact system operator or verify service health at /health",
            request_id=req_id,
        )

    @app.get(
        "/health",
        response_model=HealthResponse,
        status_code=status.HTTP_200_OK,
        responses={
            status.HTTP_503_SERVICE_UNAVAILABLE: {
                "model": ErrorResponse,
                "description": "Storage backend unavailable",
            }
        },
    )
    def health_check(request: Request) -> Any:
        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to generate gold candidate artifacts",
                recovery="Check file permissions and data/generated directory",
                request_id=getattr(request.state, "request_id", None),
            )
        return {
            "status": "ok",
            "version": "0.1.0",
            "storage": message,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.get(
        "/metrics",
        response_class=Response,
        status_code=status.HTTP_200_OK,
        responses={
            status.HTTP_200_OK: {
                "content": {"text/plain; version=0.0.4; charset=utf-8": {}},
                "description": "Prometheus-compatible plain-text metrics",
            }
        },
    )
    def get_metrics() -> Response:
        is_healthy = False
        repo = getattr(app.state, "repo", None)
        if repo is not None and hasattr(repo, "is_healthy"):
            try:
                is_healthy, _ = repo.is_healthy()
            except Exception:
                is_healthy = False
        content = app.state.metrics.generate_metrics_text(storage_healthy=is_healthy)
        return Response(content=content, media_type="text/plain; version=0.0.4; charset=utf-8")

    @app.get(
        "/products",
        response_model=ProductListResponse,
        status_code=status.HTTP_200_OK,
        responses={
            status.HTTP_400_BAD_REQUEST: {
                "model": ErrorResponse,
                "description": "Invalid limit parameter",
            },
            status.HTTP_503_SERVICE_UNAVAILABLE: {
                "model": ErrorResponse,
                "description": "Storage backend unavailable",
            },
        },
    )
    def list_products(request: Request, limit: int = Query(default=20)) -> Any:
        if limit <= 0 or limit > 1000:
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_LIMIT",
                message="Limit must be a positive integer between 1 and 1000",
                fix="Provide ?limit=20 with a positive number",
                recovery="Omit limit parameter to use default 20",
                request_id=getattr(request.state, "request_id", None),
            )

        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to populate product data",
                recovery="Check storage health at /health",
                request_id=getattr(request.state, "request_id", None),
            )

        products = app.state.repo.get_products(limit=limit)
        return {
            "products": [
                {
                    "product_id": p.product_id,
                    "category_code": p.category_code,
                    "brand": p.brand,
                    "event_count": p.event_count,
                    "unique_users": p.unique_users,
                    "average_price": p.average_price,
                    "popularity_score": p.popularity_score,
                }
                for p in products
            ],
            "count": len(products),
        }

    @app.get(
        "/products/{product_id}",
        response_model=ProductItemResponse,
        status_code=status.HTTP_200_OK,
        responses={
            status.HTTP_404_NOT_FOUND: {
                "model": ErrorResponse,
                "description": "Product not found",
            },
            status.HTTP_503_SERVICE_UNAVAILABLE: {
                "model": ErrorResponse,
                "description": "Storage backend unavailable",
            },
        },
    )
    def get_product(product_id: int, request: Request) -> Any:
        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to populate product data",
                recovery="Check storage health at /health",
                request_id=getattr(request.state, "request_id", None),
            )
        p = app.state.repo.get_product(product_id)
        if p is None:
            return create_error_response(
                status_code=status.HTTP_404_NOT_FOUND,
                code="PRODUCT_NOT_FOUND",
                message=f"Product {product_id} was not found",
                fix="Check the product ID and try again",
                recovery="List available products at /products",
                request_id=getattr(request.state, "request_id", None),
            )
        return {
            "product_id": p.product_id,
            "category_code": p.category_code,
            "brand": p.brand,
            "event_count": p.event_count,
            "unique_users": p.unique_users,
            "average_price": p.average_price,
            "popularity_score": p.popularity_score,
        }

    @app.post(
        "/events",
        response_model=EventAcceptedResponse,
        status_code=status.HTTP_202_ACCEPTED,
        responses={
            status.HTTP_400_BAD_REQUEST: {
                "model": ErrorResponse,
                "description": "Invalid JSON payload",
            },
            422: {
                "model": ErrorResponse,
                "description": "Canonical schema validation failure",
            },
            status.HTTP_500_INTERNAL_SERVER_ERROR: {
                "model": ErrorResponse,
                "description": "Failed to record session intent in repository",
            },
            status.HTTP_502_BAD_GATEWAY: {
                "model": ErrorResponse,
                "description": "Failed to emit event to streaming message broker",
            },
        },
    )
    async def receive_event(request: Request) -> Any:
        req_id = getattr(request.state, "request_id", str(uuid.uuid4()))
        try:
            payload = await request.json()
        except Exception as exc:
            logger.warning("Invalid JSON payload received: %s", exc)
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_JSON",
                message="Request body must be valid JSON",
                fix="Send a well-formed JSON object",
                recovery="Verify JSON quotes and syntax",
                request_id=req_id,
            )

        event, errors = validate_event(payload)
        if errors:
            error_details = [{"code": e.code, "message": e.message, "field": e.field} for e in errors]
            return create_error_response(
                status_code=422,
                code="VALIDATION_FAILED",
                message="Event failed canonical schema validation",
                fix="Ensure all required fields (schema_version, event_id, event_time, ingest_time, event_type, product_id, event_source) are valid",
                recovery="Check data contracts in docs/designs/PROJECT_CONTEXT_V2.md",
                request_id=req_id,
                extra={"errors": error_details},
            )

        assert event is not None

        # Update live session intent in serving state immediately (off-thread to avoid event loop blocking)
        if event.user_id and event.user_session and event.category_code:
            try:
                await asyncio.to_thread(
                    app.state.repo.record_session_intent,
                    user_id=event.user_id,
                    user_session=event.user_session,
                    category_code=event.category_code,
                    event_type=event.event_type,
                )
            except Exception as exc:
                logger.error("Failed to record session intent for event %s: %s", event.event_id, exc)
                return create_error_response(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    code="INTENT_RECORDING_FAILED",
                    message=f"Failed to record live session intent: {exc}",
                    fix="Check serving storage backend connectivity",
                    recovery="Verify storage connectivity at /health",
                    request_id=req_id,
                )

        # Emit to Kafka asynchronously without calling blocking producer.flush() (F-13)
        if getattr(app.state, "producer", None) is not None:
            topic = os.environ.get("KAFKA_TOPIC", "ecommerce.live")
            key = str(payload.get("user_id") or payload.get("product_id") or "")
            try:
                await asyncio.to_thread(
                    app.state.producer.send,
                    topic,
                    key=key,
                    value=payload,
                )
            except Exception as exc:
                logger.error("Failed to emit event %s to Kafka topic %s: %s", event.event_id, topic, exc)
                return create_error_response(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    code="STREAM_PUBLISH_FAILED",
                    message=f"Failed to publish event to streaming pipeline: {exc}",
                    fix="Verify Kafka broker connectivity and topic health",
                    recovery="Check Kafka cluster status",
                    request_id=req_id,
                )

        return {
            "status": "accepted",
            "event_id": event.event_id,
            "event_type": event.event_type,
            "ingest_time": datetime.now(timezone.utc).isoformat(),
        }

    @app.get(
        "/recommendations/{user_id}",
        response_model=RecommendationResponse,
        status_code=status.HTTP_200_OK,
        responses={
            status.HTTP_400_BAD_REQUEST: {
                "model": ErrorResponse,
                "description": "Invalid limit parameter",
            },
            status.HTTP_503_SERVICE_UNAVAILABLE: {
                "model": ErrorResponse,
                "description": "Storage backend unavailable",
            },
        },
    )
    def get_recommendations(
        user_id: str,
        request: Request,
        limit: int = Query(default=10),
        user_session: str | None = Query(default=None),
    ) -> Any:
        if limit <= 0 or limit > 100:
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_LIMIT",
                message="Limit must be a positive integer between 1 and 100",
                fix="Provide a limit parameter such as ?limit=10",
                recovery="Omit limit parameter to use default 10",
                request_id=getattr(request.state, "request_id", None),
            )

        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to generate recommendations candidates",
                recovery="Check storage health at /health",
                request_id=getattr(request.state, "request_id", None),
            )

        recs, is_fallback = app.state.recommender.get_recommendations(
            user_id=user_id,
            limit=limit,
            user_session=user_session,
        )

        return {
            "user_id": user_id,
            "recommendations": [r.to_dict() for r in recs],
            "count": len(recs),
            "fallback": is_fallback,
        }

    return app


app = create_app()
