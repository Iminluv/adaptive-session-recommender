"""Unit and contract tests for FastAPI recommendation endpoints."""

import sys
from pathlib import Path

# Ensure local src/ takes precedence for imports
_SRC_DIR = str(Path(__file__).resolve().parent.parent.parent / "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import unittest
from unittest.mock import MagicMock
from datetime import datetime, timezone

from fastapi.testclient import TestClient

from adaptive_recommender.serving.repositories import (
    Candidate,
    InMemoryServingRepository,
    ProductStat,
)
from api.main import create_app


class ApiContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.products = [
            ProductStat(product_id=1001, category_code="electronics.smartphone", brand="samsung", event_count=3, unique_users=2, average_price=499.0, popularity_score=1.0),
            ProductStat(product_id=1002, category_code="electronics.smartphone", brand="apple", event_count=2, unique_users=2, average_price=799.0, popularity_score=0.67),
            ProductStat(product_id=1003, category_code="electronics.audio", brand="sony", event_count=1, unique_users=1, average_price=149.0, popularity_score=0.33),
        ]
        self.candidates = [
            Candidate(user_id="user-1", rank=1, product_id=1002, als_score=0.98),
            Candidate(user_id="user-1", rank=2, product_id=1001, als_score=0.85),
        ]
        self.repo = InMemoryServingRepository(
            candidates=self.candidates,
            products=self.products,
        )
        self.app = create_app(repository=self.repo)
        self.client = TestClient(self.app)

    def test_health_endpoint_healthy(self) -> None:
        resp = self.client.get("/health")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["status"], "ok")
        self.assertIn("storage", data)
        self.assertIn("timestamp", data)

    def test_products_endpoint_success_and_limit(self) -> None:
        resp = self.client.get("/products?limit=2")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["count"], 2)
        self.assertEqual(len(data["products"]), 2)
        # Should be sorted by popularity (1001 first with pop=1.0)
        self.assertEqual(data["products"][0]["product_id"], 1001)

    def test_products_endpoint_invalid_limit(self) -> None:
        resp = self.client.get("/products?limit=0")
        self.assertEqual(resp.status_code, 400)
        data = resp.json()
        self.assertEqual(data["code"], "INVALID_LIMIT")
        self.assertIn("fix", data)
        self.assertIn("request_id", data)

    def test_get_product_by_id_success(self) -> None:
        resp = self.client.get("/products/1001")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["product_id"], 1001)
        self.assertEqual(data["brand"], "samsung")

    def test_get_product_by_id_not_found(self) -> None:
        resp = self.client.get("/products/999999")
        self.assertEqual(resp.status_code, 404)
        data = resp.json()
        self.assertEqual(data["code"], "PRODUCT_NOT_FOUND")

    def test_events_endpoint_valid_event(self) -> None:
        now = datetime.now(timezone.utc).isoformat()
        payload = {
            "schema_version": 1,
            "event_id": "test-event-123",
            "event_time": now,
            "ingest_time": now,
            "event_type": "view",
            "product_id": 1001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": 499.0,
            "user_id": "520088904",
            "user_session": "session-123",
            "event_source": "browser",
        }
        resp = self.client.post("/events", json=payload)
        self.assertEqual(resp.status_code, 202)
        data = resp.json()
        self.assertEqual(data["status"], "accepted")
        self.assertEqual(data["event_id"], "test-event-123")

    def test_events_endpoint_invalid_event(self) -> None:
        # Missing required field event_id and negative price
        now = datetime.now(timezone.utc).isoformat()
        payload = {
            "schema_version": 1,
            "event_time": now,
            "ingest_time": now,
            "event_type": "invalid_type",
            "product_id": -5,
            "price": -10.0,
            "event_source": "browser",
        }
        resp = self.client.post("/events", json=payload)
        self.assertEqual(resp.status_code, 422)
        data = resp.json()
        self.assertEqual(data["code"], "VALIDATION_FAILED")
        self.assertIn("errors", data)
        self.assertIn("request_id", data)

    def test_recommendations_known_user(self) -> None:
        resp = self.client.get("/recommendations/user-1?limit=2")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["user_id"], "user-1")
        self.assertFalse(data["fallback"])
        self.assertEqual(data["count"], 2)
        self.assertEqual(data["recommendations"][0]["product_id"], 1002)
        self.assertEqual(data["recommendations"][0]["rank"], 1)
        self.assertEqual(data["recommendations"][0]["reason"], "long_term_preference")

    def test_recommendations_unknown_user_fallback(self) -> None:
        resp = self.client.get("/recommendations/unknown-user-999?limit=2")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["user_id"], "unknown-user-999")
        self.assertTrue(data["fallback"])
        self.assertEqual(data["count"], 2)
        self.assertEqual(data["recommendations"][0]["product_id"], 1001)  # Most popular product
        self.assertEqual(data["recommendations"][0]["reason"], "popular_fallback")

    def test_recommendations_invalid_limit(self) -> None:
        resp = self.client.get("/recommendations/user-1?limit=-1")
        self.assertEqual(resp.status_code, 400)
        data = resp.json()
        self.assertEqual(data["code"], "INVALID_LIMIT")

    def test_openapi_schema_generated(self) -> None:
        """Verify explicit Pydantic response models generate full OpenAPI schemas (F-10)."""
        resp = self.client.get("/openapi.json")
        self.assertEqual(resp.status_code, 200)
        schema = resp.json()
        schemas = schema.get("components", {}).get("schemas", {})
        self.assertIn("HealthResponse", schemas)
        self.assertIn("ProductListResponse", schemas)
        self.assertIn("ProductItemResponse", schemas)
        self.assertIn("EventAcceptedResponse", schemas)
        self.assertIn("RecommendationResponse", schemas)
        self.assertIn("ErrorResponse", schemas)

        # Check endpoints declare response_model schemas
        paths = schema.get("paths", {})
        self.assertIn("/health", paths)
        self.assertIn("200", paths["/health"]["get"]["responses"])
        self.assertIn("/products", paths)
        self.assertIn("200", paths["/products"]["get"]["responses"])
        self.assertIn("/events", paths)
        self.assertIn("202", paths["/events"]["post"]["responses"])
        self.assertIn("/recommendations/{user_id}", paths)
        self.assertIn("200", paths["/recommendations/{user_id}"]["get"]["responses"])

    def test_cors_middleware_headers(self) -> None:
        """Verify CORSMiddleware allows web clients outside Vite proxy to connect (F-07)."""
        resp = self.client.options(
            "/recommendations/user-1",
            headers={
                "Origin": "http://localhost:5173",
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "X-Request-ID",
            },
        )
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.headers.get("access-control-allow-origin"), "http://localhost:5173")
        self.assertIn("GET", resp.headers.get("access-control-allow-methods", ""))

        # GET request includes CORS headers
        get_resp = self.client.get("/health", headers={"Origin": "http://localhost:3000"})
        self.assertEqual(get_resp.status_code, 200)
        self.assertEqual(get_resp.headers.get("access-control-allow-origin"), "http://localhost:3000")

    def test_cors_custom_allowed_origins(self) -> None:
        """Verify custom ALLOWED_ORIGINS whitelist behavior (F-07)."""
        app = create_app(repository=self.repo, allowed_origins=["http://allowed.com"])
        client = TestClient(app)

        resp_allowed = client.get("/health", headers={"Origin": "http://allowed.com"})
        self.assertEqual(resp_allowed.status_code, 200)
        self.assertEqual(resp_allowed.headers.get("access-control-allow-origin"), "http://allowed.com")

        resp_disallowed = client.get("/health", headers={"Origin": "http://malicious.com"})
        self.assertEqual(resp_disallowed.status_code, 200)
        self.assertIsNone(resp_disallowed.headers.get("access-control-allow-origin"))

    def test_events_kafka_async_emission_no_flush(self) -> None:
        """Verify Kafka event emission is asynchronous without blocking producer.flush() (F-13)."""
        mock_producer = MagicMock()
        app = create_app(repository=self.repo, kafka_producer=mock_producer)
        client = TestClient(app)

        now = datetime.now(timezone.utc).isoformat()
        payload = {
            "schema_version": 1,
            "event_id": "test-kafka-async-1",
            "event_time": now,
            "ingest_time": now,
            "event_type": "view",
            "product_id": 1001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": 499.0,
            "user_id": "520088904",
            "user_session": "session-123",
            "event_source": "browser",
        }
        resp = client.post("/events", json=payload)
        self.assertEqual(resp.status_code, 202)
        mock_producer.send.assert_called_once()
        # producer.flush() MUST NOT be called in route to avoid thread starvation
        mock_producer.flush.assert_not_called()

    def test_events_kafka_emission_failure_returns_502(self) -> None:
        """Verify Kafka producer failure returns structured 502 error instead of swallowing (F-02)."""
        mock_producer = MagicMock()
        mock_producer.send.side_effect = RuntimeError("Broker connection timeout")
        app = create_app(repository=self.repo, kafka_producer=mock_producer)
        client = TestClient(app)

        now = datetime.now(timezone.utc).isoformat()
        payload = {
            "schema_version": 1,
            "event_id": "test-kafka-err-1",
            "event_time": now,
            "ingest_time": now,
            "event_type": "view",
            "product_id": 1001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": 499.0,
            "user_id": "520088904",
            "user_session": "session-123",
            "event_source": "browser",
        }
        resp = client.post("/events", json=payload)
        self.assertEqual(resp.status_code, 502)
        data = resp.json()
        self.assertEqual(data["code"], "STREAM_PUBLISH_FAILED")
        self.assertIn("fix", data)
        self.assertIn("recovery", data)
        self.assertIn("request_id", data)

    def test_events_session_intent_failure_returns_500(self) -> None:
        """Verify storage failure in record_session_intent returns structured 500 (F-02)."""
        failing_repo = MagicMock(wraps=self.repo)
        failing_repo.record_session_intent.side_effect = RuntimeError("Cassandra timeout")
        app = create_app(repository=failing_repo)
        client = TestClient(app)

        now = datetime.now(timezone.utc).isoformat()
        payload = {
            "schema_version": 1,
            "event_id": "test-intent-err-1",
            "event_time": now,
            "ingest_time": now,
            "event_type": "view",
            "product_id": 1001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": 499.0,
            "user_id": "520088904",
            "user_session": "session-123",
            "event_source": "browser",
        }
        resp = client.post("/events", json=payload)
        self.assertEqual(resp.status_code, 500)
        data = resp.json()
        self.assertEqual(data["code"], "INTENT_RECORDING_FAILED")
        self.assertIn("fix", data)
        self.assertIn("recovery", data)
        self.assertIn("request_id", data)

    def test_metrics_endpoint_prometheus_exposition(self) -> None:
        """Verify Prometheus /metrics endpoint exports valid plain-text metrics (F-11)."""
        # Execute several API requests
        self.client.get("/health")
        self.client.get("/products?limit=2")
        self.client.get("/recommendations/user-1")

        resp = self.client.get("/metrics")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("text/plain", resp.headers.get("content-type", ""))

        body = resp.text
        # Request counter metrics
        self.assertIn("# HELP recommender_http_requests_total", body)
        self.assertIn("# TYPE recommender_http_requests_total counter", body)
        self.assertIn('recommender_http_requests_total{handler="/health",method="GET",status="200"}', body)
        self.assertIn('recommender_http_requests_total{handler="/products",method="GET",status="200"}', body)
        self.assertIn('recommender_http_requests_total{handler="/recommendations/{user_id}",method="GET",status="200"}', body)

        # In-flight gauge
        self.assertIn("# HELP recommender_http_requests_in_progress", body)
        self.assertIn("# TYPE recommender_http_requests_in_progress gauge", body)

        # Latency summary metrics
        self.assertIn("# HELP recommender_http_request_duration_seconds", body)
        self.assertIn("# TYPE recommender_http_request_duration_seconds summary", body)
        self.assertIn('recommender_http_request_duration_seconds{quantile="0.5"}', body)
        self.assertIn('recommender_http_request_duration_seconds{quantile="0.9"}', body)
        self.assertIn('recommender_http_request_duration_seconds{quantile="0.99"}', body)
        self.assertIn("recommender_http_request_duration_seconds_sum", body)
        self.assertIn("recommender_http_request_duration_seconds_count", body)

        # Storage health gauge
        self.assertIn("# HELP recommender_storage_healthy", body)
        self.assertIn("# TYPE recommender_storage_healthy gauge", body)
        self.assertIn("recommender_storage_healthy 1", body)

    def test_metrics_endpoint_storage_unhealthy(self) -> None:
        """Verify Prometheus metrics reflects storage health = 0 when storage is down (F-11)."""
        unhealthy_repo = MagicMock(wraps=self.repo)
        unhealthy_repo.is_healthy.return_value = (False, "Connection refused")
        app = create_app(repository=unhealthy_repo)
        client = TestClient(app)

        resp = client.get("/metrics")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("recommender_storage_healthy 0", resp.text)

    def test_structured_json_logging(self) -> None:
        """Verify structured JSON logging outputs valid JSON with expected fields (F-04)."""
        import io
        import json
        from adaptive_recommender.common.logging import JSONFormatter, setup_logging

        stream = io.StringIO()
        logger = setup_logging(level="DEBUG", stream=stream, json_format=True, logger_name="test.observability")
        logger.info("Test message", extra={"user_id": "user-42", "metric_val": 3.14})

        output = stream.getvalue().strip()
        record = json.loads(output)
        self.assertEqual(record["message"], "Test message")
        self.assertEqual(record["level"], "INFO")
        self.assertEqual(record["logger"], "test.observability")
        self.assertEqual(record["user_id"], "user-42")
        self.assertEqual(record["extra"]["metric_val"], 3.14)
        self.assertIn("timestamp", record)


if __name__ == "__main__":
    unittest.main()
