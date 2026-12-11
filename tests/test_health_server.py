import http.client
import json
import threading
import unittest
from unittest.mock import MagicMock

import app.health_server as health_server
from app.health_server import HealthAndMetricsHandler, ThreadedHTTPServer


class TestHealthServerSearchAndVectorizeRoutes(unittest.TestCase):
    """Unit tests for POST /api/v1/search and POST /api/v1/vectorize in app/health_server.py."""

    def setUp(self):
        self._orig_qdrant = health_server._qdrant_service_ref
        self._orig_vector = health_server._vector_service_ref

        self.mock_qdrant = MagicMock()
        self.mock_vector = MagicMock()
        health_server._qdrant_service_ref = self.mock_qdrant
        health_server._vector_service_ref = self.mock_vector

        self.server = ThreadedHTTPServer(("127.0.0.1", 0), HealthAndMetricsHandler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)
        health_server._qdrant_service_ref = self._orig_qdrant
        health_server._vector_service_ref = self._orig_vector

    def _post(self, path: str, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            if body is None:
                raw = b""
            elif isinstance(body, str):
                raw = body.encode("utf-8")
            else:
                raw = json.dumps(body).encode("utf-8")

            headers = {"Content-Type": "application/json"}
            conn.request("POST", path, body=raw, headers=headers)
            resp = conn.getresponse()
            raw_resp = resp.read().decode("utf-8")
            try:
                parsed = json.loads(raw_resp)
            except json.JSONDecodeError:
                parsed = raw_resp
            return resp.status, resp.getheader("Content-Type"), parsed
        finally:
            conn.close()

    def test_vectorize_success_returns_vector_and_dimension(self):
        self.mock_vector.vectorize_text.return_value = [0.1, 0.2, 0.3, 0.4]

        status, ctype, data = self._post("/api/v1/vectorize", {"text": "ибупрофен 400 мг"})

        self.assertEqual(status, 200)
        self.assertEqual(ctype, "application/json")
        self.assertEqual(data["status"], "success")
        self.assertEqual(data["text"], "ибупрофен 400 мг")
        self.assertEqual(data["vector_dim"], 4)
        self.assertEqual(data["vector"], [0.1, 0.2, 0.3, 0.4])
        self.mock_vector.vectorize_text.assert_called_once_with("ибупрофен 400 мг")

    def test_vectorize_accepts_query_alias_and_empty_returns_400(self):
        self.mock_vector.vectorize_text.return_value = [0.5, 0.6]
        status_ok, _, data_ok = self._post("/vectorize", {"query": "парацетамол"})
        self.assertEqual(status_ok, 200)
        self.assertEqual(data_ok["vector_dim"], 2)

        status_err, _, data_err = self._post("/api/v1/vectorize", {})
        self.assertEqual(status_err, 400)
        self.assertEqual(data_err["status"], "error")
        self.assertEqual(data_err["message"], "text is required")

    def test_vectorize_returns_503_when_vector_service_missing(self):
        health_server._vector_service_ref = None

        status, _, data = self._post("/api/v1/vectorize", {"text": "аспирин"})

        self.assertEqual(status, 503)
        self.assertEqual(data["status"], "error")
        self.assertIn("unavailable", data["message"].lower())

    def test_vectorize_returns_500_on_service_exception(self):
        self.mock_vector.vectorize_text.side_effect = RuntimeError("model error")

        status, _, data = self._post("/api/v1/vectorize", {"text": "аспирин"})

        self.assertEqual(status, 500)
        self.assertEqual(data["status"], "error")
        self.assertIn("model error", data["message"])

    def test_search_success_forwards_limit_and_threshold(self):
        self.mock_vector.vectorize_text.return_value = [0.25, 0.75]
        self.mock_qdrant.search_vector.return_value = [
            {"id": "drug-1", "score": 0.94, "payload": {"name": "Нурофен"}}
        ]

        status, ctype, data = self._post(
            "/api/v1/search",
            {"query": "головная боль", "limit": 5, "score_threshold": 0.7},
        )

        self.assertEqual(status, 200)
        self.assertEqual(ctype, "application/json")
        self.assertEqual(data["status"], "success")
        self.assertEqual(data["query"], "головная боль")
        self.assertEqual(data["count"], 1)
        self.assertEqual(len(data["results"]), 1)
        self.mock_vector.vectorize_text.assert_called_once_with("головная боль")
        self.mock_qdrant.search_vector.assert_called_once_with(
            vector=[0.25, 0.75],
            limit=5,
            score_threshold=0.7,
        )

    def test_search_none_results_normalizes_to_empty_list(self):
        self.mock_vector.vectorize_text.return_value = [0.1, 0.9]
        self.mock_qdrant.search_vector.return_value = None

        status, _, data = self._post("/search", {"text": "редкий препарат"})

        self.assertEqual(status, 200)
        self.assertEqual(data["count"], 0)
        self.assertEqual(data["results"], [])
        self.mock_qdrant.search_vector.assert_called_once_with(
            vector=[0.1, 0.9],
            limit=20,
            score_threshold=None,
        )

    def test_search_missing_query_returns_400(self):
        status, _, data = self._post("/api/v1/search", {"limit": 10})

        self.assertEqual(status, 400)
        self.assertEqual(data["status"], "error")
        self.assertEqual(data["message"], "query is required")
        self.mock_vector.vectorize_text.assert_not_called()

    def test_search_returns_503_when_services_missing(self):
        health_server._vector_service_ref = None
        status_vec, _, _ = self._post("/api/v1/search", {"query": "test"})
        self.assertEqual(status_vec, 503)

        health_server._vector_service_ref = self.mock_vector
        health_server._qdrant_service_ref = None
        status_qd, _, _ = self._post("/api/v1/search", {"query": "test"})
        self.assertEqual(status_qd, 503)

    def test_search_empty_vector_returns_500(self):
        self.mock_vector.vectorize_text.return_value = []

        status, _, data = self._post("/api/v1/search", {"query": "ибупрофен"})

        self.assertEqual(status, 500)
        self.assertEqual(data["status"], "error")
        self.assertEqual(data["message"], "Vectorization failed")
        self.mock_qdrant.search_vector.assert_not_called()

    def test_search_invalid_json_returns_500_and_unknown_post_returns_404(self):
        status_bad, _, data_bad = self._post("/api/v1/search", "{bad-json")
        self.assertEqual(status_bad, 500)
        self.assertEqual(data_bad["status"], "error")

        status_404, _, data_404 = self._post("/api/v1/unknown", {"query": "x"})
        self.assertEqual(status_404, 404)
        self.assertEqual(data_404, "Not Found")


if __name__ == "__main__":
    unittest.main()
