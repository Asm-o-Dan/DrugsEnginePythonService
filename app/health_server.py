import http.server
import socketserver
import json
import logging
import threading
import time
from typing import Optional

try:
    from app.telemetry import metrics
    from app.services.qdrant_service import QdrantService
    from app.services.vectorization_service import VectorizationService
except ImportError:
    from telemetry import metrics
    from services.qdrant_service import QdrantService
    from services.vectorization_service import VectorizationService

logger = logging.getLogger("HealthServer")

_service_start_time = time.time()
_qdrant_service_ref: Optional[QdrantService] = None
_vector_service_ref: Optional[VectorizationService] = None
_poller_thread: Optional[threading.Thread] = None
_stop_event = threading.Event()

class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    """Многопоточный HTTP сервер для исключения блокировок между health check и scraper метрик"""
    daemon_threads = True

class HealthAndMetricsHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Отключаем дефолтный шумный лог http.server
        logger.debug("%s - - [%s] %s" % (self.address_string(), self.log_date_time_string(), format % args))

    def do_POST(self):
        if self.path == "/api/v1/search" or self.path == "/search":
            self._handle_search()
        elif self.path == "/api/v1/vectorize" or self.path == "/vectorize":
            self._handle_vectorize()
        else:
            self.send_response(404)
            self.end_headers()
            self.wfile.write(b"Not Found")

    def _handle_search(self):
        global _qdrant_service_ref, _vector_service_ref
        try:
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length).decode("utf-8")
            data = json.loads(body) if body else {}
            query = data.get("query") or data.get("text") or ""
            limit = int(data.get("limit", 20))
            score_threshold = data.get("score_threshold")
            if score_threshold is not None:
                score_threshold = float(score_threshold)

            if not query:
                self._send_json(400, {"status": "error", "message": "query is required"})
                return

            if _vector_service_ref is None or _qdrant_service_ref is None:
                self._send_json(503, {"status": "error", "message": "Vector or Qdrant service unavailable"})
                return

            vector = _vector_service_ref.vectorize_text(query)
            if not vector:
                self._send_json(500, {"status": "error", "message": "Vectorization failed"})
                return

            results = _qdrant_service_ref.search_vector(
                vector=vector,
                limit=limit,
                score_threshold=score_threshold
            )
            self._send_json(200, {
                "status": "success",
                "query": query,
                "count": len(results) if results else 0,
                "results": results if results is not None else []
            })
        except Exception as e:
            logger.error(f"Error in /api/v1/search: {e}", exc_info=True)
            self._send_json(500, {"status": "error", "message": str(e)})

    def _handle_vectorize(self):
        global _vector_service_ref
        try:
            content_length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(content_length).decode("utf-8")
            data = json.loads(body) if body else {}
            text = data.get("text") or data.get("query") or ""

            if not text:
                self._send_json(400, {"status": "error", "message": "text is required"})
                return

            if _vector_service_ref is None:
                self._send_json(503, {"status": "error", "message": "Vector service unavailable"})
                return

            vector = _vector_service_ref.vectorize_text(text)
            self._send_json(200, {
                "status": "success",
                "text": text,
                "vector_dim": len(vector) if vector else 0,
                "vector": vector
            })
        except Exception as e:
            logger.error(f"Error in /api/v1/vectorize: {e}", exc_info=True)
            self._send_json(500, {"status": "error", "message": str(e)})

    def _send_json(self, status_code: int, payload: dict):
        data = json.dumps(payload).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health" or self.path == "/health/ready" or self.path == "/health/live":
            self._handle_health()
        elif self.path == "/metrics":
            self._handle_metrics()
        else:
            self.send_response(404)
            self.end_headers()
            self.wfile.write(b"Not Found")

    def _handle_health(self):
        global _qdrant_service_ref
        qdrant_healthy = True
        if _qdrant_service_ref is not None:
            try:
                qdrant_healthy = _qdrant_service_ref.health_check()
            except Exception as e:
                logger.warning(f"Health check exception: {e}")
                qdrant_healthy = False

        status_code = 200 if qdrant_healthy else 503
        response_body = {
            "status": "Healthy" if qdrant_healthy else "Unhealthy",
            "timestamp": time.time(),
            "services": {
                "qdrant": "UP" if qdrant_healthy else "DOWN",
                "python_embedding_service": "UP"
            }
        }
        data = json.dumps(response_body).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _handle_metrics(self):
        uptime = round(time.time() - _service_start_time, 2)
        metrics.set_gauge("drugsengine_python_uptime_seconds", uptime)
        content = metrics.generate_prometheus_text().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)


def _periodic_metrics_poller(interval: float = 60.0):
    """Периодический опрос метрик в фоновом потоке"""
    while not _stop_event.is_set():
        try:
            uptime = round(time.time() - _service_start_time, 2)
            metrics.set_gauge("drugsengine_python_uptime_seconds", uptime)
            if _qdrant_service_ref is not None:
                count = _qdrant_service_ref.get_vectors_count("drug_collection")
                metrics.set_gauge("drugsengine_python_qdrant_vectors_total", float(count))
        except Exception as e:
            logger.warning(f"Ошибка периодического обновления метрик: {e}")
        _stop_event.wait(interval)


def start_health_server(
    qdrant_service: Optional[QdrantService] = None,
    vector_service: Optional[VectorizationService] = None,
    port: int = 8000
):
    """Запускает многопоточный HTTP health, metrics & search сервер в фоновом потоке-демоне"""
    global _qdrant_service_ref, _vector_service_ref, _service_start_time, _poller_thread
    _service_start_time = time.time()
    _qdrant_service_ref = qdrant_service
    _vector_service_ref = vector_service

    # Инициализация стартовых значений
    metrics.set_gauge("drugsengine_python_uptime_seconds", 0.0)
    metrics.set_gauge("drugsengine_python_kafka_consumer_active", 0.0)
    if qdrant_service is not None:
        try:
            initial_count = qdrant_service.get_vectors_count("drug_collection")
            metrics.set_gauge("drugsengine_python_qdrant_vectors_total", float(initial_count))
        except Exception as e:
            logger.warning(f"Ошибка при получении начального числа векторов Qdrant: {e}")
            metrics.set_gauge("drugsengine_python_qdrant_vectors_total", 0.0)
    else:
        metrics.set_gauge("drugsengine_python_qdrant_vectors_total", 0.0)

    # Запуск фонового потока для периодического обновления метрик
    _stop_event.clear()
    _poller_thread = threading.Thread(
        target=_periodic_metrics_poller,
        args=(60.0,),
        daemon=True,
        name="MetricsPollerThread"
    )
    _poller_thread.start()

    def _serve():
        try:
            server = ThreadedHTTPServer(("0.0.0.0", port), HealthAndMetricsHandler)
            logger.info(f"Threaded Health & Metrics HTTP сервер запущен на порту {port} (/health, /metrics)")
            server.serve_forever()
        except Exception as e:
            logger.error(f"Ошибка запуска health сервера на порту {port}: {e}", exc_info=True)

    thread = threading.Thread(target=_serve, daemon=True, name="HealthServerThread")
    thread.start()
    return thread

