from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram

# Millisecond buckets distinguish cache hits; 50–300 ms cover load tests,
# and buckets through 10 s cover pool wait, timeout and the slow model tail.
HTTP_BUCKETS = (.001, .003, .005, .01, .025, .05, .1, .2, .3, .4, .5, .75, 1, 2, 3, 6, 10)
REQUESTS = Counter("http_requests_total", "HTTP responses", ("method", "path", "status"))
DURATION = Histogram("http_request_duration_seconds", "HTTP response latency", ("method", "path"), buckets=HTTP_BUCKETS)
IN_FLIGHT = Gauge("http_in_flight_requests", "Requests awaiting a response")
MODEL_RESULTS = Counter("model_predictions_total", "Model outcomes", ("result",))
MODEL_DURATION = Histogram("model_prediction_duration_seconds", "Model execution latency", buckets=HTTP_BUCKETS)
MODEL_IN_FLIGHT = Gauge("model_in_flight", "Active synchronous model calls")
MODEL_REJECTED = Counter("model_rejected_total", "Calls rejected by the model bulkhead")
CACHE = Counter("cache_requests_total", "Cache outcomes", ("result",))
DB_WAIT = Histogram("postgres_acquire_duration_seconds", "PostgreSQL connection acquisition latency", buckets=HTTP_BUCKETS)
DB_TIMEOUT = Counter("postgres_acquire_timeouts_total", "PostgreSQL acquisition timeouts")
MESSAGES = Counter("moderation_messages_total", "Worker outcomes", ("status",))
RETRIES = Counter("moderation_retries_total", "Worker retries")
DLQ = Counter("moderation_dlq_total", "Published dead letters")
E2E = Histogram("moderation_task_e2e_seconds", "Time from enqueue to persisted terminal state",
                buckets=(*HTTP_BUCKETS, 15, 30, 60, 120, 300, 900))
OUTBOX_SIZE = Gauge("outbox_unpublished", "Unpublished outbox rows")
OUTBOX_AGE = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished row")

for counter, outcomes in ((MODEL_RESULTS, ("ok", "violation", "error", "timeout")),
                          (CACHE, ("hit", "miss", "error")),
                          (MESSAGES, ("completed", "duplicate", "failed"))):
    for outcome in outcomes:
        counter.labels(outcome)


class MetricsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in {"/metrics", "/health/live", "/health/ready"}:
            await self.app(scope, receive, send)
            return
        method = scope["method"]
        if method not in {"GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH"}:
            method = "OTHER"
        started = perf_counter()
        recorded = False

        def record(status):
            nonlocal recorded
            route = getattr(scope.get("route"), "path", "unmatched")
            REQUESTS.labels(method, route, str(status)).inc()
            DURATION.labels(method, route).observe(perf_counter() - started)
            IN_FLIGHT.dec()
            recorded = True

        async def observe_response(message):
            if message["type"] == "http.response.start":
                record(message["status"])
            await send(message)

        IN_FLIGHT.inc()
        try:
            await self.app(scope, receive, observe_response)
        finally:
            if not recorded:
                record(500)
