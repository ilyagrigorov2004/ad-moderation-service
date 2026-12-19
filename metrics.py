from prometheus_client import Counter, Gauge, Histogram

# Различаем миллисекунды на тёплом кэше и задержки модели до 6 с.
# Отдельные границы 350 мс и 3 с соответствуют SLO и таймауту по умолчанию.
REQUEST_BUCKETS = (
    .001, .0025, .005, .01, .025, .05, .075, .1, .15, .2, .25, .3,
    .35, .5, .75, 1, 1.5, 2, 3, 4, 5, 6, 8, 10,
)

HTTP_REQUESTS = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
HTTP_DURATION = Histogram(
    "http_request_duration_seconds", "HTTP response time", ["method", "path"],
    buckets=REQUEST_BUCKETS,
)
HTTP_IN_FLIGHT = Gauge("http_in_flight_requests", "Requests awaiting a response")

MODEL_PREDICTIONS = Counter("model_predictions_total", "Model outcomes", ["result"])
MODEL_IN_FLIGHT = Gauge("model_in_flight", "Active model calls from synchronous endpoints")
MODEL_REJECTED = Counter("model_rejected_total", "Synchronous model calls rejected while waiting for a slot")
MODEL_DURATION = Histogram(
    "model_prediction_duration_seconds", "Model call time", buckets=REQUEST_BUCKETS,
)
CACHE_REQUESTS = Counter("cache_requests_total", "Cache lookup outcomes and write errors", ["result"])

DB_POOL_CAPACITY = Gauge("db_pool_capacity", "Maximum size of the API database pool")
DB_POOL_IN_USE = Gauge("db_pool_in_use", "Database connections checked out by the API")
DB_POOL_TIMEOUTS = Counter("db_pool_acquire_timeouts_total", "API pool acquisition timeouts")

MODERATION_MESSAGES = Counter("moderation_messages_total", "Worker message outcomes", ["status"])
MODERATION_RETRIES = Counter("moderation_retries_total", "Worker retries of temporary errors")
MODERATION_DLQ = Counter("moderation_dlq_total", "Messages published to the DLQ")
MODERATION_E2E = Histogram(
    "moderation_task_e2e_seconds", "Time from task creation to saved terminal result",
    buckets=(.1, .25, .5, 1, 2, 3, 5, 8, 10, 15, 20, 30, 60, 120, 300, 600, 1800),
)

OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Unpublished outbox rows")
OUTBOX_OLDEST = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished row")

# Отдаём нули и для тех исходов, которых ещё не было.
for result in ("violation", "ok", "error", "timeout"):
    MODEL_PREDICTIONS.labels(result)
for result in ("hit", "miss", "error"):
    CACHE_REQUESTS.labels(result)
for status in ("completed", "duplicate", "failed"):
    MODERATION_MESSAGES.labels(status)
