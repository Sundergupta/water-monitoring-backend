from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from collections import deque
from math import ceil
from threading import Lock
from time import monotonic, perf_counter
from zoneinfo import ZoneInfo
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import text
from sqlalchemy.engine import Engine
from starlette.responses import Response

from app.config import Settings, get_settings
from app.database import create_database_engine
from app.security.auth import dispose_assertion_replay_engines, require_service_token


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        yield
    finally:
        engines = globals().pop("_api_engines", {})
        for engine in engines.values():
            engine.dispose()
        dispose_assertion_replay_engines()


app = FastAPI(
    title="Water Monitoring Python API",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
)
MAX_GRAPHICAL_POINTS = 8000
_api_request_samples: deque[tuple[float, int, float]] = deque(maxlen=10000)
_api_request_samples_lock = Lock()


@app.middleware("http")
async def collect_api_request_metrics(request: Request, call_next):
    started = perf_counter()
    status_code = 500
    try:
        response: Response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        elapsed_ms = (perf_counter() - started) * 1000
        with _api_request_samples_lock:
            _api_request_samples.append((monotonic(), status_code, elapsed_ms))


app.add_middleware(
    CORSMiddleware,
    allow_origins=[],
    allow_credentials=True,
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "X-Service-Token", "Content-Type"],
)


def _validate_api_role(engine: Engine) -> None:
    with engine.connect() as connection:
        missing_tables = connection.execute(text("""
            SELECT required.name
            FROM (VALUES
                ('public.devices'),
                ('public.readings'),
                ('public.uploaded_files'),
                ('public.raw_files'),
                ('public.ingestion_outbox'),
                ('public.ingestion_worker_heartbeats')
            ) AS required(name)
            WHERE to_regclass(required.name) IS NULL
        """)).scalars().all()
        if missing_tables:
            raise HTTPException(
                status_code=503,
                detail=(
                    "Required database tables are missing: "
                    + ", ".join(missing_tables)
                    + "; run Alembic migrations."
                ),
            )
        permissions = connection.execute(text("""
            SELECT r.rolsuper AS superuser,
                   r.rolcreatedb AS create_database,
                   r.rolcreaterole AS create_role,
                   has_database_privilege(current_user, current_database(), 'CREATE') AS database_create,
                   has_schema_privilege(current_user, 'public', 'CREATE') AS schema_create,
                   has_table_privilege('public.devices', 'SELECT') AS devices_select,
                   has_table_privilege('public.devices', 'INSERT') AS devices_insert,
                   has_table_privilege('public.devices', 'UPDATE') AS devices_update,
                   has_table_privilege('public.devices', 'DELETE') AS devices_delete,
                   has_table_privilege('public.devices', 'TRUNCATE') AS devices_truncate,
                   has_table_privilege('public.readings', 'SELECT') AS readings_select,
                   has_table_privilege('public.readings', 'INSERT') AS readings_insert,
                   has_table_privilege('public.readings', 'UPDATE') AS readings_update,
                   has_table_privilege('public.readings', 'DELETE') AS readings_delete,
                   has_table_privilege('public.readings', 'TRUNCATE') AS readings_truncate,
                   EXISTS (
                       SELECT 1 FROM pg_auth_members m
                       JOIN pg_roles r2 ON r2.oid = m.member
                       WHERE r2.rolname = current_user
                   ) AS has_role_memberships
            FROM pg_roles r
            WHERE r.rolname = current_user
        """)).mappings().one_or_none()
        if permissions is None:
            raise HTTPException(status_code=503, detail="Unable to verify read-only API database role")

        required = ("devices_select", "readings_select")
        forbidden = (
            "superuser", "create_database", "create_role", "database_create",
            "schema_create", "devices_insert", "devices_update", "devices_delete",
            "devices_truncate", "readings_insert", "readings_update", "readings_delete",
            "readings_truncate", "has_role_memberships",
        )
        unexpected = [name for name in forbidden if permissions[name]]
        missing = [name for name in required if not permissions[name]]
        if unexpected or missing:
            raise HTTPException(
                status_code=503,
                detail="API database role failed read-only permission checks",
            )

        if connection.execute(text("SELECT to_regclass('public.uploaded_files')")).scalar():
            file_permissions = connection.execute(text("""
                SELECT has_table_privilege('public.uploaded_files', 'SELECT'),
                       has_table_privilege('public.uploaded_files', 'INSERT'),
                       has_table_privilege('public.uploaded_files', 'UPDATE'),
                       has_table_privilege('public.uploaded_files', 'DELETE'),
                       has_table_privilege('public.uploaded_files', 'TRUNCATE')
            """)).one()
            if not file_permissions[0] or any(file_permissions[1:]):
                raise HTTPException(
                    status_code=503,
                    detail="API uploaded-file role must be read-only",
                )
        protected_selects = connection.execute(text("""
            SELECT
                has_column_privilege('public.raw_files', 'processing_status', 'SELECT')
                    AND has_column_privilege('public.raw_files', 'processed_at', 'SELECT')
                    AS raw_files_select,
                has_any_column_privilege('public.raw_files', 'INSERT')
                    OR has_table_privilege('public.raw_files', 'INSERT')
                    OR has_table_privilege('public.raw_files', 'UPDATE')
                    OR has_table_privilege('public.raw_files', 'DELETE')
                    OR has_table_privilege('public.raw_files', 'TRUNCATE')
                    OR has_any_column_privilege('public.raw_files', 'UPDATE')
                    AS raw_files_write,
                has_column_privilege('public.ingestion_outbox', 'state', 'SELECT')
                    AND has_column_privilege('public.ingestion_outbox', 'attempts', 'SELECT')
                    AND has_column_privilege('public.ingestion_outbox', 'available_at', 'SELECT')
                    AND has_column_privilege('public.ingestion_outbox', 'created_at', 'SELECT')
                    AND has_column_privilege('public.ingestion_outbox', 'lease_owner', 'SELECT')
                    AND has_column_privilege('public.ingestion_outbox', 'lease_until', 'SELECT')
                    AS outbox_metrics_select,
                has_any_column_privilege('public.ingestion_outbox', 'INSERT')
                    OR has_table_privilege('public.ingestion_outbox', 'INSERT')
                    OR has_table_privilege('public.ingestion_outbox', 'UPDATE')
                    OR has_table_privilege('public.ingestion_outbox', 'DELETE')
                    OR has_table_privilege('public.ingestion_outbox', 'TRUNCATE')
                    OR has_any_column_privilege('public.ingestion_outbox', 'UPDATE')
                    AS outbox_write,
                has_column_privilege('public.ingestion_worker_heartbeats', 'state', 'SELECT')
                    AND has_column_privilege('public.ingestion_worker_heartbeats', 'last_seen_at', 'SELECT')
                    AS worker_health_select,
                has_any_column_privilege('public.ingestion_worker_heartbeats', 'INSERT')
                    OR has_table_privilege('public.ingestion_worker_heartbeats', 'INSERT')
                    OR has_table_privilege('public.ingestion_worker_heartbeats', 'UPDATE')
                    OR has_table_privilege('public.ingestion_worker_heartbeats', 'DELETE')
                    OR has_table_privilege('public.ingestion_worker_heartbeats', 'TRUNCATE')
                    OR has_any_column_privilege('public.ingestion_worker_heartbeats', 'UPDATE')
                    AS worker_health_write
        """)).one()
        if not protected_selects[0] or protected_selects[1] or \
                not protected_selects[2] or protected_selects[3] or \
                not protected_selects[4] or protected_selects[5]:
            raise HTTPException(
                status_code=503,
                detail="API metrics role must have limited read-only ingestion-metric grants",
            )


def _create_api_engine_cached(database_url: str) -> Engine:
    cached = globals().get("_api_engines", {})
    engine = cached.get(database_url)
    if engine is not None:
        return engine
    engine = create_database_engine(database_url, principal="trusted_service")
    try:
        _validate_api_role(engine)
    except Exception:
        engine.dispose()
        raise
    cached[database_url] = engine
    globals()["_api_engines"] = cached
    return engine


def _create_api_engine(settings: Settings) -> Engine:
    if not settings.api_database_url:
        raise HTTPException(
            status_code=503,
            detail="Read-only API_DATABASE_URL is not configured",
        )
    return _create_api_engine_cached(settings.api_database_url)


@app.get("/health/live")
def live():
    return {"status": "live"}


@app.get("/health/ready")
def ready(settings: Settings = Depends(get_settings)):
    try:
        engine = _create_api_engine(settings)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return {"status": "ready"}
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail="Database unavailable or schema validation failed",
        ) from error


@app.get("/api/v1/metrics")
def ingestion_metrics(
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        outbox_exists = connection.execute(
            text("SELECT to_regclass('public.ingestion_outbox')")
        ).scalar()
        if outbox_exists:
            states = connection.execute(text("""
                SELECT state, count(*) FROM public.ingestion_outbox GROUP BY state
            """)).all()
            backlog = connection.execute(text("""
                SELECT count(*) FROM public.ingestion_outbox
                WHERE state='ready' AND available_at <= now()
            """)).scalar_one()
            oldest = connection.execute(text("""
                SELECT COALESCE(extract(epoch FROM now()-min(created_at)),0)
                FROM public.ingestion_outbox
                WHERE state IN ('ready','processing')
            """)).scalar_one()
        else:
            states = []
            backlog = 0
            oldest = 0
        raw_files = connection.execute(text("""
            SELECT count(*) FILTER (WHERE processing_status IN ('failed', 'failed_too_large')) AS failed,
                   max(processed_at) FILTER (WHERE processing_status = 'processed') AS last_processed_at
            FROM public.raw_files
        """)).mappings().one()
        uploaded_files = connection.execute(text("""
            SELECT count(*) FILTER (WHERE processing_status = 'failed') AS failed,
                   max(processed_at) FILTER (WHERE processing_status = 'processed') AS last_processed_at
            FROM public.uploaded_files
        """)).mappings().one()
        active_workers = connection.execute(text("""
            SELECT count(DISTINCT lease_owner)
            FROM public.ingestion_outbox
            WHERE state='processing' AND lease_until > clock_timestamp()
        """)).scalar_one() if outbox_exists else 0
        worker_health = connection.execute(text("""
            SELECT count(*) FILTER (
                       WHERE state='running'
                         AND last_seen_at >= clock_timestamp() - INTERVAL '60 seconds'
                   ) AS active_count,
                   max(last_seen_at) AS latest_heartbeat_at
            FROM public.ingestion_worker_heartbeats
        """)).mappings().one()
        connection_usage = connection.execute(text("""
            SELECT count(*) FILTER (WHERE state = 'active') AS active,
                   count(*) AS total,
                   (SELECT setting::integer FROM pg_settings WHERE name='max_connections') AS maximum
            FROM pg_stat_activity
            WHERE datname=current_database()
        """)).mappings().one()
        freshness = connection.execute(text("""
            SELECT
                (SELECT count(*) FROM public.devices) AS devices,
                (SELECT count(DISTINCT device_id)
                 FROM public.readings
                 WHERE recorded_at >= clock_timestamp() - INTERVAL '30 minutes')
                    AS fresh_devices,
                (SELECT max(recorded_at) FROM public.readings) AS latest_reading_at
        """)).mappings().one()
        attempts = connection.execute(text("""
            SELECT COALESCE(sum(attempts), 0) AS retry_attempts,
                   count(*) FILTER (WHERE attempts > 1) AS retried_messages
            FROM public.ingestion_outbox
        """)).mappings().one() if outbox_exists else {"retry_attempts": 0, "retried_messages": 0}

    sample_cutoff = monotonic() - 300
    with _api_request_samples_lock:
        recent_samples = [sample for sample in _api_request_samples if sample[0] >= sample_cutoff]
    latencies = sorted(sample[2] for sample in recent_samples)
    sample_count = len(recent_samples)
    api_errors = sum(1 for sample in recent_samples if sample[1] >= 500)
    latency_metrics = {
        "window_seconds": 300,
        "sample_count": sample_count,
        "error_count": api_errors,
        "error_rate": (api_errors / sample_count) if sample_count else 0.0,
        "latency_ms_avg": (sum(latencies) / sample_count) if sample_count else 0.0,
        "latency_ms_p95": latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))]
            if latencies else 0.0,
    }
    return {
        "queue": {
            state: int(count) for state, count in states
        } | {
            "ready_backlog": int(backlog),
            "oldest_backlog_seconds": int(oldest),
            "retry_attempts": int(attempts["retry_attempts"]),
            "retried_messages": int(attempts["retried_messages"]),
            "dead_letter": int(dict(states).get("dead_letter", 0)),
            "active_workers": int(active_workers),
        },
        "worker": {
            "active_count": int(worker_health["active_count"]),
            "last_heartbeat_at": worker_health["latest_heartbeat_at"],
            "stale_after_seconds": 60,
        },
        "ingestion": {
            "failed_files": int(raw_files["failed"] or 0) + int(uploaded_files["failed"] or 0),
            "last_successful_at": max(
                (value for value in (
                    raw_files["last_processed_at"],
                    uploaded_files["last_processed_at"],
                ) if value is not None),
                default=None,
            ),
        },
        "device_freshness": {
            "device_count": int(freshness["devices"]),
            "stale_device_count": max(
                0,
                int(freshness["devices"]) - int(freshness["fresh_devices"]),
            ),
            "stale_after_seconds": 1800,
            "latest_reading_at": freshness["latest_reading_at"],
        },
        "database": {
            "active_connections": int(connection_usage["active"]),
            "connections": int(connection_usage["total"]),
            "max_connections": int(connection_usage["maximum"]),
        },
        "api": latency_metrics,
        "cloudwatch": {"namespace": "WaterMonitoring/SCADA", "export_configured": False},
    }


@app.get("/api/v1/devices")
def devices(settings: Settings = Depends(get_settings), _=Depends(require_service_token)):
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT device_id, device_name, location, created_at
            FROM public.devices
            ORDER BY device_name, device_id
        """)).mappings().all()
    return [dict(row) for row in rows]


@app.get("/api/v1/files")
def uploaded_files(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=100, alias="pageSize"),
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        total = connection.execute(text("SELECT count(*) FROM public.uploaded_files")).scalar_one()
        rows = connection.execute(text("""
            SELECT id, file_name, file_hash, extension, size_bytes, processing_status,
                   media_type, metadata, received_at, processed_at, error_message
            FROM public.uploaded_files
            ORDER BY received_at DESC, id DESC
            LIMIT :limit OFFSET :offset
        """), {"limit": page_size, "offset": (page - 1) * page_size}).mappings().all()
    return {
        "files": [dict(row) for row in rows],
        "total": int(total),
        "page": page,
        "pageSize": page_size,
        "pageCount": max(1, (int(total) + page_size - 1) // page_size),
    }


@app.get("/api/v1/devices/{device_id}")
def device_detail(
    device_id: str,
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    if not device_id or len(device_id) > 80:
        raise HTTPException(status_code=400, detail="Invalid device ID")
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        device = connection.execute(text("""
            SELECT device_id, device_name, location, created_at
            FROM public.devices WHERE device_id=:device_id
        """), {"device_id": device_id}).mappings().first()
        if device is None:
            raise HTTPException(status_code=404, detail="Device not found")
        readings = connection.execute(text("""
            SELECT recorded_at, flow_rate, total_volume, flow_unit, volume_unit,
                   status, source_type, received_at
            FROM public.readings
            WHERE device_id=:device_id
            ORDER BY recorded_at DESC
            LIMIT 100
        """), {"device_id": device_id}).mappings().all()
    return {"device": dict(device), "readings": [dict(row) for row in readings]}


@app.get("/api/v1/readings/latest")
def latest(settings: Settings = Depends(get_settings), _=Depends(require_service_token)):
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT d.device_id, d.device_name, d.location,
                   l.recorded_at, l.received_at, l.flow_rate, l.total_volume,
                   l.flow_unit, l.volume_unit, l.status, l.source_type
            FROM public.devices d
            LEFT JOIN LATERAL (
                SELECT r.recorded_at, r.received_at, r.flow_rate, r.total_volume,
                       r.flow_unit, r.volume_unit, r.status, r.source_type
                FROM public.readings r
                WHERE r.device_id=d.device_id
                ORDER BY r.recorded_at DESC, r.id DESC
                LIMIT 1
            ) l ON true
            ORDER BY d.device_name, d.device_id
        """)).mappings().all()
    return [dict(row) for row in rows]


@app.get("/api/v1/dashboard")
def dashboard(
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    timeout_minutes = 30
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT d.device_id, d.device_name, d.location,
                   l.recorded_at, l.received_at, l.flow_rate, l.total_volume,
                   l.flow_unit, l.volume_unit, l.status, l.source_type,
                   CASE
                     WHEN lower(l.source_type)='test' THEN 'test_data'
                     WHEN l.recorded_at IS NULL THEN 'offline'
                     WHEN l.recorded_at >= now() - (:timeout * interval '1 minute') THEN 'online'
                     ELSE 'communication_issue'
                   END AS communication_status
            FROM public.devices d
            LEFT JOIN LATERAL (
                SELECT r.recorded_at, r.received_at, r.flow_rate, r.total_volume,
                       r.flow_unit, r.volume_unit, r.status, r.source_type
                FROM public.readings r
                WHERE r.device_id=d.device_id
                ORDER BY r.recorded_at DESC, r.id DESC
                LIMIT 1
            ) l ON true
            ORDER BY d.device_name,d.device_id
        """), {"timeout": timeout_minutes}).mappings().all()
    devices = [dict(row) for row in rows]
    counts = {
        "total": len(devices),
        "online": sum(row["communication_status"] == "online" for row in devices),
        "offline": sum(row["communication_status"] == "offline" for row in devices),
        "communicationIssues": sum(row["communication_status"] == "communication_issue" for row in devices),
    }
    return {"counts": counts, "devices": devices, "timeoutMinutes": timeout_minutes,
            "refreshedAt": datetime.now().isoformat()}


@app.get("/api/v1/readings")
def readings(
    from_: str | None = Query(default=None, alias="from"),
    to: str | None = None,
    device_id: str | None = Query(default=None, alias="deviceId"),
    source: str = "all",
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=25, ge=1, le=500, alias="pageSize"),
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    if source not in {"all", "test", "live", "historical"}:
        raise HTTPException(status_code=400, detail="Invalid data source")
    filters = []
    params = {}
    if from_:
        filters.append("r.recorded_at >= CAST(:from AS timestamptz)")
        params["from"] = from_
    if to:
        filters.append("r.recorded_at <= CAST(:to AS timestamptz)")
        params["to"] = to
    if device_id:
        if len(device_id) > 80:
            raise HTTPException(status_code=400, detail="Invalid device ID")
        filters.append("r.device_id = :device_id")
        params["device_id"] = device_id
    if source != "all":
        filters.append("lower(r.source_type) = :source")
        params["source"] = source
    where = "WHERE " + " AND ".join(filters) if filters else ""
    params.update({"limit": page_size, "offset": (page - 1) * page_size})
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        total = connection.execute(text(f"SELECT count(*) FROM public.readings r {where}"), params).scalar_one()
        rows = connection.execute(text(f"""
            SELECT r.id, d.device_name, r.device_id, d.location, r.recorded_at,
                   r.flow_rate, r.total_volume, r.flow_unit, r.volume_unit,
                   r.status, r.source_type, r.received_at
            FROM public.readings r
            LEFT JOIN public.devices d ON d.device_id=r.device_id
            {where}
            ORDER BY r.recorded_at DESC, r.id DESC
            LIMIT :limit OFFSET :offset
        """), params).mappings().all()
        devices_rows = connection.execute(text("""
            SELECT device_id, device_name
            FROM public.devices
            ORDER BY device_name, device_id
        """)).mappings().all()
        chart_rows = connection.execute(text(f"""
            WITH filtered AS (
                SELECT r.device_id, COALESCE(d.device_name,r.device_id) AS device_name,
                       r.recorded_at,r.flow_rate,r.total_volume,r.source_type
                FROM public.readings r
                LEFT JOIN public.devices d ON d.device_id=r.device_id
                {where}
            ), bounds AS (
                SELECT min(recorded_at) AS first_at,max(recorded_at) AS last_at
                FROM filtered
            ), bucketed AS (
                SELECT f.device_id,f.device_name,f.source_type,
                       CASE
                         WHEN b.last_at-b.first_at<=interval '1 day' THEN date_trunc('minute',f.recorded_at)
                         WHEN b.last_at-b.first_at<=interval '30 days' THEN date_trunc('hour',f.recorded_at)
                         WHEN b.last_at-b.first_at<=interval '2 years' THEN date_trunc('day',f.recorded_at)
                         ELSE date_trunc('month',f.recorded_at)
                       END AS bucket,
                       f.flow_rate,f.total_volume
                FROM filtered f CROSS JOIN bounds b
            )
            SELECT bucket,device_id,device_name,source_type,
                   avg(flow_rate)::float8 AS flow_rate,
                   max(total_volume)::float8 AS total_volume
            FROM bucketed
            GROUP BY bucket,device_id,device_name,source_type
            ORDER BY bucket,device_id,source_type
        """), {key: value for key, value in params.items() if key not in {"limit", "offset"}}).mappings().all()
    points = {}
    series = {}
    for row in chart_rows:
        series_id = f"{row['source_type']}:{row['device_id']}"
        if series_id not in series:
            index = len(series)
            series[series_id] = {
                "deviceId": row["device_id"],
                "deviceName": f"{row['device_name']} ({str(row['source_type']).upper()})",
                "sourceType": row["source_type"],
                "flowKey": f"flow{index}",
                "volumeKey": f"volume{index}",
            }
        bucket = row["bucket"].isoformat()
        point = points.setdefault(bucket, {"bucket": bucket})
        point[series[series_id]["flowKey"]] = row["flow_rate"]
        point[series[series_id]["volumeKey"]] = row["total_volume"]
    return {
        "rows": [dict(row) for row in rows],
        "total": int(total),
        "page": page,
        "pageSize": page_size,
        "pageCount": max(1, (int(total) + page_size - 1) // page_size),
        "devices": [dict(row) for row in devices_rows],
        "chart": {"points": list(points.values()), "series": list(series.values())},
        "lastUpdatedAt": datetime.now().astimezone().isoformat(),
    }


@app.get("/api/v1/readings/history")
def history(
    device_id: str = Query(alias="deviceId"),
    from_: str | None = Query(default=None, alias="from"),
    to: str | None = None,
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    params = {"device_id": device_id}
    filters = ["r.device_id=:device_id"]
    if from_:
        filters.append("r.recorded_at >= CAST(:from AS timestamptz)")
        params["from"] = from_
    if to:
        filters.append("r.recorded_at <= CAST(:to AS timestamptz)")
        params["to"] = to
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT r.recorded_at, r.flow_rate, r.total_volume, r.flow_unit,
                   r.volume_unit, r.status, r.source_type
            FROM public.readings r
            WHERE """ + " AND ".join(filters) + """
            ORDER BY r.recorded_at DESC
            LIMIT 100
        """), params).mappings().all()
    return {"rows": [dict(row) for row in rows]}


@app.get("/api/v1/alarms")
def alarms(
    from_: str | None = Query(default=None, alias="from"),
    to: str | None = None,
    device_id: str | None = Query(default=None, alias="deviceId"),
    flow_limit: float | None = Query(default=None, alias="flowLimit"),
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    end = datetime.fromisoformat(to.replace("Z", "+00:00")) if to else datetime.now()
    start = datetime.fromisoformat(from_.replace("Z", "+00:00")) if from_ else end - timedelta(days=1)
    if end < start or (end - start).days > 90:
        raise HTTPException(status_code=400, detail="Invalid date range (maximum 90 days)")
    if flow_limit is not None and flow_limit < 0:
        raise HTTPException(status_code=400, detail="Invalid demo flow limit")
    if device_id and len(device_id) > 80:
        raise HTTPException(status_code=400, detail="Invalid device ID")
    where = ["lower(r.source_type)<> 'test'", "r.recorded_at>=:start", "r.recorded_at<=:end"]
    params = {"start": start, "end": end}
    if device_id:
        where.append("r.device_id=:device_id")
        params["device_id"] = device_id
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT r.device_id, r.recorded_at, r.flow_rate, r.status, r.source_type
            FROM public.readings r
            WHERE """ + " AND ".join(where) + """
            ORDER BY r.recorded_at DESC
        """), params).mappings().all()
    alarm_rows = []
    for row in rows:
        if flow_limit is not None and row["flow_rate"] is not None:
            if float(row["flow_rate"]) >= flow_limit:
                alarm_rows.append({
                    "timestamp": row["recorded_at"],
                    "deviceId": row["device_id"],
                    "severity": "Warning",
                    "description": f"Demo flow threshold reached: {row['flow_rate']} (configured limit {flow_limit})",
                    "sourceType": row["source_type"],
                })
    return {
        "alarms": alarm_rows,
        "count": len(alarm_rows),
        "settings": {"flowLimit": flow_limit, "demo": True, "communicationTimeoutMinutes": 30},
    }


@app.get("/api/v1/reports/historical")
def historical_report(
    from_: str | None = Query(default=None, alias="from"),
    to: str | None = None,
    device_id: str | None = Query(default=None, alias="deviceId"),
    interval: str = "all",
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=10, le=500, alias="pageSize"),
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    end = datetime.fromisoformat(to.replace("Z", "+00:00")) if to else datetime.now()
    start = datetime.fromisoformat(from_.replace("Z", "+00:00")) if from_ else end - timedelta(days=1)
    if end < start or (end - start).days > 90:
        raise HTTPException(status_code=400, detail="Invalid date range (maximum 90 days)")
    if interval not in {"all", "5", "15", "30", "60"}:
        raise HTTPException(status_code=400, detail="Invalid interval")
    params = {"start": start, "end": end}
    where = ["recorded_at>=:start", "recorded_at<=:end"]
    if device_id:
        if len(device_id) > 80:
            raise HTTPException(status_code=400, detail="Invalid device ID")
        where.append("device_id=:device_id")
        params["device_id"] = device_id
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        if interval == "all":
            total = connection.execute(text(
                "SELECT count(*) FROM public.readings WHERE " + " AND ".join(where)
            ), params).scalar_one()
            params.update({"limit": page_size, "offset": (page - 1) * page_size})
            rows = connection.execute(text("""
                SELECT device_id, recorded_at, flow_rate, total_volume,
                       flow_unit, volume_unit, status, source_type
                FROM public.readings
                WHERE """ + " AND ".join(where) + """
                ORDER BY recorded_at DESC
                LIMIT :limit OFFSET :offset
            """), params).mappings().all()
            aggregation = "All actual readings, newest first"
        else:
            seconds = int(interval) * 60
            params["seconds"] = seconds
            total = connection.execute(text("""
                SELECT count(*) FROM (
                    SELECT DISTINCT device_id,
                        to_timestamp(floor(extract(epoch FROM recorded_at)/:seconds)*:seconds) AS bucket
                    FROM public.readings
                    WHERE """ + " AND ".join(where) + """
                ) buckets
            """), params).scalar_one()
            params.update({"limit": page_size, "offset": (page - 1) * page_size})
            rows = connection.execute(text("""
                WITH bucketed AS (
                    SELECT *, to_timestamp(floor(extract(epoch FROM recorded_at)/:seconds)*:seconds) AS bucket
                    FROM public.readings
                    WHERE """ + " AND ".join(where) + """
                ), selected AS (
                    SELECT DISTINCT ON (device_id,bucket) *
                    FROM bucketed
                    ORDER BY device_id,bucket,recorded_at DESC
                )
                SELECT device_id,recorded_at,flow_rate,total_volume,
                       flow_unit,volume_unit,status,source_type
                FROM selected
                ORDER BY recorded_at DESC
                LIMIT :limit OFFSET :offset
            """), params).mappings().all()
            aggregation = f"One newest actual reading per {interval}-minute UTC-aligned bucket"
    return {"rows": [dict(row) for row in rows], "aggregation": aggregation,
            "page": page, "pageSize": page_size, "total": int(total)}


@app.get("/api/v1/reports/graphical")
def graphical_report(
    from_: str | None = Query(default=None, alias="from"),
    to: str | None = None,
    device_id: str | None = Query(default=None, alias="deviceId"),
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    end = datetime.fromisoformat(to.replace("Z", "+00:00")) if to else datetime.now()
    start = datetime.fromisoformat(from_.replace("Z", "+00:00")) if from_ else end - timedelta(days=1)
    if end < start or (end - start).days > 90:
        raise HTTPException(status_code=400, detail="Invalid date range (maximum 90 days)")
    params = {"start": start, "end": end}
    where = ["recorded_at>=:start", "recorded_at<=:end"]
    if device_id:
        if len(device_id) > 80:
            raise HTTPException(status_code=400, detail="Invalid device ID")
        where.append("device_id=:device_id")
        params["device_id"] = device_id
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        series_count = connection.execute(text("""
            SELECT count(*) FROM (
                SELECT device_id, source_type, flow_unit, volume_unit
                FROM public.readings
                WHERE """ + " AND ".join(where) + """
                GROUP BY device_id, source_type, flow_unit, volume_unit
            ) AS series
        """), params).scalar_one()
        if series_count > MAX_GRAPHICAL_POINTS:
            raise HTTPException(
                status_code=413,
                detail=(
                    "Graphical report contains too many device/unit series; "
                    "select a device or narrow the filters."
                ),
            )
        range_seconds = max(1, ceil((end - start).total_seconds()) + 1)
        target_buckets = max(
            1,
            MAX_GRAPHICAL_POINTS // max(1, int(series_count)),
        )
        bucket_seconds = max(60, ceil(range_seconds / target_buckets))
        rows = connection.execute(text("""
            SELECT date_bin(
                       make_interval(secs => :bucket_seconds),
                       recorded_at,
                       :start
                   ) AS recorded_at,
                   device_id,
                   avg(flow_rate) AS flow_rate,
                   (array_agg(total_volume ORDER BY recorded_at DESC, id DESC)
                       FILTER (WHERE total_volume IS NOT NULL))[1] AS total_volume,
                   flow_unit,
                   volume_unit,
                   (array_agg(status ORDER BY recorded_at DESC, id DESC))[1] AS status,
                   source_type
            FROM public.readings
            WHERE """ + " AND ".join(where) + """
            GROUP BY date_bin(
                         make_interval(secs => :bucket_seconds),
                         recorded_at,
                         :start
                     ),
                     device_id, source_type, flow_unit, volume_unit
            ORDER BY recorded_at, device_id, source_type
        """), {**params, "bucket_seconds": bucket_seconds}).mappings().all()
    return {
        "rows": [dict(row) for row in rows],
        "aggregation": (
            "Flow rate is averaged and cumulative volume uses the last observation "
            "in each time bucket."
        ),
        "bucketSeconds": bucket_seconds,
        "seriesCount": int(series_count),
        "pointLimit": MAX_GRAPHICAL_POINTS,
    }


@app.get("/api/v1/reports/consumption")
def consumption_report(
    from_: str | None = Query(default=None, alias="from"),
    to: str | None = None,
    device_id: str | None = Query(default=None, alias="deviceId"),
    settings: Settings = Depends(get_settings),
    _=Depends(require_service_token),
):
    if not device_id:
        raise HTTPException(status_code=400, detail="Select one device to calculate its cumulative consumption")
    if len(device_id) > 80:
        raise HTTPException(status_code=400, detail="Invalid device ID")
    end = datetime.fromisoformat(to.replace("Z", "+00:00")) if to else datetime.now()
    start = datetime.fromisoformat(from_.replace("Z", "+00:00")) if from_ else end - timedelta(days=1)
    if end < start or (end - start).days > 90:
        raise HTTPException(status_code=400, detail="Invalid date range (maximum 90 days)")
    engine = _create_api_engine(settings)
    with engine.connect() as connection:
        rows = connection.execute(text("""
            SELECT DISTINCT ON (recorded_at) recorded_at, total_volume, volume_unit, source_type
            FROM public.readings
            WHERE device_id=:device_id
              AND recorded_at>=:start
              AND recorded_at<=:end
            ORDER BY recorded_at ASC,
                     (lower(source_type)='test') ASC,
                     id DESC
        """), {"device_id": device_id, "start": start, "end": end}).mappings().all()
    by_timestamp = {}
    for row in rows:
        key = str(row["recorded_at"])
        previous = by_timestamp.get(key)
        if previous is None or (str(previous["source_type"]).lower() == "test" and str(row["source_type"]).lower() != "test"):
            by_timestamp[key] = row
    valid = [row for row in by_timestamp.values() if row["total_volume"] is not None]
    valid.sort(key=lambda row: row["recorded_at"])
    opening = float(valid[0]["total_volume"]) if valid else None
    closing = float(valid[-1]["total_volume"]) if valid else None
    units = {str(row["volume_unit"]).strip().lower() if row["volume_unit"] else "" for row in valid}
    units_mixed = len(units) > 1
    unit = valid[0]["volume_unit"].strip() if valid and not units_mixed and valid[0]["volume_unit"] else None
    reset_count = 0
    total_consumption = 0.0
    has_decrease = False
    daily = {}
    timezone = ZoneInfo("Asia/Kolkata")
    for row in valid:
        recorded_at = row["recorded_at"]
        if recorded_at.tzinfo is None:
            recorded_at = recorded_at.replace(tzinfo=ZoneInfo("UTC"))
        date_key = recorded_at.astimezone(timezone).date().isoformat()
        value = float(row["total_volume"])
        if date_key not in daily:
            daily[date_key] = {
                "date": date_key,
                "opening": value,
                "closing": value,
                "consumption": 0.0,
                "reset": False,
            }
        else:
            daily[date_key]["closing"] = value
    for previous, current in zip(valid, valid[1:]):
        previous_value = float(previous["total_volume"])
        current_value = float(current["total_volume"])
        recorded_at = current["recorded_at"]
        if recorded_at.tzinfo is None:
            recorded_at = recorded_at.replace(tzinfo=ZoneInfo("UTC"))
        date_key = recorded_at.astimezone(timezone).date().isoformat()
        if current_value < previous_value:
            reset_count += 1
            has_decrease = True
            daily[date_key]["reset"] = True
        else:
            delta = current_value - previous_value
            total_consumption += delta
            daily[date_key]["consumption"] += delta
    history = [
        {
            "date": row["date"],
            "opening": row["opening"],
            "closing": row["closing"],
            "consumption": None if row["reset"] or len(valid) < 2 else row["consumption"],
            "unit": unit,
        }
        for row in (daily[key] for key in sorted(daily))
    ]
    return {
        "opening": opening,
        "closing": closing,
        "totalConsumption": None if len(valid) < 2 or has_decrease or units_mixed else total_consumption,
        "resetCount": reset_count,
        "history": history,
        "unit": unit,
        "unitsMixed": units_mixed,
        "duplicateCount": len(rows) - len(by_timestamp),
        "readingCount": len(valid),
    }
