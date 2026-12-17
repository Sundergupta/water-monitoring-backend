import hashlib
import hmac
import re
import time
from hashlib import sha256
from urllib.parse import quote

from fastapi import Depends, Header, HTTPException, Request
from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.config import Settings, get_settings
from app.database import create_database_engine


ASSERTION_MAX_AGE_SECONDS = 30
ASSERTION_REPLAY_RETENTION_SECONDS = ASSERTION_MAX_AGE_SECONDS * 2
ASSERTION_REPLAY_MAX_RECORDS = 100_000
ASSERTION_REPLAY_CLEANUP_BATCH = 1_000
ASSERTION_REPLAY_LOCK_NAMESPACE = 1_836_018_819
ASSERTION_UUID_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-"
    r"[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
_replay_engines: dict[str, Engine] = {}


def _canonical_query(request: Request) -> str:
    pairs = sorted(request.query_params.multi_items())
    return "&".join(
        f"{quote(key, safe='-_.~')}={quote(value, safe='-_.~')}"
        for key, value in pairs
    )


def _get_replay_engine(database_url: str) -> Engine:
    engine = _replay_engines.get(database_url)
    if engine is None:
        engine = create_database_engine(database_url)
        _replay_engines[database_url] = engine
    return engine


def _consume_assertion_nonce(
    settings: Settings,
    nonce: str,
) -> None:
    if not settings.assertion_replay_database_url:
        raise HTTPException(
            status_code=503,
            detail="Assertion replay verification is unavailable",
        )
    try:
        engine = _get_replay_engine(settings.assertion_replay_database_url)
        with engine.begin() as connection:
            connection.execute(text(
                "SELECT pg_advisory_xact_lock(:namespace, 1)"
            ), {"namespace": ASSERTION_REPLAY_LOCK_NAMESPACE})
            connection.execute(text("""
                WITH expired AS MATERIALIZED (
                    SELECT nonce
                    FROM public.internal_assertion_nonces
                    WHERE expires_at <= clock_timestamp()
                    ORDER BY expires_at
                    LIMIT :cleanup_batch
                )
                DELETE FROM public.internal_assertion_nonces AS old_nonce
                USING expired
                WHERE old_nonce.nonce=expired.nonce
            """), {"cleanup_batch": ASSERTION_REPLAY_CLEANUP_BATCH})
            full = connection.execute(text("""
                SELECT nonce
                FROM public.internal_assertion_nonces
                ORDER BY expires_at
                OFFSET :max_records_minus_one
                LIMIT 1
            """), {
                "max_records_minus_one": ASSERTION_REPLAY_MAX_RECORDS - 1,
            }).scalar_one_or_none()
            if full is not None:
                raise HTTPException(
                    status_code=503,
                    detail="Assertion replay storage capacity is exhausted",
                )
            inserted = connection.execute(text("""
                INSERT INTO public.internal_assertion_nonces (nonce, expires_at)
                VALUES (
                    CAST(:nonce AS uuid),
                    clock_timestamp() + (:seconds * INTERVAL '1 second')
                )
                ON CONFLICT (nonce) DO NOTHING
                RETURNING nonce
            """), {
                "nonce": nonce,
                "seconds": ASSERTION_REPLAY_RETENTION_SECONDS,
            }).scalar_one_or_none()
        if inserted is None:
            raise HTTPException(status_code=401, detail="Unauthorized")
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail="Assertion replay verification is unavailable",
        ) from error


def dispose_assertion_replay_engines() -> None:
    engines = tuple(_replay_engines.values())
    _replay_engines.clear()
    for engine in engines:
        engine.dispose()


async def require_service_token(
    request: Request,
    x_service_token: str | None = Header(default=None),
    settings: Settings = Depends(get_settings),
):
    if not settings.service_token:
        raise HTTPException(status_code=503, detail="Service authentication is not configured")
    if not x_service_token or not hmac.compare_digest(
        x_service_token.encode(),
        settings.service_token.encode(),
    ):
        raise HTTPException(status_code=401, detail="Unauthorized")
    if len(settings.python_scope_secret) < 32:
        raise HTTPException(status_code=503, detail="Scoped service authentication is not configured")

    role = request.headers.get("x-wm-scope-role", "")
    user_id = request.headers.get("x-wm-scope-user", "")
    session_id = request.headers.get("x-wm-scope-session", "")
    timestamp = request.headers.get("x-wm-scope-timestamp", "")
    nonce = request.headers.get("x-wm-scope-nonce", "")
    signature = request.headers.get("x-wm-scope-signature", "")
    query_hash = request.headers.get("x-wm-scope-query-sha256", "")
    content_hash = request.headers.get("x-wm-scope-content-sha256", "")
    if (
        role != "super_admin"
        or (user_id and not re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
            user_id,
            re.IGNORECASE,
        ))
        or (session_id and not re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
            session_id,
            re.IGNORECASE,
        ))
        or not re.fullmatch(r"\d{10}", timestamp)
        or abs(int(time.time()) - int(timestamp)) > ASSERTION_MAX_AGE_SECONDS
        or not ASSERTION_UUID_PATTERN.fullmatch(nonce)
        or not re.fullmatch(r"[a-f0-9]{64}", query_hash)
        or not re.fullmatch(r"[a-f0-9]{64}", content_hash)
        or not re.fullmatch(r"[a-f0-9]{64}", signature)
    ):
        raise HTTPException(status_code=401, detail="Unauthorized")

    method = request.method.upper()
    path = request.url.path
    canonical_query = _canonical_query(request)
    actual_query_hash = sha256(canonical_query.encode()).hexdigest()
    actual_content_hash = sha256(await request.body()).hexdigest()
    if query_hash != actual_query_hash or content_hash != actual_content_hash:
        raise HTTPException(status_code=401, detail="Unauthorized")

    signed_value = (
        f"{timestamp}.{role}.{user_id}.{session_id}.{nonce}."
        f"{method}.{path}.{query_hash}.{content_hash}"
    ).encode()
    expected = hmac.new(
        settings.python_scope_secret.encode(),
        signed_value,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(signature, expected):
        raise HTTPException(status_code=401, detail="Unauthorized")
    _consume_assertion_nonce(settings, nonce)
