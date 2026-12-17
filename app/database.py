from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import certifi
from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.pool import NullPool


def create_database_engine(
    database_url: str,
    principal: str | None = None,
) -> Engine:
    if principal not in {
        None, "ingestion_worker", "trusted_service", "alert_evaluator"
    }:
        raise ValueError("Unsupported database principal")
    if database_url.startswith("postgres://"):
        database_url = "postgresql+psycopg://" + database_url[len("postgres://"):]
    elif database_url.startswith("postgresql://"):
        database_url = "postgresql+psycopg://" + database_url[len("postgresql://"):]
    parts = urlsplit(database_url)
    if parts.scheme.startswith("postgresql"):
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        hostname = parts.hostname or ""
        local_loopback = hostname in {"127.0.0.1", "localhost", "::1"}
        if local_loopback and query.get("sslmode") == "disable":
            pass
        elif local_loopback:
            query.setdefault("sslmode", "disable")
        else:
            query["sslmode"] = "verify-full"
            query["sslrootcert"] = query.get("sslrootcert") or certifi.where()
        database_url = urlunsplit((
            parts.scheme,
            parts.netloc,
            parts.path,
            urlencode(query),
            parts.fragment,
        ))
    parts = urlsplit(database_url)
    common = {
        "pool_pre_ping": True,
        "pool_timeout": 10,
        "pool_recycle": 1800,
    }
    if parts.scheme.startswith("postgresql"):
        engine = create_engine(
            database_url,
            pool_size=5,
            max_overflow=10,
            connect_args={
                "connect_timeout": 10,
                "options": "-c statement_timeout=30000",
            },
            **common,
        )
        if principal:
            @event.listens_for(engine, "connect")
            def set_database_principal(dbapi_connection, _):
                cursor = dbapi_connection.cursor()
                try:
                    cursor.execute(
                        "SELECT set_config('app.principal', %s, false)",
                        (principal,),
                    )
                    dbapi_connection.commit()
                except Exception:
                    dbapi_connection.rollback()
                    raise
                finally:
                    cursor.close()
        return engine
    if parts.scheme.startswith("sqlite"):
        return create_engine(database_url, **common)
    return create_engine(
        database_url,
        poolclass=NullPool,
        **common,
    )
