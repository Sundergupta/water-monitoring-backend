from fastapi import Depends, Header, HTTPException
from app.config import Settings, get_settings


def require_service_token(
    x_service_token: str | None = Header(default=None),
    settings: Settings = Depends(get_settings),
):
    token = x_service_token
    if not settings.service_token:
        raise HTTPException(status_code=503, detail="Service authentication is not configured")
    if not token or token != settings.service_token:
        raise HTTPException(status_code=401, detail="Unauthorized")
