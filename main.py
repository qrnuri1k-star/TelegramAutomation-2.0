import os
import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("telegramautomation")

WORKER_URL = os.getenv("WORKER_URL", "").rstrip("/")
SERVICE_API_KEY = os.getenv("SERVICE_API_KEY", "")
POLL_SECONDS = max(15, int(os.getenv("POLL_SECONDS", "30")))

def config_ok() -> bool:
    return bool(WORKER_URL and SERVICE_API_KEY)

async def worker_get(path: str, params: dict | None = None) -> dict[str, Any]:
    if not config_ok():
        raise RuntimeError("WORKER_URL or SERVICE_API_KEY is not configured")
    async with httpx.AsyncClient(timeout=15) as client:
        response = await client.get(
            f"{WORKER_URL}{path}",
            params=params,
            headers={"x-service-key": SERVICE_API_KEY},
        )
        response.raise_for_status()
        return response.json()

async def worker_health() -> dict[str, Any]:
    return await worker_get("/internal/health")

async def fetch_all_users_destinations() -> list[dict[str, Any]]:
    # Worker API requires a user_id. We intentionally do not enumerate users
    # or access the D1 database directly. Per-user processing is added only
    # after an authenticated account/session registry exists.
    return []

async def scheduler_loop() -> None:
    while True:
        try:
            if config_ok():
                health = await worker_health()
                if not health.get("ok"):
                    log.warning("Cloudflare Worker health check returned not-ok")
            await asyncio.sleep(POLL_SECONDS)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("Background health check failed: %s", type(exc).__name__)
            await asyncio.sleep(POLL_SECONDS)

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(scheduler_loop())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass

app = FastAPI(
    title="TelegramAutomation 2.0 Runtime",
    version="0.1.0-safe-bootstrap",
    lifespan=lifespan,
)

@app.get("/")
async def root():
    return {
        "service": "TelegramAutomation 2.0 Runtime",
        "state": "safe-bootstrap",
        "telegram_sending": "disabled",
        "reason": "Secure per-user Telethon session storage and QR authorization are not configured.",
    }

@app.get("/health")
async def health():
    result = {
        "ok": True,
        "service": "telegramautomation-python",
        "mode": "safe-bootstrap",
        "worker_configured": config_ok(),
        "telegram_sending_enabled": False,
    }
    if config_ok():
        try:
            result["worker"] = await worker_health()
        except Exception as exc:
            result["ok"] = False
            result["worker_error"] = type(exc).__name__
    return result

@app.get("/internal/worker-health")
async def internal_worker_health():
    if not config_ok():
        raise HTTPException(status_code=503, detail="Worker connection is not configured")
    try:
        return await worker_health()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Worker request failed: {type(exc).__name__}")

@app.get("/internal/runtime-status")
async def runtime_status():
    return {
        "mode": "safe-bootstrap",
        "telegram_sending_enabled": False,
        "qr_authorization_enabled": False,
        "session_storage": "not_configured",
        "note": "No Telegram messages are sent by this bootstrap runtime.",
    }
