"""
main.py - FastAPI backend for Roblox verification + WebSocket push to Firebase site.

Features:
- ConnectionManager to keep code -> WebSocket mapping
- WebSocket endpoint for website to open a connection and provide a code
- POST /webhook/roblox endpoint for Roblox to send { userId, code }
- Code format validation (configurable regex)
- Simple in-memory rate limiting per IP for wrong code attempts
- Origin check for WebSocket connections (restrict to your Firebase URL(s))
- Environment variable configuration
- Comments where to extend with Redis persistence

Usage:
- Run: uvicorn main:app --host 0.0.0.0 --port $PORT
- Configure ALLOWED_ORIGINS, CODE_REGEX, RATE_LIMIT, RATE_WINDOW, BLOCK_DURATION via env
"""

import os
import re
import time
import asyncio
from typing import Dict, Optional, List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, HTTPException
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# Config (can be set via environment variables)
ALLOWED_ORIGINS = os.getenv("ALLOWED_ORIGINS", "https://your-firebase-app.web.app")  # comma-separated
CODE_REGEX = os.getenv("CODE_REGEX", r"^[A-Z0-9]{3}-?[A-Z0-9]{3}$")  # example: ABC-123 or ABC123
RATE_LIMIT = int(os.getenv("RATE_LIMIT", "50"))  # number of wrong attempts allowed
RATE_WINDOW = int(os.getenv("RATE_WINDOW", "60"))  # seconds
BLOCK_DURATION = int(os.getenv("BLOCK_DURATION", "300"))  # seconds to block after rate limit reached

allowed_origins_list = [o.strip() for o in ALLOWED_ORIGINS.split(",") if o.strip()]

app = FastAPI(title="Roblox Verification Backend")

# Add CORS for any non-WebSocket requests if needed (e.g., health checks)
app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins_list or ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class ConnectionManager:
    """Manage active websocket connections keyed by verification code."""

    def __init__(self):
        # code -> WebSocket
        self.active_connections: Dict[str, WebSocket] = {}
        self._lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket, code: str):
        async with self._lock:
            # Accept and store the connection
            await websocket.accept()
            self.active_connections[code] = websocket

    async def disconnect(self, code: str):
        async with self._lock:
            if code in self.active_connections:
                try:
                    # try closing gracefully
                    await self.active_connections[code].close()
                except Exception:
                    pass
                del self.active_connections[code]

    async def send_verification(self, code: str, roblox_id: int):
        """Send verification event to the websocket and remove connection."""
        async with self._lock:
            ws = self.active_connections.get(code)
            if not ws:
                return False
            payload = {"status": "verified", "roblox_id": roblox_id}
            try:
                await ws.send_json(payload)
            except Exception:
                # If we fail to send, disconnect anyway
                await self.disconnect(code)
                return False
            # close and remove after sending
            await self.disconnect(code)
            return True

    def has_code(self, code: str) -> bool:
        return code in self.active_connections


manager = ConnectionManager()

# Simple in-memory rate limiting structures
_wrong_attempts: Dict[str, List[float]] = {}  # ip -> [timestamps]
_blocked_until: Dict[str, float] = {}  # ip -> UNIX timestamp until which blocked


def is_valid_code_format(code: str) -> bool:
    return re.match(CODE_REGEX, code) is not None


def client_ip_from_request(request: Request) -> str:
    # Respect X-Forwarded-For if present (Render, proxies)
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    if request.client:
        return request.client.host
    return "unknown"


def record_wrong_attempt(ip: str) -> int:
    """Record wrong attempt and return current count in window."""
    now = time.time()
    lst = _wrong_attempts.setdefault(ip, [])
    # keep only within RATE_WINDOW
    window_start = now - RATE_WINDOW
    lst[:] = [t for t in lst if t >= window_start]
    lst.append(now)
    return len(lst)


def is_ip_blocked(ip: str) -> Optional[float]:
    until = _blocked_until.get(ip)
    if until:
        if time.time() < until:
            return until
        else:
            del _blocked_until[ip]
    return None


def block_ip(ip: str):
    _blocked_until[ip] = time.time() + BLOCK_DURATION
    _wrong_attempts.pop(ip, None)


class RobloxWebhookPayload(BaseModel):
    userId: int
    code: str


@app.websocket("/ws/{code}")
async def websocket_endpoint(websocket: WebSocket, code: str):
    """
    Example websocket URL: wss://your-backend/ws/ABC-123
    The browser should connect to this URL and keep the connection open while waiting for verification.
    """
    origin = websocket.headers.get("origin")
    if allowed_origins_list and origin not in allowed_origins_list:
        # Deny the connection if origin is not allowed
        await websocket.close(code=4003)
        return

    if not is_valid_code_format(code):
        # Close if bad code format
        await websocket.close(code=4002)
        return

    await manager.connect(websocket, code)
    try:
        # Keep the connection open; you can optionally handle incoming messages here.
        while True:
            # Receive to detect disconnects or client messages (keepalive/ping)
            try:
                await websocket.receive_text()
            except WebSocketDisconnect:
                break
            except Exception:
                # read timeout or other errors; sleep small bit to avoid busy loop
                await asyncio.sleep(0.1)
    finally:
        await manager.disconnect(code)


@app.post("/webhook/roblox")
async def roblox_webhook(request: Request, payload: RobloxWebhookPayload):
    """
    Endpoint Roblox calls:
    POST /webhook/roblox
    Body: { "userId": 123, "code": "ABC-123" }
    """
    ip = client_ip_from_request(request)
    blocked = is_ip_blocked(ip)
    if blocked:
        return JSONResponse(
            status_code=429, content={"detail": "IP temporarily blocked due to repeated wrong attempts."}
        )

    code = payload.code.strip().upper()
    if not is_valid_code_format(code):
        # record wrong attempt and maybe block
        attempts = record_wrong_attempt(ip)
        if attempts > RATE_LIMIT:
            block_ip(ip)
            return JSONResponse(
                status_code=429,
                content={"detail": "Too many invalid attempts. IP blocked temporarily."},
            )
        return JSONResponse(status_code=400, content={"detail": "Invalid code format."})

    # If code exists in active connections -> send verification
    if manager.has_code(code):
        sent = await manager.send_verification(code, payload.userId)
        if sent:
            return {"ok": True, "message": "Verification delivered to site."}
        else:
            # Could not deliver (connection dropped)
            return JSONResponse(status_code=410, content={"detail": "Connection no longer available."})
    else:
        # Code not found -> wrong attempt (from Roblox)
        attempts = record_wrong_attempt(ip)
        if attempts > RATE_LIMIT:
            block_ip(ip)
            return JSONResponse(
                status_code=429, content={"detail": "Too many invalid attempts. IP blocked temporarily."}
            )
        # Return 404 to indicate not found; Roblox can retry or ignore
        return JSONResponse(status_code=404, content={"detail": "Code not found."})


@app.get("/health")
async def health():
    return {"status": "ok", "active_verifications": len(manager.active_connections)}