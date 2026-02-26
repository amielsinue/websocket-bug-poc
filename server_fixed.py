"""
CMDPRO-23885 - Fixed WebSocket Chat Server

This server applies THREE fixes:
1. asyncio.to_thread() wraps the synchronous LLM call so it doesn't block the event loop
2. Per-session asyncio.Lock prevents concurrent message processing
3. Minimum message length validation rejects trivial inputs before hitting LLM

Run: python server_fixed.py
"""

import asyncio
import json
import time
import uuid
from datetime import datetime

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI(title="CSR AI Assistant - FIXED Server")

active_sessions: dict[str, dict] = {}
# FIX 2: Per-session locks to prevent concurrent message processing
session_locks: dict[str, asyncio.Lock] = {}

MINIMUM_MESSAGE_LENGTH = 3


def simulate_llm_response(message: str) -> list[str]:
    """
    Same synchronous LLM simulation as the buggy server.
    The function itself is still synchronous (boto3 can't be made async),
    but the CALLER now wraps it with asyncio.to_thread().
    """
    print(f"    [LLM] >>> Running in thread pool (event loop NOT blocked)...")
    time.sleep(3)  # Still synchronous, but runs in a separate thread
    print(f"    [LLM] <<< Thread pool work complete (event loop was FREE the whole time)")

    words = f"Here is the answer to your question about '{message}'. This is a simulated response.".split()
    chunks = []
    for i in range(0, len(words), 3):
        chunks.append(" ".join(words[i : i + 3]))
    return chunks


def get_session_lock(session_id: str) -> asyncio.Lock:
    """Get or create a per-session lock."""
    if session_id not in session_locks:
        session_locks[session_id] = asyncio.Lock()
    return session_locks[session_id]


@app.websocket("/ws/chat")
async def websocket_chat(websocket: WebSocket):
    """
    Fixed WebSocket handler with all three protections applied.
    """
    await websocket.accept()
    session_id = str(uuid.uuid4())[:8]
    active_sessions[session_id] = {"connected_at": datetime.now().isoformat()}
    lock = get_session_lock(session_id)
    print(f"\n[SESSION {session_id}] Client connected")

    try:
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            message = data.get("message", "")
            msg_session = data.get("session_id", session_id)

            print(f"\n[SESSION {msg_session}] Received message: '{message}' (len={len(message)})")

            # FIX 3: Minimum message length validation
            # Short/accidental messages get an immediate friendly response
            # without consuming LLM resources
            if len(message.strip()) < MINIMUM_MESSAGE_LENGTH:
                print(f"[SESSION {msg_session}] Message too short ({len(message.strip())} chars) -- returning immediately")
                await websocket.send_json({
                    "type": "start",
                    "session_id": msg_session,
                    "timestamp": datetime.now().isoformat(),
                })
                await websocket.send_json({
                    "type": "chunk",
                    "session_id": msg_session,
                    "content": "Please type a complete question (at least 3 characters).",
                    "chunk_index": 0,
                })
                await websocket.send_json({
                    "type": "end",
                    "session_id": msg_session,
                    "timestamp": datetime.now().isoformat(),
                })
                continue

            # FIX 2: Per-session lock prevents concurrent processing
            # If another message is already being processed, respond immediately
            if lock.locked():
                print(f"[SESSION {msg_session}] Lock is held -- returning 'please wait' response")
                await websocket.send_json({
                    "type": "start",
                    "session_id": msg_session,
                    "timestamp": datetime.now().isoformat(),
                })
                await websocket.send_json({
                    "type": "chunk",
                    "session_id": msg_session,
                    "content": "Please wait, processing your previous message...",
                    "chunk_index": 0,
                })
                await websocket.send_json({
                    "type": "end",
                    "session_id": msg_session,
                    "timestamp": datetime.now().isoformat(),
                })
                continue

            async with lock:
                print(f"[SESSION {msg_session}] Lock acquired -- processing message")

                await websocket.send_json({
                    "type": "start",
                    "session_id": msg_session,
                    "timestamp": datetime.now().isoformat(),
                })

                # FIX 1: asyncio.to_thread() offloads the synchronous call
                # to a thread pool. The event loop stays free to:
                #   - receive new WebSocket messages
                #   - process keepalive/ping frames
                #   - handle other connections
                chunks = await asyncio.to_thread(simulate_llm_response, message)

                for i, chunk in enumerate(chunks):
                    await websocket.send_json({
                        "type": "chunk",
                        "session_id": msg_session,
                        "content": chunk,
                        "chunk_index": i,
                    })
                    await asyncio.sleep(0.1)

                await websocket.send_json({
                    "type": "end",
                    "session_id": msg_session,
                    "timestamp": datetime.now().isoformat(),
                })
                print(f"[SESSION {msg_session}] Response complete, lock released")

    except WebSocketDisconnect:
        print(f"[SESSION {session_id}] Client disconnected")
        active_sessions.pop(session_id, None)
        session_locks.pop(session_id, None)
    except Exception as e:
        print(f"[SESSION {session_id}] ERROR: {e}")
        try:
            await websocket.send_json({
                "type": "error",
                "message": f"An error occurred: {e}",
                "session_id": session_id,
            })
        except Exception:
            pass
        active_sessions.pop(session_id, None)
        session_locks.pop(session_id, None)


@app.get("/health")
async def health():
    return {"status": "fixed", "active_sessions": len(active_sessions)}


if __name__ == "__main__":
    print("=" * 60)
    print("  FIXED SERVER - CMDPRO-23885 Bug Fixes Applied")
    print("  Port: 8002")
    print("  Fixes: to_thread, per-session lock, length validation")
    print("=" * 60)
    uvicorn.run(app, host="0.0.0.0", port=8002, log_level="warning")
