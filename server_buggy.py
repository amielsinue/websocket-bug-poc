"""
CMDPRO-23885 - Buggy WebSocket Chat Server (Demonstrates the Bug)

This server replicates the CSR AI Assistant bug where:
1. A synchronous LLM call (time.sleep) blocks the asyncio event loop
2. No concurrent message protection exists
3. No minimum message length validation

Run: python server_buggy.py
"""

import asyncio
import json
import time
import uuid
from datetime import datetime

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI(title="CSR AI Assistant - BUGGY Server")

# Simulates session storage (like the real app's session manager)
active_sessions: dict[str, dict] = {}


def simulate_llm_response(message: str) -> list[str]:
    """
    Simulates a synchronous Bedrock invoke_model() call.
    In the real app this is: self.bedrock_runtime.invoke_model()
    at src/llm/bedrock_client.py:141

    THIS IS THE BUG: time.sleep() blocks the entire asyncio event loop.
    No other coroutine can run while this executes -- no WebSocket reads,
    no keepalive processing, no new message handling.
    """
    print(f"    [LLM] >>> BLOCKING event loop for 3 seconds (simulating boto3.invoke_model)...")
    time.sleep(3)  # Synchronous! Blocks the event loop!
    print(f"    [LLM] <<< Event loop was BLOCKED for 3 seconds")

    # Return chunked response like Bedrock streaming would
    words = f"Here is the answer to your question about '{message}'. This is a simulated response.".split()
    chunks = []
    for i in range(0, len(words), 3):
        chunks.append(" ".join(words[i : i + 3]))
    return chunks


@app.websocket("/ws/chat")
async def websocket_chat(websocket: WebSocket):
    """
    WebSocket handler that mirrors the real app's structure:
    src/api/routes/websocket_chat.py

    Problems:
    - No message queue or processing lock
    - Synchronous LLM call inside async handler
    - No message validation
    """
    await websocket.accept()
    session_id = str(uuid.uuid4())[:8]
    active_sessions[session_id] = {"connected_at": datetime.now().isoformat()}
    print(f"\n[SESSION {session_id}] Client connected")

    try:
        while True:
            # Wait for incoming message
            raw = await websocket.receive_text()
            data = json.loads(raw)
            message = data.get("message", "")
            msg_session = data.get("session_id", session_id)

            print(f"\n[SESSION {msg_session}] Received message: '{message}' (len={len(message)})")

            # BUG: No minimum length check -- even a single character
            # goes through the full LLM pipeline
            print(f"[SESSION {msg_session}] Sending to LLM pipeline (no length validation)...")

            # Send "start" frame
            await websocket.send_json({
                "type": "start",
                "session_id": msg_session,
                "timestamp": datetime.now().isoformat(),
            })

            # BUG: This synchronous call BLOCKS the event loop.
            # While this runs, the WebSocket cannot:
            #   - receive new messages
            #   - process keepalive/ping frames
            #   - handle disconnections gracefully
            # A second message sent during this window causes state corruption.
            chunks = simulate_llm_response(message)

            # Stream chunks back
            for i, chunk in enumerate(chunks):
                await websocket.send_json({
                    "type": "chunk",
                    "session_id": msg_session,
                    "content": chunk,
                    "chunk_index": i,
                })
                await asyncio.sleep(0.1)  # Small delay between chunks

            # Send "end" frame
            await websocket.send_json({
                "type": "end",
                "session_id": msg_session,
                "timestamp": datetime.now().isoformat(),
            })
            print(f"[SESSION {msg_session}] Response complete")

    except WebSocketDisconnect:
        print(f"[SESSION {session_id}] Client disconnected")
        active_sessions.pop(session_id, None)
    except Exception as e:
        print(f"[SESSION {session_id}] ERROR: {e}")
        try:
            await websocket.send_json({
                "type": "error",
                "message": "Failed to send message",
                "session_id": session_id,
            })
        except Exception:
            pass
        active_sessions.pop(session_id, None)


@app.get("/health")
async def health():
    return {"status": "buggy", "active_sessions": len(active_sessions)}


if __name__ == "__main__":
    print("=" * 60)
    print("  BUGGY SERVER - CMDPRO-23885 Bug Demonstration")
    print("  Port: 8001")
    print("  Issues: sync LLM call, no lock, no validation")
    print("=" * 60)
    uvicorn.run(app, host="0.0.0.0", port=8001, log_level="warning")
