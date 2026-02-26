# CMDPRO-23885 -- WebSocket Event Loop Blocking Bug (POC)

## The Bug

When a user sends a message via the CSR AI Assistant WebSocket chat, then sends
another message before the first response completes, the chatbot returns
"Failed to send message" and blocks.

**Root cause (two issues):**

1. **Synchronous Bedrock call blocks the asyncio event loop.** `boto3.invoke_model()`
   runs synchronously inside an `async` WebSocket handler. This freezes the entire
   event loop for 2-8 seconds. During that time, no WebSocket frames can be read,
   no keepalives processed, no new messages handled.

2. **No concurrent message protection.** The handler has no queue or lock. A second
   message arriving during processing causes state corruption.

## The Fix (Three Changes)

| Fix | What | Why |
|-----|------|-----|
| 1 | Wrap `invoke_model()` in `asyncio.to_thread()` | Offloads blocking I/O to thread pool; event loop stays free |
| 2 | Add per-session `asyncio.Lock()` | Prevents concurrent processing; returns friendly "please wait" |
| 3 | Minimum message length validation | Rejects trivial inputs (< 3 chars) before hitting the LLM |

## Quick Start

```bash
pip install -r requirements.txt
```

### Terminal 1 -- Buggy server (port 8001)
```bash
python server_buggy.py
```

### Terminal 2 -- Fixed server (port 8002)
```bash
python server_fixed.py
```

### Terminal 3 -- Test the buggy server (expect failures)
```bash
python test_client.py --server buggy
```

### Terminal 4 -- Test the fixed server (all pass)
```bash
python test_client.py --server fixed
```

## Expected Results

**Buggy server:**
```
[PASS] Normal Query
[FAIL] Rapid Fire -- second message lost/blocked during event loop freeze
[FAIL] Short Message -- single char went through full LLM pipeline (3+ seconds)
```

**Fixed server:**
```
[PASS] Normal Query
[PASS] Rapid Fire -- both messages get proper responses
[PASS] Short Message -- instant validation response (< 1 second)
```

## File Map

| File | Purpose |
|------|---------|
| `server_buggy.py` | Reproduces the bug with `time.sleep()` blocking the event loop |
| `server_fixed.py` | All three fixes applied |
| `test_client.py` | Automated test client with colorized PASS/FAIL output |
| `requirements.txt` | Python dependencies |

## Mapping to Real Code

| POC | Real App |
|-----|----------|
| `time.sleep(3)` | `self.bedrock_runtime.invoke_model()` at `src/llm/bedrock_client.py:141` |
| `simulate_llm_response()` | `self.llm_client.generate_response()` at `src/agent/langchain_agent.py:128` |
| `websocket_chat()` | `src/api/routes/websocket_chat.py` |
| `asyncio.to_thread(time.sleep, 3)` | `await asyncio.to_thread(self.bedrock_runtime.invoke_model, ...)` |
