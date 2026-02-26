"""
CMDPRO-23885 - Automated Test Client

Demonstrates the bug on the buggy server and verifies the fixes on the fixed server.

Usage:
    python test_client.py --server buggy    # Tests against port 8001
    python test_client.py --server fixed    # Tests against port 8002
"""

import argparse
import asyncio
import json
import sys
import time

import websockets


# -- Colors for terminal output --

class Color:
    RED = "\033[91m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    CYAN = "\033[96m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RESET = "\033[0m"


def print_header(text: str) -> None:
    print(f"\n{Color.BOLD}{Color.CYAN}{'=' * 60}")
    print(f"  {text}")
    print(f"{'=' * 60}{Color.RESET}\n")


def print_pass(test_name: str, detail: str = "") -> None:
    extra = f" -- {detail}" if detail else ""
    print(f"  {Color.GREEN}[PASS]{Color.RESET} {test_name}{Color.DIM}{extra}{Color.RESET}")


def print_fail(test_name: str, detail: str = "") -> None:
    extra = f" -- {detail}" if detail else ""
    print(f"  {Color.RED}[FAIL]{Color.RESET} {test_name}{Color.BOLD}{extra}{Color.RESET}")


def print_info(text: str) -> None:
    print(f"  {Color.DIM}{text}{Color.RESET}")


def print_test_banner(num: int, name: str) -> None:
    print(f"\n{Color.YELLOW}--- Test {num}: {name} ---{Color.RESET}")


# -- Helper to collect a full response (start -> chunks -> end) --

async def collect_response(ws, timeout: float = 10.0) -> dict:
    """
    Collects all frames for one complete response cycle (start, chunk*, end).
    Returns {"chunks": [...], "full_text": "...", "error": None|str, "timed_out": bool}
    """
    chunks = []
    started = False
    result = {"chunks": chunks, "full_text": "", "error": None, "timed_out": False}

    try:
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                result["timed_out"] = True
                break
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            data = json.loads(raw)

            if data.get("type") == "error":
                result["error"] = data.get("message", "Unknown error")
                break
            elif data.get("type") == "start":
                started = True
            elif data.get("type") == "chunk" and started:
                chunks.append(data.get("content", ""))
            elif data.get("type") == "end" and started:
                break
    except asyncio.TimeoutError:
        result["timed_out"] = True
    except Exception as e:
        result["error"] = str(e)

    result["full_text"] = " ".join(chunks)
    return result


# -- Test 1: Normal query --

async def test_normal_query(uri: str) -> bool:
    """Send a proper question, wait for complete response."""
    print_test_banner(1, "Normal Query")
    print_info("Sending a proper question and waiting for response...")

    try:
        async with websockets.connect(uri) as ws:
            msg = json.dumps({"session_id": "test-1", "message": "How do I reset my camera?"})
            await ws.send(msg)
            print_info("Sent: 'How do I reset my camera?'")

            result = await collect_response(ws, timeout=10.0)

            if result["error"]:
                print_fail("Normal Query", f"Got error: {result['error']}")
                return False
            if result["timed_out"]:
                print_fail("Normal Query", "Timed out waiting for response")
                return False
            if not result["full_text"]:
                print_fail("Normal Query", "Empty response")
                return False

            print_info(f"Response ({len(result['chunks'])} chunks): {result['full_text'][:80]}...")
            print_pass("Normal Query", "Got complete response")
            return True

    except Exception as e:
        print_fail("Normal Query", str(e))
        return False


# -- Test 2: Rapid fire single chars --

async def test_rapid_fire(uri: str) -> bool:
    """
    Send 'j', then immediately send 'k' without waiting for the first response.

    BUGGY server: The first message blocks the event loop for 3 seconds via
    time.sleep(). During that time, the server cannot process the second
    WebSocket message. This causes either:
    - The second message to be lost/corrupted
    - A "Failed to send message" error
    - The connection to hang indefinitely

    FIXED server: The first message runs in a thread pool. The event loop
    stays free. When 'k' arrives, the lock check returns "please wait"
    immediately. Both messages get proper responses.
    """
    print_test_banner(2, "Rapid Fire Single Chars (The Bug)")
    print_info("Sending 'hello' then immediately 'world' without waiting...")

    try:
        async with websockets.connect(uri) as ws:
            # Send first message
            msg1 = json.dumps({"session_id": "test-2", "message": "hello"})
            await ws.send(msg1)
            print_info("Sent message 1: 'hello'")

            # Immediately send second message (no await for response)
            await asyncio.sleep(0.2)  # Tiny delay to ensure first msg is processing
            msg2 = json.dumps({"session_id": "test-2", "message": "world"})
            await ws.send(msg2)
            print_info("Sent message 2: 'world' (while first is still processing)")

            # Collect first response
            print_info("Waiting for response 1...")
            t0 = time.monotonic()
            result1 = await collect_response(ws, timeout=12.0)
            t1 = time.monotonic()

            if result1["error"]:
                print_fail("Rapid Fire - Response 1", f"Error: {result1['error']}")
                return False
            if result1["timed_out"]:
                print_fail("Rapid Fire - Response 1", "Timed out (event loop was blocked)")
                return False

            print_info(f"Response 1 received in {t1 - t0:.1f}s: {result1['full_text'][:60]}...")

            # Collect second response
            print_info("Waiting for response 2...")
            result2 = await collect_response(ws, timeout=12.0)
            t2 = time.monotonic()

            if result2["error"]:
                print_fail("Rapid Fire - Response 2", f"Error: {result2['error']}")
                return False
            if result2["timed_out"]:
                print_fail("Rapid Fire - Response 2", "Timed out (second message lost/blocked)")
                return False

            print_info(f"Response 2 received in {t2 - t1:.1f}s: {result2['full_text'][:60]}...")
            print_pass("Rapid Fire", "Both messages got proper responses")
            return True

    except websockets.exceptions.ConnectionClosedError as e:
        print_fail("Rapid Fire", f"Connection closed unexpectedly: {e}")
        return False
    except Exception as e:
        print_fail("Rapid Fire", str(e))
        return False


# -- Test 3: Short message validation --

async def test_short_message(uri: str) -> bool:
    """
    Send a single character 'a'.

    BUGGY server: Goes through the full LLM pipeline (3 second delay)
    for a meaningless single-char query. Wastes Bedrock API costs.

    FIXED server: Returns immediately with a friendly validation message.
    No LLM call, no 3-second wait.
    """
    print_test_banner(3, "Short Message Validation")
    print_info("Sending single character 'a'...")

    try:
        async with websockets.connect(uri) as ws:
            msg = json.dumps({"session_id": "test-3", "message": "a"})

            t0 = time.monotonic()
            await ws.send(msg)

            result = await collect_response(ws, timeout=10.0)
            elapsed = time.monotonic() - t0

            if result["error"]:
                print_fail("Short Message", f"Error: {result['error']}")
                return False
            if result["timed_out"]:
                print_fail("Short Message", "Timed out")
                return False

            print_info(f"Response in {elapsed:.2f}s: {result['full_text'][:80]}")

            # On the fixed server, response should be near-instant (< 1s)
            # On the buggy server, it takes 3+ seconds (full LLM pipeline)
            if elapsed < 1.0:
                print_pass("Short Message", f"Instant response ({elapsed:.2f}s) -- validation caught it")
                return True
            else:
                print_fail(
                    "Short Message",
                    f"Took {elapsed:.2f}s -- single char went through full LLM pipeline (wasted API cost)",
                )
                return False

    except Exception as e:
        print_fail("Short Message", str(e))
        return False


# -- Main --

async def run_tests(server: str) -> None:
    ports = {"buggy": 8001, "fixed": 8002}
    port = ports[server]
    uri = f"ws://localhost:{port}/ws/chat"

    label = "BUGGY" if server == "buggy" else "FIXED"
    print_header(f"Testing {label} Server (port {port})")

    if server == "buggy":
        print(f"  {Color.YELLOW}Expected: Test 1 passes, Tests 2-3 fail{Color.RESET}")
    else:
        print(f"  {Color.GREEN}Expected: All tests pass{Color.RESET}")

    results = []
    results.append(await test_normal_query(uri))
    results.append(await test_rapid_fire(uri))
    results.append(await test_short_message(uri))

    # Summary
    passed = sum(results)
    total = len(results)
    print(f"\n{Color.BOLD}{'=' * 60}")
    if passed == total:
        print(f"  {Color.GREEN}RESULT: {passed}/{total} tests passed{Color.RESET}")
    else:
        print(f"  {Color.RED}RESULT: {passed}/{total} tests passed ({total - passed} failed){Color.RESET}")
    print(f"{Color.BOLD}{'=' * 60}{Color.RESET}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="CMDPRO-23885 WebSocket Bug Test Client")
    parser.add_argument(
        "--server",
        choices=["buggy", "fixed"],
        required=True,
        help="Which server to test: 'buggy' (port 8001) or 'fixed' (port 8002)",
    )
    args = parser.parse_args()

    try:
        asyncio.run(run_tests(args.server))
    except KeyboardInterrupt:
        print("\nInterrupted.")
        sys.exit(1)
    except ConnectionRefusedError:
        port = 8001 if args.server == "buggy" else 8002
        print(f"\n{Color.RED}ERROR: Cannot connect to server on port {port}.{Color.RESET}")
        print(f"Make sure the {args.server} server is running first:")
        print(f"  python server_{args.server}.py\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
