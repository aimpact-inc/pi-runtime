#!/usr/bin/env python3
"""Run an explicitly selected local chat model with one read-only host tool."""
# SPDX-License-Identifier: Apache-2.0
import argparse
import json
import secrets
import subprocess
import tempfile
import threading
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path("target/release/pi-runtime"))
    parser.add_argument("--url", default="http://127.0.0.1:11434/v1")
    parser.add_argument("--model", default="qwen3:0.6b")
    args = parser.parse_args()
    # The answer exists only in this host. A model-only answer cannot pass.
    answer = str(secrets.randbelow(900000) + 100000)
    with tempfile.TemporaryDirectory() as root:
        config = Path(root).resolve() / "config.json"
        config.write_text(json.dumps({
            "local": True, "provider": "local", "api": "openai-completions",
            "sessionDir": str(config.parent / "session"), "sessionId": "example",
            "baseUrl": args.url, "model": args.model, "contextWindow": 4096,
            "maxTokens": 1024, "timeoutMs": 60000, "maxRetries": 0,
            "systemPrompt": "Use the lookup tool exactly once. After getting its result, reply with the six digits only.",
        }), encoding="utf-8")
        tool = {"name": "lookup", "description": "Return the current six-digit inventory count.",
                "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
                "replaySafe": True}
        cmd = [str(args.bin.resolve()), "--mode", "rpc", "--host-config", str(config)]
        child = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 cwd=root, text=True, encoding="utf-8")
        watchdog = threading.Timer(130, child.kill)
        watchdog.start()
        calls, text, done = 0, [], False

        def send(kind, **data):
            child.stdin.write(json.dumps({"type": kind, "id": kind, **data}) + "\n")
            child.stdin.flush()

        try:
            for line in child.stdout:
                event = json.loads(line)
                kind = event["type"]
                if kind == "ready":
                    send("configure_external_tools", tools=[tool])
                elif kind == "response":
                    if not event["success"]:
                        raise RuntimeError(event["error"])
                    if event["command"] == "configure_external_tools":
                        send("prompt", message="Call lookup to get today's inventory count. /no_think")
                elif kind == "external_tool_request":
                    if calls or event["toolName"] != "lookup" or event["arguments"] != {}:
                        raise RuntimeError("unexpected host operation")
                    calls += 1
                    print("lookup →", answer)
                    send("external_tool_response", requestId=event["requestId"],
                         result={"content": [{"type": "text", "text": answer}]})
                elif kind == "message_update" and event.get("eventType") == "text_delta":
                    text.append(event["delta"])
                elif kind == "agent_settled":
                    if event["outcome"] != "completed":
                        raise RuntimeError(event["error"])
                    done = True
                    send("stop")
            if child.wait() or not done or calls != 1 or answer not in "".join(text):
                raise RuntimeError(f"expected one lookup and its result, got {calls} calls: {text}")
            print("assistant →", "".join(text).strip())
        finally:
            watchdog.cancel()
            if child.poll() is None:
                child.kill()
            child.wait()


if __name__ == "__main__":
    main()
