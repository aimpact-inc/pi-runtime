#!/usr/bin/env python3
"""Run one read-only tool turn on a local model, selected gateway or provider API."""
# SPDX-License-Identifier: Apache-2.0
import argparse
import getpass
import sys
import json
import secrets
import subprocess
import tempfile
import threading
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path("target/release/pi-runtime"))
    parser.add_argument("--provider", default="ollama")
    parser.add_argument("--plan")
    parser.add_argument("--url", help="Explicit base URL override")
    parser.add_argument("--api", choices=["openai-completions", "openai-responses",
                                          "anthropic-messages", "google-generative-ai"])
    parser.add_argument("--model")
    parser.add_argument("--context-window", type=int, help="Context window advertised by your model")
    parser.add_argument("--max-tokens", type=int, default=1024)
    parser.add_argument("--ask-key", action="store_true", help="Read a key privately from a terminal")
    args = parser.parse_args()
    if args.provider != "ollama" and not args.model:
        parser.error("select a model explicitly with --model")
    if args.provider == "cc-switch" and not args.api:
        parser.error("CC Switch needs --api for the selected client route")
    if args.context_window is None and args.provider not in ("magpie", "ollama"):
        parser.error("supply your model's --context-window")
    if args.ask_key and not sys.stdin.isatty():
        parser.error("--ask-key needs an interactive terminal")
    # The answer exists only in this host. A model-only answer cannot pass.
    answer = str(secrets.randbelow(900000) + 100000)
    with tempfile.TemporaryDirectory() as root:
        config = Path(root).resolve() / "config.json"
        settings = {
            "provider": args.provider,
            "sessionDir": str(config.parent / "session"), "sessionId": "example",
            "model": args.model or "qwen3:0.6b",
            "maxTokens": args.max_tokens, "timeoutMs": 60000, "maxRetries": 0,
            "systemPrompt": "Use the lookup tool exactly once. After getting its result, reply with the six digits only.",
        }
        if args.context_window is not None:
            settings["contextWindow"] = args.context_window
        elif args.provider == "ollama":
            settings["contextWindow"] = 4096
        for field, value in [("baseUrl", args.url), ("api", args.api), ("plan", args.plan)]:
            if value is not None:
                settings[field] = value
        config.write_text(json.dumps(settings), encoding="utf-8")
        tool = {"name": "lookup", "description": "Return the current six-digit inventory count.",
                "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
                "replaySafe": True}
        cmd = [str(args.bin.resolve()), "--mode", "rpc", "--host-config", str(config)]
        if args.ask_key:
            cmd.append("--rpc-startup-credential")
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
                if kind == "startup_credential_request" and args.ask_key:
                    key = getpass.getpass("API or gateway key: ").encode()
                    child.stdin.buffer.write(len(key).to_bytes(4, "big") + key)
                    child.stdin.buffer.flush()
                    del key
                elif kind == "ready":
                    print("route →", event["route"]["provider"], event["route"]["api"])
                    send("configure_external_tools", tools=[tool])
                elif kind == "response":
                    if not event["success"]:
                        raise RuntimeError(event["error"])
                    if event["command"] == "configure_external_tools":
                        suffix = " /no_think" if args.provider == "ollama" else ""
                        send("prompt", message="Call lookup to get today's inventory count." + suffix)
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
