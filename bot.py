"""TDS Project 1: data analyst Telegram bot (long polling)."""
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

load_dotenv()
BOT_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN", "")
API_KEY = os.getenv("OPENAI_API_KEY") or os.getenv("AIPIPE_TOKEN", "")
BASE_URL = os.getenv("BASE_URL") or os.getenv("LOG_URL", "")
BASE_URL = BASE_URL.rstrip("/")
API_BASE = os.getenv("OPENAI_BASE_URL", "https://aipipe.org/openrouter/v1").rstrip("/")
MODEL = os.getenv("OPENAI_MODEL", "openai/gpt-4.1-nano")
TELEGRAM = "https://api.telegram.org"
RUNS = Path("data/runs")
RUNS.mkdir(parents=True, exist_ok=True)
HISTORY = defaultdict(lambda: deque(maxlen=20))
app = FastAPI(title="TDS data analyst bot")

SYSTEM = """You are a careful data-analysis agent. Answer the latest user message; earlier
messages are context. Use run_python to fetch public datasets and calculate, rather
than guess. Your final reply MUST be only one valid JSON object. Its outer keys must
be answer and log_url; follow the exact answer shape requested by the user and add no
answer fields. Use any placeholder for log_url because the server replaces it. Even
for a setup-only message, reply with one compact JSON acknowledgement."""
TOOLS = [{"type": "function", "function": {"name": "run_python", "description": "Run Python to fetch public data and analyse it.", "parameters": {"type": "object", "properties": {"code": {"type": "string"}}, "required": ["code"]}}}]


def stamp():
    return datetime.now(timezone.utc).isoformat()


def log(path, event, **data):
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"timestamp": stamp(), "actor": "data-analyst-agent", "event": event, **data}, default=str) + "\n")


def run_python(code):
    """Short-lived analysis process; it receives no application secrets."""
    try:
        with tempfile.TemporaryDirectory() as cwd:
            result = subprocess.run([sys.executable, "-I", "-c", code], cwd=cwd,
                env={"PATH": os.environ.get("PATH", ""), "PYTHONIOENCODING": "utf-8"},
                capture_output=True, text=True, timeout=60)
        return ((result.stdout + "\n" + result.stderr).strip() or "(no output)")[-8000:]
    except subprocess.TimeoutExpired:
        return "Timed out after 60 seconds. Use a faster calculation."
    except Exception as exc:
        return f"Tool error: {exc}"


def extract_json(text):
    text = re.sub(r"```(?:json)?|```", "", text).strip()
    start = text.find("{")
    while start >= 0:
        depth = 0; quoted = False; escaped = False
        for i, char in enumerate(text[start:], start):
            if quoted:
                escaped = (not escaped and char == "\\")
                if char == '"' and not escaped: quoted = False
                continue
            if char == '"': quoted = True
            elif char == "{": depth += 1
            elif char == "}":
                depth -= 1
                if depth == 0:
                    try: return json.loads(text[start:i + 1])
                    except json.JSONDecodeError: break
        start = text.find("{", start + 1)
    return None


def chat(messages):
    r = requests.post(f"{API_BASE}/chat/completions", headers={"Authorization": f"Bearer {API_KEY}"},
        json={"model": MODEL, "messages": messages, "tools": TOOLS, "tool_choice": "auto", "temperature": 0}, timeout=75)
    r.raise_for_status()
    return r.json()["choices"][0]["message"]


def answer(chat_id, user_text, run_path, run_url):
    messages = [{"role": "system", "content": SYSTEM}, *HISTORY[chat_id], {"role": "user", "content": user_text}]
    deadline = time.monotonic() + 210
    for step in range(8):
        try:
            reply = chat(messages)
        except Exception as exc:
            log(run_path, "model_error", error=str(exc)); return {"answer": "internal error", "log_url": run_url}
        calls = reply.get("tool_calls") or []
        if calls and time.monotonic() < deadline:
            messages.append({"role": "assistant", "content": reply.get("content"), "tool_calls": calls})
            for call in calls:
                try:
                    code = json.loads(call["function"]["arguments"])["code"]; output = run_python(code)
                except Exception as exc:
                    code, output = "", f"Tool input error: {exc}"
                log(run_path, "tool_call", step=step + 1, code=code, output=output)
                messages.append({"role": "tool", "tool_call_id": call["id"], "content": output})
            continue
        parsed = extract_json(reply.get("content") or "") or {"answer": reply.get("content") or "internal error"}
        if "answer" not in parsed: parsed = {"answer": parsed}
        parsed["log_url"] = run_url
        log(run_path, "final_response", response=parsed)
        return parsed
    return {"answer": "analysis timed out", "log_url": run_url}


def telegram(method, payload, timeout=60):
    r = requests.post(f"{TELEGRAM}/bot{BOT_TOKEN}/{method}", json=payload, timeout=timeout)
    r.raise_for_status(); body = r.json()
    if not body.get("ok"): raise RuntimeError(body)
    return body


def handle(update):
    message = update.get("message")
    if not message or not message.get("text"): return
    chat_id, text = message["chat"]["id"], message["text"]
    run_id = uuid.uuid4().hex; path = RUNS / f"{run_id}.jsonl"; url = f"{BASE_URL}/run/{run_id}.jsonl"
    log(path, "received", chat_id=chat_id, question=text)
    try:
        result = answer(chat_id, text, path, url)
        wire = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
        telegram("sendMessage", {"chat_id": chat_id, "text": wire})
        HISTORY[chat_id].extend([{"role": "user", "content": text}, {"role": "assistant", "content": wire}])
        log(path, "telegram_sent", response=result)
    except Exception as exc:
        fallback = {"answer": "internal error", "log_url": url}; log(path, "handler_error", error=str(exc))
        try: telegram("sendMessage", {"chat_id": chat_id, "text": json.dumps(fallback)})
        except Exception: pass


def poll():
    if not BOT_TOKEN: return
    offset = None
    while True:
        try:
            payload = {"timeout": 45, "allowed_updates": ["message"]}
            if offset is not None: payload["offset"] = offset
            for update in telegram("getUpdates", payload, 65)["result"]:
                offset = update["update_id"] + 1; handle(update)
        except Exception: time.sleep(3)


@app.on_event("startup")
def startup():
    threading.Thread(target=poll, daemon=True).start()


@app.get("/health")
def health(): return {"ok": True, "telegram_configured": bool(BOT_TOKEN), "model": MODEL}


@app.get("/run/{run_id}.jsonl", response_class=PlainTextResponse)
def get_run(run_id: str):
    path = RUNS / f"{run_id}.jsonl"
    if not re.fullmatch(r"[0-9a-f]{32}", run_id) or not path.exists(): raise HTTPException(404, "run not found")
    return path.read_text(encoding="utf-8")


@app.get("/run.jsonl", response_class=PlainTextResponse)
def latest_runs():
    return "".join(p.read_text(encoding="utf-8") for p in sorted(RUNS.glob("*.jsonl"))[-20:])
