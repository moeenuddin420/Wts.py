"""
WTS Bot - Telegram Relay Server
Only handles Telegram interaction.
All business logic lives in Cloudflare Worker.
"""

import asyncio
import json
import os
import re
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPBearer
from pydantic import BaseModel
from telethon import TelegramClient, events
from telethon.sessions import StringSession

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────

CONFIG_FILE = "wts_config.json"

def load_config():
    if Path(CONFIG_FILE).exists():
        with open(CONFIG_FILE) as f:
            return json.load(f)
    return {}

def save_config(cfg):
    with open(CONFIG_FILE, "w") as f:
        json.dump(cfg, f, indent=2)
    print(f"✅ Config saved to {CONFIG_FILE}")

def setup_wizard():
    print("\n" + "="*50)
    print("   WTS Bot - First Time Setup")
    print("="*50)
    cfg = {}
    print("\n── Telegram API ──")
    cfg["TG_API_ID"]       = input("Telegram API ID: ").strip()
    cfg["TG_API_HASH"]     = input("Telegram API Hash: ").strip()
    cfg["TG_PHONE"]        = input("Your Telegram phone (e.g. +8801...): ").strip()
    cfg["TG_SESSION"]      = ""
    cfg["BOT_USERNAME"]    = input("Bot username (default: @WStaskbot): ").strip() or "@WStaskbot"
    print("\n── Cloudflare Worker ──")
    cfg["CF_WORKER_URL"]   = input("CF Worker URL: ").strip()
    cfg["INTERNAL_SECRET"] = input("Internal Secret: ").strip()
    save_config(cfg)
    return cfg

def get_config():
    # Render env vars take priority
    env = {
        "TG_API_ID":       os.getenv("TG_API_ID"),
        "TG_API_HASH":     os.getenv("TG_API_HASH"),
        "TG_PHONE":        os.getenv("TG_PHONE"),
        "TG_SESSION":      os.getenv("TG_SESSION", ""),
        "BOT_USERNAME":    os.getenv("BOT_USERNAME", "@WStaskbot"),
        "CF_WORKER_URL":   os.getenv("CF_WORKER_URL"),
        "INTERNAL_SECRET": os.getenv("INTERNAL_SECRET"),
    }
    if all([env["TG_API_ID"], env["CF_WORKER_URL"], env["INTERNAL_SECRET"]]):
        return env
    cfg = load_config()
    required = ["TG_API_ID", "TG_API_HASH", "TG_PHONE", "CF_WORKER_URL", "INTERNAL_SECRET"]
    if not all(k in cfg for k in required):
        cfg = setup_wizard()
    return cfg

# ─────────────────────────────────────────────
# GLOBALS
# ─────────────────────────────────────────────

config       = get_config()
BOT_USERNAME = config["BOT_USERNAME"]
CF_URL       = config["CF_WORKER_URL"].rstrip("/")
SECRET       = config["INTERNAL_SECRET"]

tg_client = TelegramClient(
    StringSession(config.get("TG_SESSION") or ""),
    int(config["TG_API_ID"]),
    config["TG_API_HASH"]
)

app = FastAPI(title="WTS TG Relay")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ─────────────────────────────────────────────
# CF CALLER
# ─────────────────────────────────────────────

async def call_cf(event_type: str, data: dict):
    """Send TG event to CF Worker for processing"""
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            res = await client.post(
                f"{CF_URL}/tg-event",
                json={"type": event_type, "data": data},
                headers={"X-Internal-Secret": SECRET}
            )
            print(f"📤 CF [{event_type}] → {res.status_code}")
            return res.json()
    except Exception as e:
        print(f"⚠️  CF call failed [{event_type}]: {e}")
        return None

# ─────────────────────────────────────────────
# MESSAGE PARSERS
# ─────────────────────────────────────────────

def parse_task_completion(text: str):
    """Returns (whatsapp_number, earnings) or None"""
    if "Task Completed" not in text:
        return None
    number   = re.search(r'\b(880\d{9,}|\d{10,13})\b', text)
    earnings = re.search(r'Earnings for this task:\s*(\d+\.\d+)\s*USD', text)
    if number and earnings:
        return number.group(1), float(earnings.group(1))
    return None

def parse_auth_failed(text: str):
    """Returns whatsapp_number or None"""
    if "Authorization failed" not in text:
        return None
    number = re.search(r'\b(880\d{9,}|\d{10,13})\b', text)
    return number.group(1) if number else None

def parse_login_success(text: str):
    """Returns whatsapp_number or None"""
    if "logged in successfully" not in text.lower():
        return None
    number = re.search(r'Number:\s*(\d+)', text)
    return number.group(1) if number else None

def parse_pairing_code(text: str):
    """Returns pairing code string or None"""
    match = re.search(r'Pairing code:.*?(\d{4}-\d{4})', text)
    return match.group(1) if match else None

# ─────────────────────────────────────────────
# PASSIVE LISTENER
# ─────────────────────────────────────────────

@tg_client.on(events.NewMessage(from_users=BOT_USERNAME))
async def on_bot_message(event):
    text = event.message.message or ""
    print(f"\n📩 Bot message:\n{text[:300]}")

    # Task completed
    result = parse_task_completion(text)
    if result:
        number, earnings = result
        await call_cf("task_complete", {
            "whatsapp_number": number,
            "gross_earnings": earnings,
            "raw_message": text
        })
        return

    # Auth failed / number removed by bot
    number = parse_auth_failed(text)
    if number:
        await call_cf("number_removed", {"whatsapp_number": number})
        return

# ─────────────────────────────────────────────
# ADD NUMBER FLOW (SSE)
# ─────────────────────────────────────────────

class AddNumberRequest(BaseModel):
    whatsapp_number: str
    account_type: str
    limit: str
    user_id: str  # passed directly, CF handles auth

async def add_number_flow(whatsapp_number: str, account_type: str, limit: str, user_id: str):
    def sse(event: str, data: str):
        return f"event: {event}\ndata: {data}\n\n"

    try:
        bot = await tg_client.get_entity(BOT_USERNAME)

        # Send number
        yield sse("status", "Sending number to bot...")
        await tg_client.send_message(bot, whatsapp_number)
        await asyncio.sleep(4)

        # Click account type button
        msgs = await tg_client.get_messages(bot, limit=1)
        msg  = msgs[0]
        if not msg.buttons:
            yield sse("error", "Bot did not respond with buttons.")
            return

        yield sse("status", f"Selecting {account_type}...")
        clicked = False
        for row in msg.buttons:
            for btn in row:
                if account_type.lower() in btn.text.lower():
                    await btn.click()
                    clicked = True
                    break
            if clicked:
                break
        if not clicked:
            yield sse("error", f"Could not find '{account_type}' button.")
            return

        await asyncio.sleep(4)

        # Click limit button
        msgs = await tg_client.get_messages(bot, limit=1)
        msg  = msgs[0]
        if not msg.buttons:
            yield sse("error", "Bot did not respond with limit buttons.")
            return

        yield sse("status", f"Selecting limit {limit}...")
        clicked = False
        for row in msg.buttons:
            for btn in row:
                if btn.text.strip() == str(limit):
                    await btn.click()
                    clicked = True
                    break
            if clicked:
                break
        if not clicked:
            yield sse("error", f"Could not find limit '{limit}'.")
            return

        await asyncio.sleep(4)

        # Wait for pairing code
        yield sse("status", "Waiting for pairing code...")
        pairing_code = None
        for _ in range(10):
            msgs = await tg_client.get_messages(bot, limit=1)
            code = parse_pairing_code(msgs[0].message or "")
            if code:
                pairing_code = code
                break
            await asyncio.sleep(3)

        if not pairing_code:
            yield sse("error", "Pairing code not received. Try again.")
            return

        # Tell CF number is pending
        daily_limit = int(limit) if limit != "NoLimit" else 999
        await call_cf("number_pending", {
            "user_id": user_id,
            "whatsapp_number": whatsapp_number,
            "account_type": account_type,
            "daily_limit": daily_limit
        })

        # Send pairing code to frontend
        yield sse("pairing_code", pairing_code)
        yield sse("status", "Enter the code in WhatsApp → Linked Devices. Waiting (3 min max)...")

        # Wait for login success (up to 4 mins)
        for _ in range(48):
            msgs = await tg_client.get_messages(bot, limit=1)
            text = msgs[0].message or ""
            success_number = parse_login_success(text)
            if success_number and success_number == whatsapp_number:
                # Tell CF number is active
                await call_cf("number_added", {
                    "user_id": user_id,
                    "whatsapp_number": whatsapp_number,
                    "account_type": account_type,
                    "daily_limit": daily_limit
                })
                yield sse("success", "Account added successfully ✅")
                return
            await asyncio.sleep(5)

        # Timeout
        yield sse("error", "Timed out. Code expired. Please try again.")

    except Exception as e:
        yield sse("error", f"Error: {str(e)}")

@app.post("/add-number")
async def add_number(req: AddNumberRequest):
    return StreamingResponse(
        add_number_flow(req.whatsapp_number, req.account_type, req.limit, req.user_id),
        media_type="text/event-stream"
    )

@app.get("/health")
async def health():
    return {"status": "ok", "tg": tg_client.is_connected()}

# ─────────────────────────────────────────────
# SESSION GENERATOR (run once locally)
# ─────────────────────────────────────────────

async def generate_session():
    print("\n── Generating Telegram Session String ──")
    client = TelegramClient(
        StringSession(),
        int(config["TG_API_ID"]),
        config["TG_API_HASH"]
    )
    await client.start(phone=config["TG_PHONE"])
    session_string = client.session.save()
    print(f"\n✅ Session string:\n\n{session_string}\n")
    print("→ Add this as TG_SESSION in Render env vars")
    cfg = load_config()
    cfg["TG_SESSION"] = session_string
    save_config(cfg)
    await client.disconnect()

# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────

async def main():
    if not config.get("TG_SESSION"):
        await generate_session()
        config["TG_SESSION"] = load_config().get("TG_SESSION", "")

    print("\n🚀 Starting WTS TG Relay...")
    await tg_client.start(phone=config.get("TG_PHONE"))
    print(f"✅ Telegram connected | Listening to {BOT_USERNAME}")
    print(f"🔗 CF Worker: {CF_URL}")

    port   = int(os.getenv("PORT", 8000))
    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=port, log_level="warning"))
    print(f"🌐 API at http://localhost:{port}\n")
    await server.serve()

if __name__ == "__main__":
    asyncio.run(main())
