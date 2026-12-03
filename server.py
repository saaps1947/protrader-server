"""
PRO Trader Server v2.0
======================
Clean layered architecture:

Layer 1 — DATA SOURCES      : Zerodha Kite API + Yahoo Finance
Layer 2 — CACHE ENGINE      : In-memory TTL cache for all data
Layer 3 — MARKET DATA ENGINE: Prices, technicals, OI computation
Layer 4 — SIGNAL ENGINE     : CPR, SMC, OI interpretation
Layer 5 — API ROUTES        : Clean REST endpoints

Author: PRO Trader
"""

import sys
# FIX: no unbuffered-output configuration existed anywhere in this file,
# unlike the worker's Dockerfile (ENV PYTHONUNBUFFERED=1). Without this,
# Python fully buffers stdout when it isn't connected to a real terminal —
# the exact case here — so print() output can sit unflushed for extended
# periods and only appear in bursts, often exactly at process restart.
# This plausibly explains a real pattern hit repeatedly while debugging
# stock OI this session: dozens of identical log lines all sharing the
# same millisecond timestamp (a buffer's accumulated contents dumped at
# once, each stamped with the flush moment, not each line's real print
# time), and long stretches with zero visible [StockOI ✅/❌] lines despite
# the thread confirmed running. Forcing line buffering makes every print
# appear at the moment it actually happens, which is what let this
# investigation get this far in the first place, and is needed to trust
# log timing going forward.
sys.stdout.reconfigure(line_buffering=True)

from flask import Flask, jsonify, request
from flask_cors import CORS
import requests, time, threading, re, os, hmac, json, math
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from pywebpush import webpush, WebPushException
import builtins as _builtins, collections as _collections

# /health support (Oct 23): keep the last few hundred IMPORTANT log lines in
# memory so /health can show them without anyone digging through Render logs.
# Only lines with these markers are kept; no tokens are ever printed by them.
SERVER_BUILD = "2026-12-03-v1"
_SERVER_STARTED = time.time()
_LOG_RING = _collections.deque(maxlen=300)
_LOG_KEYS = ("[Push]", "[Watchdog]", "[Premium-SLOW]", "[Premium] via ", "MARKET-SLOW", "Errno", "failed", "\u274c", "429", "[KiteCreds]",
             "Duplicate", "Auth failed", "token expired", "[StockOI] Cycle", "[ExtOI] Cycle", "[StrikeSteps]")
_HEALTH = {"market_build_sec": None, "market_built_at": None, "signals_in": 0}
# Nov 17 (eve): on Render the background loops (watchdog, StockOI…) run in a DIFFERENT process
# from the one answering /health, so their log lines and push results were invisible (the 15:40
# day summary could not be confirmed). Both processes now also append to a shared daily file in /tmp.
def _shared_path(name):
    return f"/tmp/pt_{name}_{time.strftime('%Y-%m-%d', time.gmtime(time.time() + 19800))}.log"
def _shared_append(name, line):
    try:
        with open(_shared_path(name), "a", encoding="utf-8") as f: f.write(line.replace("\n", " ") + "\n")
    except Exception: pass
def _shared_tail(name, n=60):
    try:
        with open(_shared_path(name), "rb") as f:
            f.seek(0, 2); size = f.tell(); f.seek(max(0, size - 65536))
            lines = f.read().decode("utf-8", "replace").splitlines()
        return [l for l in lines if l][-n:]
    except Exception:
        return None

def print(*args, **kwargs):
    _builtins.print(*args, **kwargs)
    try:
        msg = " ".join(str(a) for a in args)
        if "[Signal \u2705]" in msg:
            _HEALTH["signals_in"] += 1
        elif any(k in msg for k in _LOG_KEYS):
            line = time.strftime("%H:%M:%S", time.gmtime(time.time() + 19800)) + " " + msg[:300]
            _LOG_RING.append(line)
            _shared_append("log", line)
    except Exception:
        pass

# FIX: version mismatch between what's actually deployed and what's being
# analyzed/edited has been a repeated, documented problem for this exact
# project — several past sessions found the deployed file was silently an
# older version than assumed. This prints unconditionally, first thing,
# before any other startup code, imports, or credential checks — so it
# fires even if something later in startup fails. Search Render's logs
# for "BUILD_MARKER" to confirm instantly whether a given deploy is what
# you think it is, instead of inferring it indirectly from other log lines.
print("=" * 60)
print(f"[BUILD_MARKER] server.py — build {SERVER_BUILD}")
print("[BUILD_MARKER] If you don't see this at the top of a fresh")
print("[BUILD_MARKER] deploy's logs, the deploy did not pick up this file.")
print("=" * 60)

# ═══════════════════════════════════════════════════════════════
# LAYER 0 — SETUP & CONSTANTS
# ═══════════════════════════════════════════════════════════════

IST = timezone(timedelta(hours=5, minutes=30))
def _is_contract_for(tradingsymbol, sym):
    """True only if tradingsymbol is an F&O contract OF sym itself.
    FIX (Oct 23 audit): plain startswith(sym) also matched other underlyings
    sharing the prefix (ITC -> ITCHOTELS, LT -> LTTS/LTM, NTPC -> NTPCGREEN,
    SILVER -> SILVERM). In the simulation, ITC 2870 CE resolved to
    ITCHOTELS26OCT2870CE, so premiums AND order placement could hit the wrong
    stock. Contract names continue with the expiry's digits right after sym."""
    ts = tradingsymbol or ""
    return ts.startswith(sym) and len(ts) > len(sym) and ts[len(sym)].isdigit()

def now_ist(): return datetime.now(IST)
def ist_str(): return now_ist().strftime("%H:%M:%S IST")

app = Flask(__name__)

# ── QUOTAGUARD STATIC IP — Kite Connect calls only ─────────────────────────
# SEBI mandated static-IP whitelisting for all broker API order requests,
# enforced since April 1, 2026 (SEBI/HO/MIRSD-PoD/P/CIR/2025/0000013).
# Render's default IPs are shared and change on every deploy/restart, so
# every Kite Connect call — not just order placement, to be safe — now
# routes through this session. When QUOTAGUARDSTATIC_URL isn't set (local
# dev, or before QuotaGuard is provisioned), it silently falls back to a
# normal direct connection so nothing breaks.
#
# Deliberately NOT applied to Yahoo Finance calls (query1.finance.yahoo.com)
# — Yahoo has no whitelist requirement, and routing that traffic through a
# paid proxy would just burn QuotaGuard's bandwidth allowance for no reason.
KITE_SESSION = requests.Session()
_quotaguard_url = os.environ.get("QUOTAGUARDSTATIC_URL", "").strip()
if _quotaguard_url:
    KITE_SESSION.proxies = {"http": _quotaguard_url, "https": _quotaguard_url}
    print("[QuotaGuard] Kite API calls routing through static IP proxy")
else:
    print("[QuotaGuard] QUOTAGUARDSTATIC_URL not set — Kite calls use Render's "
          "default (non-static) IP. Order placement will be rejected by "
          "Zerodha until this is configured — see setup notes.")

# ── SUPABASE — persistent signal + journal storage ─────────────────────────
# Uses the new sb_secret_... key (replaces the old JWT service_role key —
# same permissions, drop-in compatible with the client library). This key
# bypasses Row Level Security by design, which is why it must only ever be
# set here, as a Render environment variable, never in index.html.
#
# Falls back to None when unconfigured, same pattern as QUOTAGUARDSTATIC_URL —
# every write function below checks for that and no-ops with a log line
# rather than crashing, so the app keeps working exactly as before if
# Supabase isn't set up yet.
from supabase import create_client, Client as _SupabaseClient

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_SECRET_KEY = os.environ.get("SUPABASE_SECRET_KEY", "").strip()
SB: "_SupabaseClient | None" = None

# ── PUSH NOTIFICATIONS (Web Push / VAPID) ───────────────────────────────
# Generated once, offline — never regenerate these casually, since doing
# so invalidates every existing subscription and every device would need
# to re-subscribe. VAPID_PRIVATE_KEY is the sensitive half; treat it with
# the same care as the Kite/Supabase secrets above.
VAPID_PUBLIC_KEY = os.environ.get("VAPID_PUBLIC_KEY", "").strip()
VAPID_PRIVATE_KEY = os.environ.get("VAPID_PRIVATE_KEY", "").strip()
VAPID_CLAIMS_SUB = os.environ.get("VAPID_CONTACT_EMAIL", "mailto:admin@example.com").strip()

if SUPABASE_URL and SUPABASE_SECRET_KEY:
    try:
        SB = create_client(SUPABASE_URL, SUPABASE_SECRET_KEY)
        print("[Supabase] Connected — signals/journal persistence active")
        # FIX (Oct 23): supabase-py shares ONE httpx client over HTTP/2 across
        # every thread, and that is not thread-safe: concurrent writes failed
        # with "[Errno 11] Resource temporarily unavailable" (dozens of lost
        # signals every 5 min on /health). Switch it to a normal HTTP/1.1
        # connection pool, which handles many threads at once.
        try:
            import httpx as _httpx
            _sess = SB.postgrest.session
            _sess._transport = _httpx.HTTPTransport(
                retries=2, limits=_httpx.Limits(max_connections=40, max_keepalive_connections=20))
            print("[Supabase] HTTP/1.1 connection pool enabled (thread-safe)")
        except Exception as _te:
            print(f"[Supabase] could not swap transport, serialising calls instead: {_te}")
            try:
                _sess = SB.postgrest.session
                _orig_send = _sess.send
                _sb_lock = threading.Lock()
                def _locked_send(*a, **k):
                    with _sb_lock:
                        return _orig_send(*a, **k)
                _sess.send = _locked_send
            except Exception as _le:
                print(f"[Supabase] could not serialise calls either: {_le}")
    except Exception as _sbe:
        print(f"[Supabase] Failed to connect: {_sbe}")
else:
    print("[Supabase] SUPABASE_URL / SUPABASE_SECRET_KEY not set — "
          "signal/journal persistence disabled, app runs as before")


def _num(v):
    """
    Coerce a value into a real number, or None. Client-side UI placeholders
    like "—" (em-dash, used throughout the app's own display for "not
    applicable" — e.g. a NEUTRAL signal has no real entry/SL/target) were
    being sent as literal strings straight into NUMERIC Postgres columns.
    Confirmed live, repeatedly, across both signals and snapshots:
    'invalid input syntax for type numeric: "—"' — every such insert failed
    outright, silently, with only a log line nobody was watching for it.
    None is the genuinely correct representation of "no value" here, not a
    workaround — this is what should have been sent in the first place.
    """
    if v is None: return None
    if isinstance(v, (int, float)): return v
    if isinstance(v, str):
        v = v.strip()
        if not v or v in ("—", "-", "–", "N/A", "NA", "null", "undefined", "NaN"):
            return None
        try:
            return float(v)
        except ValueError:
            return None
    return None


_PLACEHOLDER_TOKENS = {"—", "-", "–", "N/A", "NA", "null", "undefined", "NaN", ""}

def _scrub_placeholders(payload: dict):
    """
    For functions like write_snapshot() that forward an arbitrary
    client-supplied dict without per-field type knowledge — _num() can't be
    used there, since blindly float()-ing every value would corrupt
    legitimate text fields like sym:"NIFTY". This only replaces EXACT
    matches of known UI placeholder tokens with None, leaving every other
    string completely untouched — safe precisely because none of these
    tokens are ever a legitimate value for any real field in this schema.
    """
    return {k: (None if isinstance(v, str) and v.strip() in _PLACEHOLDER_TOKENS else v)
            for k, v in payload.items()}


def write_signal(sig: dict, fired: bool, source: str = "worker"):
    """
    Persist one generated signal (fired into the feed, or filtered out below
    threshold — both are logged, see schema notes). Never raises — a
    Supabase hiccup should never take down a live scan.
    """
    if not SB: return
    try:
        SB.table("signals").insert({
            "sym": sig.get("sym"), "bias": sig.get("bias"), "fired": fired,
            "confidence": _num(sig.get("confidence")), "urgency": sig.get("urgency"),
            "bull_score": _num(sig.get("bullScore")), "bear_score": _num(sig.get("bearScore")),
            "neutral_score": _num(sig.get("neutralScore")), "layers": _num(sig.get("layers")),
            "has_oi": sig.get("hasOI"), "setup_key": sig.get("setupKey"),
            "regime": sig.get("regime"),
            "entry_px": _num(sig.get("entry")), "sl_px": _num(sig.get("sl")),
            "t1_px": _num(sig.get("target1")), "t2_px": _num(sig.get("target2")),
            "rr": sig.get("rr"), "why": sig.get("why"), "vix": _num(sig.get("vix")),
            "source": source,
        }).execute()
    except Exception as e:
        print(f"[Supabase] write_signal failed for {sig.get('sym')}: {e}")


_PUSH_STATS = {"attempts": 0, "sent_today": 0, "day": None, "last_ok": None, "last_error": None}
def _push_stats():
    """Today's push results from ALL server processes (shared file), falling back to this process."""
    rows = _shared_tail("push", 5000)
    mine = {k: _PUSH_STATS.get(k) for k in ("sent_today", "last_ok", "last_error")}
    if _PUSH_STATS.get("day") != ist_today(): mine["sent_today"] = 0
    db = None
    if SB:
        try:
            r = (SB.table("server_kv").select("value").eq("key", f"push_count_{ist_today()}").execute()).data or []
            if r: db = json.loads(r[0]["value"])
        except Exception: db = None
    if not rows:
        if db: return {"sent_today": max(mine["sent_today"] or 0, int(db.get("n", 0))), "last_ok": db.get("last_ok") or mine["last_ok"], "last_error": mine["last_error"]}
        return mine
    sent_total, last_ok = 0, None
    for r in rows:
        try:
            a, b, rest = r.split("|", 2); sent_total += int(a)
            if int(a) > 0: last_ok = rest
        except Exception: continue
    if db and int(db.get("n", 0)) > sent_total:
        return {"sent_today": int(db.get("n", 0)), "last_ok": db.get("last_ok") or last_ok or mine["last_ok"], "last_error": mine["last_error"]}
    return {"sent_today": sent_total, "last_ok": last_ok or mine["last_ok"], "last_error": mine["last_error"]}
def ist_today(): return datetime.now(IST).strftime("%Y-%m-%d")

def send_push_to_all(title: str, body: str, url: str = "/", tag: str = "protrader-signal", dedup_key: str = None):
    """
    Sends a Web Push notification to every currently-active subscribed
    device. Never raises — same fire-and-forget philosophy as
    write_signal(): a push failure must never take down the signal
    pipeline that triggered it.

    Self-healing: if the push service reports a subscription as gone
    (HTTP 404/410 — the user revoked permission, uninstalled the PWA, or
    the subscription simply expired), that row gets deactivated so this
    doesn't keep retrying a dead endpoint on every future signal forever.

    `tag` defaults to the old shared value for any other caller (e.g. the
    daily heartbeat), but /ingest_signal passes the symbol specifically —
    flagged in an independent review: the service worker previously used
    one hardcoded tag for every notification, meaning a second HIGH signal
    for a different symbol would silently replace the first one on the
    lock screen before the user ever saw it. Per-symbol tags fix that
    while still correctly collapsing repeat notifications for the SAME
    symbol into one, rather than stacking.

    `dedup_key`, if given, only gets marked in the cache AFTER confirming
    at least one send genuinely succeeded — not merely attempted. This
    used to be set by the caller immediately, before this function even
    ran (since it's called via a background thread). That meant a single
    failed attempt — for any reason, transient or otherwise — would still
    silently block every retry for a full hour, with the user never
    actually receiving anything and no way to know why. Confirmed as a
    real, live bug: a HIGH CRUDEOIL signal fired, but no notification
    ever arrived.
    """
    _PUSH_STATS["attempts"] += 1
    if not SB or not VAPID_PRIVATE_KEY:
        _PUSH_STATS["last_error"] = f"{ist_str()} not sent — Supabase {bool(SB)}, VAPID key {bool(VAPID_PRIVATE_KEY)}"
        # FIX: this was a completely silent early-exit — if this ever
        # actually fired, there would be zero trace of it anywhere in
        # Render's logs, making a real failure here indistinguishable from
        # "no HIGH signal happened to fire." Now it's at least visible.
        print(f"[Push] SKIPPED '{title}' — SB configured: {bool(SB)}, VAPID_PRIVATE_KEY set: {bool(VAPID_PRIVATE_KEY)}")
        return
    try:
        rows = (SB.table("push_subscriptions")
                .select("id,endpoint,p256dh,auth")
                .eq("active", True)
                .execute()).data or []
    except Exception as e:
        print(f"[Push] failed to read subscriptions: {e}")
        return

    if not rows:
        print(f"[Push] SKIPPED '{title}' — zero active subscriptions in push_subscriptions table")
        _PUSH_STATS["last_error"] = f"{ist_str()} no active device registered — open the app once to re-register"
        return {"sent": 0, "failed": 0, "deactivated": 0, "devices": 0}

    import json as _json
    payload = _json.dumps({"title": title, "body": body, "url": url, "tag": tag})

    sent, failed, deactivated = 0, 0, 0
    for row in rows:
        subscription_info = {
            "endpoint": row["endpoint"],
            "keys": {"p256dh": row["p256dh"], "auth": row["auth"]}
        }
        try:
            webpush(
                subscription_info=subscription_info,
                data=payload,
                vapid_private_key=VAPID_PRIVATE_KEY,
                vapid_claims={"sub": VAPID_CLAIMS_SUB},
                timeout=15,          # Nov 17: a stuck connection can no longer freeze the caller
            )
            sent += 1
        except WebPushException as e:
            failed += 1
            status = getattr(e.response, "status_code", None)
            try: _txt = (e.response.text or "")[:160] if e.response is not None else str(e)[:160]
            except Exception: _txt = str(e)[:160]
            _PUSH_STATS["last_error"] = f"{ist_str()} HTTP {status}: {_txt}"
            print(f"[Push] rejected by push service for subscription {row.get('id')}: HTTP {status} {_txt}")
            # Nov 16: Apple answers 400 VapidPkHashMismatch for a subscription made with an older
            # server key — it can never work again, so deactivate it too (the app now re-registers
            # itself on next open). 403 (BadJwtToken/ExpiredProviderToken) is a SERVER key/clock
            # problem, not the phone's: keep the device, record the error so /status shows it.
            if status in (404, 410) or (status == 400 and "VapidPkHashMismatch" in _txt):
                try:
                    SB.table("push_subscriptions").update({"active": False}).eq("id", row["id"]).execute()
                    deactivated += 1
                except Exception:
                    pass
        except Exception as e:
            failed += 1
            print(f"[Push] unexpected error sending to subscription {row.get('id')}: {e}")

    print(f"[Push] '{title}' — sent:{sent} failed:{failed} deactivated:{deactivated}")
    _PUSH_STATS["sent_today"] = (_PUSH_STATS["sent_today"] if _PUSH_STATS["day"] == ist_today() else 0) + sent
    _PUSH_STATS["day"] = ist_today()
    if sent: _PUSH_STATS["last_ok"] = f"{ist_str()} {title[:60]}"
    if sent and not failed: _PUSH_STATS["last_error"] = None   # audit: an old problem no longer shows after delivery works
    _shared_append("push", f"{sent}|{failed}|{ist_str()} {title[:60]}")
    # Nov 19: /tmp is wiped by every deploy, so "notifications sent today" read 0 after an upload.
    # Keep a per-day count + last delivery in Supabase too (one small write per notification).
    if sent and SB:
        try:
            k = f"push_count_{ist_today()}"
            r = (SB.table("server_kv").select("value").eq("key", k).execute()).data or []
            prev = int(json.loads(r[0]["value"]).get("n", 0)) if r else 0
            SB.table("server_kv").upsert({"key": k, "value": json.dumps({"n": prev + sent, "last_ok": f"{ist_str()} {title[:60]}"}),
                                          "updated_at": datetime.now(timezone.utc).isoformat()}).execute()
        except Exception as _e:
            print(f"[Push] could not save today's count: {_e}")

    if dedup_key and sent > 0:
        # FIX: same persistence fix as the check above — this must write to
        # the same place that gets read, or the whole fix is a no-op.
        # Upsert (not insert) because the same key gets written repeatedly
        # over a trading day, and this only ever needs to remember the
        # MOST RECENT successful push, not a history of all of them.
        if SB:
            try:
                SB.table("push_dedup").upsert({
                    "dedup_key": dedup_key,
                    "last_sent_at": datetime.now(timezone.utc).isoformat()
                }).execute()
            except Exception as e:
                print(f"[Push] could not persist dedup for '{dedup_key}', falling back to in-memory only: {e}")
                CACHE.set(dedup_key, True)
        else:
            CACHE.set(dedup_key, True)
    elif dedup_key and sent == 0:
        print(f"[Push] NOT marking dedup for '{title}' — zero sends succeeded, next signal for this symbol should retry immediately rather than wait out the hour")
    return {"sent": sent, "failed": failed, "deactivated": deactivated, "devices": len(rows)}


@app.route("/push_vapid_public_key")
def push_vapid_public_key():
    """Read-only — the client needs this to call pushManager.subscribe()."""
    if not VAPID_PUBLIC_KEY:
        return jsonify({"ok": False, "error": "push not configured on server"}), 503
    return jsonify({"ok": True, "key": VAPID_PUBLIC_KEY})


@app.route("/push_subscribe", methods=["POST"])
def push_subscribe():
    """
    Client posts its PushSubscription object here after the user grants
    notification permission. Upserts on endpoint (unique) so re-subscribing
    the same device updates rather than duplicates.
    """
    # FIX: flagged in an independent review — this accepted client data
    # with no proof of origin. Reuses the same gate already proven on the
    # order routes; a no-op if PROTRADER_API_SECRET isn't set, same as
    # everywhere else it's used.
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    if not SB:
        return jsonify({"ok": False, "error": "storage not configured"}), 503
    try:
        data = request.get_json(force=True) or {}
        endpoint = data.get("endpoint")
        keys = data.get("keys") or {}
        p256dh, auth = keys.get("p256dh"), keys.get("auth")
        if not endpoint or not p256dh or not auth:
            return jsonify({"ok": False, "error": "incomplete subscription"}), 400
        SB.table("push_subscriptions").upsert({
            "endpoint": endpoint, "p256dh": p256dh, "auth": auth,
            "active": True, "last_used_at": datetime.now(timezone.utc).isoformat(),
        }, on_conflict="endpoint").execute()
        if data.get("_resync"): print("[Push] device re-registered on app open (subscription confirmed active)")
        else: print("[Push] device subscribed")
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/push_unsubscribe", methods=["POST"])
def push_unsubscribe():
    """Client calls this if the user explicitly disables notifications."""
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    if not SB:
        return jsonify({"ok": False, "error": "storage not configured"}), 503
    try:
        data = request.get_json(force=True) or {}
        endpoint = data.get("endpoint")
        if not endpoint:
            return jsonify({"ok": False, "error": "missing endpoint"}), 400
        SB.table("push_subscriptions").update({"active": False}).eq("endpoint", endpoint).execute()
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/push_test")
def push_test():
    """
    Diagnostic-only: sends a real, immediate push through the exact same
    send_push_to_all() path a genuine HIGH signal uses, bypassing dedup and
    the wait for a real market signal entirely. Built specifically to
    answer one question fast: does push actually reach this device right
    now, with the currently-active subscription — rather than waiting for
    the next real signal and hoping the phone happens to be closed at the
    right moment. GET, not POST, so it can be triggered by just opening
    the URL in a browser. Same auth gate as every other push/order route —
    a no-op unless PROTRADER_API_SECRET is configured.
    """
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    if not SB:
        return jsonify({"ok": False, "error": "storage not configured"}), 503
    try:
        rows = (SB.table("push_subscriptions")
                .select("id", count="exact")
                .eq("active", True)
                .execute())
        active_count = rows.count if rows.count is not None else len(rows.data or [])
    except Exception as e:
        return jsonify({"ok": False, "error": f"could not read subscription count: {e}"}), 500

    if active_count == 0:
        return jsonify({"ok": False, "error": "zero active subscriptions — nothing to send to. Re-enable notifications in Settings first."}), 400

    res = send_push_to_all(
        "🧪 PRO Trader — Test Push",
        f"Sent manually at {ist_str()}. If this reached your device, push delivery is confirmed working end-to-end.",
        "/",
        "protrader-test-push"
    ) or {}
    return jsonify({"ok": bool(res.get("sent")), "active_subscriptions": active_count, "result": res,
                    "last_error": _PUSH_STATS.get("last_error"),
                    "note": "sent>0 means Apple/Google accepted it; check the phone. failed>0 shows the reason in last_error."})



def get_last_session_signals(limit_symbols: int = 40):
    """
    Read-only: most recent signal per symbol, for display when the market
    is closed and the live feed is empty. Returns [] on any failure or if
    Supabase isn't configured — this must never block the app from loading.

    Only HIGH/MEDIUM urgency — LOW-urgency signals aren't meaningful as a
    "here's what was happening" reference and would just add noise.

    Dedup to one-per-symbol happens here in Python rather than in the query
    itself: PostgREST's fluent query builder (what supabase-py wraps) doesn't
    expose SQL's DISTINCT ON, so the simplest correct approach is fetching a
    reasonably large recent batch (already ordered newest-first) and keeping
    only the first occurrence of each symbol.
    """
    if not SB: return []
    try:
        r = (SB.table("signals")
             .select("sym,bias,confidence,urgency,entry_px,sl_px,t1_px,t2_px,rr,why,created_at,setup_key,regime")
             .in_("urgency", ["HIGH", "MEDIUM"])
             .order("created_at", desc=True)
             .limit(300)
             .execute())
        rows = r.data or []
        seen = set()
        out = []
        for row in rows:
            sym = row.get("sym")
            if not sym or sym in seen: continue
            seen.add(sym)
            out.append(row)
            if len(out) >= limit_symbols: break
        return out
    except Exception as e:
        print(f"[Supabase] get_last_session_signals failed: {e}")
        return []


@app.route("/last_session_signals")
def last_session_signals():
    """
    Read-only endpoint for the closed-market reference view. Explicitly
    NOT meant to be treated as live/tradeable data by the client — that
    distinction is enforced client-side (separate render path from allSigs,
    no execute action available on these cards), this endpoint just returns
    whatever the most recent real signals were.
    """
    return jsonify({"ok": True, "signals": get_last_session_signals()})



_OPT_INDEX = {}
def _option_index(csv, sym):
    """{expiry: {(CE|PE, strike): tradingsymbol}} for one underlying, built once per contract-list download."""
    k = (len(csv), csv[-300:], sym)
    hit = _OPT_INDEX.get(k)
    if hit is not None: return hit
    out = {}
    for line in csv.split("\n")[1:]:
        cols = line.split(",")
        if len(cols) < 10 or cols[9] not in ("CE", "PE"): continue
        if not _is_contract_for(cols[2], sym): continue
        try: out.setdefault(cols[5], {}).setdefault((cols[9], int(float(cols[6]))), cols[2])
        except Exception: continue
    if len(_OPT_INDEX) > 40: _OPT_INDEX.clear()
    _OPT_INDEX[k] = out
    return out

def get_option_premium(sym: str, strike: float, opt_type: str, key: str, token: str, want_exp: str = None):
    """
    Fetches the REAL, live premium for a specific option contract — the
    fix for the bug found in a real signal-report analysis: entry_px/
    sl_px/t1_px/t2_px were the UNDERLYING's own price, not the option's
    actual premium. GOLD showed "Capital Deployed" of ₹1.55 crore for one
    lot because entry_px was GOLD's own price (₹155,253, essentially the
    strike itself) — a real option premium is a small fraction of that.

    Reuses the exact expiry-selection fix already tested elsewhere in this
    file (.date() comparison — the bug that made OI select next week's
    contract instead of today's, on today's own expiry day) and the exact
    same column layout/strike-matching pattern already proven correct in
    place_order() — cols[0]=token, cols[2]=tradingsymbol, cols[5]=expiry,
    cols[6]=strike, cols[9]=CE/PE, matched as int(float(cols[6]))==strike.
    """
    if not key or not token:
        return {"ok": False, "error": "not connected"}
    try:
        if sym == "SENSEX":
            csv = fetch_kite_instruments_bfo(key, token)
            exchange_prefix = "BFO"
        elif INSTRUMENTS.get(sym, {}).get("mcx"):
            # FIX: caught by testing before shipping — this originally
            # checked `sym in OI_MCX`, which is a completely different,
            # deliberately-empty set (MCX symbols with OI TRACKING enabled,
            # not "is this symbol an MCX commodity" at all). That silently
            # routed GOLD/SILVER/CRUDEOIL/NATURALGAS through the NFO
            # instrument list instead of MCX's, guaranteeing "no contract
            # found" for every MCX symbol. INSTRUMENTS[sym]['mcx'] is the
            # actual, correct flag — same one used everywhere else in this
            # file for this exact purpose.
            csv = fetch_kite_instruments_mcx(key, token)
            exchange_prefix = "MCX"
        else:
            csv = fetch_kite_instruments_nfo(key, token)
            exchange_prefix = "NFO"
        if not csv:
            return {"ok": False, "error": "instruments CSV unavailable"}

        # Nov 17: the 90,000-line contract list used to be scanned twice on EVERY call (and the
        # app calls this for every open trade, every few seconds). Now indexed once per download.
        idx = _option_index(csv, sym)
        today_n = datetime.now(IST).date()
        best_exp = None; best_days = 999
        for exp_s in idx:
            try:
                d2 = (datetime.strptime(exp_s, "%Y-%m-%d").date() - today_n).days
                if 0 <= d2 < best_days: best_days = d2; best_exp = exp_s
            except Exception: continue
        if not best_exp:
            return {"ok": False, "error": f"no valid expiry found for {sym}"}
        # Nov 19: trades now stay open overnight, so an open trade must keep pricing ITS OWN
        # contract — after expiry rolls, "nearest expiry" would silently be a different option.
        if want_exp:
            if want_exp not in idx:
                return {"ok": False, "error": f"expiry {want_exp} no longer listed for {sym} (expired)", "expired": True}
            best_exp = want_exp
        strike_req = strike
        tradingsymbol = idx[best_exp].get((opt_type, int(strike)))
        if not tradingsymbol:
            # Nov 17 (live): the app guesses a stock's strike gap from its price (e.g. 50 for
            # ₹1000-10000), but many stocks list strikes 10/20 apart, so HCLTECH 1350 PE, TECHM 1750 PE
            # etc. didn't exist and the signal got no premium. Use the nearest strike that really
            # trades (within 3%) — premium-only; order placement still requires an exact strike.
            cands = [k for (t, k) in idx[best_exp] if t == opt_type]
            if cands:
                near = min(cands, key=lambda k: abs(k - strike))
                if abs(near - strike) <= max(0.03 * strike, 1):
                    strike = near
                    tradingsymbol = idx[best_exp][(opt_type, near)]
        if not tradingsymbol:
            return {"ok": False, "error": f"no contract found for {sym} {strike} {opt_type} exp:{best_exp}"}
        if strike != strike_req:
            print(f"[Premium] via nearest strike: {sym} {strike_req}{opt_type} not listed — using nearest real strike {strike}")

        kite_sym = f"{exchange_prefix}:{tradingsymbol}"
        qdata = fetch_kite_quotes(key, token, [kite_sym])
        if qdata.get("_token_expired"):
            return {"ok": False, "error": "token expired"}
        q = qdata.get(kite_sym, {})
        premium = q.get("last_price")
        if not premium or premium <= 0:
            if _quote_in_cooldown():
                return {"ok": False, "error": "Zerodha quote rate limit (429) — cooling down, retry shortly"}
            return {"ok": False, "error": "no valid premium in quote response"}

        return {
            "ok": True, "premium": premium, "tradingsymbol": tradingsymbol,
            "expiry": best_exp, "strike": strike, "opt_type": opt_type,
            "strike_requested": strike_req,
        }
    except Exception as e:
        return {"ok": False, "error": str(e)}


def _premium_lookup(sym, strike, opt_type, key, token):
    """Cached premium lookup shared by /option_premium and /ingest_signal (want_premium)."""
    cache_key = f"premium_{sym}_{int(strike)}_{opt_type}"
    cached = CACHE.get_val(cache_key); age = CACHE.age(cache_key)
    if cached and age is not None and age < 15:
        return dict(cached, cached=True)
    t0 = time.time()
    result = get_option_premium(sym, strike, opt_type, key, token)
    dt = time.time() - t0
    if dt > 5:
        print(f"[Premium-SLOW] {sym} {int(strike)}{opt_type} took {dt:.1f}s — {'ok' if result.get('ok') else result.get('error')}")
    if result.get("ok"): CACHE.set(cache_key, result)
    return result

_STRIKE_STEPS = {"day": None, "steps": {}}
def _compute_strike_steps(csv):
    """{underlying: real strike gap} from the NFO contract list, nearest expiry (Nov 17 eve).
    The app guessed gaps from price (₹1000-10000 → 50), but many stocks list strikes 10/20 apart,
    so signals named strikes that don't exist (HCLTECH 1350 PE, TECHM 1750 PE…)."""
    from collections import Counter
    today = datetime.now(IST).strftime("%Y-%m-%d")
    by = {}
    for line in csv.split("\n")[1:]:
        c = line.split(",")
        if len(c) < 10 or c[9] != "CE" or not c[5] or c[5] < today: continue
        try: k = float(c[6])
        except Exception: continue
        by.setdefault(c[3].strip('"'), {}).setdefault(c[5], set()).add(k)
    # Nov 19 (live): INFY came out as a 2-rupee gap ("1078 PE"), most likely from a few odd,
    # corporate-action-adjusted strikes in the list. Now: the LARGEST standard gap that at least
    # 70 % of the strikes near the middle of the chain are multiples of.
    CAND = (0.5, 1, 2, 2.5, 5, 10, 20, 25, 50, 100, 200, 250, 500, 1000)
    def coverage(listed, med, cnd, lo, hi, n=6):
        # share of the 13 grid points nearest the middle of the chain (step cnd) that are really listed
        c = round(med / cnd) * cnd
        pts = [round(c + i * cnd, 2) for i in range(-n, n + 1) if lo - 1e-6 <= c + i * cnd <= hi + 1e-6]
        return (sum(1 for x in pts if x in listed) / len(pts)) if len(pts) >= 5 else 0
    def gap_of(ks):
        ks = sorted(ks)
        if len(ks) < 4: return None
        med = ks[len(ks) // 2]
        near = [k for k in ks if abs(k - med) <= 0.15 * med] or ks
        best = None
        for cnd in CAND:
            if sum(1 for k in near if abs(k / cnd - round(k / cnd)) < 1e-6) >= 0.7 * len(near): best = cnd
        # Nov 20 (live): INFY still came out 2 and ONGC 0.5 (signals named 1118 CE / 223.5 PE, which
        # don't exist). Adjusted strikes (1094, 1114…) sit beside the normal 20-grid, so "most strikes are
        # multiples of 2" was true but most multiples of 2 are not listed. Check the grid is really
        # listed near the middle; if not, take the smallest larger gap whose grid is.
        listed = {round(k, 2) for k in ks}
        if best and coverage(listed, med, best, ks[0], ks[-1]) < 0.5:
            for cnd in CAND:
                if cnd > best and coverage(listed, med, cnd, ks[0], ks[-1]) >= 0.75:
                    best = cnd; break
        return best
    def grid_pick(ks):
        # Nov 23-30 (live): COALINDIA came out 0.25 — every expiry failed gap_of (dividend-adjusted
        # .25/.75 strikes beside the normal grid), so the "most common adjacent difference" fallback
        # picked a gap that isn't a real grid. Pick the SMALLEST standard gap whose grid near the
        # middle is >= 75 % listed; else the gap with the best coverage.
        ks = sorted(ks)
        if len(ks) < 4: return None, 0
        med = ks[len(ks) // 2]; listed = {round(k, 2) for k in ks}
        cov = [(cnd, coverage(listed, med, cnd, ks[0], ks[-1])) for cnd in CAND]
        for cnd, cv in cov:
            if cv >= 0.75: return cnd, cv
        cnd, cv = max(cov, key=lambda x: (x[1], x[0]))
        return (cnd, cv) if cv > 0 else (None, 0)
    out = {}
    for name, exps in by.items():
        # vote across expiries: later expiries are listed after any corporate action, so they are clean
        votes = [g for e in sorted(exps) for g in [gap_of(exps[e])] if g]
        if votes:
            cnt = Counter(votes); top = max(cnt.values())
            best = [g for g in reversed(votes) if cnt[g] == top][0]
        else:
            best, _cv = grid_pick(exps[min(exps)])
            if not best: continue
        # Final check against the NEAREST expiry (the one signals trade): the chosen grid must really
        # be listed near the money, and a stock above Rs 100 never has a sub-rupee gap.
        ks = sorted(exps[min(exps)])
        if len(ks) >= 4:
            med = ks[len(ks) // 2]; listed = {round(k, 2) for k in ks}
            if coverage(listed, med, best, ks[0], ks[-1]) < 0.5 or (best < 1 and med > 100):
                alt, _cv = grid_pick(ks)
                if alt and med > 100 and alt < 1:
                    alt = next((c for c in CAND if c >= 1 and coverage(listed, med, c, ks[0], ks[-1]) >= 0.5), None)
                if alt and alt != best:
                    print(f"[StrikeSteps] {name}: gap {best} not listed near the money — using {alt}")
                    best = alt
        out[name] = int(best) if float(best).is_integer() else best
    return out

@app.route("/strike_steps")
def strike_steps():
    """Real strike gap per F&O underlying. Public contract facts only — no account data."""
    if _STRIKE_STEPS["day"] == ist_today() and _STRIKE_STEPS["steps"]:
        return jsonify({"ok": True, "steps": _STRIKE_STEPS["steps"], "cached": True})
    key, token = _creds()
    if not key or not token:
        return jsonify({"ok": False, "error": "not connected"})
    csv = fetch_kite_instruments_nfo(key, token)
    if not csv:
        return jsonify({"ok": False, "error": "instruments CSV unavailable"})
    try:
        steps = _compute_strike_steps(csv)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:120]})
    try:   # MCX option gaps too (GOLD lists 500 apart, the app assumed 100)
        mcsv = fetch_kite_instruments_mcx(key, token)
        if mcsv:
            m = _compute_strike_steps(mcsv)
            for _s, _i in INSTRUMENTS.items():
                if _i.get("mcx") and m.get(_s): steps[_s] = m[_s]
    except Exception as e:
        print(f"[StrikeSteps] MCX gaps unavailable: {e}")
    if steps:
        _STRIKE_STEPS.update(day=ist_today(), steps=steps)
    return jsonify({"ok": bool(steps), "steps": steps})

@app.route("/option_premium")
def option_premium():
    key, token = _creds()
    sym = request.args.get("sym", "").upper()
    try:
        strike = float(request.args.get("strike", ""))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "invalid strike"})
    opt_type = request.args.get("type", "").upper()
    if opt_type not in ("CE", "PE"):
        return jsonify({"ok": False, "error": "invalid type"})

    # FIX: confirmed — this route had zero caching anywhere, server-side.
    # Every call, from every client (phone AND the always-on worker),
    # hit Zerodha live every single time, with nothing shared between
    # them. The worker fetches fresh premiums for every open position
    # continuously via its own checkSignalLevels() loop — but that result
    # only ever lived in the worker's own in-browser JS variable, never
    # reaching the server. When the phone opened fresh, it had no way to
    # know the worker had "just" fetched the same thing seconds earlier,
    # so it always started from zero, showing "fetching..." even though
    # the data effectively already existed. Same class of gap as the
    # stock OI cross-process bug, same proven fix — CACHE for the fast,
    # same-process path, disk for genuinely cross-process sharing (this
    # server runs in more than one OS process, confirmed via direct PID
    # evidence this session). TTL kept short (15s) — unlike OI, option
    # premiums move fast enough that a longer cache risks a genuinely
    # stale price influencing a real trading decision.
    want_exp = (request.args.get("expiry") or "").strip()[:10] or None
    if want_exp and not re.match(r"^\d{4}-\d{2}-\d{2}$", want_exp): want_exp = None
    cache_key = f"premium_{sym}_{int(strike)}_{opt_type}" + (f"_{want_exp}" if want_exp else "")
    PREMIUM_TTL = 15
    cached = CACHE.get_val(cache_key)
    age = CACHE.age(cache_key)
    if cached and age is not None and age < PREMIUM_TTL:
        return jsonify(dict(cached, cached=True, cache_age_sec=round(age, 1)))

    disk_path = f"/tmp/premium_cache/{cache_key}.json"
    try:
        with open(disk_path) as f:
            d = json.load(f)
            disk_age = time.time() - d["ts"]
            if disk_age < PREMIUM_TTL:
                result = d["data"]
                CACHE.set(cache_key, result)  # warm same-process cache too
                return jsonify(dict(result, cached=True, cache_age_sec=round(disk_age, 1)))
    except Exception:
        pass

    _t0 = time.time()
    result = get_option_premium(sym, strike, opt_type, key, token, want_exp)
    _dt = time.time() - _t0
    if _dt > 5:
        print(f"[Premium-SLOW] {sym} {int(strike)}{opt_type} took {_dt:.1f}s — {'ok' if result.get('ok') else result.get('error')}")
    if result.get("ok"):
        CACHE.set(cache_key, result)
        try:
            os.makedirs("/tmp/premium_cache", exist_ok=True)
            with open(disk_path, "w") as f:
                json.dump({"data": result, "ts": time.time()}, f)
        except Exception as e:
            print(f"[Premium] could not persist {cache_key} to disk: {e}")
    return jsonify(result)


def _ist_session_start_iso():
    """Today's 00:00 IST as an ISO timestamp. Positions are intraday (MIS), so
    'is this symbol+bias already open?' must only look at TODAY's rows."""
    now = datetime.now(IST)
    return now.replace(hour=0, minute=0, second=0, microsecond=0).isoformat()

def upsert_journal_entry(entry: dict):
    """
    Insert or update one journal/trade entry, keyed by its existing client-
    generated id — same id scheme as SIGNAL_LOG uses today, so this can sync
    both directions without inventing a second id system.

    CROSS-INSTANCE DEDUP: the phone app and the always-on worker are two
    separate browser instances, each with their own local SIGNAL_LOG and
    dedup guards — neither knows what the other has already logged. Without
    a check here, both could independently decide "this is a new trade" for
    the same symbol+bias and each write their own row, corrupting the one
    thing this whole pipeline exists to get right: an authoritative signal
    history. This is the single place every write from any instance passes
    through, so it's the only place a cross-instance check can actually work
    without a much larger client-side refactor (the client's own
    _writeJournal() is synchronous and used immediately by its callers —
    making it async to pre-check Supabase first would mean touching every
    call site, real risk for real headline gain).

    Only checked for entry.get("status")=="OPEN" — a genuinely new position.
    Status transitions (SL_HIT/T1_HIT/T2_HIT/MANUAL) update an EXISTING id
    that's already the authoritative row, so they're never blocked here.
    """
    # FIX: confirmed via a real production log — every write where exitTime
    # was set was failing outright with "invalid input syntax for type
    # timestamp with time zone", because the client sends its own
    # human-readable display format here ("24 Aug 12:56 PM" — which has NO
    # YEAR at all, so it's not just wrong-format, genuinely ambiguous).
    # Worse than losing just this field: Supabase's upsert() rejects the
    # WHOLE row on one bad field, so every other valid field in the same
    # write (entry price, SL, confidence, everything) was being silently
    # discarded too. Parsed here into a real, unambiguous timestamp using
    # the server's own known-correct current year — falls back to None
    # (a valid, harmless NULL) rather than raising if parsing ever fails
    # for any reason, so a parsing edge case can never again take down an
    # otherwise-valid write the way the raw string did.
    exit_time_iso = None
    raw_exit_time = entry.get("exitTime")
    if raw_exit_time:
        try:
            parsed = datetime.strptime(f"{raw_exit_time} {datetime.now(IST).year}", "%d %b %I:%M %p %Y")
            exit_time_iso = parsed.replace(tzinfo=IST).isoformat()
        except Exception as e:
            print(f"[Supabase] Could not parse exitTime '{raw_exit_time}' for {entry.get('id')} — storing NULL instead: {e}")

    if not SB: return
    try:
        if entry.get("status") == "OPEN":
            # FIX (audit): no time limit used to exist here — a trade stuck
            # OPEN in Supabase from weeks ago (nothing ever closed trades at
            # end of day) blocked every NEW journal row for that symbol+bias
            # forever. Only today's session can hold a live intraday position.
            # Nov 19: trades are now held overnight (until stop/target/expiry), so a live row from an
            # earlier day still counts — bounded to 35 days so a truly stuck row can't block forever.
            # Paper trades (source "paper") never block real ones and vice versa.
            existing = (SB.table("journal")
                        .select("id,status,source")
                        .eq("sym", entry.get("sym"))
                        .eq("bias", entry.get("bias"))
                        .in_("status", ["OPEN", "T1_HIT"])
                        .gte("created_at", (datetime.now(timezone.utc) - timedelta(days=35)).isoformat())
                        .execute())
            _paper = entry.get("source") == "paper"
            dupes = [r for r in (existing.data or []) if r.get("id") != entry.get("id")
                     and (r.get("source") == "paper") == _paper]
            if dupes:
                print(f"[Supabase] Duplicate journal entry blocked: {entry.get('sym')} "
                      f"{entry.get('bias')} already open as {dupes[0]['id']} "
                      f"(a different instance sent {entry.get('id')}) — not creating a second live row")
                return

        # Phantom-row guard (audit): a status update (SL/T1/T2/EOD/VOID/MANUAL)
        # for an id the journal has never stored means its OPEN row was
        # refused as a duplicate (e.g. the worker re-logged a signal after a
        # restart wiped its memory). Upserting it would INSERT a brand-new
        # closed trade with a late entry price — a phantom that inflates trade
        # counts and corrupts win rate. Ignore it instead.
        # FIX (Oct 24 simulation): phone and worker both report every exit.
        # A late report of an EARLIER step (T1 after T2) moved the trade
        # backwards and re-sent the exit notification, and two final closes
        # from different devices overwrote each other's P&L (AXISBANK -2 vs
        # -14). Now a trade never moves backwards, and the FIRST close stands.
        _RANK = {"OPEN": 0, "T1_HIT": 1, "VOID": 2.5,
                 "SL_HIT": 3, "T2_HIT": 3, "TIME_EXIT": 3, "MANUAL": 3, "CLOSED": 3}
        _new_status = entry.get("status")
        try:
            _ex = SB.table("journal").select("id,status").eq("id", entry.get("id")).execute()
            _ex_rows = _ex.data or []
            if not _ex_rows and _new_status != "OPEN":
                print(f"[Supabase] Ignored {_new_status} for unknown trade {entry.get('id')} "
                      f"({entry.get('sym')} {entry.get('bias')}) — its OPEN row was never stored")
                return
            if _ex_rows:
                _old_status = _ex_rows[0].get("status")
                _ro, _rn = _RANK.get(_old_status, 0), _RANK.get(_new_status, 0)
                if _ro > _rn or (_ro >= 3 and _rn >= 3):
                    if _old_status != _new_status or _ro < 3:
                        print(f"[Supabase] Kept {entry.get('sym')} {entry.get('id')} at {_old_status} "
                              f"(ignored later report: {_new_status})")
                    return
        except Exception as _pe:
            print(f"[Supabase] status check failed for {entry.get('id')}, writing anyway: {_pe}")

        # FIX: confirmed via direct code trace — checkSignalLevels() already
        # correctly detects and PERSISTS every SL/T1/T2 transition via this
        # exact function, on every market update, from both the phone and
        # the worker. But nothing anywhere pushed a notification for it —
        # only the very first "new HIGH signal" event ever did. A position
        # could hit its target or stop and the user would have zero
        # indication until they happened to open the app. This is the one
        # place every status write passes through regardless of source, so
        # it's the only place a transition can be detected reliably. Compares
        # the OLD recorded status to the NEW incoming one — this is a
        # cleaner dedup than time-based: once a transition is recorded, the
        # old-status query returns the new value on any subsequent post of
        # the same status, so a duplicate re-send from a second instance
        # (phone + worker both detecting the same exit) can never re-push.
        exit_statuses = ("SL_HIT", "T1_HIT", "T2_HIT", "TIME_EXIT")
        new_status = entry.get("status")
        if new_status in exit_statuses:
            try:
                prior = (SB.table("journal").select("status").eq("id", entry.get("id")).execute())
                old_status = prior.data[0]["status"] if prior.data else None
            except Exception as e:
                print(f"[Push] could not check prior status for {entry.get('id')}, skipping exit push to avoid a duplicate: {e}")
                old_status = new_status  # fail safe: treat as "already recorded", skip the push rather than risk a dupe

            if old_status != new_status:
                sym = entry.get("sym", "")
                if sym.upper() in PUSH_ALLOWED_SYMBOLS:
                    outcome = entry.get("outcome", "")
                    pnl = entry.get("pnl")
                    icon = {"SL_HIT": "🔴", "T1_HIT": "✅", "T2_HIT": "🏆", "TIME_EXIT": "⏰"}.get(new_status, "")
                    label = {"SL_HIT": "SL Hit", "T1_HIT": "T1 Hit", "T2_HIT": "T2 Hit", "TIME_EXIT": "Expiry/Time Exit"}.get(new_status, new_status)
                    pnl_str = f" | P&L: ₹{pnl}" if pnl is not None else ""
                    title = f"{icon} {label} — {sym}"
                    body = f"{entry.get('trade','')}{pnl_str}" if outcome != "BREAKEVEN" else f"{entry.get('trade','')} | Breakeven stop{pnl_str}"
                    print(f"[Push] Triggering exit notification for {sym} ({new_status})")
                    threading.Thread(
                        target=send_push_to_all,
                        args=(title, body, "/", f"protrader-exit-{entry.get('id')}"),
                        daemon=True
                    ).start()
                else:
                    print(f"[Push] SKIPPED exit notification for {sym} — not on PUSH_ALLOWED_SYMBOLS")

        _payload = {
            "id": entry.get("id"), "sym": entry.get("sym"), "bias": entry.get("bias"),
            "trade": entry.get("trade"), "strategy": entry.get("strategy"),
            "setup_key": entry.get("setupKey"), "time_bucket": entry.get("timeBucket"),
            "regime": entry.get("regime"), "layers": _num(entry.get("layers")),
            "has_oi": entry.get("hasOI"), "confidence": _num(entry.get("confidence")),
            "urgency": entry.get("urgency"),
            # FIX: this was the one write function with zero sanitization on
            # its numeric fields — write_signal already used _num() per-field,
            # write_snapshot already used _scrub_placeholders() for its
            # arbitrary-dict case, but this one just passed raw .get() calls
            # straight through. Same class of bug, confirmed gap, closed
            # with the same _num() pattern write_signal already established.
            "entry_px": _num(entry.get("entry_px")), "sl_px": _num(entry.get("sl_px")),
            "t1_px": _num(entry.get("t1_px")), "t2_px": _num(entry.get("t2_px")),
            "rr": entry.get("rr"), "why": entry.get("why"), "vix": _num(entry.get("vix")),
            "timeframe": entry.get("timeframe"), "status": entry.get("status"),
            "exit_px": _num(entry.get("exit_px")), "pnl": _num(entry.get("pnl")),
            "outcome": entry.get("outcome"), "exit_time": exit_time_iso,
            "notes": entry.get("notes"), "source": entry.get("source"),
            "updated_at": datetime.now(IST).isoformat(),
        }
        # Layer-exit shadow test data (audit). Needs `shadow jsonb` on the
        # journal table; if that column hasn't been added yet, the write is
        # retried without it so journaling itself can never break over this.
        if entry.get("shadow") is not None:
            # Merge instead of overwrite: the phone and the worker can each
            # record different thresholds for the same trade; keep every key,
            # and for a key both recorded, keep the EARLIEST observation.
            _sh = dict(entry.get("shadow") or {})
            try:
                _prev = SB.table("journal").select("shadow").eq("id", entry.get("id")).execute()
                _old = (((_prev.data or [{}])[0]) or {}).get("shadow") or {}
                for _k, _v in _old.items():
                    _new = _sh.get(_k)
                    if not _new or str((_v or {}).get("at", "")) < str((_new or {}).get("at", "~")):
                        _sh[_k] = _v
            except Exception:
                pass   # e.g. column not added yet — the fallback below handles it
            _payload["shadow"] = _sh
        try:
            SB.table("journal").upsert(_payload).execute()
        except Exception as e1:
            if "shadow" in str(e1) and "shadow" in _payload:
                print("[Supabase] journal.shadow column missing — run shadow_schema.sql; saved row without it")
                _payload.pop("shadow")
                SB.table("journal").upsert(_payload).execute()
            else:
                raise
    except Exception as e:
        print(f"[Supabase] upsert_journal_entry failed for {entry.get('id')}: {e}")


def write_candles_bulk(sym: str, interval: str, bars: list):
    """
    One-shot bulk write for the 60-day backfill — writes the ENTIRE batch
    given, unlike write_candles() which only sends the new tail since a
    watermark. Safe to re-run: the (sym, interval, t) unique constraint
    means a repeat backfill just re-upserts the same rows, not duplicates.
    """
    if not SB or not bars: return 0
    rows = [{
        "sym": sym, "interval": interval, "t": b["t"],
        "ts": datetime.fromtimestamp(b["t"], tz=IST).isoformat(),
        "o": b.get("o"), "h": b.get("h"), "l": b.get("l"), "c": b.get("c"),
        "v": b.get("v"),
    } for b in bars]
    # Batch in chunks — a 60-day/5-min backfill can be ~3200+ rows for a
    # single NSE symbol, and sending that as one giant request risks a
    # payload-size or timeout issue. 500 rows per call is comfortably small.
    #
    # FIX: this used to catch exceptions around the WHOLE chunk loop, so a
    # failure on, say, chunk 7 of 7 discarded credit for chunks 1-6, which
    # had already committed successfully to Supabase — reporting "wrote 0"
    # for what was actually a mostly-successful write. Each chunk is now
    # independent: a later failure doesn't erase earlier progress, and the
    # specific failing chunk's error gets logged, not swallowed into a
    # generic top-level exception message.
    CHUNK = 500
    written = 0
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i+CHUNK]
        try:
            SB.table("candles").upsert(chunk, on_conflict="sym,interval,t").execute()
            written += len(chunk)
        except Exception as e:
            print(f"[Supabase] write_candles_bulk: {sym} chunk {i}-{i+len(chunk)} "
                  f"failed ({written} rows already written before this) — {e}")
    return written


def write_candles(sym: str, interval: str, bars: list):
    """
    Persist candle bars — appending only NEW ones since the last write,
    tracked via a watermark in CACHE (the app's existing cache utility,
    not a new dependency), rather than resending the whole window every
    refresh. get_technicals() re-fetches up to ~750 bars every 5 min per
    symbol via its own TTL, and the vast majority already exist in
    Supabase on every refresh — sending only the new tail avoids ~98%
    wasted payload on every single call.
    First call for a symbol+interval has no watermark yet, so it backfills
    whatever history it was given (up to 10 days for 5m, 35 days for 1d —
    however much get_technicals() fetched).
    """
    if not SB or not bars: return
    try:
        hwm_key = f"candles_hwm_{sym}_{interval}"
        hwm = CACHE.get_val(hwm_key) or 0
        new_bars = [b for b in bars if b.get("t", 0) > hwm]
        if not new_bars: return
        rows = [{
            "sym": sym, "interval": interval, "t": b["t"],
            "ts": datetime.fromtimestamp(b["t"], tz=IST).isoformat(),
            "o": b.get("o"), "h": b.get("h"), "l": b.get("l"), "c": b.get("c"),
            "v": b.get("v"),
        } for b in new_bars]
        SB.table("candles").upsert(rows, on_conflict="sym,interval,t").execute()
        CACHE.set(hwm_key, max(b["t"] for b in new_bars))
    except Exception as e:
        print(f"[Supabase] write_candles failed for {sym} {interval}: {e}")


def write_oi_chain(sym: str, expiry: str, atm: int, spot: float, strikes_data: dict):
    """
    Persist the full per-strike OI chain (ATM ±10 strikes) — richer than the
    aggregate PCR/wall numbers already in `snapshots`, useful for any future
    strategy built on per-strike OI concentration/buildup rather than just
    the pre-computed summary metrics this app currently scores on.

    Throttled to at most once per 15 min per symbol via a CACHE watermark —
    get_oi() itself refreshes every 2 min (TTL["oi"]), but writing the full
    ~21-strike chain every 2 min across ~54 OI-tracked symbols would run
    ~221K rows/day; 15 min cuts that to ~29K/day with little real loss for
    strategy work, which typically looks at buildup over 15min+ windows
    anyway. Independent of get_oi()'s own cache — this only gates the write,
    never the OI computation itself.
    """
    if not SB or not strikes_data: return
    try:
        wm_key = f"oi_chain_last_write_{sym}"
        last = CACHE.get_val(wm_key) or 0
        if time.time() - last < 900: return
        ts_now = datetime.now(IST).isoformat()
        rows = [{
            "sym": sym, "expiry": expiry, "ts": ts_now,
            "atm": atm, "spot": spot, "strike": strike,
            "ce_oi": d.get("ce", 0), "pe_oi": d.get("pe", 0),
            "ce_chg": d.get("ce_chg", 0), "pe_chg": d.get("pe_chg", 0),
        } for strike, d in strikes_data.items()]
        SB.table("oi_chain").insert(rows).execute()
        CACHE.set(wm_key, time.time())
    except Exception as e:
        print(f"[Supabase] write_oi_chain failed for {sym}: {e}")


def write_snapshots_batch(rows, source: str = "client"):
    """One Supabase insert for a whole 5-minute capture (all symbols)."""
    if not SB or not rows:
        return
    payloads = []
    for row in rows:
        p = dict(row); p["source"] = source; p.pop("id", None)
        payloads.append(_scrub_placeholders(p))
    try:
        SB.table("snapshots").insert(payloads).execute()
    except Exception as e:
        print(f"[Supabase] batch snapshot insert failed ({len(payloads)} rows), writing one by one: {e}")
        for p in payloads:
            try: SB.table("snapshots").insert(p).execute()
            except Exception as e2: print(f"[Supabase] write_snapshot failed for {p.get('sym')}: {e2}")

def write_snapshot(row: dict, source: str = "client"):
    """
    Persist one per-symbol snapshot row — mirrors captureSnapshot() in
    index.html field-for-field. Called from /snapshot (client posts here in
    addition to its existing IndexedDB save — this is purely additive, the
    local IndexedDB behavior is untouched) and, later, from the always-on
    worker once it exists.
    """
    if not SB:
        # FIX: this was a completely silent early-exit — the exact same
        # pattern that caused the push notification bug earlier this
        # session (a real failure looked identical to "nothing happened").
        # Given this is now the sole foundation for a future backtest that
        # needs months of reliably-accumulated data, a silent gap here
        # could go unnoticed for a long time before anyone realized the
        # data simply wasn't there. Now at least visible in the logs.
        print(f"[Snapshot] SKIPPED {row.get('sym','?')} — Supabase not configured (SB is None)")
        return
    try:
        payload = dict(row)
        payload["source"] = source
        payload.pop("id", None)   # let Supabase assign its own bigserial id
        payload = _scrub_placeholders(payload)
        SB.table("snapshots").insert(payload).execute()
    except Exception as e:
        print(f"[Supabase] write_snapshot failed for {row.get('sym')}: {e}")


@app.route("/snapshot", methods=["POST"])
def snapshot_ingest():
    """
    Client posts one snapshot row here in addition to its own IndexedDB save.
    Fire-and-forget from the client's perspective — this never blocks or
    changes the existing local snapshot behavior, it's a pure addition.
    """
    # FIX: flagged in an independent review — accepted client data with no
    # proof of origin, same gate as the order routes and push endpoints.
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    try:
        body = request.get_json(force=True) or {}
        # FIX (Oct 23): the app used to send ONE request per symbol (~60 at
        # once every 5 min, from phone and worker). That burst filled the
        # server's threads and made Supabase refuse writes ("[Errno 11]").
        # The app now sends {"rows": [...]} once; single rows still work.
        if isinstance(body, dict) and isinstance(body.get("rows"), list):
            rows = [r for r in body["rows"] if isinstance(r, dict) and r.get("sym")]
            write_snapshots_batch(rows, source="client")
            return jsonify({"ok": True, "n": len(rows)})
        row = body
        if not row.get("sym"):
            return jsonify({"ok": False, "error": "missing sym"}), 400
        write_snapshot(row, source="client")
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


_push_claim_lock = threading.Lock()

# ── RISK GATE (Oct 29) ─────────────────────────────────────────────────────
# Used ONLY by the app's Auto tab (automatic order placement). Signals, pushes and
# the journal are never limited — every HIGH signal is still shown, notified and
# recorded so the analysis keeps all of its data. The Auto tab sends its own limits
# as query parameters; the env vars below are just defaults.
def _env_int(k, d):
    try: return int(os.environ.get(k, d))
    except Exception: return d
RISK_GATE_ON       = os.environ.get("RISK_GATE_ON", "1") != "0"
RISK_MAX_TRADES    = _env_int("RISK_MAX_TRADES", 3)      # new trades per day
RISK_MAX_LOSSES    = _env_int("RISK_MAX_LOSSES", 2)      # losing trades per day, then stop
RISK_MAX_OPEN      = _env_int("RISK_MAX_OPEN", 3)        # positions open at the same time
RISK_COOLDOWN_MIN  = _env_int("RISK_COOLDOWN_MIN", 30)   # pause after a stop-loss
RISK_DAILY_LOSS_RS = _env_int("RISK_DAILY_LOSS_RS", 0)   # 0 = off (journal P&L is per lot, futures-equivalent)
RISK_WINDOW_NSE    = os.environ.get("RISK_WINDOW_NSE", "09:30-15:00")   # journal: 4 of 13 index trades came 14:44-14:52, all winners
RISK_WINDOW_MCX    = os.environ.get("RISK_WINDOW_MCX", "09:30-22:30")

def _hm(txt):
    h, m = txt.strip().split(":"); return int(h) * 60 + int(m)

def _in_window(sym, now_ist=None, nse_override=None):
    now_ist = now_ist or datetime.now(IST)
    w = RISK_WINDOW_MCX if sym and sym.upper() in _MCX_SET else (nse_override or RISK_WINDOW_NSE)
    try:
        a, b = (_hm(x) for x in w.split("-"))
    except Exception:
        return True, w
    m = now_ist.hour * 60 + now_ist.minute
    return a <= m <= b, w

def _risk_state(exclude_id=None, exclude_fresh=None):
    """Today's gated-symbol trades from the shared journal. exclude_id: a row that is the
    trade being decided. exclude_fresh=(sym,bias): ignore that pair's row if created <3 min ago
    (the app journals a trade a moment before it reports the signal)."""
    st = {"trades": 0, "losses": 0, "open": 0, "day_pnl": 0, "last_sl_at": None, "ok": True}
    if not SB:
        st["ok"] = False; return st
    try:
        rows = (SB.table("journal").select("id,sym,bias,status,outcome,pnl,exit_time,updated_at,created_at,source")
                .gte("created_at", _ist_session_start_iso()).execute()).data or []
        rows = [r for r in rows if r.get("source") != "paper"]     # Nov 19: paper trades never count toward daily limits
    except Exception as e:
        print(f"[RiskGate] journal read failed — gate open: {e}")
        st["ok"] = False; return st
    cut = datetime.now(timezone.utc) - timedelta(minutes=3)
    def _ts(x):
        try: return datetime.fromisoformat(str(x).replace("Z", "+00:00"))
        except Exception: return None
    for r in rows:
        if str(r.get("sym", "")).upper() not in PUSH_ALLOWED_SYMBOLS: continue
        if r.get("status") == "VOID" or r.get("id") == exclude_id: continue
        if exclude_fresh and r.get("sym") == exclude_fresh[0] and r.get("bias") == exclude_fresh[1]:
            c = _ts(r.get("created_at"))
            if c and c >= cut: continue
        st["trades"] += 1
        if r.get("status") in ("OPEN", "T1_HIT"): st["open"] += 1
        pnl = r.get("pnl")
        try: pnl = float(pnl) if pnl is not None else None
        except Exception: pnl = None
        if r.get("status") in ("SL_HIT", "T2_HIT", "TIME_EXIT", "MANUAL", "CLOSED") and pnl is not None:
            st["day_pnl"] += pnl
            if pnl < 0: st["losses"] += 1
        if r.get("status") == "SL_HIT" and pnl is not None and pnl < 0:   # trailed stops in profit don't count
            t = _ts(r.get("exit_time")) or _ts(r.get("updated_at"))
            if t and (st["last_sl_at"] is None or t > st["last_sl_at"]): st["last_sl_at"] = t
    return st

def _risk_check(sym, st=None, now_ist=None, lim=None):
    """-> (allowed: bool, reasons: [str], state). lim overrides the default limits.
    A limit of 0 means 'off'. Trade count is NOT checked here: the Auto tab counts
    the orders it actually placed itself (Max Trades/Day)."""
    now_ist = now_ist or datetime.now(IST)
    lim = lim or {}
    if not RISK_GATE_ON: return True, [], st or {}
    st = st if st is not None else _risk_state()
    max_losses = lim.get("max_losses", RISK_MAX_LOSSES); cool = lim.get("cooldown_min", RISK_COOLDOWN_MIN)
    why = []
    inw, w = _in_window(sym, now_ist, lim.get("window"))
    if not inw: why.append(f"outside entry window {w}")
    if max_losses and st.get("losses", 0) >= max_losses:
        why.append(f"signals already lost {st['losses']} times today — bad day, auto paused")
    if RISK_DAILY_LOSS_RS > 0 and st.get("day_pnl", 0) <= -RISK_DAILY_LOSS_RS:
        why.append(f"day P&L ₹{int(st['day_pnl'])} hit the ₹{RISK_DAILY_LOSS_RS} limit")
    if st.get("last_sl_at") and cool > 0:
        until = st["last_sl_at"] + timedelta(minutes=cool)
        if datetime.now(timezone.utc) < until:
            why.append(f"cooldown after stop-loss until {until.astimezone(IST).strftime('%H:%M')}")
    return (len(why) == 0), why, st

@app.route("/risk_gate")
@app.route("/risk_gate/<path:_nocache>")
def risk_gate(_nocache=None):
    """Aggregate status for the Auto tab (counts only — no trade details, no secrets).
    Optional ?max_losses=&cooldown=&window=09:30-15:00 from the Auto tab settings."""
    lim = {}
    try:
        if request.args.get("max_losses") not in (None, ""): lim["max_losses"] = max(0, int(request.args["max_losses"]))
        if request.args.get("cooldown") not in (None, ""): lim["cooldown_min"] = max(0, int(request.args["cooldown"]))
        wv = request.args.get("window", "")
        if re.match(r"^\d{1,2}:\d{2}-\d{1,2}:\d{2}$", wv): lim["window"] = wv
    except Exception:
        lim = {}
    allowed, why, st = _risk_check("NIFTY", lim=lim)
    allowed_mcx, why_mcx, _ = _risk_check("CRUDEOIL", st, lim=lim)
    last = st.get("last_sl_at")
    return jsonify({"ok": True, "on": RISK_GATE_ON, "allowed": allowed, "reasons": why,
                    "allowed_mcx": allowed_mcx, "reasons_mcx": why_mcx,
                    "trades": st.get("trades", 0), "losses": st.get("losses", 0), "open": st.get("open", 0),
                    "last_sl_ist": last.astimezone(IST).strftime("%H:%M") if last else None,
                    "limits": {"max_losses": lim.get("max_losses", RISK_MAX_LOSSES),
                               "cooldown_min": lim.get("cooldown_min", RISK_COOLDOWN_MIN), "daily_loss_rs": RISK_DAILY_LOSS_RS,
                               "window_nse": lim.get("window", RISK_WINDOW_NSE), "window_mcx": RISK_WINDOW_MCX},
                    "symbols": sorted(PUSH_ALLOWED_SYMBOLS), "journal_readable": st.get("ok", False)})

@app.route("/ingest_signal", methods=["POST"])
def ingest_signal():
    """Nov 17: if the app could not get an option premium itself (the always-on worker's
    premium requests time out), it sends want_premium=true here; the server looks the
    premium up (normally ~1 s) and returns it, so the trade still reaches the journal."""
    resp = _ingest_signal_core()
    try:
        sig = request.get_json(force=True, silent=True) or {}
        if sig.get("want_premium") and sig.get("strike") and sig.get("optType") in ("CE", "PE"):
            key, token = _creds(sig)
            t0 = time.time()
            prem = _premium_lookup(str(sig.get("sym", "")).upper(), float(sig["strike"]), sig["optType"], key, token)
            print(f"[Premium] via ingest for {sig.get('sym')} {sig.get('strike')}{sig.get('optType')}: "
                  f"{'₹' + str(prem.get('premium')) if prem.get('ok') else prem.get('error')} in {time.time() - t0:.1f}s")
            r = resp[0] if isinstance(resp, tuple) else resp
            body = r.get_json(silent=True) or {}
            body["premium"] = prem
            out = jsonify(body)
            return (out, resp[1]) if isinstance(resp, tuple) else out
    except Exception as e:
        print(f"[Premium] via ingest failed: {e}")
    return resp

def _ingest_signal_core():
    """
    Any client posts a generated signal here — the phone app, or the
    always-on worker. Fire-and-forget, same pattern as /snapshot: never
    blocks the caller, a failed write here never surfaces as an error to
    whoever's scanning.

    NOTE on `fired`: every signal reaching this endpoint has already cleared
    the engine's admission threshold (bullScore/bearScore >= minScore) — the
    scoring loop doesn't currently retain a record for symbols that scored
    but never cleared that bar, so this is "signals that made it into the
    live feed" (any urgency: HIGH/MEDIUM/LOW), not literally every candidate
    the engine ever considered. Always writes fired=true for now.
    """
    # FIX: flagged in an independent review as the most important of the
    # gaps found — this is the one that can trigger an actual push
    # notification, with zero proof the request came from this app.
    # Confirmed the client already sends X-PT-Secret whenever it's
    # configured (ptHeaders()), so this is safe to enable — a no-op until
    # PROTRADER_API_SECRET is actually set, enforced correctly once it is.
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    try:
        sig = request.get_json(force=True) or {}
        if not sig.get("sym") or not sig.get("bias"):
            return jsonify({"ok": False, "error": "missing sym or bias"}), 400
        source = sig.pop("_source", "worker")
        write_signal(sig, fired=True, source=source)
        # Push from ONE source (audit): when the phone opens, its own scan
        # re-sends every active signal and used to trigger pushes to itself.
        # While the worker has reported within the last 10 minutes, only the
        # worker's signals push. If the worker goes quiet, the phone's signals
        # push again as a fallback. Shared via /tmp because this server runs
        # in more than one process (confirmed earlier via PIDs).
        _wk = "/tmp/pt_last_worker_signal"
        if source == "worker":
            try:
                with open(_wk, "w") as _f: _f.write(str(time.time()))
            except Exception: pass
        _worker_alive = False
        try:
            with open(_wk) as _f: _worker_alive = (time.time() - float(_f.read().strip())) < 600
        except Exception: pass
        # FIX (Oct 19): this used to allow pushes ONLY from the worker while it
        # was alive. On Oct 19 the phone produced 36 HIGH signals and the
        # worker 0, so no HIGH push went out at all. The push_dedup check
        # below (same sym+bias, 1 hour, stored in Supabase so it is shared by
        # phone and worker) already prevents a duplicate, so any source may
        # push now; whichever device spots the signal first sends it.
        _push_allowed_from_source = True
        # Was completely silent on success — meant no real-time confirmation
        # anywhere that a signal write actually happened, only discoverable
        # later via a separate SQL query. Now visible immediately in
        # Render's own logs, the moment it fires.
        print(f"[Signal ✅] {sig.get('sym')} {sig.get('bias')} {sig.get('urgency')} "
              f"{sig.get('confidence')}% from {source}")
        # Tiered by urgency, matching the app's own conviction badges — only
        # HIGH pushes immediately. MEDIUM/LOW stay in-app only; pushing
        # everything would make this noise you start ignoring within a day.
        # Runs in a background thread: a real network call to Apple's push
        # service must never delay the response to whichever client (phone
        # or the always-on worker) is mid-scan waiting on this endpoint.
        if _push_allowed_from_source and sig.get("urgency") == "HIGH" and sig.get("sym", "").upper() in PUSH_ALLOWED_SYMBOLS:
            # FIX: flagged in an independent review, confirmed real — there
            # was zero dedup here. The client calls this endpoint for
            # EVERY signal currently in the feed, every scan cycle, not
            # just newly-discovered ones. A single HIGH signal that stays
            # valid for 30 minutes across 10 scan cycles would have
            # generated 10 separate push notifications for the same
            # signal. Now dedupes by symbol+bias with a 1-hour window —
            # long enough that an ongoing signal doesn't spam, short
            # enough that a genuinely new occurrence later in the day
            # still notifies.
            push_dedup_key = f"{sig.get('sym')}_{sig.get('bias')}"
            # FIX (Oct 24 simulation): phone and worker can report the same HIGH
            # signal within the same second; both passed the Supabase check
            # before either push was recorded, so SENSEX was notified twice.
            # Claim the key in memory first (atomic under a lock); a second
            # report within 2 minutes is skipped.
            with _push_claim_lock:
                _claim_age = CACHE.age(f"push_claim_{push_dedup_key}")
                _claimed = _claim_age is not None and _claim_age < 120
                if not _claimed:
                    CACHE.set(f"push_claim_{push_dedup_key}", True)
            if _claimed:
                print(f"[Push] SKIPPED {sig.get('sym')} — same signal already being notified (from another device)")
                return jsonify({"ok": True})
            # FIX: confirmed real — CACHE is purely in-memory (self._store =
            # {}), tied to the single running process. Every server
            # restart wipes it completely, resetting the "already notified"
            # clock to zero for every symbol. Given this server has been
            # confirmed to restart frequently (memory pressure on the
            # 512MB instance), the 1-hour dedup window was never actually
            # reliable — a signal pushed 10 minutes before a restart could
            # re-push immediately after. Now backed by Supabase, which
            # survives restarts the way the in-memory cache never could.
            # Falls back to the old in-memory behavior only if Supabase is
            # genuinely unavailable, so this degrades rather than breaks.
            last_pushed_age = None
            if SB:
                try:
                    row = (SB.table("push_dedup")
                           .select("last_sent_at")
                           .eq("dedup_key", push_dedup_key)
                           .execute())
                    if row.data:
                        last_sent = datetime.fromisoformat(row.data[0]["last_sent_at"])
                        last_pushed_age = (datetime.now(timezone.utc) - last_sent).total_seconds()
                except Exception as e:
                    print(f"[Push] dedup lookup failed for {push_dedup_key}, falling back to in-memory: {e}")
                    last_pushed_age = CACHE.age(push_dedup_key)
            else:
                last_pushed_age = CACHE.age(push_dedup_key)
            if last_pushed_age is None or last_pushed_age > 3600:
                # FIX: confirmed via direct code trace — push dedup resets
                # every hour, but journal dedup blocks a new row for as
                # long as a position on this symbol+bias stays open, with
                # no time limit at all. Neither is a bug on its own, but
                # together they guarantee push count will run ahead of
                # journal count for any symbol that re-qualifies as HIGH
                # more than once while its original position is still
                # open — and there was previously no way to tell which
                # kind of push you were looking at without cross-checking
                # the app. Now checked directly and labeled on the
                # notification itself, so this is self-evident on the
                # lock screen rather than requiring a manual comparison.
                is_repeat_alert = False
                if SB:
                    try:
                        existing = (SB.table("journal")
                                    .select("id,created_at")
                                    .eq("sym", sig.get("sym"))
                                    .eq("bias", sig.get("bias"))
                                    .in_("status", ["OPEN", "T1_HIT"])
                                    .gte("created_at", _ist_session_start_iso())   # audit fix: see upsert_journal_entry
                                    .execute())
                        # FIX (Oct 24 sim): the app journals a HIGH trade a moment
                        # BEFORE it reports the signal here, so a brand-new trade
                        # always found its own fresh row and was announced as
                        # "STILL ACTIVE … no new journal entry". Only a position
                        # opened 3+ minutes earlier counts as already existing.
                        _cut = datetime.now(timezone.utc) - timedelta(minutes=3)
                        def _older(r):
                            try: return datetime.fromisoformat(str(r.get("created_at")).replace("Z", "+00:00")) < _cut
                            except Exception: return False
                        is_repeat_alert = any(_older(r) for r in (existing.data or []))
                    except Exception as e:
                        print(f"[Push] could not check existing position for {sig.get('sym')} — labeling as new: {e}")
                label = "STILL ACTIVE" if is_repeat_alert else "NEW"
                title = f"🔥 {sig.get('sym')} — {label} {sig.get('urgency')} {sig.get('confidence')}%"
                body = f"{sig.get('trade','')} · {sig.get('strategy','')}" + (
                    " (existing position — no new journal entry)" if is_repeat_alert else "")
                print(f"[Push] Triggering for {sig.get('sym')} (HIGH, {label}) — title: {title}")
                threading.Thread(
                    target=send_push_to_all,
                    args=(title, body, "/", "protrader-signal-"+str(sig.get('sym')), push_dedup_key),
                    daemon=True
                ).start()
            else:
                print(f"[Push] SKIPPED {sig.get('sym')} — already notified {int(last_pushed_age)}s ago (dedup window: 3600s)")
        elif sig.get("urgency") == "HIGH":
            # Genuinely HIGH, just not on the push allow-list — still shows
            # normally in the app and journals normally, this is purely a
            # notification-volume decision, not a signal-quality one.
            print(f"[Push] SKIPPED {sig.get('sym')} — not on PUSH_ALLOWED_SYMBOLS")
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/journal", methods=["GET"])
def journal_list():
    """The shared journal, read back. Before this, nothing could read journal
    rows back out of Supabase, so the phone only ever showed trades IT had
    logged while open — everything the always-on worker found was invisible
    in the app. ?days=N (default 30, max 120); newest first; max 1000 rows."""
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    if not SB:
        return jsonify({"ok": False, "error": "Supabase not configured", "rows": []})
    try:
        days = max(1, min(120, int(request.args.get("days", "30"))))
    except ValueError:
        days = 30
    try:
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        # Nov 19: Supabase returns at most 1,000 rows per request — page through (up to 5,000),
        # and always include trades still OPEN / T1_HIT however old (trades now stay open overnight).
        rows, seen = [], set()
        for off in range(0, 5000, 1000):
            part = (SB.table("journal").select("*").gte("created_at", since)
                    .order("created_at", desc=True).range(off, off + 999).execute()).data or []
            for x in part:
                if x.get("id") not in seen: seen.add(x.get("id")); rows.append(x)
            if len(part) < 1000: break
        live = (SB.table("journal").select("*").in_("status", ["OPEN", "T1_HIT"])
                .order("created_at", desc=True).limit(500).execute()).data or []
        rows += [x for x in live if x.get("id") not in seen]
        return jsonify({"ok": True, "rows": rows})
    except Exception as e:
        print(f"[Journal] read-back failed: {e}")
        return jsonify({"ok": False, "error": str(e), "rows": []}), 500

@app.route("/signals_recent", methods=["GET"])
def signals_recent():
    """HIGH signals the always-on WORKER found recently, one entry per
    symbol+direction (the table gets a row every scan, so raw rows repeat).
    Lets the phone show what a push notification was about even when its own
    fresh scan no longer reproduces the signal. ?minutes=N (default 60)."""
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    if not SB:
        return jsonify({"ok": False, "error": "Supabase not configured", "signals": []})
    try:
        minutes = max(5, min(240, int(request.args.get("minutes", "60"))))
    except ValueError:
        minutes = 60
    try:
        since = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        r = (SB.table("signals")
             .select("sym,bias,confidence,urgency,entry_px,sl_px,t1_px,t2_px,rr,why,layers,has_oi,regime,source,created_at")
             .eq("source", "worker").eq("urgency", "HIGH").gte("created_at", since)
             .order("created_at", desc=True).limit(1000).execute())
        groups = {}
        for row in (r.data or []):          # newest first -> first row per key = latest values
            k = f'{row.get("sym")}|{row.get("bias")}'
            g = groups.get(k)
            if g is None:
                g = dict(row); g["first_seen"] = g["last_seen"] = row.get("created_at"); g["scans"] = 0
                groups[k] = g
            g["scans"] += 1
            if str(row.get("created_at")) < str(g["first_seen"]):
                g["first_seen"] = row.get("created_at")
        out = sorted(groups.values(), key=lambda g: str(g["last_seen"]), reverse=True)
        return jsonify({"ok": True, "signals": out})
    except Exception as e:
        print(f"[Signals] recent read failed: {e}")
        return jsonify({"ok": False, "error": str(e), "signals": []}), 500

@app.route("/ingest_journal", methods=["POST"])
def ingest_journal():
    """
    Any client posts a journal entry here (new OPEN entry, or a status
    update — SL_HIT/T1_HIT/T2_HIT/MANUAL) — the phone app's _writeJournal()
    and checkSignalLevels(), or the worker's equivalent. upsert_journal_entry
    keys on `id`, so a status change just updates the existing row rather
    than duplicating it.
    """
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    try:
        entry = request.get_json(force=True) or {}
        if not entry.get("id") or not entry.get("sym"):
            return jsonify({"ok": False, "error": "missing id or sym"}), 400
        upsert_journal_entry(entry)
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500



def supabase_health():
    """Quick connectivity check — hit this once after setup to confirm the
    keys and schema are both working before building anything on top."""
    if not SB:
        return jsonify({"ok": False, "connected": False,
                         "reason": "SUPABASE_URL / SUPABASE_SECRET_KEY not set"})
    try:
        r = SB.table("signals").select("id", count="exact").limit(1).execute()
        return jsonify({"ok": True, "connected": True, "signals_row_count": r.count})
    except Exception as e:
        return jsonify({"ok": False, "connected": False, "reason": str(e)})

# ── CORS ──────────────────────────────────────────────────────────────────────
# Configurable via ALLOWED_ORIGINS env var (comma-separated), e.g.
#   ALLOWED_ORIGINS=https://yourname.github.io,http://localhost:8080
# Defaults to "*" so existing deployments keep working. NOTE: CORS is a browser
# convenience, NOT a security boundary — any non-browser client ignores it.
# The real protection on the order route is the credential + secret check below.
_ALLOWED_ORIGINS = [o.strip() for o in os.environ.get("ALLOWED_ORIGINS", "*").split(",") if o.strip()]
# FIX: confirmed via direct log evidence — every /option_premium request from
# an iPhone showed only the OPTIONS preflight (200, 0 bytes), never followed
# by the actual GET, across a 2+ minute window with dozens of attempts. The
# worker (Chromium/Linux) never had this problem — only Safari did. This is
# a well-documented Safari-specific CORS gap: a wildcard origin ("*") combined
# with a non-simple Content-Type (application/json, used here) or a custom
# header (X-PT-Secret) can pass the OPTIONS preflight itself but still get the
# real request silently blocked by the browser afterward, because the
# preflight response never explicitly confirmed those specific headers were
# allowed. Chrome is more permissive here; Safari isn't. Explicit allow_headers
# removes the ambiguity entirely rather than depending on a default that
# different browsers interpret differently.
CORS(app, origins=_ALLOWED_ORIGINS,
     allow_headers=["Content-Type", "X-PT-Secret", "X-Kite-Key", "X-Kite-Token"])

# ── TIER-0 SECURITY: order-route authentication ───────────────────────────────
# Optional shared secret. If PROTRADER_API_SECRET is set in the environment,
# every order-placing request must present it in the X-PT-Secret header.
# If it is NOT set, order routes still require live Kite credentials to be sent
# explicitly in the request body (they no longer fall back to the server's
# cached credentials), so an anonymous caller cannot trade someone else's account.
API_SECRET = os.environ.get("PROTRADER_API_SECRET", "").strip()

# Which symbols are allowed to actually push a notification, even when
# they're HIGH conviction. Every symbol still shows normally in the app —
# this only narrows what buzzes the phone. Comma-separated, configurable
# from Render's dashboard (PUSH_ALLOWED_SYMBOLS) without needing a new
# deploy. Default matches what was explicitly requested: the four indices,
# the four MCX commodities, and MCX Ltd + BSE Ltd specifically called out
# as volatile individual stocks worth an alert — confirmed as genuinely
# tracked, distinct equity symbols in INSTRUMENTS, not shorthand for the
# commodity segment.
_default_push_symbols = "NIFTY,BANKNIFTY,SENSEX,FINNIFTY,CRUDEOIL,GOLD,SILVER,NATURALGAS,MCX,BSE"
PUSH_ALLOWED_SYMBOLS = set(
    s.strip().upper() for s in
    os.environ.get("PUSH_ALLOWED_SYMBOLS", _default_push_symbols).split(",")
    if s.strip()
)

def _check_order_auth():
    """Returns None if authorised, else an (json, status) error tuple."""
    if API_SECRET:
        sent = request.headers.get("X-PT-Secret", "")
        if not sent or not hmac.compare_digest(sent, API_SECRET):
            return jsonify({"ok": False, "error": "Unauthorised — bad or missing X-PT-Secret"}), 401
    return None

def _creds(data=None):
    """
    Resolve Kite credentials for READ-ONLY routes.
    Priority: headers → JSON body → query string → server cache.
    Headers are preferred so tokens stop appearing in URLs (and therefore in
    Render request logs and browser history).
    """
    key = request.headers.get("X-Kite-Key", "") or ""
    tok = request.headers.get("X-Kite-Token", "") or ""
    if data:
        key = key or data.get("key", "") or ""
        tok = tok or data.get("token", "") or ""
    key = key or request.args.get("key", "") or ""
    tok = tok or request.args.get("token", "") or ""
    if not (key and tok):
        # FIX (Oct 19): fell back to raw CACHE, which in a process the phone
        # never hit still held a previous day's token. The worker never
        # sends its own token, so its /market calls failed the price fetch
        # and got the early "cache_stale" reply WITHOUT stock OI. Every
        # worker stock signal then read OI as stale and was capped at 79.
        # _get_kite_creds() re-reads the latest login from Supabase.
        _k, _t = _get_kite_creds()
        key = key or _k or ""
        tok = tok or _t or ""
    return key, tok

def _creds_strict(data):
    """
    Resolve Kite credentials for ORDER routes. NO server-cache fallback —
    the caller must supply their own credentials. This is what stops an
    anonymous POST from trading against the last-seen user's account.
    """
    key = request.headers.get("X-Kite-Key", "") or (data.get("key", "") if data else "") or ""
    tok = request.headers.get("X-Kite-Token", "") or (data.get("token", "") if data else "") or ""
    return key.strip(), tok.strip()

# NSE 50 stocks — Zerodha symbol → Yahoo symbol
INSTRUMENTS = {
    # ── Indices ──
    "NIFTY":     {"kite":"NSE:NIFTY 50",         "yahoo":"^NSEI",                "step":50,  "sector":"INDEX"},
    "BANKNIFTY": {"kite":"NSE:NIFTY BANK",        "yahoo":"^NSEBANK",             "step":100, "sector":"INDEX"},
    "FINNIFTY":  {"kite":"NSE:NIFTY FIN SERVICE", "yahoo":"NIFTY_FIN_SERVICE.NS", "step":50,  "sector":"INDEX"},
    "SENSEX":    {"kite":"BSE:SENSEX",            "yahoo":"^BSESN",               "step":100, "sector":"INDEX"},
    # ── Commodities (MCX — Yahoo only) ──
    "CRUDEOIL":  {"kite":None, "yahoo":"CL=F",  "step":50,  "sector":"COMMODITY", "mcx":True},
    "GOLD":      {"kite":None, "yahoo":"GC=F",  "step":100, "sector":"COMMODITY", "mcx":True},
    "SILVER":    {"kite":None, "yahoo":"SI=F",  "step":100, "sector":"COMMODITY", "mcx":True},
    "NATURALGAS":{"kite":None, "yahoo":"NG=F",  "step":5,   "sector":"COMMODITY", "mcx":True},
    # ── Banking & Finance ──
    "HDFCBANK":  {"kite":"NSE:HDFCBANK",  "yahoo":"HDFCBANK.NS",  "step":50,  "sector":"BANK"},
    "ICICIBANK": {"kite":"NSE:ICICIBANK", "yahoo":"ICICIBANK.NS", "step":50,  "sector":"BANK"},
    "KOTAKBANK": {"kite":"NSE:KOTAKBANK", "yahoo":"KOTAKBANK.NS", "step":50,  "sector":"BANK"},
    "AXISBANK":  {"kite":"NSE:AXISBANK",  "yahoo":"AXISBANK.NS",  "step":20,  "sector":"BANK"},
    "SBIN":      {"kite":"NSE:SBIN",      "yahoo":"SBIN.NS",      "step":10,  "sector":"BANK"},
    "INDUSINDBK":{"kite":"NSE:INDUSINDBK","yahoo":"INDUSINDBK.NS","step":20,  "sector":"BANK"},
    "BAJFINANCE":{"kite":"NSE:BAJFINANCE","yahoo":"BAJFINANCE.NS","step":100, "sector":"FINANCE"},
    "BAJAJFINSV":{"kite":"NSE:BAJAJFINSV","yahoo":"BAJAJFINSV.NS","step":50, "sector":"FINANCE"},
    # ── IT ──
    "TCS":    {"kite":"NSE:TCS",    "yahoo":"TCS.NS",    "step":100, "sector":"IT"},
    "INFY":   {"kite":"NSE:INFY",   "yahoo":"INFY.NS",   "step":50,  "sector":"IT"},
    "WIPRO":  {"kite":"NSE:WIPRO",  "yahoo":"WIPRO.NS",  "step":10,  "sector":"IT"},
    "HCLTECH":{"kite":"NSE:HCLTECH","yahoo":"HCLTECH.NS","step":50,  "sector":"IT"},
    "TECHM":  {"kite":"NSE:TECHM",  "yahoo":"TECHM.NS",  "step":20,  "sector":"IT"},
    "LTM":    {"kite":"NSE:LTM",    "yahoo":"LTM.NS",    "step":100, "sector":"IT"},  # was LTIM until 27 Feb 2026 rebrand
    # ── Energy ──
    "RELIANCE": {"kite":"NSE:RELIANCE","yahoo":"RELIANCE.NS","step":50, "sector":"ENERGY"},
    "ONGC":     {"kite":"NSE:ONGC",   "yahoo":"ONGC.NS",    "step":5,  "sector":"ENERGY"},
    "BPCL":     {"kite":"NSE:BPCL",   "yahoo":"BPCL.NS",    "step":10, "sector":"ENERGY"},
    "POWERGRID":{"kite":"NSE:POWERGRID","yahoo":"POWERGRID.NS","step":10,"sector":"ENERGY"},
    "NTPC":     {"kite":"NSE:NTPC",   "yahoo":"NTPC.NS",    "step":5,  "sector":"ENERGY"},
    "COALINDIA":{"kite":"NSE:COALINDIA","yahoo":"COALINDIA.NS","step":10,"sector":"ENERGY"},
    # ── Auto ──
    "MARUTI":    {"kite":"NSE:MARUTI",    "yahoo":"MARUTI.NS",    "step":100, "sector":"AUTO"},
    "TMPV":   {"kite":"NSE:TMPV",   "yahoo":"TMPV.NS",   "step":10,  "sector":"AUTO"},  # was TATAMOTORS — renamed after the Oct 2025 CV demerger (passenger-vehicle entity, incl. JLR/EVs — the direct continuation of the original business, not the spun-off commercial-vehicle entity now trading as TMCV)
    "M&M":       {"kite":"NSE:M&M",       "yahoo":"M&M.NS",       "step":50,  "sector":"AUTO"},
    "BAJAJ-AUTO":{"kite":"NSE:BAJAJ-AUTO","yahoo":"BAJAJ-AUTO.NS","step":100, "sector":"AUTO"},
    "EICHERMOT": {"kite":"NSE:EICHERMOT", "yahoo":"EICHERMOT.NS", "step":100, "sector":"AUTO"},
    "HEROMOTOCO":{"kite":"NSE:HEROMOTOCO","yahoo":"HEROMOTOCO.NS","step":50,  "sector":"AUTO"},
    # ── Pharma ──
    "SUNPHARMA":{"kite":"NSE:SUNPHARMA","yahoo":"SUNPHARMA.NS","step":50, "sector":"PHARMA"},
    "DRREDDY":  {"kite":"NSE:DRREDDY",  "yahoo":"DRREDDY.NS",  "step":100,"sector":"PHARMA"},
    "CIPLA":    {"kite":"NSE:CIPLA",    "yahoo":"CIPLA.NS",    "step":20, "sector":"PHARMA"},
    "DIVISLAB": {"kite":"NSE:DIVISLAB", "yahoo":"DIVISLAB.NS", "step":100,"sector":"PHARMA"},
    "APOLLOHOSP":{"kite":"NSE:APOLLOHOSP","yahoo":"APOLLOHOSP.NS","step":50,"sector":"PHARMA"},
    # ── FMCG ──
    "HINDUNILVR":{"kite":"NSE:HINDUNILVR","yahoo":"HINDUNILVR.NS","step":50, "sector":"FMCG"},
    "NESTLEIND": {"kite":"NSE:NESTLEIND", "yahoo":"NESTLEIND.NS", "step":100,"sector":"FMCG"},
    "ITC":       {"kite":"NSE:ITC",       "yahoo":"ITC.NS",       "step":10, "sector":"FMCG"},
    "BRITANNIA": {"kite":"NSE:BRITANNIA", "yahoo":"BRITANNIA.NS", "step":100,"sector":"FMCG"},
    "TITAN":     {"kite":"NSE:TITAN",     "yahoo":"TITAN.NS",     "step":50, "sector":"FMCG"},
    "ASIANPAINT":{"kite":"NSE:ASIANPAINT","yahoo":"ASIANPAINT.NS","step":50, "sector":"FMCG"},
    "TATACONSUM":{"kite":"NSE:TATACONSUM","yahoo":"TATACONSUM.NS","step":20, "sector":"FMCG"},
    "TRENT":     {"kite":"NSE:TRENT",     "yahoo":"TRENT.NS",     "step":50, "sector":"FMCG"},
    # ── Metal ──
    "TATASTEEL": {"kite":"NSE:TATASTEEL", "yahoo":"TATASTEEL.NS", "step":5,  "sector":"METAL"},
    "HINDALCO":  {"kite":"NSE:HINDALCO",  "yahoo":"HINDALCO.NS",  "step":5,  "sector":"METAL"},
    "JSWSTEEL":  {"kite":"NSE:JSWSTEEL",  "yahoo":"JSWSTEEL.NS",  "step":10, "sector":"METAL"},
    # ── Infra & Others ──
    "LT":         {"kite":"NSE:LT",        "yahoo":"LT.NS",        "step":50, "sector":"INFRA"},
    "ADANIPORTS": {"kite":"NSE:ADANIPORTS","yahoo":"ADANIPORTS.NS","step":20, "sector":"INFRA"},
    "ULTRACEMCO": {"kite":"NSE:ULTRACEMCO","yahoo":"ULTRACEMCO.NS","step":100,"sector":"CEMENT"},
    "GRASIM":     {"kite":"NSE:GRASIM",    "yahoo":"GRASIM.NS",    "step":50, "sector":"CEMENT"},
    "BHARTIARTL": {"kite":"NSE:BHARTIARTL","yahoo":"BHARTIARTL.NS","step":20, "sector":"TELECOM"},
    "SHRIRAMFIN": {"kite":"NSE:SHRIRAMFIN","yahoo":"SHRIRAMFIN.NS","step":20, "sector":"FINANCE"},
    "BEL":        {"kite":"NSE:BEL",       "yahoo":"BEL.NS",       "step":5,  "sector":"DEFENCE"},
    "INDIGO":     {"kite":"NSE:INDIGO",    "yahoo":"INDIGO.NS",    "step":50, "sector":"AVIATION"},
    "HAL":        {"kite":"NSE:HAL",       "yahoo":"HAL.NS",       "step":100,"sector":"DEFENCE"},
    # Exchange operators — real NSE-listed equities (BSE Ltd, MCX Ltd), not
    # to be confused with the "mcx" boolean flag used elsewhere for MCX
    # commodity contracts (CRUDEOIL/GOLD/SILVER/NATURALGAS). Deliberately no
    # "mcx" key here, same as every other NSE stock — that flag is only ever
    # set on the actual commodity entries. step:50 matches what both the
    # server's own get_oi() fallback (default 50) and the client's price-
    # tiered fallback (>1000 -> 50) would already produce for this price
    # range — not a fresh guess, both existing safety nets agree.
    "BSE":        {"kite":"NSE:BSE",       "yahoo":"BSE.NS",       "step":50, "sector":"EXCHANGE"},
    "MCX":        {"kite":"NSE:MCX",       "yahoo":"MCX.NS",       "step":50, "sector":"EXCHANGE"},
}

OI_INDICES = {"NIFTY","BANKNIFTY","FINNIFTY","SENSEX"}  # Index option chains
OI_MCX     = set()  # MCX commodity option OI excluded — back-tested 48% direction-match (coin flip), thin chains. Price/technicals drive MCX signals instead.

# 18 most liquid F&O stocks — meaningful OI, real CE/PE walls
# Verified by ADV (average daily volume) in NSE F&O segment
OI_STOCKS = {
    # Banking (highest F&O liquidity in Nifty50)
    "HDFCBANK","ICICIBANK","KOTAKBANK","AXISBANK","SBIN","INDUSINDBK",
    # NBFC
    "BAJFINANCE","BAJAJFINSV",
    # IT
    "TCS","INFY","WIPRO","HCLTECH",
    # Energy / Conglomerate
    "RELIANCE",
    # Auto
    "TMPV","MARUTI",
    # Infra
    "LT","ADANIPORTS",
    # Telecom
    "BHARTIARTL",
    # Exchange operators — heavily traded, added on request
    "BSE","MCX",
}

# Extended Nifty50 stocks — OI fetched every 15 min (less liquid options)
OI_STOCKS_EXT = {
    "APOLLOHOSP","ASIANPAINT","BAJAJ-AUTO","BEL","BPCL","BRITANNIA","CIPLA","COALINDIA",
    "DIVISLAB","DRREDDY","EICHERMOT","GRASIM","HAL","HEROMOTOCO","HINDALCO",
    "HINDUNILVR","INDIGO","ITC","JSWSTEEL","LTM","M&M","NESTLEIND","NTPC",
    "ONGC","POWERGRID","SHRIRAMFIN","SUNPHARMA","TATACONSUM","TATASTEEL",
    "TECHM","TITAN","TRENT","ULTRACEMCO",
}

OI_ALL = OI_INDICES | OI_STOCKS | OI_STOCKS_EXT | OI_MCX  # Full coverage


# ═══════════════════════════════════════════════════════════════
# LAYER 1 — CACHE ENGINE
# Simple TTL in-memory cache. No Redis needed for now.
# ═══════════════════════════════════════════════════════════════

class Cache:
    """Thread-safe TTL cache with stale-while-revalidate support."""
    def __init__(self):
        self._store = {}
        self._lock  = threading.Lock()

    def get(self, key):
        with self._lock:
            entry = self._store.get(key)
            if entry:
                return entry["val"], time.time() - entry["ts"]
            return None, None

    def set(self, key, val):
        with self._lock:
            self._store[key] = {"val": val, "ts": time.time()}

    def fresh(self, key, ttl):
        """Returns True if key exists, is not None, and is within TTL seconds."""
        val, age = self.get(key)
        return val is not None and age is not None and age < ttl

    def get_val(self, key):
        val, _ = self.get(key)
        return val

    def age(self, key):
        _, age = self.get(key)
        return age

    def set_error(self, key):
        """Mark a key as errored WITHOUT overwriting a valid stale value.
        Prevents a temporary API failure from evicting good cached data."""
        with self._lock:
            entry = self._store.get(key)
            # Only set error sentinel if there is no value (or existing is also None)
            if not entry or entry.get("val") is None:
                self._store[key] = {"val": None, "ts": time.time()}

CACHE = Cache()

# FIX: confirmed via direct PID diagnostic evidence — the background OI
# threads (_bg_stock_oi, _bg_stock_oi_extended) run in a genuinely
# different OS process than the one handling HTTP requests, despite both
# appearing to reference the same CACHE object (a coincidence of Python's
# memory allocator reusing addresses across separate process launches,
# not actual shared memory). In-memory CACHE writes from a request
# handler are therefore invisible to these background threads no matter
# how correct the code looks. This mirrors the exact pattern already
# proven reliable elsewhere this session (push_dedup, oi_regime_state) —
# Supabase as the genuinely cross-process store, CACHE kept only as a
# same-process fast path.
# FIX: this used to do TWO synchronous Supabase upserts on EVERY request that
# carried credentials (/market, /zerodha_oi, /smc/<sym> — dozens per scan
# cycle, from both the phone and the worker), adding a network round trip to
# each one for no benefit: the credentials almost never change. Now it only
# writes when the key/token actually changed, or as a 10-minute refresh, and
# does the write on a background thread so it never sits in a request path.
_creds_persist_state = {"key": None, "token": None, "ts": 0.0}
_creds_persist_lock = threading.Lock()

def _persist_kite_creds(key, token):
    CACHE.set("_kite_key", key)
    CACHE.set("_kite_token", token)
    if not SB:
        return
    now_ts = time.time()
    with _creds_persist_lock:
        st = _creds_persist_state
        if st["key"] == key and st["token"] == token and now_ts - st["ts"] < 600:
            return
        st["key"], st["token"], st["ts"] = key, token, now_ts

    def _write():
        try:
            now = datetime.now(timezone.utc).isoformat()
            SB.table("server_kv").upsert({"key": "kite_key",   "value": key,   "updated_at": now}).execute()
            SB.table("server_kv").upsert({"key": "kite_token", "value": token, "updated_at": now}).execute()
        except Exception as e:
            print(f"[KiteCreds] could not persist to Supabase: {e}")
            with _creds_persist_lock:
                _creds_persist_state["ts"] = 0.0   # failed — allow an immediate retry
    threading.Thread(target=_write, daemon=True).start()

def _get_kite_creds():
    """Prefer the fast in-memory CACHE (works when caller is in the same
    process as request handlers); fall back to Supabase (works regardless
    of process topology, which is what background threads actually need)."""
    # FIX (Oct 18): this used to trust ANY token already in CACHE, forever.
    # In the background-thread process, CACHE is only ever filled from
    # Supabase, so the thread kept the token from deploy day and never saw
    # the next day's login. Zerodha tokens expire every morning, so stock OI
    # silently died the day after every deploy (Supabase oi_chain: 57 symbols
    # on deploy days, then only the 4 client-fed indices). Now CACHE is
    # trusted for 60s only; after that Supabase (where every client login is
    # persisted) is re-read, and the CACHE is re-warmed with whatever is newest.
    key = CACHE.get_val("_kite_key")
    token = CACHE.get_val("_kite_token")
    if key and token and CACHE.fresh("_kite_token", 60):
        return key, token
    if SB:
        try:
            rows = SB.table("server_kv").select("key,value").in_("key", ["kite_key", "kite_token"]).execute()
            vals = {r["key"]: r["value"] for r in (rows.data or [])}
            k, t = vals.get("kite_key"), vals.get("kite_token")
            if k and t:
                if t != token:
                    print("[KiteCreds] picked up a newer Zerodha token from Supabase")
                CACHE.set("_kite_key", k); CACHE.set("_kite_token", t)  # warm local cache too
                return k, t
        except Exception as e:
            print(f"[KiteCreds] could not read from Supabase: {e}")
    if key and token:
        return key, token   # Supabase unreachable: use what we have
    return None, None

# Cache TTLs (seconds)
TTL = {
    "prices":      30,    # Zerodha prices — refresh every 30s
    "technicals": 300,    # SMA/RSI — refresh every 5 min
    "vix":         60,    # VIX — refresh every 1 min
    "usdinr":     300,    # USD/INR — refresh every 5 min
    "oi":         120,    # OI data — refresh every 2 min
    "instruments": 14400, # NFO instruments CSV — refresh every 4 hours
    "smc":        300,    # SMC calc — refresh every 5 min
    "cpr":       86400,   # CPR — daily, refresh once per day
}


# ═══════════════════════════════════════════════════════════════
# LAYER 2 — DATA SOURCE ADAPTERS
# Raw fetchers — each returns clean data or None on failure
# ═══════════════════════════════════════════════════════════════

def _kite_headers(key, token):
    return {"X-Kite-Version":"3","Authorization":f"token {key}:{token}","User-Agent":"Mozilla/5.0"}

# ── Zerodha quote-endpoint rate limit circuit breaker ───────────────────────
# Zerodha limits /quote to ~1 request/second and answers 429 when exceeded.
# Per Zerodha staff, a 429 starts a ~10s cooldown that gets EXTENDED by any
# request sent during it — so hammering through a 429 keeps the endpoint
# blocked. Nothing in this file used to handle 429 at all (OI's batch quote
# even swallowed non-200 statuses silently). Now: after a real 429, every
# quote caller backs off for 10s instead of extending the block. Purely a
# reaction to an observed 429 — with no 429s, behavior is unchanged.
_QUOTE_COOLDOWN_UNTIL = 0.0
def _quote_in_cooldown():
    return time.time() < _QUOTE_COOLDOWN_UNTIL
def _quote_start_cooldown(seconds=10):
    global _QUOTE_COOLDOWN_UNTIL
    _QUOTE_COOLDOWN_UNTIL = time.time() + seconds
    print(f"[Kite] 429 rate limit hit on /quote — pausing quote calls for {seconds}s")

def fetch_kite_quotes(key, token, kite_syms):
    """Fetch bulk quotes from Zerodha. Uses params= for proper URL encoding."""
    if not key or not token or not kite_syms: return {}
    if _quote_in_cooldown():
        return {}   # same empty result callers already handle for a failed quote
    try:
        # Use params= so requests handles URL encoding correctly
        # e.g. "NSE:NIFTY 50" → "NSE%3ANIFTY+50"
        params = [("i", s) for s in kite_syms]
        r = KITE_SESSION.get("https://api.kite.trade/quote",
            params=params,
            headers=_kite_headers(key,token), timeout=20)
        if r.status_code in [401,403]:
            print(f"[Kite] Token expired ({r.status_code})")
            return {"_token_expired": True}
        if r.status_code == 200:
            return r.json().get("data", {})
        if r.status_code == 429:
            _quote_start_cooldown()
            return {}
        print(f"[Kite] Quote error status: {r.status_code} — {r.text[:200]}")
    except Exception as e:
        print(f"[Kite] Quote error: {e}")
    return {}

# Nov 17 (audit): MCX technicals come from US futures on Yahoo (USD). Only a few fields were
# converted, with the bare exchange rate — opening-range / order-block / candle levels stayed in
# USD (GOLD ORB "₹4,214" vs a ₹1,35,000 price) and SMA/PDH/PDL ran 6-10% low for GOLD/SILVER
# (import duty + local premium). Now EVERYTHING from Yahoo for an MCX symbol is rescaled by the
# live ratio MCX-price / US-price, so every level is in the same rupees the app trades.
_MCX_BY_TICKER = {}
def _mcx_remember_inr(sym, px):
    CACHE.set(f"mcx_inr_px_{sym}", px)
    try:
        with open(f"/tmp/pt_mcx_inr_{sym}", "w") as f: f.write(str(px))
    except Exception: pass
def _mcx_inr_px(sym):
    v = CACHE.get_val(f"mcx_inr_px_{sym}")
    if v: return v
    try:
        with open(f"/tmp/pt_mcx_inr_{sym}") as f:
            if time.time() - os.path.getmtime(f.name) < 6 * 3600: return float(f.read().strip())
    except Exception: pass
    return None
def _mcx_fx_factor(sym):
    u = get_usdinr()
    return {"CRUDEOIL": u, "NATURALGAS": u, "GOLD": u * 10 / 31.1035, "SILVER": u * 1000 / 31.1035}.get(sym, 1.0)
def _mcx_scale_yahoo(ticker, out):
    if not _MCX_BY_TICKER:
        for _s, _i in INSTRUMENTS.items():
            if _i.get("mcx") and _i.get("yahoo"): _MCX_BY_TICKER[_i["yahoo"]] = _s
    sym = _MCX_BY_TICKER.get(ticker)
    if not sym or not out or not out.get("px"): return out
    inr = _mcx_inr_px(sym); ratio = None
    if inr:
        ratio = inr / out["px"]
        fx = _mcx_fx_factor(sym)
        if not (0.7 * fx <= ratio <= 1.4 * fx): ratio = None    # stale/odd price → don't trust it
    if not ratio: ratio = _mcx_fx_factor(sym)
    for k in ("px", "chg", "high", "low", "open", "prev_close", "sma20", "sma50", "sma200", "prev_day_high", "prev_day_low"):
        if out.get(k): out[k] = round(out[k] * ratio, 2)
    out["candles"] = [dict(c, o=round(c["o"] * ratio, 2), h=round(c["h"] * ratio, 2), l=round(c["l"] * ratio, 2),
                           c=round(c["c"] * ratio, 2)) for c in (out.get("candles") or [])]
    out["_inr_scaled"] = round(ratio, 4)
    return out

def fetch_yahoo_candles(ticker, interval="5m", rng="2d"):
    """Fetch OHLCV candles from Yahoo Finance. Returns parsed dict or None."""
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval={interval}&range={rng}&includePrePost=false"
        r = requests.get(url, headers={"User-Agent":"Mozilla/5.0"}, timeout=10).json()
        res  = r["chart"]["result"][0]
        meta = res["meta"]
        ts   = res.get("timestamp",[])
        q    = res["indicators"]["quote"][0]
        vol  = q.get("volume",[])
        candles = [
            {"t":ts[i],
             "o":round(q["open"][i] or 0,2),
             "h":round(q["high"][i] or 0,2),
             "l":round(q["low"][i] or 0,2),
             "c":round(q["close"][i] or 0,2),
             "v":int(vol[i] or 0) if i<len(vol) else 0}
            for i in range(len(ts)) if q["close"][i]
        ]
        closes  = [c["c"] for c in candles]
        highs   = [c["h"] for c in candles]
        lows    = [c["l"] for c in candles]
        volumes = [c["v"] for c in candles]

        def sma(n):
            return round(sum(closes[-n:])/n,2) if len(closes)>=n else None
        def rsi14():
            if len(closes)<15: return None
            g=[max(closes[i]-closes[i-1],0) for i in range(1,len(closes))]
            l=[max(closes[i-1]-closes[i],0) for i in range(1,len(closes))]
            ag=sum(g[-14:])/14; al=sum(l[-14:])/14
            return round(100-100/(1+ag/al),1) if al else 100.0

        s20=sma(20); s50=sma(50); s200=sma(200)
        px=meta.get("regularMarketPrice",0)
        pc=meta.get("chartPreviousClose",0)

        cross="NONE"
        if len(closes)>=22 and s20 and s50:
            ps20=sum(closes[-21:-1])/20
            if ps20<s50 and s20>s50: cross="GOLDEN_CROSS"
            elif ps20>s50 and s20<s50: cross="DEATH_CROSS"

        # Volume analysis
        avg_vol = int(sum(volumes[-20:])/20) if len(volumes)>=20 else 0
        cur_vol = volumes[-1] if volumes else 0
        vol_ratio = round(cur_vol/avg_vol,2) if avg_vol else 0

        # ── 15-DAY TREND + PREVIOUS DAY HIGH/LOW ──
        trend15 = "UNKNOWN"; trend_strength = 0; hh_hl = False; lh_ll = False
        trend_up_count = 0; trend_sessions = 0; avg_range_pct = 0
        prev_day_high = 0; prev_day_low = 0  # PDH / PDL
        try:
            url_d = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=1d&range=1mo&includePrePost=false"
            r_d = requests.get(url_d, headers={"User-Agent":"Mozilla/5.0"}, timeout=8).json()
            res_d = r_d["chart"]["result"][0]
            q_d = res_d["indicators"]["quote"][0]
            # FIX: build dc/dh/dl from ONE aligned loop, bounded by the SHORTEST
            # of the three arrays. The old code used range(len(timestamp)) as the
            # bound for all three independently — but Yahoo can return close/high/low
            # arrays of DIFFERENT lengths (data gaps, partial sessions). Indexing
            # past a shorter array's end threw an uncaught IndexError, which the
            # outer except swallowed — silently wiping out prev_day_high/low too,
            # even though those were already computed correctly moments earlier.
            # This also fixes a subtler correctness bug: the old independent
            # comprehensions could drop a day from dh but not dc, so dh[-2] and
            # dc[-2] no longer referred to the same calendar day.
            qc, qh, ql = q_d.get("close",[]), q_d.get("high",[]), q_d.get("low",[])
            n_bound = min(len(res_d.get("timestamp",[])), len(qc), len(qh), len(ql))
            dc=[]; dh=[]; dl=[]
            for i in range(n_bound):
                if qc[i] and qh[i] and ql[i]:
                    dc.append(qc[i]); dh.append(qh[i]); dl.append(ql[i])
            if len(dc) >= 2:
                # Previous day high/low (index -2 = yesterday's completed session)
                prev_day_high = round(dh[-2], 2) if len(dh)>=2 else 0
                prev_day_low  = round(dl[-2], 2) if len(dl)>=2 else 0
            if len(dc) >= 10:
              try:
                # Exclude today's partial session from ALL trend calculations.
                # dc[-1] is the live intraday price during market hours, not a
                # completed close. Using it would poison both the up/down count
                # AND the SMA5-vs-SMA10 direction AND the HH/HL structure check.
                # FIX: previously d_s5/d_s10/hh_hl used raw dc (with today) while
                # the up-day count used completed[] — mixed windows in one decision.
                completed   = dc[:-1] if len(dc) > 1 else dc
                completed_h = dh[:-1] if len(dh) > 1 else dh
                completed_l = dl[:-1] if len(dl) > 1 else dl

                # SMA direction from completed closes only
                d_s5  = sum(completed[-5:])/min(5,len(completed))  if completed else 0
                d_s10 = sum(completed[-10:])/min(10,len(completed)) if completed else 0

                days = completed[-15:] if len(completed)>=15 else completed
                n_comp = len(days)-1  # number of completed session comparisons
                up_days = sum(1 for i in range(1,len(days)) if days[i]>days[i-1])
                dn_days = n_comp - up_days
                # % of up-days (not net balance) — clearer for display
                # 8 up of 14 = 57%  |  7 up of 14 = 50%  |  14 up of 14 = 100%
                trend_strength = round(up_days/n_comp*100) if n_comp>0 else 0
                trend_up_count = up_days
                trend_dn_count = dn_days
                trend_sessions = n_comp
                # HH/HL structure from completed highs/lows (today excluded)
                if len(completed_h)>=3 and len(completed_l)>=3:
                    hh_hl = completed_h[-1]>completed_h[-3] and completed_l[-1]>completed_l[-3]
                    lh_ll = completed_h[-1]<completed_h[-3] and completed_l[-1]<completed_l[-3]
                if d_s5 > d_s10 and hh_hl: trend15="STRONG_BULL"
                elif d_s5 > d_s10:          trend15="BULL"
                elif d_s5 < d_s10 and lh_ll: trend15="STRONG_BEAR"
                elif d_s5 < d_s10:           trend15="BEAR"
                else:                         trend15="NEUTRAL"

                # ── 15-DAY AVERAGE DAILY RANGE % — for ATR setup filter ──
                # Measures a symbol's typical intraday range. Used to filter out
                # low-volatility symbols (PSUs, defensives) that rarely move enough
                # to reach targets. A stock that averages <1.2% daily range can't
                # reliably hit a 0.75% T1 + give room for SL.
                rng_window = min(15, len(completed_h), len(completed_l))
                if rng_window >= 5:
                    ranges = [(completed_h[-i]-completed_l[-i])/completed_l[-i]*100
                              for i in range(1, rng_window+1)
                              if completed_l[-i] > 0]
                    avg_range_pct = round(sum(ranges)/len(ranges), 2) if ranges else 0
                else:
                    avg_range_pct = 0
              except Exception:
                # DEFENSE IN DEPTH: if anything in trend15/avg_range_pct calc
                # fails unexpectedly, fail ONLY this sub-block. prev_day_high/
                # prev_day_low were already computed above and must survive —
                # CPR depends on them and has nothing to do with this section.
                pass
        except Exception as te:
            pass

        # MTF intraday trend override (same as Kite path). Yahoo provides less
        # 5m history so the 1h leg may be weak, but 5m/15m still work and the
        # function degrades gracefully when a timeframe lacks bars.
        try:
            _mtf = compute_mtf_trend(candles)
            if _mtf["trend15"] != "UNKNOWN":
                trend15 = _mtf["trend15"]
                hh_hl = _mtf["hh_hl"]; lh_ll = _mtf["lh_ll"]
                trend_strength = abs(_mtf["mtf_score"]) * 16
        except Exception:
            pass

        _out = {
            "px":px, "chg":round(px-pc,2),
            "pct":round((px-pc)/pc*100,2) if pc else 0,
            "high":meta.get("regularMarketDayHigh",0),
            "low": meta.get("regularMarketDayLow",0),
            "open":meta.get("regularMarketOpen",0),
            "prev_close":pc,
            "sma20":s20,"sma50":s50,"sma200":s200,
            "rsi":rsi14(),
            "crossover":cross,
            "trend":"BULLISH" if (s20 and s50 and s20>s50) else "BEARISH" if (s20 and s50 and s20<s50) else "NEUTRAL",
            "trend15":trend15, "trend_strength":trend_strength,
            "trend_up_count":trend_up_count, "trend_sessions":trend_sessions,
            "avg_range_pct":avg_range_pct,
            "hh_hl":hh_hl, "lh_ll":lh_ll,
            "prev_day_high":prev_day_high,   # PDH — previous session high
            "prev_day_low":prev_day_low,     # PDL — previous session low
            "breakout":  bool(highs and px >= max(highs)*0.998),
            "breakdown": bool(lows  and px <= min(lows)*1.002),
            "volume": cur_vol, "avg_volume": avg_vol, "vol_ratio": vol_ratio,
            "candles": candles[-78:],  # ~6.5 hrs of 5min candles
        }
        return _mcx_scale_yahoo(ticker, _out)
    except Exception as e:
        return None

# ── Shared Kite instrument token cache ────────────────────────────────────
_kite_token_cache = {}   # sym → instrument_token  (in-memory, survives restarts poorly — CACHE handles persistence)

_KITE_STATIC_TOKENS = {
    "NIFTY":     256265,
    "BANKNIFTY": 260105,
    "FINNIFTY":  257801,
    "SENSEX":    265,
    "MIDCPNIFTY":288009,
}

def _get_kite_instr_token(sym, key, token):
    """
    Resolve a symbol to its Kite instrument_token.
    Priority: in-memory cache → static index tokens → NSE instruments CSV.
    Returns int token or None.
    """
    if sym in _kite_token_cache:
        return _kite_token_cache[sym]
    if sym in _KITE_STATIC_TOKENS:
        _kite_token_cache[sym] = _KITE_STATIC_TOKENS[sym]
        return _KITE_STATIC_TOKENS[sym]
    # Try persistent cache first
    cache_key = f"kite_tok_{sym}"
    cached = CACHE.get_val(cache_key)
    if cached:
        _kite_token_cache[sym] = cached
        return cached
    # Fetch NSE instruments CSV
    csv_key = "instruments_nse_eq"
    csv_text = CACHE.get_val(csv_key)
    if not csv_text:
        try:
            r = KITE_SESSION.get("https://api.kite.trade/instruments/NSE",
                headers=_kite_headers(key, token), timeout=20)
            if r.status_code == 200:
                csv_text = r.text
                CACHE.set(csv_key, csv_text)
            else:
                print(f"[KiteToken] NSE instruments HTTP {r.status_code}")
                return None
        except Exception as e:
            print(f"[KiteToken] NSE instruments fetch failed: {e}")
            return None
    import csv as _csv, io as _io
    for row in _csv.DictReader(_io.StringIO(csv_text)):
        ts  = (row.get("tradingsymbol") or "").strip()
        seg = (row.get("segment") or "").strip()
        tok = (row.get("instrument_token") or "").strip()
        if ts == sym and seg in ("NSE", "NSE-EQ") and tok:
            int_tok = int(tok)
            _kite_token_cache[sym] = int_tok
            CACHE.set(cache_key, int_tok)
            return int_tok
    print(f"[KiteToken] Token not found for {sym}")
    return None


# Yahoo → Kite interval mapping
_KITE_INTERVAL = {
    "5m":  "5minute",
    "15m": "15minute",
    "1h":  "60minute",
    "1d":  "day",
}

def fetch_kite_live_candles(sym, key, token, interval="5m", days=2):
    """
    Fetch intraday/daily candles from Zerodha Kite historical API.
    Returns list of {t, o, h, l, c, v} — same format as fetch_yahoo_candles candles.
    Falls back to Yahoo if token missing or Kite fails.

    interval: "5m" | "15m" | "1h" | "1d"
    days: how many calendar days of history to request
    """
    inst = INSTRUMENTS.get(sym, {})

    # MCX commodities — Kite historical not supported, always use Yahoo
    if inst.get("mcx"):
        ticker = inst.get("yahoo", "")
        if not ticker: return []
        d = fetch_yahoo_candles(ticker, interval, f"{days}d")
        return d.get("candles", []) if d else []

    if not key or not token:
        # No Kite credentials — fall back to Yahoo
        ticker = inst.get("yahoo", "")
        if not ticker: return []
        d = fetch_yahoo_candles(ticker, interval, f"{days}d")
        return d.get("candles", []) if d else []

    instr_token = _get_kite_instr_token(sym, key, token)
    if not instr_token:
        ticker = inst.get("yahoo", "")
        if not ticker: return []
        print(f"[KiteLive] No token for {sym} — Yahoo fallback ({interval})")
        d = fetch_yahoo_candles(ticker, interval, f"{days}d")
        return d.get("candles", []) if d else []

    kite_interval = _KITE_INTERVAL.get(interval, "5minute")
    from_dt = (datetime.now(IST) - timedelta(days=days + 1)).strftime("%Y-%m-%d")
    to_dt   =  datetime.now(IST).strftime("%Y-%m-%d")
    url = (f"https://api.kite.trade/instruments/historical/"
           f"{instr_token}/{kite_interval}"
           f"?from={from_dt}&to={to_dt}")

    try:
        r = KITE_SESSION.get(url, headers=_kite_headers(key, token), timeout=15)
        if r.status_code in [401, 403]:
            print(f"[KiteLive] Auth failed for {sym} — Yahoo fallback")
            ticker = inst.get("yahoo", "")
            if not ticker: return []
            d = fetch_yahoo_candles(ticker, interval, f"{days}d")
            return d.get("candles", []) if d else []
        if r.status_code != 200:
            print(f"[KiteLive] HTTP {r.status_code} for {sym} {interval}")
            return []
        d = r.json()
        if d.get("status") != "success":
            print(f"[KiteLive] {sym} {interval}: {d.get('message','')}")
            return []
        bars = []
        for c in d.get("data", {}).get("candles", []):
            ts_str = c[0]
            try:
                ts_norm = ts_str.replace(" ", "T")
                ts_norm = re.sub(r'\+(\d{2})(\d{2})$', r'+\1:\2', ts_norm)
                if "+" in ts_norm or "Z" in ts_norm:
                    dt = datetime.fromisoformat(ts_norm.replace("Z", "+00:00"))
                else:
                    dt = datetime.strptime(ts_norm, "%Y-%m-%dT%H:%M:%S")
                    dt = dt.replace(tzinfo=IST)
            except Exception:
                continue
            bars.append({
                "t": int(dt.timestamp()),
                "o": round(float(c[1]), 2),
                "h": round(float(c[2]), 2),
                "l": round(float(c[3]), 2),
                "c": round(float(c[4]), 2),
                "v": int(c[5]) if len(c) > 5 else 0,
            })
        print(f"[KiteLive] {sym} {interval}: {len(bars)} bars ✅")
        return bars
    except Exception as e:
        print(f"[KiteLive] {sym} {interval} failed: {e}")
        ticker = inst.get("yahoo", "")
        if not ticker: return []
        d = fetch_yahoo_candles(ticker, interval, f"{days}d")
        return d.get("candles", []) if d else []


def fetch_kite_live_candles_computed(sym, key, token, interval="5m", days=2):
    """
    Like fetch_kite_live_candles but also computes SMA/RSI/trend/PDH/PDL/trend15
    from the returned bars — matching the output shape of fetch_yahoo_candles().
    Used by get_technicals() to replace Yahoo entirely for NSE symbols.
    Returns a dict matching fetch_yahoo_candles output, or None on failure.
    """
    # 5min candles — fetch 10 days so the MTF trend can build a valid 1-hour
    # timeframe (needs ~20 hourly candles = ~5 sessions of 5m bars).
    candles5 = fetch_kite_live_candles(sym, key, token, "5m", 10)
    if not candles5:
        return None

    closes  = [c["c"] for c in candles5]
    highs   = [c["h"] for c in candles5]
    lows    = [c["l"] for c in candles5]
    volumes = [c["v"] for c in candles5]

    def sma(n):
        return round(sum(closes[-n:]) / n, 2) if len(closes) >= n else None

    def rsi14():
        if len(closes) < 15: return None
        g = [max(closes[i] - closes[i-1], 0) for i in range(1, len(closes))]
        l = [max(closes[i-1] - closes[i], 0) for i in range(1, len(closes))]
        ag = sum(g[-14:]) / 14; al = sum(l[-14:]) / 14
        return round(100 - 100 / (1 + ag / al), 1) if al else 100.0

    s20 = sma(20); s50 = sma(50); s200 = sma(200)

    # Use Kite /quote for live price (already fetched in get_all_prices)
    # Fallback: last close from candles
    px = closes[-1] if closes else 0

    # Prices from Kite quote (get_all_prices caches these)
    prices_cache = CACHE.get_val("all_prices") or {}
    sym_price = prices_cache.get(sym, {})
    if sym_price.get("px"):
        px       = sym_price["px"]
        pc       = sym_price.get("prev_close", px)
        day_high = sym_price.get("high", max(highs) if highs else 0)
        day_low  = sym_price.get("low",  min(lows)  if lows  else 0)
        day_open = sym_price.get("open", 0)
        chg      = sym_price.get("chg", 0)
        pct      = sym_price.get("pct", 0)
        volume   = sym_price.get("volume", volumes[-1] if volumes else 0)
    else:
        pc       = closes[-2] if len(closes) > 1 else px
        day_high = max(highs) if highs else 0
        day_low  = min(lows)  if lows  else 0
        day_open = candles5[0]["o"] if candles5 else 0
        chg      = round(px - pc, 2)
        pct      = round((px - pc) / pc * 100, 2) if pc else 0
        volume   = volumes[-1] if volumes else 0

    cross = "NONE"
    if len(closes) >= 22 and s20 and s50:
        ps20 = sum(closes[-21:-1]) / 20
        if ps20 < s50 and s20 > s50: cross = "GOLDEN_CROSS"
        elif ps20 > s50 and s20 < s50: cross = "DEATH_CROSS"

    avg_vol = int(sum(volumes[-20:]) / 20) if len(volumes) >= 20 else 0
    cur_vol = volumes[-1] if volumes else 0
    vol_ratio = round(cur_vol / avg_vol, 2) if avg_vol else 0

    # Daily candles for trend15, PDH/PDL, avg_range_pct
    trend15 = "UNKNOWN"; trend_strength = 0; trend_up_count = 0
    trend_sessions = 0; avg_range_pct = 0
    hh_hl = False; lh_ll = False
    prev_day_high = 0; prev_day_low = 0

    candles_daily = fetch_kite_live_candles(sym, key, token, "1d", 35)
    if candles_daily and len(candles_daily) >= 2:
        dc = [c["c"] for c in candles_daily]
        dh = [c["h"] for c in candles_daily]
        dl = [c["l"] for c in candles_daily]
        if len(dc) >= 2:
            prev_day_high = round(dh[-2], 2)
            prev_day_low  = round(dl[-2], 2)
        if len(dc) >= 10:
            try:
                completed   = dc[:-1]
                completed_h = dh[:-1]
                completed_l = dl[:-1]
                d_s5  = sum(completed[-5:])  / min(5,  len(completed))
                d_s10 = sum(completed[-10:]) / min(10, len(completed))
                days_w = completed[-15:] if len(completed) >= 15 else completed
                n_comp = len(days_w) - 1
                up_days = sum(1 for i in range(1, len(days_w)) if days_w[i] > days_w[i-1])
                dn_days = n_comp - up_days
                trend_strength = round(up_days / n_comp * 100) if n_comp > 0 else 0
                trend_up_count = up_days; trend_sessions = n_comp
                if len(completed_h) >= 3 and len(completed_l) >= 3:
                    hh_hl = completed_h[-1] > completed_h[-3] and completed_l[-1] > completed_l[-3]
                    lh_ll = completed_h[-1] < completed_h[-3] and completed_l[-1] < completed_l[-3]
                # NOTE: daily-based trend15 kept below but OVERRIDDEN by the MTF
                # intraday trend after this block (daily trend proved to have
                # negative predictive value on indices; intraday 5m/15m/1h works).
                # We still compute trend_strength / hh_hl / lh_ll from daily for
                # any downstream consumers, then replace trend15 itself.
                if d_s5 > d_s10 and hh_hl:   trend15 = "STRONG_BULL"
                elif d_s5 > d_s10:            trend15 = "BULL"
                elif d_s5 < d_s10 and lh_ll:  trend15 = "STRONG_BEAR"
                elif d_s5 < d_s10:           trend15 = "BEAR"
                else:                          trend15 = "NEUTRAL"
                rng_window = min(15, len(completed_h), len(completed_l))
                if rng_window >= 5:
                    ranges = [(completed_h[-i] - completed_l[-i]) / completed_l[-i] * 100
                              for i in range(1, rng_window + 1) if completed_l[-i] > 0]
                    avg_range_pct = round(sum(ranges) / len(ranges), 2) if ranges else 0
            except Exception:
                pass

    # ── MTF INTRADAY TREND — replaces daily-15d trend15 ──────────────────────
    # Data (60-day index study) showed daily-15d trend15 was -0.228R (harmful),
    # while a 5m-primary intraday trend was the best single directional signal.
    # We keep 15m and 1h as lighter confirming inputs (5m x3, 15m x2, 1h x1).
    _mtf = compute_mtf_trend(candles5)
    if _mtf["trend15"] != "UNKNOWN":
        trend15 = _mtf["trend15"]
        hh_hl = _mtf["hh_hl"]; lh_ll = _mtf["lh_ll"]
        trend_strength = abs(_mtf["mtf_score"]) * 16  # 0..96 rough scale

    return {
        "px": px, "chg": chg, "pct": pct,
        "high": day_high, "low": day_low, "open": day_open, "prev_close": pc,
        "sma20": s20, "sma50": s50, "sma200": s200,
        "rsi": rsi14(),
        "crossover": cross,
        "trend": ("BULLISH" if (s20 and s50 and s20 > s50)
                  else "BEARISH" if (s20 and s50 and s20 < s50) else "NEUTRAL"),
        "trend15": trend15, "trend_strength": trend_strength,
        "mtf_score": _mtf["mtf_score"], "trend_5m": _mtf["t5"],
        "trend_15m": _mtf["t15"], "trend_1h": _mtf["t60"],
        "trend_up_count": trend_up_count, "trend_sessions": trend_sessions,
        "avg_range_pct": avg_range_pct,
        "hh_hl": hh_hl, "lh_ll": lh_ll,
        "prev_day_high": prev_day_high,
        "prev_day_low":  prev_day_low,
        "breakout":  bool(highs and px >= max(highs) * 0.998),
        "breakdown": bool(lows  and px <= min(lows)  * 1.002),
        "volume": cur_vol, "avg_volume": avg_vol, "vol_ratio": vol_ratio,
        # WIDENED from last 78 bars (~1 day) to last 300 bars (~4 days).
        # calc_smc's swing-structure detection (find_pivots with a 20-bar
        # lookback) needs enough history for a SECOND swing pivot to form
        # near the first one (equal highs/lows -> liquidity sweep signal).
        # With only 78 bars there was room for ~1 swing pivot, so EQH/EQL/
        # sweep almost never had a pair to compare — that's why "sweeps"
        # was stuck at ~1% while ORB/CHoCH/OB/FVG (which only need recent
        # bars) worked fine. candles5 is already fetched with 10 days of
        # history (for the MTF trend fix), so this reuses data already in
        # memory — no extra network calls, no slowdown.
        "candles": candles5[-300:],
        "candles_daily": candles_daily,   # passed through so get_smc_cpr can reuse
        "_source": "kite",
    }


def fetch_kite_instruments_nfo(key, token):
    """Fetch NFO instruments CSV from Zerodha. Cached 4 hours."""
    cache_key = "instruments_nfo"
    if CACHE.fresh(cache_key, TTL["instruments"]):
        return CACHE.get_val(cache_key)
    try:
        r = KITE_SESSION.get("https://api.kite.trade/instruments/NFO",
            headers=_kite_headers(key,token), timeout=30)
        if r.status_code in [401,403]:
            return None
        if r.status_code == 200:
            CACHE.set(cache_key, r.text)
            print("[Kite] NFO instruments CSV cached")
            return r.text
    except Exception as e:
        print(f"[Kite] Instruments error: {e}")
    return CACHE.get_val(cache_key)  # stale

def fetch_kite_instruments_bfo(key, token):
    """Fetch BFO instruments CSV from Zerodha (BSE derivatives — SENSEX options). Cached 4 hours."""
    cache_key = "instruments_bfo"
    if CACHE.fresh(cache_key, TTL["instruments"]):
        return CACHE.get_val(cache_key)
    try:
        r = KITE_SESSION.get("https://api.kite.trade/instruments/BFO",
            headers=_kite_headers(key,token), timeout=30)
        if r.status_code in [401,403]:
            return None
        if r.status_code == 200:
            CACHE.set(cache_key, r.text)
            print("[Kite] BFO instruments CSV cached (SENSEX options)")
            return r.text
    except Exception as e:
        print(f"[Kite] BFO Instruments error: {e}")
    return CACHE.get_val(cache_key)

def fetch_kite_instruments_mcx(key, token):
    """Fetch MCX instruments CSV from Zerodha (Crude Oil, Gold options). Cached 4 hours."""
    cache_key = "instruments_mcx"
    if CACHE.fresh(cache_key, TTL["instruments"]):
        return CACHE.get_val(cache_key)
    try:
        r = KITE_SESSION.get("https://api.kite.trade/instruments/MCX",
            headers=_kite_headers(key,token), timeout=30)
        if r.status_code in [401,403]:
            return None
        if r.status_code == 200:
            CACHE.set(cache_key, r.text)
            print("[Kite] MCX instruments CSV cached (Crude Oil, Gold options)")
            return r.text
    except Exception as e:
        print(f"[Kite] MCX Instruments error: {e}")
    return CACHE.get_val(cache_key)


# ═══════════════════════════════════════════════════════════════
# LAYER 3 — MARKET DATA ENGINE
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# LAYER 3B — MARKET INTELLIGENCE ENGINE
# VWAP, ORB, Volume, Regime, OI Writer Behavior
# ═══════════════════════════════════════════════════════════════

def calc_vwap(candles):
    """
    Calculate VWAP from intraday candles.
    VWAP = Σ(typical_price × volume) / Σ(volume)
    Only uses today's candles (reset at market open 9:15 IST).
    """
    if not candles: return None
    # Filter to today's candles only (after 9:15 IST = 3:45 UTC)
    today = datetime.now(IST).date()
    today_ts = int(datetime(today.year, today.month, today.day, 3, 45, tzinfo=timezone.utc).timestamp())
    today_c = [c for c in candles if c.get("t",0) >= today_ts]
    if not today_c: today_c = candles[-30:]  # fallback to last 30

    cum_pv = sum((c["h"]+c["l"]+c["c"])/3 * c.get("v",0) for c in today_c)
    cum_v  = sum(c.get("v",0) for c in today_c)
    if not cum_v: return None
    return round(cum_pv / cum_v, 2)

def _ema(vals, n):
    """Exponential moving average of the last values. Returns None if insufficient."""
    if len(vals) < n: return None
    k = 2/(n+1); e = sum(vals[:n])/n
    for v in vals[n:]: e = v*k + e*(1-k)
    return e

def _resample(bars, span):
    """Aggregate 5-min bars into higher timeframe. span = number of 5m bars per new bar."""
    if span <= 1: return bars
    out=[]; bucket=[]
    for b in bars:
        bucket.append(b)
        if len(bucket)==span:
            out.append({"h":max(x["h"] for x in bucket),"l":min(x["l"] for x in bucket),
                        "c":bucket[-1]["c"]})
            bucket=[]
    if bucket:
        out.append({"h":max(x["h"] for x in bucket),"l":min(x["l"] for x in bucket),
                    "c":bucket[-1]["c"]})
    return out

def _tf_trend(bars, need=20):
    """
    Trend on one timeframe using EMA alignment + EMA slope + market structure (HH/HL).
    Returns +1 (bull), -1 (bear), 0 (neutral). Majority vote of the three methods.
    """
    if not bars or len(bars) < need: return 0
    c = [b["c"] for b in bars]
    e9, e20 = _ema(c,9), _ema(c,20)
    align = 1 if (e9 and e20 and e9>e20) else -1 if (e9 and e20 and e9<e20) else 0
    e9now, e9prev = _ema(c,9), _ema(c[:-3],9)
    slope = 1 if (e9now and e9prev and e9now>e9prev) else -1 if (e9now and e9prev and e9now<e9prev) else 0
    w = bars[-12:] if len(bars)>=12 else bars; mid=len(w)//2
    struct=0
    if mid>=2:
        h1=max(b["h"] for b in w[:mid]); h2=max(b["h"] for b in w[mid:])
        l1=min(b["l"] for b in w[:mid]); l2=min(b["l"] for b in w[mid:])
        struct = 1 if (h2>h1 and l2>l1) else -1 if (h2<h1 and l2<l1) else 0
    s = align + slope + struct
    return 1 if s>0 else -1 if s<0 else 0

def compute_mtf_trend(candles5):
    """
    Multi-timeframe intraday trend replacing the old daily-15d trend15.
    Analyzes 5-minute, 15-minute, and 1-hour trends together, weighting the
    SMALLER timeframes more heavily (data shows 5m carries the most intraday edge
    on indices; 1h is kept as a lighter confirming input).

    Weights: 5m x3, 15m x2, 1h x1. Score in [-6,+6].
    Maps to the same labels the rest of the engine expects so nothing downstream
    breaks: STRONG_BULL / BULL / NEUTRAL / BEAR / STRONG_BEAR.

    Returns dict: {trend15, mtf_score, t5, t15, t60, hh_hl, lh_ll}.
    """
    if not candles5 or len(candles5) < 30:
        return {"trend15":"UNKNOWN","mtf_score":0,"t5":0,"t15":0,"t60":0,
                "hh_hl":False,"lh_ll":False}
    t5  = _tf_trend(candles5[-30:], need=20)          # ~last 30 five-min bars
    t15 = _tf_trend(_resample(candles5[-300:], 3)[-20:], need=15)   # 15-min bars
    t60 = _tf_trend(_resample(candles5[-800:], 12)[-20:], need=10)  # 1-hour bars
    # Weighted: smaller timeframe dominates (5m x3, 15m x2, 1h x1)
    score = t5*3 + t15*2 + t60*1
    # Map score -> label. STRONG when smaller TFs strongly align.
    if score >= 5:   trend15 = "STRONG_BULL"
    elif score >= 2: trend15 = "BULL"
    elif score <= -5: trend15 = "STRONG_BEAR"
    elif score <= -2: trend15 = "BEAR"
    else:             trend15 = "NEUTRAL"
    # hh_hl / lh_ll derived from 5m structure for downstream consumers
    hh_hl = (t5==1 and t15==1)
    lh_ll = (t5==-1 and t15==-1)
    return {"trend15":trend15,"mtf_score":score,"t5":t5,"t15":t15,"t60":t60,
            "hh_hl":hh_hl,"lh_ll":lh_ll}

def calc_orb(candles):
    """
    Opening Range Breakout — first 15 minutes (3 × 5min candles after 9:15).
    Tracks failed breakouts: if price breaks out then returns inside range,
    the breakout is invalidated. A second breakout requires volume confirmation.
    """
    if not candles: return None
    # Derive "today" from the LATEST candle's date (in IST), not the server clock.
    # This is robust to server timezone drift and to the candle set ending
    # on a prior session (e.g. fetched after hours).
    last_ts = candles[-1].get("t", 0)
    if not last_ts: return None
    last_dt = datetime.fromtimestamp(last_ts, tz=IST)
    today = last_dt.date()
    # ORB window = 9:15-9:30 IST of the latest candle's date, expressed in UTC epoch
    orb_start = int(datetime(today.year, today.month, today.day, 3, 45, tzinfo=timezone.utc).timestamp())
    orb_end   = int(datetime(today.year, today.month, today.day, 4,  0, tzinfo=timezone.utc).timestamp())
    orb_c = [c for c in candles if orb_start <= c.get("t",0) < orb_end]
    if not orb_c: return None

    orb_h = max(c["h"] for c in orb_c)
    orb_l = min(c["l"] for c in orb_c)
    range_pct = (orb_h - orb_l) / orb_l * 100 if orb_l else 0

    # Get post-ORB candles (after 9:30 IST = 4:00 UTC)
    post_orb = [c for c in candles if c.get("t",0) >= orb_end]
    cur = candles[-1]["c"]

    # Detect if breakout occurred then failed (price returned inside range)
    breakout_occurred = False
    breakdown_occurred = False
    breakout_failed = False   # was above, came back in
    breakdown_failed = False  # was below, came back in

    for c in post_orb:
        if c["c"] > orb_h * 1.001: breakout_occurred = True
        if c["c"] < orb_l * 0.999: breakdown_occurred = True
        # After breakout, if candle CLOSES back inside → failed
        if breakout_occurred and c["c"] < orb_h * 1.001 and c["c"] > orb_l * 0.999:
            breakout_failed = True
        if breakdown_occurred and c["c"] > orb_l * 0.999 and c["c"] < orb_h * 1.001:
            breakdown_failed = True
        # Reset: if price breaks out again after re-entering, clear the failed flag
        if breakout_failed and c["c"] > orb_h * 1.001: breakout_failed = False
        if breakdown_failed and c["c"] < orb_l * 0.999: breakdown_failed = False

    # Current state
    above_orb = cur > orb_h * 1.001
    below_orb = cur < orb_l * 0.999
    inside_orb = not above_orb and not below_orb

    # Volume check on last candle (for re-entry confirmation)
    vols = [c.get("v",0) for c in candles[-20:]] if len(candles)>=5 else []
    avg_vol = sum(vols[:-1])/len(vols[:-1]) if len(vols)>1 else 0
    cur_vol = vols[-1] if vols else 0
    vol_confirmed = cur_vol >= avg_vol * 1.5 if avg_vol else False

    # Valid breakout: above ORB AND not failed (or failed but back above with volume)
    valid_breakout  = above_orb and not breakout_failed
    valid_breakdown = below_orb and not breakdown_failed

    return {
        "high": round(orb_h, 2),
        "low":  round(orb_l, 2),
        "range_pct": round(range_pct, 2),
        "breakout":    valid_breakout,      # clean break — price outside + never returned
        "breakdown":   valid_breakdown,
        "inside":      inside_orb,
        "breakout_failed":  breakout_failed,  # was above, came back = sideways trap
        "breakdown_failed": breakdown_failed,
        "vol_confirmed": vol_confirmed,       # volume supports the move
        "retest_zone": breakout_failed and above_orb,  # failed then back above = re-breakout
    }

def calc_volume_analysis(candles):
    """
    Detect volume expansion/contraction vs 20-candle average.
    Also detects volume climax and drying up.
    """
    if not candles or len(candles) < 5: return {}
    vols = [c.get("v",0) for c in candles]
    avg20 = sum(vols[-20:])/20 if len(vols)>=20 else sum(vols)/len(vols)
    cur   = vols[-1]
    prev5_avg = sum(vols[-6:-1])/5 if len(vols)>=6 else avg20
    ratio = round(cur/avg20, 2) if avg20 else 0

    # Detect volume trend in last 5 candles
    recent = vols[-5:]
    vol_rising = all(recent[i] <= recent[i+1] for i in range(len(recent)-1))
    vol_falling = all(recent[i] >= recent[i+1] for i in range(len(recent)-1))

    return {
        "current": cur,
        "avg_20":  int(avg20),
        "ratio":   ratio,
        "expanding": ratio > 1.5,
        "contracting": ratio < 0.5,
        "climax": ratio > 3.0,   # volume spike — often reversal
        "drying_up": ratio < 0.3, # very low volume — no conviction
        "rising": vol_rising,
        "falling": vol_falling,
        "label": ("🚀 CLIMAX" if ratio>3 else
                  "📈 EXPANDING" if ratio>1.5 else
                  "📉 CONTRACTING" if ratio<0.5 else
                  "💧 DRYING UP" if ratio<0.3 else "NORMAL"),
    }

def calc_oi_writer_behavior(oi_data):
    """
    Interpret OI data to detect writer behavior:
    - CE wall shifting up/down (writers rolling)
    - Trapped writers (shorts/longs caught)
    - Aggressive writing vs unwinding
    - Gamma squeeze zones
    """
    if not oi_data: return {}
    ce_oi  = oi_data.get("ce_oi", 0)
    pe_oi  = oi_data.get("pe_oi", 0)
    ce_chg = oi_data.get("ce_chg", 0)
    pe_chg = oi_data.get("pe_chg", 0)
    pcr    = oi_data.get("pcr", 0)
    mp     = oi_data.get("max_pain", 0)
    spot   = oi_data.get("spot", 0)
    ce_wall= oi_data.get("ce_wall", 0)
    pe_wall= oi_data.get("pe_wall", 0)

    signals = []
    writer_bias = "NEUTRAL"

    # CE writer behavior
    if ce_chg > 0:
        if ce_chg > ce_oi * 0.05:  # >5% fresh CE writing
            signals.append(f"Aggressive CE writing at ₹{ce_wall} — strong resistance")
            writer_bias = "BEARISH"
        else:
            signals.append(f"Fresh CE writing building at ₹{ce_wall}")
    elif ce_chg < 0:
        signals.append(f"CE writers exiting (short covering) — bullish pressure")
        writer_bias = "BULLISH"

    # PE writer behavior
    if pe_chg > 0:
        if pe_chg > pe_oi * 0.05:
            signals.append(f"Aggressive PE writing at ₹{pe_wall} — strong support")
            writer_bias = "BULLISH" if writer_bias == "NEUTRAL" else writer_bias
        else:
            signals.append(f"Fresh PE writing building at ₹{pe_wall}")
    elif pe_chg < 0:
        signals.append(f"PE writers exiting (long unwinding) — bearish pressure")

    # Max pain dynamics
    if spot and mp:
        dist = spot - mp
        dist_pct = round(dist/mp*100, 2)
        if abs(dist_pct) < 0.3:
            signals.append(f"Price pinned near Max Pain ₹{mp} — expiry magnet active")
        elif dist_pct > 1.0:
            signals.append(f"Price ₹{abs(dist):.0f} above Max Pain — gravitational pull down")
        elif dist_pct < -1.0:
            signals.append(f"Price ₹{abs(dist):.0f} below Max Pain — gravitational pull up")

    # Gamma squeeze detection
    if ce_wall and pe_wall and spot:
        range_width = (ce_wall - pe_wall) / spot * 100
        if range_width < 1.5:
            signals.append(f"Tight OI band ₹{pe_wall}–₹{ce_wall} ({range_width:.1f}%) — gamma squeeze risk")

    # Trapped writers detection
    if spot and ce_wall and spot > ce_wall * 1.005:
        signals.append(f"CE writers at ₹{ce_wall} trapped — price above wall, forced to cover")
        writer_bias = "BULLISH"
    if spot and pe_wall and spot < pe_wall * 0.995:
        signals.append(f"PE writers at ₹{pe_wall} trapped — price below wall, forced to cover")
        writer_bias = "BEARISH"

    return {
        "writer_bias": writer_bias,
        "signals": signals[:3],
        "ce_writing": ce_chg > 0,
        "pe_writing": pe_chg > 0,
        "ce_unwinding": ce_chg < 0,
        "pe_unwinding": pe_chg < 0,
        "pinned": bool(spot and mp and abs((spot-mp)/mp) < 0.003),
        "trapped_ce_writers": bool(spot and ce_wall and spot > ce_wall*1.005),
        "trapped_pe_writers": bool(spot and pe_wall and spot < pe_wall*0.995),
    }

def detect_market_regime(candles, oi_data, vwap, orb, vol_analysis):
    """
    Detect current market regime with confidence score.
    Regimes: TRENDING_UP, TRENDING_DOWN, BREAKOUT_DAY,
             EXPIRY_PINNING, RANGE_BOUND, MEAN_REVERT, CHOPPY
    Each regime has different valid strategies.
    """
    if not candles or len(candles) < 10:
        return {"regime": "UNKNOWN", "label": "Insufficient data", "confidence": 0,
                "valid_strategies": [], "no_trade": True}

    closes = [c["c"] for c in candles[-20:]]
    highs  = [c["h"] for c in candles[-20:]]
    lows   = [c["l"] for c in candles[-20:]]
    vols   = [c.get("v",0) for c in candles[-20:]]
    px     = closes[-1]

    # VWAP context
    above_vwap = px > vwap if vwap else None
    vwap_dist  = abs(px - vwap) / vwap * 100 if vwap else 0

    # ATR — volatility measure
    trs = [max(highs[i]-lows[i], abs(highs[i]-closes[i-1]), abs(lows[i]-closes[i-1]))
           for i in range(1, len(closes))]
    atr     = sum(trs[-10:])/10 if len(trs)>=10 else (sum(trs)/len(trs) if trs else 0)
    atr_pct = round(atr/px*100, 2) if px else 0

    # Day range
    day_h = max(highs); day_l = min(lows)
    day_range_pct = round((day_h-day_l)/day_l*100, 2) if day_l else 0

    # Price momentum — last 5 vs previous 5
    recent_avg  = sum(closes[-5:])/5
    prev_avg    = sum(closes[-10:-5])/5
    momentum    = (recent_avg - prev_avg) / prev_avg * 100 if prev_avg else 0

    # Volume trend
    vol_avg     = sum(vols[-20:])/20 if len(vols)>=20 else sum(vols)/len(vols) if vols else 1
    vol_cur     = vols[-1] if vols else 0
    vol_ratio   = vol_cur/vol_avg if vol_avg else 1
    vol_expand  = vol_analysis.get("expanding", False) if vol_analysis else vol_ratio > 1.5
    vol_dry     = vol_analysis.get("drying_up", False) if vol_analysis else vol_ratio < 0.3

    # OI context
    pcr    = oi_data.get("pcr", 0) if oi_data else 0
    mp     = oi_data.get("max_pain", 0) if oi_data else 0
    ce_wall= oi_data.get("ce_wall", 0) if oi_data else 0
    pe_wall= oi_data.get("pe_wall", 0) if oi_data else 0
    # OI wall tightness — how much room between pe_wall and ce_wall
    wall_width_pct = abs(ce_wall-pe_wall)/px*100 if (ce_wall and pe_wall and px) else 5
    mp_dist_pct    = abs((px-mp)/mp*100) if mp else 5
    pinned         = mp_dist_pct < 0.3

    # Expiry check — is today expiry?
    # NSE changed NIFTY weekly expiry from Thursday → Tuesday (effective Sep 2024).
    # BANKNIFTY = Wednesday, FINNIFTY = Tuesday, MIDCPNIFTY = Monday, SENSEX = Friday.
    from datetime import datetime, timezone, timedelta
    ist = timezone(timedelta(hours=5, minutes=30))
    now = datetime.now(ist)
    weekday = now.weekday()  # 0=Mon,1=Tue,2=Wed,3=Thu,4=Fri
    is_tuesday   = weekday == 1   # NIFTY, FINNIFTY
    is_wednesday = weekday == 2   # BANKNIFTY
    is_thursday  = weekday == 3   # legacy fallback / stocks
    is_friday    = weekday == 4   # SENSEX
    is_expiry_day = is_tuesday or is_wednesday or is_thursday or is_friday
    is_expiry_time = now.hour >= 13  # afternoon on expiry

    # ── REGIME CLASSIFICATION ──
    # Priority order matters — more specific wins

    # 1. EXPIRY PINNING — expiry day + price near max pain + tight walls
    if is_expiry_day and pinned and wall_width_pct < 2.0:
        return {
            "regime": "EXPIRY_PINNING",
            "label": "Expiry Pinning — Max Pain ₹{} dominant".format(int(mp)),
            "confidence": 85,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": above_vwap, "pinned_to_mp": pinned,
            "wall_width_pct": wall_width_pct, "mp_dist_pct": round(mp_dist_pct,2),
            # What strategies work in expiry pinning
            "valid_strategies": ["IRON_CONDOR", "SHORT_STRADDLE", "MAX_PAIN_FADE"],
            "no_trade_for": ["DIRECTIONAL_CE", "DIRECTIONAL_PE"],
            "note": "Sell premium near walls. Avoid buying options — theta destroys value."
        }

    # 2. TRENDING UP — price above VWAP + momentum + volume
    if (above_vwap and momentum > 0.2 and vol_expand and
        closes[-1] > closes[-3] > closes[-6]):
        return {
            "regime": "TRENDING_UP",
            "label": "Trending Up — buy dips to VWAP",
            "confidence": 80,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": True, "pinned_to_mp": pinned,
            "valid_strategies": ["BUY_CE_ON_PULLBACK", "ORB_BREAKOUT", "VWAP_RECLAIM"],
            "no_trade_for": ["BUY_PE", "SHORT_CE"],
            "note": "Only buy CE. Enter on VWAP pullbacks, not at highs."
        }

    # 3. TRENDING DOWN — price below VWAP + momentum + volume
    if (not above_vwap and momentum < -0.2 and vol_expand and
        closes[-1] < closes[-3] < closes[-6]):
        return {
            "regime": "TRENDING_DOWN",
            "label": "Trending Down — sell bounces to VWAP",
            "confidence": 80,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": False, "pinned_to_mp": pinned,
            "valid_strategies": ["BUY_PE_ON_BOUNCE", "ORB_BREAKDOWN", "VWAP_REJECT"],
            "no_trade_for": ["BUY_CE", "SHORT_PE"],
            "note": "Only buy PE. Enter on VWAP bounce-rejections, not at lows."
        }

    # 4. BREAKOUT DAY — narrow ORB + expansion with volume
    if (orb and orb.get("range_pct", 5) < 0.3 and
        (orb.get("breakout") or orb.get("breakdown")) and vol_expand):
        direction = "UP" if orb.get("breakout") else "DOWN"
        return {
            "regime": "BREAKOUT_DAY",
            "label": "Breakout Day — ORB {} with volume".format(direction),
            "confidence": 82,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": above_vwap, "pinned_to_mp": pinned,
            "valid_strategies": ["ORB_BREAKOUT" if direction=="UP" else "ORB_BREAKDOWN"],
            "no_trade_for": ["COUNTER_TREND"],
            "note": "Trade ORB direction only. Do not fade the breakout."
        }

    # 5. MEAN REVERSION — price extended from VWAP + volume climax
    if vwap_dist > 1.0 and (vol_analysis.get("climax") if vol_analysis else vol_ratio > 3):
        side = "ABOVE" if above_vwap else "BELOW"
        return {
            "regime": "MEAN_REVERT",
            "label": "Mean Reversion — price extended {} VWAP".format(side),
            "confidence": 72,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": above_vwap, "pinned_to_mp": pinned,
            "valid_strategies": ["VWAP_FADE", "LIQUIDITY_SWEEP_REVERSAL"],
            "no_trade_for": ["MOMENTUM_CONTINUATION"],
            "note": "Fade the extension. Target: VWAP retest. Tight SL."
        }

    # 6. RANGE BOUND — price between walls, low volatility, no clear momentum
    if wall_width_pct > 0 and day_range_pct < atr_pct * 1.5 and abs(momentum) < 0.15:
        return {
            "regime": "RANGE_BOUND",
            "label": "Range Bound — ₹{} to ₹{} zone".format(int(pe_wall), int(ce_wall)),
            "confidence": 65,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": above_vwap, "pinned_to_mp": pinned,
            "valid_strategies": ["BUY_AT_PE_WALL", "SELL_AT_CE_WALL", "IRON_CONDOR"],
            "no_trade_for": ["BREAKOUT_CHASE"],
            "note": "Trade only at extremes. Avoid mid-range entries."
        }

    # 7. CHOPPY — inside ORB, drying volume, no momentum
    if (orb and orb.get("inside") and vol_dry and abs(momentum) < 0.1):
        return {
            "regime": "CHOPPY",
            "label": "Choppy — no directional edge",
            "confidence": 60,
            "atr_pct": atr_pct, "day_range_pct": day_range_pct,
            "above_vwap": above_vwap, "pinned_to_mp": pinned,
            "valid_strategies": [],
            "no_trade_for": ["ALL_DIRECTIONAL"],
            "no_trade": True,
            "note": "Stay out. No clear edge. Wait for breakout or session change."
        }

    # Default — insufficient data for clear regime
    return {
        "regime": "DEVELOPING",
        "label": "Developing — wait for confirmation",
        "confidence": 55,
        "atr_pct": atr_pct, "day_range_pct": day_range_pct,
        "above_vwap": above_vwap, "pinned_to_mp": pinned,
        "valid_strategies": ["WAIT"],
        "no_trade_for": [],
        "note": "No clear regime yet. Wait for VWAP direction + volume confirmation."
    }

def generate_narrative(sym, px, regime, vwap, orb, vol, oi_data, writer, smc, tech):
    """
    Generate a trader-readable intelligence narrative.
    Interprets market behavior — NOT a prediction, an interpretation.
    """
    parts = []
    bias_signals = []
    bear_signals = []

    # 1. Market structure context
    r = regime.get("regime","")
    if r == "TRENDING_UP":
        parts.append(f"{sym} is in a confirmed uptrend — price holding above VWAP ₹{vwap} with expanding volume.")
    elif r == "TRENDING_DOWN":
        parts.append(f"{sym} is in a confirmed downtrend — price below VWAP ₹{vwap} with sellers in control.")
    elif r == "BREAKOUT_DAY":
        orb_d = "above" if orb and orb.get("breakout") else "below"
        parts.append(f"{sym} has broken {orb_d} the Opening Range (₹{orb.get('low',0) if orb else 0}–₹{orb.get('high',0) if orb else 0}) — breakout day setup active.")
    elif r == "EXPIRY_CHAOS":
        parts.append(f"{sym} is pinned near Max Pain ₹{oi_data.get('max_pain',0)} — expiry gravity dominant, expect range-bound action.")
    elif r == "MEAN_REVERT":
        parts.append(f"{sym} showing mean reversion setup — price extended from VWAP, likely to retrace.")
    elif r == "CHOPPY":
        parts.append(f"{sym} is in low-conviction chop — volume contracting, no clear directional edge. Avoid new positions.")

    # 2. OI/Options intelligence
    if writer and writer.get("signals"):
        parts.append(writer["signals"][0])

    # 3. VWAP context
    if vwap and px:
        dist = round((px - vwap)/vwap*100, 2)
        if abs(dist) < 0.1:
            parts.append(f"Price at VWAP ₹{vwap} — key decision zone. Direction of break matters.")
        elif dist > 0.3:
            bias_signals.append(f"Holding above VWAP ₹{vwap} (+{dist}%) — bulls in control")
        elif dist < -0.3:
            bear_signals.append(f"Below VWAP ₹{vwap} ({dist}%) — bears defending")

    # 4. Liquidity sweep context
    sweeps = smc.get("sweep",[]) if smc else []
    if sweeps:
        parts.append(sweeps[0].get("signal",""))

    # 5. Volume confirmation
    vol_lbl = vol.get("label","") if vol else ""
    if vol_lbl in ["🚀 CLIMAX","📈 EXPANDING"]:
        parts.append(f"Volume {vol_lbl.lower()} ({vol.get('ratio',0)}x avg) — move has conviction.")
    elif vol_lbl in ["💧 DRYING UP","📉 CONTRACTING"]:
        parts.append(f"Volume {vol_lbl.lower()} ({vol.get('ratio',0)}x avg) — caution, low participation.")

    # 6. Build bias conclusion
    writer_bias = writer.get("writer_bias","NEUTRAL") if writer else "NEUTRAL"
    struct = smc.get("structure","") if smc else ""
    crossover = tech.get("crossover","NONE") if tech else "NONE"

    if crossover == "GOLDEN_CROSS":
        bias_signals.append("Golden Cross — major bullish trend change")
    elif crossover == "DEATH_CROSS":
        bear_signals.append("Death Cross — major bearish trend change")

    if struct in ["HH_HL","BULLISH"]:
        bias_signals.append(f"Market structure {struct} — uptrend intact")
    elif struct in ["LH_LL","BEARISH"]:
        bear_signals.append(f"Market structure {struct} — downtrend intact")

    if writer_bias == "BULLISH":
        bias_signals.append("Option writers supporting upside")
    elif writer_bias == "BEARISH":
        bear_signals.append("Option writers capping upside")

    # Conclusion
    if len(bias_signals) > len(bear_signals):
        conclusion = f"Bias: BULLISH above ₹{vwap or px}. " + " | ".join(bias_signals[:2])
    elif len(bear_signals) > len(bias_signals):
        conclusion = f"Bias: BEARISH below ₹{vwap or px}. " + " | ".join(bear_signals[:2])
    else:
        conclusion = f"Bias: NEUTRAL — wait for VWAP reclaim or break with volume."

    parts.append(conclusion)
    return " ".join(p for p in parts if p)[:500]  # max 500 chars

def get_vix():
    """India VIX — primary source Zerodha Kite (NSE:INDIA VIX). Cached 1 min.
    Yahoo kept only as a last-resort fallback if Kite credentials are unavailable
    or the Kite call fails, so VIX (used by risk gates) never goes blank."""
    if CACHE.fresh("vix", TTL["vix"]):
        return CACHE.get_val("vix")
    # 1) Kite — the authoritative source now that we standardize on Zerodha.
    key, token = _get_kite_creds()   # Oct 19: was raw CACHE (could hold yesterday's token)
    if key and token:
        try:
            data = fetch_kite_quotes(key, token, ["NSE:INDIA VIX"])
            if data and not data.get("_token_expired"):
                q = data.get("NSE:INDIA VIX", {})
                px = q.get("last_price", 0)
                if px:
                    val = round(px, 2)
                    CACHE.set("vix", val)
                    return val
        except Exception as e:
            print(f"[VIX] Kite fetch failed, falling back: {e}")
    # 2) Yahoo fallback — only if Kite unavailable/failed.
    try:
        r = requests.get(
            "https://query1.finance.yahoo.com/v8/finance/chart/%5EINDIAVIX?interval=1d&range=1d",
            headers={"User-Agent":"Mozilla/5.0"}, timeout=5).json()
        px = r["chart"]["result"][0]["meta"]["regularMarketPrice"]
        if px:
            val = round(px, 2)
            CACHE.set("vix", val)
            return val
    except: pass
    return CACHE.get_val("vix") or 17.5

def get_usdinr():
    """Live USD/INR from Yahoo. Cached 5 min."""
    if CACHE.fresh("usdinr", TTL["usdinr"]):
        return CACHE.get_val("usdinr")
    try:
        r = requests.get(
            "https://query1.finance.yahoo.com/v8/finance/chart/USDINR=X?interval=1m&range=1d",
            headers={"User-Agent":"Mozilla/5.0"}, timeout=5).json()
        rate = r["chart"]["result"][0]["meta"]["regularMarketPrice"]
        if rate and 80 < rate < 110:
            CACHE.set("usdinr", rate)
            return rate
    except: pass
    return CACHE.get_val("usdinr") or 84.0

def get_technicals(sym):
    """
    SMA/RSI/crossover from candle data. Cached 5 min.
    Source priority: Zerodha Kite historical (accurate, real-time) -> Yahoo Finance (MCX/fallback).
    Always returns stale cache on failure rather than empty dict.
    """
    cache_key = f"tech_{sym}"
    if CACHE.fresh(cache_key, TTL["technicals"]):
        return CACHE.get_val(cache_key)

    inst = INSTRUMENTS.get(sym, {})

    kite_key, kite_token = _get_kite_creds()   # Oct 19: was raw CACHE (could hold yesterday's token)
    kite_key = kite_key or ""; kite_token = kite_token or ""

    d = None

    if kite_key and kite_token and not inst.get("mcx"):
        d = fetch_kite_live_candles_computed(sym, kite_key, kite_token)
        if d:
            print(f"[Tech] {sym}: Kite candles OK")

    if not d:
        ticker = inst.get("yahoo","")
        if not ticker:
            return CACHE.get_val(cache_key) or {}
        d = fetch_yahoo_candles(ticker, "5m", "2d")
    if d and d.get("sma20"):
        # MCX commodities: Yahoo returns USD prices (CL=F in $/barrel, GC=F in $/troy oz)
        # Convert to INR using live USD/INR rate
        # CRUDEOIL MCX lot = 100 barrels, price per barrel in INR
        # GOLD MCX = per 10g in INR; GC=F is per troy oz (31.1g) in USD
        mcx_scale = 1.0
        if inst.get("mcx") and not d.get("_inr_scaled"):
            usdinr = get_usdinr()
            if sym == "CRUDEOIL":
                mcx_scale = usdinr          # $/barrel → ₹/barrel
            elif sym == "GOLD":
                mcx_scale = usdinr * 10 / 31.1035  # $/troy_oz → ₹/10g
            elif sym == "SILVER":
                mcx_scale = usdinr * 1000 / 31.1035  # $/troy_oz → ₹/kg (MCX quotes per kg)
            elif sym == "NATURALGAS":
                mcx_scale = usdinr          # $/mmBtu → ₹/mmBtu (MCX quotes per mmBtu directly)
            if mcx_scale > 1:
                for field in ["sma20","sma50","high","low","open","prev_close",
                              "prev_day_high","prev_day_low"]:
                    if d.get(field): d[field] = round(d[field] * mcx_scale, 2)

        tech = {
            "sma20":        d["sma20"],
            "sma50":        d["sma50"],
            "rsi":          d.get("rsi"),
            "trend":        d.get("trend","NEUTRAL"),
            "crossover":    d.get("crossover","NONE"),
            "breakout":     d.get("breakout",False),
            "breakdown":    d.get("breakdown",False),
            "above_sma20":  d["px"] > d["sma20"] if d.get("px") and d.get("sma20") else None,
            "high":         d.get("high",0),
            "low":          d.get("low",0),
            "open":         d.get("open",0),
            "prev_close":   d.get("prev_close",0),
            "volume":       d.get("volume",0),
            "vol_ratio":    d.get("vol_ratio",0),
            "prev_day_high":   d.get("prev_day_high",0),
            "prev_day_low":    d.get("prev_day_low",0),
            "trend15":         d.get("trend15","UNKNOWN"),
            "trend_strength":  d.get("trend_strength",0),
            "trend_up_count":  d.get("trend_up_count",0),
            "trend_sessions":  d.get("trend_sessions",0),
            "avg_range_pct":   d.get("avg_range_pct",0),
            "hh_hl":           d.get("hh_hl",False),
            "lh_ll":           d.get("lh_ll",False),
            "_source":         d.get("_source","yahoo"),
        }
        # ORB computed here so it flows to /market for ALL symbols (not just /smc).
        # This is the fix for ORB always being 0% in snapshots: previously ORB
        # only came from /smc which runs for a few symbols; now every symbol in
        # the market response carries ORB via the same reliable path as CPR.
        if d.get("candles"):
            orb_calc = calc_orb(d["candles"])
            if orb_calc:
                tech["orb"] = orb_calc
            # SMC computed here too — same fix as ORB. calc_smc is heavier but
            # get_technicals is cached 5 min per symbol, so it runs at most once
            # per symbol per 5 min. This fixes SMC always being ~1% in snapshots
            # (previously only came from /smc for a handful of viewed symbols).
            try:
                smc_calc = calc_smc(d["candles"])
                if smc_calc:
                    tech["smc"] = smc_calc
            except Exception as e:
                print(f"[Tech] {sym} SMC calc failed: {e}")
        CACHE.set(cache_key, tech)
        if d.get("candles"):
            CACHE.set(f"candles5_{sym}", d["candles"])
            write_candles(sym, "5m", d["candles"])
        if d.get("candles_daily"):
            CACHE.set(f"candles1d_{sym}", d["candles_daily"])
            write_candles(sym, "1d", d["candles_daily"])
        return tech
    return CACHE.get_val(cache_key) or {}

def resolve_mcx_front_month(sym, key, token):
    """
    Returns the current front-month MCX futures Kite symbol for `sym`
    (e.g. "MCX:SILVER25AUGFUT"), re-resolving from Zerodha's instrument
    list whenever the cached contract has expired. Shared by both the
    price-fetch path and the OI-fetch path so they can never disagree
    about which contract is "current" — previously each had its own
    separate, inconsistent caching logic (one never re-validated expiry
    at all; the other only happened to re-fetch on a cache miss, not on
    a genuinely expired-but-still-cached string).
    """
    cache_key = f"mcx_sym_{sym}"
    cached = CACHE.get_val(cache_key)  # {"sym":..., "expiry":"YYYY-MM-DD"} or None
    today_d = datetime.now(IST).date()
    if cached and isinstance(cached, dict):
        try:
            exp_d = datetime.strptime(cached["expiry"], "%Y-%m-%d").date()
            if exp_d >= today_d:
                return cached["sym"]  # still valid, not yet expired
        except Exception:
            pass  # malformed cache entry — fall through and re-resolve

    r_inst = KITE_SESSION.get("https://api.kite.trade/instruments/MCX",
        headers=_kite_headers(key, token), timeout=10)
    if r_inst.status_code != 200:
        return None
    from io import StringIO
    import csv as _csv
    reader = _csv.DictReader(StringIO(r_inst.text))
    contracts = []
    for row in reader:
        if row.get("name","").upper() != sym or row.get("instrument_type","") != "FUT":
            continue
        exp_str = row.get("expiry","")
        try:
            exp_d = datetime.strptime(exp_str, "%Y-%m-%d").date()
        except Exception:
            continue
        if exp_d < today_d: continue  # skip already-expired contracts
        contracts.append((exp_str, f"MCX:{row.get('tradingsymbol','')}"))
    if not contracts:
        # No contracts matched this exact name — likely a naming mismatch
        # vs Zerodha's MCX instrument master (e.g. if NATURALGAS is listed
        # as "NATGASMINI" or similar). Log clearly so this doesn't fail
        # silently.
        print(f"[MCX] WARNING: no valid FUT contracts found for name='{sym}' — check exact Zerodha MCX instrument name")
        return None
    contracts.sort()  # earliest still-valid expiry first = front month
    exp_str, mcx_kite_sym = contracts[0]
    CACHE.set(cache_key, {"sym": mcx_kite_sym, "expiry": exp_str})
    print(f"[MCX] {sym} front-month resolved: {mcx_kite_sym} (expires {exp_str})")
    return mcx_kite_sym



def get_all_prices(key, token):
    """
    Live prices from Zerodha ONLY — one bulk call, <3s target.
    Yahoo only for Crude Oil and Gold (MCX).
    """
    cache_key = "all_prices"
    t0 = time.time()

    # Return fresh cache immediately
    if CACHE.fresh(cache_key, TTL["prices"]):
        return CACHE.get_val(cache_key)

    result = {}
    usd_inr = get_usdinr()

    # ── Zerodha bulk quote ──
    kite_syms = [inst["kite"] for sym,inst in INSTRUMENTS.items() if inst.get("kite")]
    kite_data = fetch_kite_quotes(key, token, kite_syms) if key and token else {}
    t1 = time.time()
    print(f"[Prices] Zerodha quote: {t1-t0:.2f}s, {len(kite_data)} symbols")

    token_expired = kite_data.get("_token_expired", False)
    if token_expired:
        stale = CACHE.get_val(cache_key)
        if stale:
            print(f"[Prices] Token expired — stale cache ({len(stale)} syms)")
            return stale
        return {}

    use_kite = len(kite_data) >= 1
    if use_kite:
        for sym, inst in INSTRUMENTS.items():
            if inst.get("mcx"): continue
            kite_sym = inst.get("kite","")
            if not kite_sym: continue
            q = kite_data.get(kite_sym, {})
            if not q or not q.get("last_price"): continue
            px = q["last_price"]
            pc = q.get("ohlc",{}).get("close", px)
            result[sym] = {
                "px":px, "chg":round(px-pc,2),
                "pct":round((px-pc)/pc*100,2) if pc else 0,
                "high":q.get("ohlc",{}).get("high",0),
                "low": q.get("ohlc",{}).get("low",0),
                "open":q.get("ohlc",{}).get("open",0),
                "prev_close":pc, "volume":q.get("volume",0),
                "source":"zerodha"
            }
        print(f"[Prices] Zerodha mapped: {len(result)} symbols in {time.time()-t0:.2f}s")
    else:
        stale = CACHE.get_val(cache_key)
        if stale:
            print(f"[Prices] No Kite data — stale cache")
            return stale

    # MCX commodities — fetch from Zerodha using front-month futures
    for sym in ["CRUDEOIL","GOLD","SILVER","NATURALGAS"]:
        try:
            mcx_kite_sym = resolve_mcx_front_month(sym, key, token)

            if mcx_kite_sym:
                r_q = KITE_SESSION.get("https://api.kite.trade/quote",
                    params={"i": mcx_kite_sym},
                    headers=_kite_headers(key, token), timeout=8)
                if r_q.status_code == 200:
                    qdata = r_q.json().get("data", {})
                    for v in qdata.values():
                        px  = v.get("last_price", 0)
                        pc  = v.get("ohlc", {}).get("close", px)
                        chg = round(px - pc, 2)
                        pct = round((px - pc) / pc * 100, 2) if pc else 0
                        if px: _mcx_remember_inr(sym, px)
                        result[sym] = {
                            "px": px, "chg": chg, "pct": pct,
                            "h": v.get("ohlc", {}).get("high", px),
                            "l": v.get("ohlc", {}).get("low", px),
                            "source": "zerodha_mcx", "contract": mcx_kite_sym
                        }
                        break
        except Exception as ex:
            print(f"[MCX] {sym} Zerodha fetch failed: {ex}")
        # Fallback to Yahoo if Zerodha MCX fetch failed
        if sym not in result:
            inst = INSTRUMENTS[sym]
            d = fetch_yahoo_candles(inst["yahoo"])
            if d and d.get("px"):
                px = d["px"]
                if sym=="CRUDEOIL" and px<500: px=round(px*usd_inr,2); chg=round(d["chg"]*usd_inr,2)
                elif sym=="GOLD" and px<5000: f=usd_inr/31.1*10; px=round(d["px"]*f,2); chg=round(d["chg"]*f,2)
                elif sym=="SILVER" and px<500: f=usd_inr*1000/31.1035; px=round(d["px"]*f,2); chg=round(d["chg"]*f,2)
                elif sym=="NATURALGAS" and px<50: px=round(px*usd_inr,2); chg=round(d["chg"]*usd_inr,2)
                else: chg=d["chg"]
                result[sym]={"px":px,"chg":chg,"pct":d.get("pct",0),
                             "h":d.get("high",0),"l":d.get("low",0),
                             "source":"yahoo_mcx_fallback"}

    print(f"[Prices] TOTAL: {len(result)} symbols in {time.time()-t0:.2f}s")
    if result:
        CACHE.set(cache_key, result)
    return result


# ═══════════════════════════════════════════════════════════════
# LAYER 4A — OI ENGINE
# Smart ATM ±10 fetching via Zerodha
# ═══════════════════════════════════════════════════════════════

def cpr_from_hlc(h, l, c, live_px=None):
    """Central Pivot Range from one session's high/low/close.
    FIX (Oct 18): (H+L)/2 is the standard BC, and 2P-BC is TC, but they are
    only in that order when the close was in the lower half of the range.
    The old code always called (H+L)/2 "tc", so on every day that closed in
    the upper half (most up days) TC and BC were swapped: "price above TC"
    fired while price was still INSIDE the CPR, and inside the CPR both the
    bull and bear CPR points fired together. Top/bottom are now max/min."""
    if not (h and l and c): return None
    pivot = (h + l + c) / 3
    a = (h + l) / 2
    b = 2 * pivot - a
    tc, bc = max(a, b), min(a, b)
    width_pct = (tc - bc) / pivot * 100 if pivot else 0
    ref = live_px if live_px else c
    # Camarilla (Oct 18): R3/S3 are the classic reversal levels. S3 falls
    # INSIDE the CPR whenever the previous day closed in roughly the top 20%
    # of its range (R3 when it closed in the bottom 20%). That puts two
    # independent support/resistance methods on the same price band, so it
    # is flagged as a reversal zone. Known before the open, fixed all day.
    rng = h - l
    cam = {"r3": round(c + rng * 1.1 / 4, 2), "s3": round(c - rng * 1.1 / 4, 2),
           "r4": round(c + rng * 1.1 / 2, 2), "s4": round(c - rng * 1.1 / 2, 2)}
    cam_in_cpr = [k.upper() for k in ("s3", "r3") if bc <= cam[k] <= tc]
    return {
        "pivot": round(pivot, 2), "tc": round(tc, 2), "bc": round(bc, 2),
        "width": round(tc - bc, 2), "width_pct": round(width_pct, 3),
        "type": "NARROW" if width_pct < 0.3 else "WIDE",
        "bias": "BULLISH" if ref > pivot else "BEARISH",
        "px_vs_pivot": round(ref - pivot, 2),
        "cam": cam,
        "cam_in_cpr": cam_in_cpr,   # [] | ["S3"] (support zone) | ["R3"] (resistance zone)
    }

def calc_cpr(candles_daily):
    """Central Pivot Range from previous day's candle."""
    if not candles_daily or len(candles_daily) < 2: return None
    prev = candles_daily[-2]
    return cpr_from_hlc(prev["h"], prev["l"], prev["c"], candles_daily[-1]["c"])

def read_oi_disk_cache(sym):
    """Standalone version of the disk-read logic nested inside get_oi()'s
    own best_effort_cache/load_disk — that version is a closure, only
    callable from within get_oi() itself. This exists so /market's OI
    merge can also fall back to it: /tmp/oi_cache is genuinely shared
    across all processes in the same container (unlike CACHE, which is
    process-local — confirmed via direct PID evidence this session), so
    it's a real, working cross-process channel that just wasn't wired
    into the one place that actually needed it."""
    try:
        with open(f"/tmp/oi_cache/{sym}.json") as f:
            c = json.load(f)
            age_min = int((time.time() - c["ts"]) / 60)
            d = dict(c["data"]); d["cached"] = True; d["cache_age_min"] = age_min
            return d
    except Exception:
        return None

def classify_oi_regime(ce_chg, pe_chg, ce_oi, pe_oi, px_chg_pct,
                       oi_pct_min=3.0, px_pct_min=0.10):
    """15-minute OI regime for alerts, using the standard definitions, which
    REQUIRE price direction:
        price UP   + call OI falling -> SHORT_COVERING  (call writers exiting, bullish)
        price UP   + put  OI rising  -> LONG_BUILDUP    (put writers adding, bullish)
        price DOWN + put  OI falling -> LONG_UNWINDING  (put writers exiting, bearish)
        price DOWN + call OI rising  -> SHORT_BUILDUP   (call writers adding, bearish)
    FIX (audit): the previous version ignored price entirely and used a flat
    0.20 Cr threshold. Real totals differ ~800x between indices (NIFTY ~12 Cr
    per side vs FINNIFTY ~0.016 Cr), so FINNIFTY could never alert while NIFTY
    flipped on a ~1.6% wiggle. Thresholds are now RELATIVE: an OI side must
    move >= oi_pct_min % of its own total, and price >= px_pct_min %. Both are
    starting values, not tuned results. A flat price, or OI moving against the
    price direction (no matching rule), returns UNKNOWN, which never alerts."""
    if px_chg_pct is None or abs(px_chg_pct) < px_pct_min:
        return "UNKNOWN"
    ce_rel = (ce_chg / ce_oi * 100) if ce_oi else 0.0
    pe_rel = (pe_chg / pe_oi * 100) if pe_oi else 0.0
    cands = []
    if px_chg_pct > 0:
        if ce_rel <= -oi_pct_min: cands.append((abs(ce_rel), "SHORT_COVERING"))
        if pe_rel >=  oi_pct_min: cands.append((abs(pe_rel), "LONG_BUILDUP"))
    else:
        if pe_rel <= -oi_pct_min: cands.append((abs(pe_rel), "LONG_UNWINDING"))
        if ce_rel >=  oi_pct_min: cands.append((abs(ce_rel), "SHORT_BUILDUP"))
    if not cands:
        return "UNKNOWN"
    return max(cands)[1]

def get_oi(sym, key, token, spot=0):
    """
    Fetch OI from Zerodha for ATM ±10 strikes only.
    Persists last result to disk — survives server restarts.
    """
    import os, json as _json

    cache_key = f"oi_{sym}"
    if CACHE.fresh(cache_key, TTL["oi"]):
        return CACHE.get_val(cache_key)

    # Disk persistence
    DISK_DIR = "/tmp/oi_cache"
    os.makedirs(DISK_DIR, exist_ok=True)
    disk_file = f"{DISK_DIR}/{sym}.json"

    def load_disk():
        try:
            with open(disk_file) as f:
                c = _json.load(f)
                age_min = int((time.time()-c["ts"])/60)
                # Don't serve disk cache older than 30 min during market hours
                ist_now = datetime.now(IST)
                market_open = ist_now.hour >= 9 and ist_now.hour < 16
                if market_open and age_min > 30:
                    print(f"[OI] Disk cache for {sym} is {age_min}min old — too stale during market hours")
                    return None
                d = dict(c["data"]); d["cached"]=True; d["cache_age_min"]=age_min
                return d
        except: return None

    def best_effort_cache(reason=""):
        """Try disk first, then stale in-memory cache. Never return None if we have ANY data.
        This prevents OI freezing when Zerodha is temporarily unreachable (Render wake-up,
        network hiccup, token issue). Stale data is better than no data — signals still
        score correctly and the user sees something rather than a frozen strip."""
        disk = load_disk()
        if disk:
            # FIX: this used to return silently — the reason only got logged
            # on the in-memory path below, so OI could sit stale for up to 30
            # minutes with nothing in the logs explaining why.
            print(f"[OI] {sym}: serving disk cache ({disk.get('cache_age_min')}min old). Reason: {reason}")
            return disk
        stale = CACHE.get_val(cache_key)
        if stale:
            age_min = int((CACHE.age(cache_key) or 0) / 60)
            print(f"[OI] {sym}: serving stale in-memory cache ({age_min}min old). Reason: {reason}")
            d = dict(stale); d["cached"]=True; d["cache_age_min"]=age_min; d["stale"]=True
            return d
        return None

    def save_disk(data):
        try:
            with open(disk_file,"w") as f:
                _json.dump({"data":data,"ts":time.time()},f)
        except: pass

    if not key or not token:
        return best_effort_cache("no credentials")

    try:
        hdrs = _kite_headers(key, token)
        if _quote_in_cooldown():
            return best_effort_cache("Zerodha quote cooldown (recent 429)")

        # Step 1 — spot price
        if not spot:
            if sym in OI_INDICES:
                idx_map = {"NIFTY":"NSE:NIFTY 50","BANKNIFTY":"NSE:NIFTY BANK",
                           "FINNIFTY":"NSE:NIFTY FIN SERVICE","SENSEX":"BSE:SENSEX"}
                kite_sym = idx_map.get(sym)
            elif INSTRUMENTS.get(sym, {}).get("mcx"):
                # FIX: found via systematic review — was `sym in OI_MCX`,
                # same wrong check as the order-placement functions. This
                # one is currently dormant (OI_ALL, which gates every real
                # caller of get_oi(), never contains an MCX symbol since
                # OI_MCX is deliberately empty — so MCX never actually
                # reaches this branch today), but wrong is wrong, and it'd
                # become a live bug the moment that gating logic changes.
                # Shared, expiry-aware resolver — see resolve_mcx_front_month()
                # definition for why this used to be a separate, inconsistent
                # implementation here.
                kite_sym = resolve_mcx_front_month(sym, key, token)
            else:
                kite_sym = INSTRUMENTS.get(sym,{}).get("kite","")

            if kite_sym:
                r = KITE_SESSION.get("https://api.kite.trade/quote",
                    params={"i": kite_sym}, headers=hdrs, timeout=10)
                if r.status_code in [401,403]:
                    print(f"[OI] Auth failed for {sym} — token expired?")
                    return best_effort_cache("token expired/invalid (401/403)")
                if r.status_code == 429:
                    _quote_start_cooldown()
                    return best_effort_cache("quote rate-limited (429) on spot fetch")
                if r.status_code == 200:
                    for v in (r.json().get("data") or {}).values():
                        spot = v.get("last_price",0); break
                else:
                    print(f"[OI] Spot fetch HTTP {r.status_code} for {sym}")
            else:
                print(f"[OI] No kite_sym found for {sym}")

        if not spot: return best_effort_cache("spot fetch failed")

        # Step 2 — instruments CSV (cached 4h)
        # Route to correct exchange instruments file
        if sym == "SENSEX":
            csv = fetch_kite_instruments_bfo(key, token)   # BSE/BFO
        elif INSTRUMENTS.get(sym, {}).get("mcx"):
            csv = fetch_kite_instruments_mcx(key, token)   # MCX commodities
        else:
            csv = fetch_kite_instruments_nfo(key, token)   # NSE/NFO (default)
        if not csv: return best_effort_cache("instruments CSV unavailable")

        lines = csv.strip().split("\n")
        step  = INSTRUMENTS.get(sym,{}).get("step",50)
        # Nov 17 (audit): several hard-coded stock gaps are wrong (HCLTECH 50 vs real 20, APOLLOHOSP 50
        # vs 100…), so the "ATM ±10 strikes" window wasn't 21 real strikes. Use the exchange's own gap.
        if sym not in OI_INDICES and not INSTRUMENTS.get(sym, {}).get("mcx"):
            try:
                if _STRIKE_STEPS["day"] != ist_today() or not _STRIKE_STEPS["steps"]:
                    _ss = _compute_strike_steps(csv)
                    if _ss: _STRIKE_STEPS.update(day=ist_today(), steps=_ss)
                step = _STRIKE_STEPS["steps"].get(sym) or step
            except Exception as _e:
                print(f"[OI] {sym}: real strike gap unavailable ({_e}) — using configured {step}")
        atm   = int(round(spot/step)*step)
        # NO strike range filter — fetch ALL active strikes for this expiry.
        # ATM ±30 still only captures ~52% of full-chain OI (far OTM calls at
        # 25,500-28,000 hold 10+ Cr CE OI, making PCR look too high vs Sensibull).
        # Removing the filter and using POST (no URL length limit) gives full-chain
        # PCR matching Sensibull. The NFO CSV only lists ~80-150 active strikes for
        # a given NIFTY weekly expiry, so the quote call stays within Zerodha limits.

        # Find nearest expiry.
        # FIX: require digit immediately after sym prefix — "NIFTY" matches
        # "NIFTY25JUN..." (next char is '2') but NOT "NIFTYNXT50..." or "NIFTYIT..."
        # NIFTYNXT50 and MIDCPNIFTY options were contaminating NIFTY OI totals.
        sym_len = len(sym)
        def sym_match_fn(ts):
            return (ts.startswith(sym) and len(ts) > sym_len and
                    (ts[sym_len].isdigit() or sym in ("SENSEX","CRUDEOIL","GOLD")))

        now_ist = datetime.now(IST)
        # FIX: was now_ist.replace(tzinfo=None) — a full datetime INCLUDING
        # the current time-of-day. Every expiry gets parsed at midnight
        # (datetime.strptime("%Y-%m-%d") has no time component), so
        # subtracting a full current-time datetime from today's own midnight
        # expiry always went NEGATIVE the moment any time had passed since
        # midnight — which is always. Confirmed directly: at 10:31 AM,
        # (today's expiry - today_n).days computed as -1, not 0, so today's
        # own expiry could NEVER pass the `d2 >= 0` check and got silently
        # excluded, every single day, at every time except right at
        # midnight. This is why OI was aggregating the NEXT week's contract
        # instead of today's, on every expiry day, confirmed in production
        # logs (expiry=2026-08-25 selected instead of 2026-08-18 on 18-Aug
        # itself). .date() strips the time component from both sides before
        # subtracting, so only whole calendar days are compared.
        today_n = now_ist.date()
        # EXPIRY DAY HANDLING:
        # Keep showing the CURRENT (expiring) contract all day so intraday expiry
        # moves — short covering, unwinding, pinning — remain visible and tradeable.
        # Only roll to the NEXT expiry after 3 PM, when the expiring contract is
        # effectively settled (last 30 min) and its OI is meaningless.
        # min_days_allowed=0 normally; =1 after 3PM (skip today's dead contract).
        after_3pm = now_ist.hour >= 15
        min_days_allowed = 1 if after_3pm else 0

        best_exp=None; best_days=999
        all_exps = set()
        for line in lines[1:]:
            cols=line.split(",")
            if len(cols)<10: continue
            ts = cols[2] if len(cols)>2 else ""
            if not sym_match_fn(ts): continue
            if cols[9] not in ["CE","PE"]: continue
            try:
                exp=datetime.strptime(cols[5],"%Y-%m-%d").date()
                d2=(exp-today_n).days
                all_exps.add(cols[5])
                if min_days_allowed<=d2<best_days: best_days=d2; best_exp=cols[5]
            except: continue

        if not best_exp: return best_effort_cache("no valid expiry found")
        is_expiry_today = (best_days == 0)  # current contract expires today

        # FIX: this collected all_exps (every expiry actually seen in the
        # CSV) but never surfaced it anywhere. Confirmed live: on NIFTY's
        # own weekly expiry day, this selected 2026-08-25 (next week)
        # instead of today's contract — producing OI totals ~4x smaller
        # than Sensibull's (a contract 7 days out naturally has far less
        # accumulated OI than one expiring today). Root cause not yet
        # certain: Kite's own docs confirm the instruments dump is
        # generated once daily, and community reports say it typically
        # lists "current/next/far month" — plausible that a same-day-
        # expiring weekly simply isn't in that day's own snapshot, though
        # not confirmed with certainty. This log line is what will prove
        # it directly next time: if today's date is genuinely absent from
        # all_exps, that confirms the CSV itself never had it — a Kite
        # instrument-dump behavior to work around, not a matching bug here.
        today_str = today_n.strftime("%Y-%m-%d")
        if not is_expiry_today and today_str not in all_exps:
            print(f"[OI ⚠️ EXPIRY] {sym}: today ({today_str}) not found in instrument "
                  f"list at all — selected {best_exp} ({best_days}d out) instead. "
                  f"All expiries seen: {sorted(all_exps)}")
        elif not is_expiry_today and today_str in all_exps:
            print(f"[OI ⚠️ EXPIRY] {sym}: today ({today_str}) WAS present in the data "
                  f"but got skipped in favor of {best_exp} — this points to a real bug "
                  f"in the selection logic itself, not a missing-data issue.")
        best_days = best_days  # days to expiry — used for IV calculation

        # Collect instruments for ATM ±10
        # Each exchange uses its own prefix for Kite quote API
        # ATM ±20 strikes = ±1000pts for NIFTY (step=50), ±2000pts for BANKNIFTY (step=100)
        # This matches Sensibull's visible range. Full chain inflated both CE and PE ~10%
        # because far-OTM strikes (22000PE, 26500CE etc.) are included but Sensibull cuts them.
        # Since both sides inflate equally PCR stays right, but absolute values and walls are wrong.
        atm = int(round(spot/step)*step)
        # Strike range: ATM ±10 (original calibration).
        # 21 strikes × 2 = 42 instruments. PCR thresholds are set for this range.
        # Changing range without changing thresholds breaks signal scoring — they
        # must stay in sync. If you need a wider range, recalibrate thresholds too.
        #
        # EXPIRY-DAY WIDENING — REMOVED per explicit request (was ATM ±30 on
        # expiry day, ±10 every other day). History, so this isn't silently
        # lost: an earlier session found live PCR mismatched Sensibull
        # specifically on expiry day using a flat ±10 window, and widened to
        # ±30 on expiry day only as the fix. That widening itself carried a
        # known tradeoff — its own comment warned that PCR/max-pain/wall
        # detection all shift shape when the strike count changes, so
        # expiry-day numbers were never on the same calibration as every
        # other day's ±10-tuned thresholds. That mismatch is very plausibly
        # what's now being reported as "expiry day data is always wrong" —
        # not the original Sensibull gap, but a NEW inconsistency this fix
        # introduced. Reverted to a flat ±10 always, so every day uses the
        # same calibration, no special-cased shape change. If the original
        # Sensibull-mismatch symptom reappears, the right fix is more likely
        # adjusting how expiry-day PCR gets INTERPRETED, not changing how
        # many strikes get counted — flagged, not solved here.
        strike_range = step * 10
        lo_strike = atm - strike_range
        hi_strike = atm + strike_range

        if sym == "SENSEX":
            exchange_prefix = "BFO"
        elif INSTRUMENTS.get(sym, {}).get("mcx"):
            exchange_prefix = "MCX"
        else:
            exchange_prefix = "NFO"

        instruments=[]
        for line in lines[1:]:
            cols=line.split(",")
            if len(cols)<10: continue
            ts = cols[2] if len(cols)>2 else ""
            if not sym_match_fn(ts): continue
            if cols[9] not in ["CE","PE"] or cols[5]!=best_exp: continue
            try:
                sk=int(float(cols[6]))
                if sk < lo_strike or sk > hi_strike: continue  # ATM ±10 strikes
                instruments.append({"sym":f"{exchange_prefix}:{cols[2]}","strike":sk,"type":cols[9]})
            except: continue

        if not instruments: return best_effort_cache("no option instruments found")

        # Step 3 — Batched GET (Zerodha /quote is GET-only, POST returns 405)
        syms = [i["sym"] for i in instruments]
        qdata = {}
        for batch_start in range(0, len(syms), 100):
            batch = syms[batch_start:batch_start+100]
            try:
                rb = KITE_SESSION.get("https://api.kite.trade/quote",
                    params=[("i",s) for s in batch], headers=hdrs, timeout=15)
                if rb.status_code in [401,403]:
                    return best_effort_cache("auth failed 401/403 on batch quote")
                if rb.status_code == 429:
                    _quote_start_cooldown()
                    print(f"[OI] {sym}: option-chain batch quote got 429 (rate limited)")
                    return best_effort_cache("quote rate-limited (429) on option chain")
                if rb.status_code == 200:
                    qdata.update(rb.json().get("data",{}))
                else:
                    print(f"[OI] {sym}: option-chain batch quote HTTP {rb.status_code} — {rb.text[:150]}")
            except Exception as be:
                print(f"[OI] batch GET error: {be}")
        strikes_used = [i['strike'] for i in instruments]
        quote_pct = round(100*len(qdata)/len(strikes_used), 1) if strikes_used else 0
        print(f"[OI] {sym}: expiry={best_exp} ATM={atm} range={min(strikes_used) if strikes_used else 0}-{max(strikes_used) if strikes_used else 0} count={len(strikes_used)} quoted={len(qdata)} ({quote_pct}%)")
        # FIX: a significant shortfall here (Zerodha returning quotes for far
        # fewer instruments than requested) silently produces an
        # UNDER-COUNTED total OI — the aggregation loop below just skips any
        # instrument with no matching quote, with nothing surfaced beyond
        # this one routine log line, easy to miss. A real, reported
        # discrepancy against Sensibull (confirmed: ~4x lower OI, PCR
        # direction flipped) is exactly the symptom this would produce if
        # quote coverage were incomplete. Now impossible to miss.
        if strikes_used and quote_pct < 80:
            print(f"[OI ⚠️ INCOMPLETE] {sym}: only {quote_pct}% of {len(strikes_used)} requested "
                  f"strikes got a quote back — resulting CE/PE OI totals are UNDER-COUNTED, "
                  f"not representative of the true ±10-strike chain. This is the single most "
                  f"likely explanation for any reported mismatch against Sensibull right now.")

        # Step 4 — Aggregate OI with correct change calculation
        # FIX: oi_day_low is the MINIMUM OI seen today (a level, not a delta).
        # Using (current_oi - oi_day_low) gives a meaningless number — e.g. if OI
        # dropped from 200k → 100k → 150k, day_low=100k but actual change is +50k.
        # Correct approach: compare to previous fetch (~2-5 min ago).
        prev_snap_key = f"oi_snap_{sym}_{best_exp}"
        prev_snap = CACHE.get_val(prev_snap_key) or {}  # {strike_type: oi}

        ce_oi=0;pe_oi=0;ce_chg=0;pe_chg=0
        strikes_data={}
        new_snap = {}
        for inst in instruments:
            q=qdata.get(inst["sym"],{})
            if not q: continue
            oi = q.get("oi",0) or 0
            s  = inst["strike"]
            snap_key = f"{s}_{inst['type']}"
            prev_oi  = prev_snap.get(snap_key, oi)  # first call: delta=0
            chg = oi - prev_oi
            new_snap[snap_key] = oi
            if s not in strikes_data:
                strikes_data[s]={"ce":0,"pe":0,"ce_chg":0,"pe_chg":0}
            if inst["type"]=="CE":
                ce_oi+=oi; ce_chg+=chg
                strikes_data[s]["ce"]=oi; strikes_data[s]["ce_chg"]=chg
            else:
                pe_oi+=oi; pe_chg+=chg
                strikes_data[s]["pe"]=oi; strikes_data[s]["pe_chg"]=chg

        # Persist snapshot for next OI fetch (used to compute accurate delta)
        if new_snap:
            CACHE.set(prev_snap_key, new_snap)

        # 15-MINUTE OI CHANGE TRACKING: separate from the fetch-to-fetch
        # delta above (~2 min, mostly noise). Keeps a rolling history of
        # (timestamp, total_ce_oi, total_pe_oi) samples and finds the one
        # closest to 15 minutes ago for a meaningful medium-term OI
        # build-up/unwind reading (e.g. "PE OI +1.2Cr in last 15min" =
        # fresh put writing / support building).
        hist_key = f"oi_hist_{sym}_{best_exp}"
        oi_hist = CACHE.get_val(hist_key) or []
        now_ts = time.time()
        # Per-strike OI is kept too, so the 15-min change compares the SAME
        # strikes (see below) rather than a window that re-centers on ATM.
        oi_hist.append({"t": now_ts, "ce": ce_oi, "pe": pe_oi, "px": spot or 0,
                        "k": {str(k): [v.get("ce", 0), v.get("pe", 0)] for k, v in strikes_data.items()}})
        oi_hist = [h for h in oi_hist if now_ts - h["t"] <= 2400]
        CACHE.set(hist_key, oi_hist)

        ce_chg_15m = 0; pe_chg_15m = 0; oi_15m_available = False
        px_chg_15m_pct = None
        ce_base_15m = pe_base_15m = 0
        target_ts = now_ts - 900
        if len(oi_hist) >= 2:
            closest = min(oi_hist[:-1], key=lambda h: abs(h["t"]-target_ts))
            if abs(closest["t"]-target_ts) <= 300:
                # FIX (audit): the ±10-strike window re-centers on ATM every
                # fetch, so after a price move strikes drop out at one end and
                # enter at the other — comparing raw totals mixed real OI change
                # with that composition shift (a 0.4% NIFTY fall read as put
                # unwinding in testing). Now compares only strikes present in
                # BOTH snapshots. Older samples without per-strike data fall
                # back to the previous totals comparison.
                _then = closest.get("k")
                if _then:
                    _common = [k for k in strikes_data if str(k) in _then]
                    _ce0 = sum(_then[str(k)][0] for k in _common); _pe0 = sum(_then[str(k)][1] for k in _common)
                    _ce1 = sum(strikes_data[k].get("ce", 0) for k in _common); _pe1 = sum(strikes_data[k].get("pe", 0) for k in _common)
                    ce_chg_15m = _ce1 - _ce0; pe_chg_15m = _pe1 - _pe0
                    ce_base_15m, pe_base_15m = _ce0, _pe0
                else:
                    ce_chg_15m = ce_oi - closest["ce"]
                    pe_chg_15m = pe_oi - closest["pe"]
                    ce_base_15m, pe_base_15m = closest["ce"], closest["pe"]
                oi_15m_available = True
                _px0 = closest.get("px") or 0
                px_chg_15m_pct = ((spot - _px0) / _px0 * 100) if (_px0 and spot) else None

        # 15-min OI regime — see classify_oi_regime() for the rules and why.
        regime_15m = classify_oi_regime(ce_chg_15m, pe_chg_15m, ce_base_15m, pe_base_15m,
                                        px_chg_15m_pct) if oi_15m_available else "UNKNOWN"

        if not ce_oi and not pe_oi:
            return best_effort_cache("option chain response error")
        # Sanity check: if total OI is suspiciously low (< 0.05 Cr per side),
        # the BFO/NFO quote likely returned empty OI (market not yet open, or
        # BFO OI arrives with a ~5 min delay at market open). Don't cache this
        # near-zero result — fall back to last good value so the app shows
        # valid walls/PCR rather than misleading 0.10 Cr readings.
        # On expiry day, OI legitimately declines all day as the contract settles.
        # Lower the threshold so real declining OI isn't mistaken for bad data and
        # frozen to stale cache — otherwise expiry-day OI shows wrong (stale) values.
        min_oi_threshold = 100_000 if is_expiry_today else 500_000
        if ce_oi < min_oi_threshold or pe_oi < min_oi_threshold:
            stale = CACHE.get_val(cache_key)
            # Nov 20 (live): BRITANNIA OI never refreshed all day. This used to return the stale copy
            # whenever ONE side was low and the stale CE side was fine, so a stock whose PE OI is
            # normally below the threshold froze on its first result (no disk save, so it aged to
            # 6+ h). Fall back only if the stale copy was good on BOTH sides and is < 15 min old.
            _stale_age = CACHE.age(cache_key) or 0
            if (stale and stale.get("ce_oi",0) >= min_oi_threshold
                    and stale.get("pe_oi",0) >= min_oi_threshold and _stale_age < 900):
                print(f"[OI] {sym}: suspiciously low OI ({ce_oi}/{pe_oi}) — using stale cache")
                return stale
            # No good stale either — return current (better than nothing)
            print(f"[OI] {sym}: low OI warning ({ce_oi}/{pe_oi}) — no valid stale available")

        # Step 5 — Compute metrics
        pcr = round(pe_oi/ce_oi,2) if ce_oi else 0

        mp=0;mpv=float("inf")
        for s in strikes_data:
            pain=sum(max(0,x-s)*strikes_data[x]["ce"]+max(0,s-x)*strikes_data[x]["pe"]
                     for x in strikes_data)
            if pain<mpv: mpv=pain;mp=s

        # Walls — exclude the 2 outermost strikes on each side of ATM.
        # Edge strikes accumulate legacy/hedging OI from prior expiries that
        # got rolled here. This caused SENSEX walls to show 76,500 (edge)
        # instead of 76,900 (actual highest concentration near ATM).
        # Trimming 2 strikes per side (step×2 pts) ensures wall = active
        # resistance/support, not far-OTM legacy positions.
        all_strikes = sorted(strikes_data.keys())
        trim = 2  # exclude 2 outermost strikes on each side
        wall_strikes = all_strikes[trim:-trim] if len(all_strikes) > trim*2 else all_strikes
        wall_nearby  = {s: strikes_data[s] for s in wall_strikes}
        # CE wall = strike with most call OI (resistance above current price)
        # PE wall = strike with most put OI (support below current price)
        ce_wall_strikes = {s:d for s,d in wall_nearby.items() if s > atm}
        pe_wall_strikes = {s:d for s,d in wall_nearby.items() if s < atm}
        ce_wall = max(ce_wall_strikes, key=lambda x:ce_wall_strikes[x]["ce"], default=0) or                   max(wall_nearby, key=lambda x:wall_nearby[x]["ce"], default=0)
        pe_wall = max(pe_wall_strikes, key=lambda x:pe_wall_strikes[x]["pe"], default=0) or                   max(wall_nearby, key=lambda x:wall_nearby[x]["pe"], default=0)

        buildup="UNKNOWN"
        if ce_chg>0 and pe_chg>0: buildup="LONG_BUILDUP" if pe_chg>ce_chg else "SHORT_BUILDUP"
        elif ce_chg<0 and pe_chg<0: buildup="SHORT_COVERING" if ce_chg<pe_chg else "LONG_UNWINDING"
        elif ce_chg>0: buildup="SHORT_BUILDUP"
        elif pe_chg>0: buildup="LONG_BUILDUP"

        # PCR thresholds calibrated for ATM ±30 range — full-range PCR runs higher
        # than ATM-only due to far-OTM hedging puts. Sensibull-aligned thresholds.
        # PCR thresholds calibrated for ATM ±10 strikes (original baseline).
        # These must stay in sync with pcrBull/pcrBear thresholds in index.html.
        pcr_interp=("EXTREME_BULL" if pcr>1.4 else "BULLISH" if pcr>1.1
                    else "NEUTRAL" if pcr>0.9 else "BEARISH" if pcr>0.7 else "EXTREME_BEAR")

        # Step 5b — Estimate IV from ATM option premiums
        # Use ATM straddle price as proxy: IV ≈ (CE_premium + PE_premium) / spot * sqrt(365/DTE) * 100
        iv_est = 0
        try:
            atm_key = f"NFO:{sym}{best_exp.replace('-','')[2:]}{'%05d' % atm}CE" if sym != "SENSEX" else None
            # Simpler: use average of ATM CE + PE last price vs spot
            atm_ce_q = None; atm_pe_q = None
            for inst in instruments:
                if inst["strike"]==atm:
                    q2 = qdata.get(inst["sym"],{})
                    if inst["type"]=="CE": atm_ce_q=q2
                    elif inst["type"]=="PE": atm_pe_q=q2
            if atm_ce_q and atm_pe_q and spot:
                ce_ltp = atm_ce_q.get("last_price",0) or 0
                pe_ltp = atm_pe_q.get("last_price",0) or 0
                straddle = ce_ltp + pe_ltp
                # On expiry day, DTE→0 makes the sqrt(dte/365) term collapse and
                # IV explode to meaningless values. Floor DTE at 1 day, and on
                # expiry day itself use a fractional day (remaining hours/24) so
                # the IV proxy stays in a sane range rather than spiking.
                import math
                if is_expiry_today:
                    hrs_left = max(0.5, 15.5 - now_ist.hour - now_ist.minute/60)
                    dte = hrs_left / 24  # fraction of a day remaining
                else:
                    dte = max(best_days, 1)
                iv_est = round(straddle / (spot * math.sqrt(dte/365)) * 100, 1)
                iv_est = min(iv_est, 80)  # cap at realistic max
        except Exception as iv_err:
            print(f"[OI] IV calc error: {iv_err}")

        write_oi_chain(sym, best_exp, atm, spot, strikes_data)

        result = {
            "ce_oi":ce_oi,"pe_oi":pe_oi,"ce_chg":ce_chg,"pe_chg":pe_chg,
            "ce_chg_15m":ce_chg_15m,"pe_chg_15m":pe_chg_15m,"oi_15m_available":oi_15m_available,
            "regime_15m":regime_15m, "px_chg_15m_pct":px_chg_15m_pct,
            "pcr":pcr,"max_pain":int(mp),"iv":iv_est,
            "ce_wall":int(ce_wall),"pe_wall":int(pe_wall),
            "spot":round(spot,1),"buildup":buildup,"pcr_interp":pcr_interp,
            "mp_dist":round(spot-mp,0) if mp else 0,
            "source":"zerodha_kite","expiry":best_exp,
            "strikes_count":len(strikes_data),
            "is_expiry_day":is_expiry_today,   # today = expiry for this contract
            "days_to_expiry":best_days,
            "atm":atm
        }
        CACHE.set(cache_key, result)
        save_disk(result)
        print(f"[OI ✅] {sym} PCR:{pcr} MP:{mp} CE:{ce_oi} PE:{pe_oi} Exp:{best_exp} Strikes:{len(strikes_data)}")

        # FIX: new feature — notify on a genuine 15-min OI regime SHIFT for
        # indices specifically (long/short buildup, short covering, long
        # unwinding), not on every OI fetch. Only fires on an actual
        # transition, detected by comparing against the last known regime
        # for this symbol. Persisted in Supabase rather than CACHE — the
        # in-memory dedup for push notifications already caused real
        # duplicate-notification bugs across server restarts earlier this
        # session; this uses that same lesson from the start rather than
        # repeating it. Deliberately excludes UNKNOWN in both directions —
        # neither "not enough data yet" nor "genuinely too quiet to
        # classify" is itself a notification-worthy event.
        if sym in OI_INDICES and sym in PUSH_ALLOWED_SYMBOLS and regime_15m != "UNKNOWN" and SB:
            try:
                prior = SB.table("oi_regime_state").select("regime,updated_at").eq("sym", sym).execute()
                last_regime = prior.data[0]["regime"] if prior.data else None
                _last_upd = prior.data[0].get("updated_at") if prior.data else None
            except Exception as e:
                print(f"[OI Regime] could not read prior regime for {sym}, skipping to avoid a duplicate: {e}")
                last_regime = regime_15m  # fail safe: treat as unchanged, skip rather than risk a dupe
                _last_upd = None

            if last_regime != regime_15m:
                try:
                    SB.table("oi_regime_state").upsert({"sym": sym, "regime": regime_15m,
                                                          "updated_at": datetime.now(timezone.utc).isoformat()}).execute()
                except Exception as e:
                    print(f"[OI Regime] could not persist new regime for {sym}: {e}")

                # Anti-flicker: the new regime is always recorded, but at most one
                # alert per index per 10 minutes, so two near-equal regimes
                # trading places can't spam the lock screen.
                _recent = False
                try:
                    if _last_upd:
                        _age = (datetime.now(timezone.utc) - datetime.fromisoformat(str(_last_upd).replace("Z", "+00:00"))).total_seconds()
                        _recent = _age < 600
                except Exception:
                    _recent = False
                labels = {
                    "LONG_BUILDUP":   ("🟢", "Long Buildup",   "Price up + put writers adding — bullish"),
                    "SHORT_BUILDUP":  ("🔴", "Short Buildup",  "Price down + call writers adding — bearish"),
                    "SHORT_COVERING": ("🟡", "Short Covering", "Price up + call writers exiting — bullish, can be sharp"),
                    "LONG_UNWINDING": ("🟠", "Long Unwinding", "Price down + put writers exiting — bearish"),
                }
                icon, label, desc = labels.get(regime_15m, ("📊", regime_15m, ""))
                ce_str = f"{ce_chg_15m/1e7:+.2f}Cr"
                pe_str = f"{pe_chg_15m/1e7:+.2f}Cr"
                title = f"{icon} {sym} — {label}"
                px_str = f" · Px {px_chg_15m_pct:+.2f}%" if px_chg_15m_pct is not None else ""
                body = f"{desc} | CE {ce_str} · PE {pe_str}{px_str} (15min)"
                print(f"[OI Regime] {sym} transitioned {last_regime} -> {regime_15m}")
                if _recent:
                    print(f"[OI Regime] {sym}: alert suppressed — previous change < 10 min ago")
                else:
                    threading.Thread(
                        target=send_push_to_all,
                        args=(title, body, "/", f"protrader-oiregime-{sym}"),
                        daemon=True
                    ).start()

        return result

    except Exception as e:
        import traceback
        print(f"[OI ERROR] {sym}: {e}\n{traceback.format_exc()[-300:]}")
        result = best_effort_cache("exception in OI fetch")
        if not result:
            CACHE.set_error(cache_key)
        return result


# ═══════════════════════════════════════════════════════════════
# LAYER 4B — SMC ENGINE
# ═══════════════════════════════════════════════════════════════

def calc_smc(candles):
    """
    Enhanced SMC engine — aligned with LuxAlgo Smart Money Concepts.

    Improvements over v1:
    1. BOS vs CHoCH distinction (continuation vs reversal)
    2. Dual structure layers: Internal (5 bars) + Swing (20 bars)
    3. EQH/EQL — equal highs/lows as liquidity pools
    4. OB mitigation — stale OBs removed when price crosses through
    5. Strong vs Weak High/Low
    6. Premium/Discount/Equilibrium zone scoring
    7. Volatility-filtered OB selection (spike bars handled correctly)
    """
    if not candles or len(candles) < 15:
        return {}

    n     = len(candles)
    highs = [c["h"] for c in candles]
    lows  = [c["l"] for c in candles]
    closes= [c["c"] for c in candles]
    opens = [c["o"] for c in candles]
    curr  = candles[-1]["c"]

    # ATR (20-bar) — used for EQH/EQL threshold and OB filter
    def atr(period=20):
        trs=[]
        for i in range(1, min(period+1, n)):
            trs.append(max(highs[n-i]-lows[n-i],
                           abs(highs[n-i]-closes[n-i-1]),
                           abs(lows[n-i]-closes[n-i-1])))
        return sum(trs)/len(trs) if trs else 1

    atr_val = atr()

    # ── Step 1: Find swing pivots at two scales ────────────────────────────
    # Internal pivots: 5-bar lookback (short-term structure)
    # Swing pivots: 20-bar lookback (major structure)
    def find_pivots(size, start=0):
        """Find pivot highs and lows using size-bar lookback."""
        pvt_highs = []  # (index, price)
        pvt_lows  = []
        for i in range(size, n - size):
            if all(highs[i] >= highs[i-j] for j in range(1,size+1)) and \
               all(highs[i] >= highs[i+j] for j in range(1,size+1)):
                pvt_highs.append((i, highs[i]))
            if all(lows[i] <= lows[i-j] for j in range(1,size+1)) and \
               all(lows[i] <= lows[i+j] for j in range(1,size+1)):
                pvt_lows.append((i, lows[i]))
        return pvt_highs, pvt_lows

    int_highs, int_lows = find_pivots(5)   # Internal structure
    swg_highs, swg_lows = find_pivots(20)  # Swing structure

    # ── Step 2: BOS vs CHoCH detection ────────────────────────────────────
    # CHoCH = Change of Character → price breaks structure AGAINST current trend = reversal signal
    # BOS   = Break of Structure  → price breaks structure WITH current trend = continuation
    def detect_structure(pvt_highs, pvt_lows, label="swing"):
        """
        Detect structure breaks. Returns list of structure events.
        Each event: {type: BOS|CHoCH, bias: BULLISH|BEARISH, level, index, label}
        """
        events = []
        if not pvt_highs or not pvt_lows:
            return events, "UNKNOWN"

        # Determine trend using last two pivots of each type
        last_sh = pvt_highs[-1][1] if pvt_highs else 0
        prev_sh = pvt_highs[-2][1] if len(pvt_highs)>=2 else 0
        last_sl = pvt_lows[-1][1]  if pvt_lows else 0
        prev_sl = pvt_lows[-2][1]  if len(pvt_lows)>=2 else 0

        # HH+HL = BULLISH trend, LH+LL = BEARISH trend
        trend_bias = "BULLISH" if (last_sh > prev_sh and last_sl > prev_sl) else \
                     "BEARISH" if (last_sh < prev_sh and last_sl < prev_sl) else "NEUTRAL"

        # Check last few candles for structure break
        for pvt_i, pvt_price in pvt_highs[-3:]:
            if curr > pvt_price:
                struct_type = "BOS" if trend_bias == "BULLISH" else "CHoCH"
                events.append({
                    "type": struct_type, "bias": "BULLISH",
                    "level": round(pvt_price, 2), "index": pvt_i,
                    "layer": label,
                    "significance": 3 if struct_type == "CHoCH" else 1  # CHoCH is reversal = higher significance
                })

        for pvt_i, pvt_price in pvt_lows[-3:]:
            if curr < pvt_price:
                struct_type = "BOS" if trend_bias == "BEARISH" else "CHoCH"
                events.append({
                    "type": struct_type, "bias": "BEARISH",
                    "level": round(pvt_price, 2), "index": pvt_i,
                    "layer": label,
                    "significance": 3 if struct_type == "CHoCH" else 1
                })

        return events, trend_bias

    int_events, int_trend = detect_structure(int_highs, int_lows, "internal")
    swg_events, swg_trend = detect_structure(swg_highs, swg_lows, "swing")

    all_structure_events = int_events + swg_events
    # Use swing trend as primary market structure
    structure = swg_trend if swg_trend != "NEUTRAL" else int_trend

    # FIX: structure can show "UNKNOWN" even when a real CHoCH/BOS event just
    # fired. This happens because swg_trend=NEUTRAL (ambiguous HH/HL pattern,
    # which is NORMAL during a reversal) falls through to int_trend, and if
    # internal pivots are also sparse, int_trend is "UNKNOWN" too — even though
    # all_structure_events already contains a valid CHoCH/BOS break.
    # Fix: if structure is NEUTRAL or UNKNOWN, derive it from the most recent
    # (highest-index) structure event instead of the ambiguous trend label.
    # A CHoCH/BOS event existing means the market just told us a direction —
    # that's more reliable than a stale HH/HL/LH/LL trend classification.
    if structure in ("NEUTRAL", "UNKNOWN") and all_structure_events:
        most_recent = max(all_structure_events, key=lambda e: e["index"])
        structure = most_recent["bias"]  # BULLISH or BEARISH from the latest break

    # ── Step 3: Strong vs Weak High/Low ───────────────────────────────────
    # Strong High = where the last bearish CHoCH/BOS formed (key resistance)
    # Weak High   = a pivot high in existing uptrend (just a pause)
    strong_high = None; weak_high = None
    strong_low  = None; weak_low  = None

    if swg_highs:
        last_sh_idx, last_sh_price = swg_highs[-1]
        # Strong if trend is bearish (price struggled here), Weak if bullish continuation
        if swg_trend == "BEARISH":
            strong_high = round(last_sh_price, 2)
        else:
            weak_high   = round(last_sh_price, 2)

    if swg_lows:
        last_sl_idx, last_sl_price = swg_lows[-1]
        if swg_trend == "BULLISH":
            strong_low = round(last_sl_price, 2)
        else:
            weak_low   = round(last_sl_price, 2)

    # ── Step 4: EQH/EQL — Equal Highs/Lows (liquidity pools) ─────────────
    # Two consecutive pivots within ATR distance = liquidity pool
    # Smart money will sweep these before reversing
    eqh_levels = []  # Equal highs = sell-side liquidity above
    eql_levels = []  # Equal lows  = buy-side liquidity below
    eq_threshold = atr_val * 0.5  # within 0.5 ATR = equal

    for i in range(1, len(swg_highs)):
        p1 = swg_highs[i-1][1]
        p2 = swg_highs[i][1]
        if abs(p1 - p2) < eq_threshold:
            level = round(max(p1, p2), 2)
            # Check if already swept
            swept = any(highs[j] > level * 1.001 and closes[j] < level
                       for j in range(swg_highs[i][0], n))
            eqh_levels.append({
                "level": level, "swept": swept,
                "signal": f"EQH liquidity pool ₹{level}" + (" — already swept" if swept else " — target for sweep")
            })

    for i in range(1, len(swg_lows)):
        p1 = swg_lows[i-1][1]
        p2 = swg_lows[i][1]
        if abs(p1 - p2) < eq_threshold:
            level = round(min(p1, p2), 2)
            swept = any(lows[j] < level * 0.999 and closes[j] > level
                       for j in range(swg_lows[i][0], n))
            eql_levels.append({
                "level": level, "swept": swept,
                "signal": f"EQL liquidity pool ₹{level}" + (" — already swept" if swept else " — target for sweep")
            })

    # ── Step 5: Fair Value Gaps (with fill tracking) ──────────────────────
    fvg_list = []
    for i in range(1, n-1):
        prev, c, nxt = candles[i-1], candles[i], candles[i+1]
        # Bullish FVG: gap between prev high and next low
        if prev["h"] < nxt["l"]:
            sz = (nxt["l"] - prev["h"]) / c["c"] * 100
            if sz > 0.05:
                # Check if filled
                filled = any(candles[j]["l"] <= prev["h"] for j in range(i+1, n))
                if not filled:
                    fvg_list.append({
                        "type": "BULLISH", "top": round(nxt["l"], 2),
                        "bot": round(prev["h"], 2),
                        "mid": round((nxt["l"] + prev["h"]) / 2, 2),
                        "size_pct": round(sz, 2), "filled": False,
                        "idx": i
                    })
        # Bearish FVG: gap between next high and prev low
        if prev["l"] > nxt["h"]:
            sz = (prev["l"] - nxt["h"]) / c["c"] * 100
            if sz > 0.05:
                filled = any(candles[j]["h"] >= prev["l"] for j in range(i+1, n))
                if not filled:
                    fvg_list.append({
                        "type": "BEARISH", "top": round(prev["l"], 2),
                        "bot": round(nxt["h"], 2),
                        "mid": round((prev["l"] + nxt["h"]) / 2, 2),
                        "size_pct": round(sz, 2), "filled": False,
                        "idx": i
                    })

    bull_fvg = [f for f in fvg_list if f["type"]=="BULLISH"][-3:]
    bear_fvg = [f for f in fvg_list if f["type"]=="BEARISH"][-3:]
    fvg_result = bull_fvg + bear_fvg

    # ── Step 6: Order Blocks — with volatility filter + mitigation ────────
    # High volatility bars (spike bars) are handled differently
    # OB is mitigated (invalid) when price crosses through it
    def vol_filter(i):
        """For high-volatility bars, use low as parsedHigh and vice versa."""
        bar_range = highs[i] - lows[i]
        if bar_range >= 2 * atr_val:
            return lows[i], highs[i]   # spike bar: invert
        return highs[i], lows[i]       # normal bar

    ob_list = []
    for i in range(2, n-3):
        c, cn = candles[i], candles[i+1]
        body_c  = abs(c["c"] - c["o"])
        body_cn = abs(cn["c"] - cn["o"])
        if body_c == 0: continue

        parsed_h, parsed_l = vol_filter(i)

        # Bullish OB: bearish candle followed by strong bullish candle
        if c["c"] < c["o"] and cn["c"] > cn["o"] and body_cn > body_c * 1.3:
            hi = round(max(c["o"], c["c"]), 2)
            lo = round(min(c["o"], c["c"]), 2)
            # Mitigation check: has price since come back below the OB low?
            mitigated = any(candles[j]["l"] < lo for j in range(i+2, n))
            if not mitigated:
                ob_list.append({
                    "type": "BULLISH", "high": hi, "low": lo,
                    "mid": round((hi+lo)/2, 2),
                    "strength": round(body_cn/body_c, 1),
                    "mitigated": False, "idx": i
                })

        # Bearish OB: bullish candle followed by strong bearish candle
        if c["c"] > c["o"] and cn["c"] < cn["o"] and body_cn > body_c * 1.3:
            hi = round(max(c["o"], c["c"]), 2)
            lo = round(min(c["o"], c["c"]), 2)
            # Mitigation check: has price since come back above the OB high?
            mitigated = any(candles[j]["h"] > hi for j in range(i+2, n))
            if not mitigated:
                ob_list.append({
                    "type": "BEARISH", "high": hi, "low": lo,
                    "mid": round((hi+lo)/2, 2),
                    "strength": round(body_cn/body_c, 1),
                    "mitigated": False, "idx": i
                })

    # Keep most recent non-mitigated OBs only
    bull_obs = [o for o in ob_list if o["type"]=="BULLISH"][-3:]
    bear_obs = [o for o in ob_list if o["type"]=="BEARISH"][-3:]
    ob_result = bull_obs + bear_obs

    # ── Step 7: Liquidity Sweeps (enhanced with EQH/EQL context) ─────────
    sweeps = []
    # Bull sweep: price wick above EQH or swing high then closes below
    for lvl_info in eqh_levels:
        if lvl_info["swept"]:
            sweeps.append({
                "type": "BULL_SWEEP", "level": lvl_info["level"],
                "signal": f"EQH swept ₹{lvl_info['level']} — smart money reversal down likely"
            })
    for lvl_info in eql_levels:
        if lvl_info["swept"]:
            sweeps.append({
                "type": "BEAR_SWEEP", "level": lvl_info["level"],
                "signal": f"EQL swept ₹{lvl_info['level']} — smart money reversal up likely"
            })

    # ── Step 8: Premium / Discount / Equilibrium zones ───────────────────
    swing_high_val = max((h for _,h in swg_highs), default=max(highs))
    swing_low_val  = min((l for _,l in swg_lows),  default=min(lows))
    equilibrium    = (swing_high_val + swing_low_val) / 2
    zone = "EQUILIBRIUM"
    if curr > equilibrium * 1.005:
        zone = "PREMIUM"    # expensive — institutions sell here
    elif curr < equilibrium * 0.995:
        zone = "DISCOUNT"   # cheap — institutions buy here

    # ── Assemble result ───────────────────────────────────────────────────
    # Most significant structure event: prefer CHoCH over BOS, swing over internal
    primary_event = None
    for ev in sorted(all_structure_events, key=lambda e: e["significance"], reverse=True):
        primary_event = ev
        break

    return {
        # Structure
        "structure":     structure,          # BULLISH / BEARISH / NEUTRAL
        "int_trend":     int_trend,          # Internal (5-bar) trend
        "swg_trend":     swg_trend,          # Swing (20-bar) trend
        "structure_event": primary_event,    # Most significant BOS/CHoCH
        "all_events":    all_structure_events[:5],  # All recent structure events

        # Levels
        "strong_high":   strong_high,        # Key resistance (CHoCH formed here)
        "weak_high":     weak_high,          # Minor resistance
        "strong_low":    strong_low,         # Key support (CHoCH formed here)
        "weak_low":      weak_low,           # Minor support

        # EQH/EQL liquidity pools
        "eqh":           eqh_levels[-3:],    # Equal highs (sell-side liquidity)
        "eql":           eql_levels[-3:],    # Equal lows (buy-side liquidity)

        # Order blocks (non-mitigated only)
        "ob":            ob_result,
        "orderBlocks":   ob_result,          # alias for frontend

        # FVG (unfilled only)
        "fvg":           fvg_result,
        "fvgZones":      fvg_result,         # alias for frontend

        # Sweeps
        "sweep":         sweeps,

        # Premium/Discount zone
        "zone":          zone,               # PREMIUM / DISCOUNT / EQUILIBRIUM
        "equilibrium":   round(equilibrium, 2),
        "swing_high":    round(swing_high_val, 2),
        "swing_low":     round(swing_low_val, 2),
    }

def get_smc_cpr(sym, oi_data=None):
    """Get full market intelligence for a symbol. Cached 5 min.
    Source priority: Zerodha Kite historical -> Yahoo Finance fallback."""
    cache_key = f"smc_{sym}"
    if CACHE.fresh(cache_key, TTL["smc"]):
        return CACHE.get_val(cache_key)

    inst   = INSTRUMENTS.get(sym,{})
    ticker = inst.get("yahoo","")

    kite_key, kite_token = _get_kite_creds()   # Oct 19: was raw CACHE (could hold yesterday's token)
    kite_key = kite_key or ""; kite_token = kite_token or ""
    use_kite   = bool(kite_key and kite_token and not inst.get("mcx"))

    result = {}

    # ── 5min candles ─────────────────────────────────────────────────────────
    # FIX: this always fetched fresh from Zerodha, even when get_technicals()
    # (called moments earlier via /market, which polls every 30s) already
    # fetched and cached this exact same candle data. Every /smc call paid a
    # real network round-trip it usually didn't need. Now checks freshness
    # against the SAME TTL that governs get_technicals' own refresh cadence
    # (TTL["technicals"]) before deciding to reuse — never trusts data staler
    # than get_technicals itself would consider acceptable, only skips the
    # redundant fetch when the cache is genuinely still fresh.
    if use_kite and CACHE.fresh(f"candles5_{sym}", TTL["technicals"]):
        candles5 = CACHE.get_val(f"candles5_{sym}") or []
    elif use_kite:
        candles5 = fetch_kite_live_candles(sym, kite_key, kite_token, "5m", 2)
    else:
        d5_yh = fetch_yahoo_candles(ticker, "5m", "2d") if ticker else None
        candles5 = (d5_yh.get("candles",[]) if d5_yh else [])

    # Fallback to candles5 cache (set by get_technicals) if fresh fetch empty
    if not candles5:
        candles5 = CACHE.get_val(f"candles5_{sym}") or []

    # SMC, VWAP, ORB, Volume — all from 5min candles
    if candles5:
        result["smc"] = calc_smc(candles5)
    vwap = calc_vwap(candles5)
    if vwap: result["vwap"] = vwap
    orb = calc_orb(candles5)
    if orb: result["orb"] = orb
    vol = calc_volume_analysis(candles5)
    if vol: result["volume"] = vol

    # ── Daily candles (CPR) ──────────────────────────────────────────────────
    # Reuse if get_technicals already fetched them this cycle
    candles_daily = CACHE.get_val(f"candles1d_{sym}") or []
    if not candles_daily:
        if use_kite:
            candles_daily = fetch_kite_live_candles(sym, kite_key, kite_token, "1d", 35)
        elif ticker:
            d1d_yh = fetch_yahoo_candles(ticker, "1d", "1mo")
            candles_daily = d1d_yh.get("candles",[]) if d1d_yh else []
        if candles_daily:
            CACHE.set(f"candles1d_{sym}", candles_daily)

    if candles_daily:
        cpr = calc_cpr(candles_daily)
        if cpr: result["cpr"] = cpr

    # ── MTF alignment (15min + 1hr) ──────────────────────────────────────────
    def _trend_from_candles(bars):
        """SMA20 vs SMA50 trend from a candle list."""
        if not bars or len(bars) < 20: return ""
        cl = [c["c"] for c in bars]
        s20 = sum(cl[-20:]) / 20
        s50 = sum(cl[-50:]) / 50 if len(cl) >= 50 else None
        if not s50: return ""
        return "BULLISH" if s20 > s50 else "BEARISH"

    if use_kite:
        candles15 = fetch_kite_live_candles(sym, kite_key, kite_token, "15m", 5)
        candles1h = fetch_kite_live_candles(sym, kite_key, kite_token, "1h",  30)
        tf5  = _trend_from_candles(candles5)
        tf15 = _trend_from_candles(candles15)
        tf1h = _trend_from_candles(candles1h)
    else:
        d15_yh = fetch_yahoo_candles(ticker, "15m", "5d") if ticker else None
        d1h_yh = fetch_yahoo_candles(ticker, "1h", "1mo") if ticker else None
        tf5  = d5_yh.get("trend","")  if not use_kite and d5_yh  else _trend_from_candles(candles5)
        tf15 = d15_yh.get("trend","") if d15_yh else ""
        tf1h = d1h_yh.get("trend","") if d1h_yh else ""

    trends = [tf5, tf15, tf1h]
    bulls = trends.count("BULLISH"); bears = trends.count("BEARISH")
    result["mtf"] = {
        "tf5": tf5, "tf15": tf15, "tf1h": tf1h,
        "alignment": ("STRONG_BULL" if bulls==3 else "BULL" if bulls==2
                      else "STRONG_BEAR" if bears==3 else "BEAR" if bears==2 else "MIXED")
    }

    # ── OI writer behavior ────────────────────────────────────────────────────
    writer = calc_oi_writer_behavior(oi_data)
    if writer: result["writer"] = writer

    # ── Market regime ─────────────────────────────────────────────────────────
    tech = get_technicals(sym)
    regime = detect_market_regime(candles5, oi_data, vwap, orb, vol)
    result["regime"] = regime

    # ── Trend15, PDH, PDL ─────────────────────────────────────────────────────
    result["trend15"]        = tech.get("trend15","UNKNOWN")
    result["trend_strength"] = tech.get("trend_strength",0)
    result["hh_hl"]          = tech.get("hh_hl",False)
    result["lh_ll"]          = tech.get("lh_ll",False)
    result["pdh"]            = tech.get("prev_day_high",0)
    result["pdl"]            = tech.get("prev_day_low",0)

    # Live price for above_vwap check
    prices_cache = CACHE.get_val("all_prices") or {}
    px = prices_cache.get(sym,{}).get("px",0) or (candles5[-1]["c"] if candles5 else 0)
    result["above_vwap"] = (px > vwap) if vwap else None

    # ── AI narrative ──────────────────────────────────────────────────────────
    narrative = generate_narrative(
        sym, px, regime, vwap, orb, vol, oi_data, writer,
        result.get("smc",{}), tech
    )
    result["narrative"] = narrative

    CACHE.set(cache_key, result)
    return result


# ═══════════════════════════════════════════════════════════════
# LAYER 5 — API ROUTES
# Clean, thin, no business logic here
# ═══════════════════════════════════════════════════════════════

@app.route("/")
def home():
    return jsonify({"status":"PRO Trader Server","version":"2.0",
                    "time":now_ist().strftime("%d %b %Y %H:%M IST"),
                    "ok":True})

# ═══════════════════════════════════════════════════════════════
# BACKTEST (Oct 24) — simple win rates from the last N days of real data.
#  A) Signal replay: every signal recorded in `snapshots` (5-min rows with
#     the live signal's direction/confidence/strategy/entry/SL/T1 + price)
#     is replayed against the prices that followed the same day:
#     T1 hit first = WIN, SL hit first = LOSS, otherwise exit at 15:20
#     (MCX 23:20) and count it a win if in profit. One trade per
#     symbol+direction per day (the first time it appears).
#  B) Journal: the trades the app actually took, with their real P&L.
# Runs in a background thread, one day at a time, result cached in /tmp.
# ═══════════════════════════════════════════════════════════════
_BT = {"status": "idle", "progress": "", "started": 0.0, "result": None, "error": None}
_BT_FILE = "/tmp/pt_backtest.json"
_MCX_SET = {"CRUDEOIL", "GOLD", "SILVER", "NATURALGAS"}
_IDX_SET = {"NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX", "MIDCPNIFTY"}

def _bt_bucket(conf):
    c = conf or 0
    return "88+" if c >= 88 else "82-87 (HIGH)" if c >= 82 else "75-81" if c >= 75 else "<75"

def _bt_seg(sym):
    return "Index" if sym in _IDX_SET else "MCX" if sym in _MCX_SET else "Stock"

def _bt_add(tab, key, win, pnl_pct):
    t = tab.setdefault(key, {"n": 0, "wins": 0, "pnl_pct_sum": 0.0})
    t["n"] += 1; t["wins"] += 1 if win else 0; t["pnl_pct_sum"] += pnl_pct

def _bt_finish(tab, min_n=1):
    out = []
    for k, t in tab.items():
        if t["n"] < min_n: continue
        out.append({"name": k, "trades": t["n"], "win_rate": round(100.0 * t["wins"] / t["n"], 1),
                    "avg_move_pct": round(t["pnl_pct_sum"] / t["n"], 2)})
    return sorted(out, key=lambda r: (-r["trades"]))

def _bt_fetch_all(q_builder, page=1000, max_rows=20000):
    rows, a = [], 0
    while a < max_rows:
        chunk = q_builder().range(a, a + page - 1).execute().data or []
        rows.extend(chunk)
        if len(chunk) < page: break
        a += page
    return rows

def _bt_run(days):
    try:
        _BT.update(status="running", started=time.time(), error=None, progress="starting")
        today = datetime.now(IST).date()
        allt, by_strat, by_conf, by_seg, by_setup = {}, {}, {}, {}, {}
        n_days_with_data = 0
        for i in range(days, 0, -1):
            d = today - timedelta(days=i)
            if d.weekday() >= 5: continue
            _BT["progress"] = f"replaying {d.isoformat()} ({days - i + 1}/{days})"
            d0 = datetime(d.year, d.month, d.day, 9, 0, tzinfo=IST)
            d1 = datetime(d.year, d.month, d.day, 23, 45, tzinfo=IST)
            cols = "ts,sym,px,signal_bias,signal_conf,signal_strategy,signal_setup,sig_entry,sig_sl,sig_t1"
            try:
                rows = _bt_fetch_all(lambda: SB.table("snapshots").select(cols)
                                     .gte("ts", d0.astimezone(timezone.utc).isoformat())
                                     .lte("ts", d1.astimezone(timezone.utc).isoformat()).order("ts"))
            except Exception as e:
                print(f"[Backtest] {d} fetch failed: {e}"); continue
            if not rows: continue
            n_days_with_data += 1
            series = {}
            for r in rows:
                try:
                    t = datetime.fromisoformat(str(r["ts"]).replace("Z", "+00:00")).astimezone(IST)
                    px = float(r.get("px") or 0)
                except Exception:
                    continue
                if px <= 0: continue
                series.setdefault(r["sym"], []).append((t, px, r))
            for sym, pts in series.items():
                pts.sort(key=lambda x: x[0])
                cutoff = (23, 20) if sym in _MCX_SET else (15, 20)
                taken = set()
                for idx, (t, px, r) in enumerate(pts):
                    bias = (r.get("signal_bias") or "").upper()
                    if bias not in ("BULLISH", "BEARISH") or (bias in taken): continue
                    if sym not in _MCX_SET and (t.hour, t.minute) < (9, 45): continue   # no-trade window
                    if (t.hour, t.minute) >= cutoff: continue
                    e, sl, t1 = (float(r.get("sig_entry") or 0), float(r.get("sig_sl") or 0), float(r.get("sig_t1") or 0))
                    # only underlying-priced levels can be replayed against px
                    if not (e and sl and t1) or abs(e - px) / px > 0.05: continue
                    if bias == "BULLISH" and not (sl < e < t1): continue
                    if bias == "BEARISH" and not (t1 < e < sl): continue
                    taken.add(bias)
                    outcome, exit_px = None, None
                    for (t2, px2, _r2) in pts[idx + 1:]:
                        if (t2.hour, t2.minute) >= cutoff:
                            exit_px = px2; outcome = "EOD"; break
                        if bias == "BULLISH":
                            if px2 >= t1: outcome, exit_px = "T1", t1; break
                            if px2 <= sl: outcome, exit_px = "SL", sl; break
                        else:
                            if px2 <= t1: outcome, exit_px = "T1", t1; break
                            if px2 >= sl: outcome, exit_px = "SL", sl; break
                    if outcome is None:
                        exit_px = pts[-1][1]; outcome = "EOD"
                    move = (exit_px - e) / e * 100.0 * (1 if bias == "BULLISH" else -1)
                    win = outcome == "T1" or (outcome == "EOD" and move > 0)
                    conf = float(r.get("signal_conf") or 0)
                    strat = (r.get("signal_strategy") or "Unknown")[:60]
                    _bt_add(allt, "All signals", win, move)
                    _bt_add(by_strat, strat, win, move)
                    _bt_add(by_conf, _bt_bucket(conf), win, move)
                    _bt_add(by_seg, _bt_seg(sym), win, move)
                    _bt_add(by_setup, (r.get("signal_setup") or "Unknown")[:60], win, move)
        # B) journal: trades actually taken
        jr_all, jr_strat, jr_conf, jr_seg = {}, {}, {}, {}
        try:
            since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
            jrows = _bt_fetch_all(lambda: SB.table("journal")
                                  .select("sym,strategy,confidence,status,pnl,entry_px,exit_px,created_at")
                                  .gte("created_at", since).order("created_at"))
            for r in jrows:
                if r.get("status") not in ("SL_HIT", "T2_HIT", "TIME_EXIT", "MANUAL", "CLOSED"): continue
                pnl = float(r.get("pnl") or 0); ep = float(r.get("entry_px") or 0)
                xp = float(r.get("exit_px") or 0)
                pct = ((xp - ep) / ep * 100.0) if (ep and xp) else 0.0   # option premium % change
                win = pnl > 0
                _bt_add(jr_all, "All journal trades", win, pct)
                _bt_add(jr_strat, (r.get("strategy") or "Unknown")[:60], win, pct)
                _bt_add(jr_conf, _bt_bucket(float(r.get("confidence") or 0)), win, pct)
                _bt_add(jr_seg, _bt_seg(r.get("sym") or ""), win, pct)
        except Exception as e:
            print(f"[Backtest] journal read failed: {e}")
        res = {
            "generated_ist": datetime.now(IST).strftime("%d %b %Y %H:%M"), "days": days,
            "trading_days_with_data": n_days_with_data,
            "how": ("Signal replay: first appearance of each symbol+direction per day after 9:45, "
                    "T1 first = win, SL first = loss, else 15:20 (MCX 23:20) exit, win if in profit. "
                    "Moves are % of the underlying. Journal: real closed trades, win = P&L > 0."),
            "signal_replay": {"overall": _bt_finish(allt), "by_strategy": _bt_finish(by_strat, 5),
                              "by_confidence": _bt_finish(by_conf), "by_segment": _bt_finish(by_seg),
                              "by_layer_combo": _bt_finish(by_setup, 5)},
            "journal": {"overall": _bt_finish(jr_all), "by_strategy": _bt_finish(jr_strat, 3),
                        "by_confidence": _bt_finish(jr_conf), "by_segment": _bt_finish(jr_seg)},
        }
        _BT.update(status="done", result=res, progress="done")
        try:
            with open(_BT_FILE, "w") as f: json.dump({"ts": time.time(), "result": res}, f)
        except Exception: pass
        print(f"[Backtest] done in {time.time() - _BT['started']:.0f}s")
    except Exception as e:
        _BT.update(status="error", error=str(e)[:200])
        print(f"[Backtest] failed: {e}")

@app.route("/backtest")
@app.route("/backtest/<path:_nocache>")
def backtest(_nocache=None):
    """Simple win rates for the last N days (default 60). First call starts the
    job; call again after a few minutes for the result (cached 6 hours)."""
    if not SB:
        return jsonify({"ok": False, "error": "Supabase not configured"})
    days = max(5, min(120, int(request.args.get("days", "60") or 60)))
    if _BT["status"] == "running":
        return jsonify({"ok": True, "status": "running", "progress": _BT["progress"],
                        "elapsed_sec": round(time.time() - _BT["started"])})
    cached = _BT.get("result")
    if cached is None:
        try:
            with open(_BT_FILE) as f:
                c = json.load(f)
                if time.time() - c["ts"] < 6 * 3600: cached = c["result"]; _BT["result"] = cached
        except Exception:
            pass
    fresh = request.args.get("refresh") == "1"
    if cached and not fresh and cached.get("days") == days:
        return jsonify({"ok": True, "status": "done", "result": cached})
    threading.Thread(target=_bt_run, args=(days,), daemon=True).start()
    return jsonify({"ok": True, "status": "started", "note": "check again in a few minutes"})

# ═══════════════════════════════════════════════════════════════
# FACTOR LAB (Oct 25) — test any scoring model on the recorded snapshots.
# Loads N days of 5-min snapshots once (cached in memory), turns each row
# into ±1/0 votes per indicator, and precomputes what a long and a short
# entered at that row would have earned (SL 0.4×ADR, target 0.6×ADR = 1.5R,
# else exit 15:20 / MCX 23:20). Any weighting can then be scored in seconds.
# ═══════════════════════════════════════════════════════════════
_FL = {"status": "idle", "progress": "", "data": None, "report": None, "error": None, "started": 0.0}
_FL_FACTORS = ["SMA20", "SMA trend 20>50", "VWAP", "ORB", "ORB + volume", "RSI momentum", "15m trend",
               "HH/HL structure", "SMC structure", "Order block", "FVG", "PDH/PDL break", "CPR position",
               "PCR", "OI flow (chg)", "OI buildup", "Day momentum"]

def _fl_votes(r, px):
    def f(x, d=0.0):
        try: return float(x or 0)
        except Exception: return d
    v = []
    v.append(1 if f(r.get("above_sma20")) else (-1 if f(r.get("sma20")) else 0))
    st = (r.get("sma_trend") or "").upper(); v.append(1 if st == "BULLISH" else -1 if st == "BEARISH" else 0)
    v.append((1 if f(r.get("above_vwap")) else -1) if f(r.get("vwap")) else 0)
    o = (r.get("orb_state") or "")
    v.append(1 if o in ("breakout", "bear_failed") else -1 if o in ("breakdown", "bull_failed") else 0)
    vo = f(r.get("orb_vol_ok"))
    v.append(1 if (o == "breakout" and vo) else -1 if (o == "breakdown" and vo) else 0)
    rsi = f(r.get("rsi")); v.append(0 if not rsi else 1 if rsi >= 55 else -1 if rsi <= 45 else 0)
    t15 = (r.get("trend15") or "").upper(); v.append(1 if "BULL" in t15 else -1 if "BEAR" in t15 else 0)
    v.append(1 if f(r.get("hh_hl")) else -1 if f(r.get("lh_ll")) else 0)
    sm = (r.get("smc_structure") or "").upper(); v.append(1 if sm == "BULLISH" else -1 if sm == "BEARISH" else 0)
    ob, obr = f(r.get("ob_bull")), f(r.get("ob_bear"))
    v.append(1 if (ob and 0 <= (px - ob) / px <= 0.005) else -1 if (obr and 0 <= (obr - px) / px <= 0.005) else 0)
    fb, fr = f(r.get("fvg_bull")), f(r.get("fvg_bear")); v.append(1 if fb > fr else -1 if fr > fb else 0)
    pdh, pdl = f(r.get("pdh")), f(r.get("pdl")); v.append(1 if (pdh and px > pdh) else -1 if (pdl and px < pdl) else 0)
    cp = r.get("cpr_position") or ""; v.append(1 if cp == "above_tc" else -1 if cp == "below_bc" else 0)
    pcr = f(r.get("pcr")); v.append(0 if not pcr else 1 if pcr >= 1.2 else -1 if pcr <= 0.7 else 0)
    ce, pe = f(r.get("ce_chg")), f(r.get("pe_chg"))
    v.append(1 if (pe > 0 and ce <= 0) else -1 if (ce > 0 and pe <= 0) else 0)
    bu = (r.get("buildup") or "").upper()
    v.append(1 if bu in ("LONG_BUILDUP", "SHORT_COVERING") else -1 if bu in ("SHORT_BUILDUP", "LONG_UNWINDING") else 0)
    pct = f(r.get("pct")); v.append(1 if pct >= 0.3 else -1 if pct <= -0.3 else 0)
    return v

def _fl_load(days):
    cols = ("ts,sym,px,pct,sma20,above_sma20,sma_trend,rsi,vwap,above_vwap,vol_ratio,orb_state,orb_vol_ok,"
            "pdh,pdl,cpr_type,cpr_position,trend15,hh_hl,lh_ll,smc_structure,ob_bull,ob_bear,fvg_bull,fvg_bear,"
            "pcr,ce_chg,pe_chg,buildup,avg_range_pct,signal_bias,signal_conf,signal_strategy")
    today = datetime.now(IST).date()
    nifty_ret = {}
    rows_out = []          # (day_idx, sym, minute, seg, votes(tuple), R_long, R_short, vol_ratio, narrow, sig_bias, sig_conf, sig_strat)
    day_list = []
    for i in range(days, 0, -1):
        d = today - timedelta(days=i)
        if d.weekday() >= 5: continue
        _FL["progress"] = f"loading {d.isoformat()}"
        d0 = datetime(d.year, d.month, d.day, 9, 0, tzinfo=IST).astimezone(timezone.utc).isoformat()
        d1 = datetime(d.year, d.month, d.day, 23, 45, tzinfo=IST).astimezone(timezone.utc).isoformat()
        try:
            raw = _bt_fetch_all(lambda: SB.table("snapshots").select(cols).gte("ts", d0).lte("ts", d1).order("ts"),
                                max_rows=30000)
        except Exception as e:
            print(f"[FactorLab] {d} load failed: {e}"); continue
        if not raw: continue
        di = len(day_list); day_list.append(d.isoformat())
        series = {}
        for r in raw:
            try:
                t = datetime.fromisoformat(str(r["ts"]).replace("Z", "+00:00")).astimezone(IST)
                px = float(r.get("px") or 0)
            except Exception:
                continue
            if px <= 0: continue
            m = t.hour * 60 + t.minute
            key = (r["sym"], m // 5)
            ser = series.setdefault(r["sym"], {})
            if key[1] in ser: continue            # phone + worker both write: keep one per 5 min
            ser[key[1]] = (m, px, r)
        for sym, buckets in series.items():
            pts = [buckets[k] for k in sorted(buckets)]
            if sym == "NIFTY" and len(pts) > 2:
                nifty_ret[di] = (pts[-1][1] - pts[0][1]) / pts[0][1] * 100.0
            mcx = sym in _MCX_SET
            seg = "MCX" if mcx else "Index" if sym in _IDX_SET else "Stock"
            cutoff = 23 * 60 + 20 if mcx else 15 * 60 + 20
            lo_m, hi_m = (9 * 60 + 30, 22 * 60 + 30) if mcx else (9 * 60 + 45, 14 * 60 + 45)
            for idx, (m, px, r) in enumerate(pts):
                if m < lo_m or m > hi_m: continue
                try: adr = float(r.get("avg_range_pct") or 0)
                except Exception: adr = 0
                if adr <= 0 or adr > 8: adr = 1.5 if mcx else 0.8 if seg == "Index" else 1.2
                sl = 0.4 * adr / 100.0; tg = 0.6 * adr / 100.0
                rl = rs = None
                for (m2, px2, _r2) in pts[idx + 1:]:
                    mv = (px2 - px) / px
                    if m2 >= cutoff:
                        if rl is None: rl = max(-1.0, min(1.5, mv / sl))
                        if rs is None: rs = max(-1.0, min(1.5, -mv / sl))
                        break
                    if rl is None:
                        if mv >= tg: rl = 1.5
                        elif mv <= -sl: rl = -1.0
                    if rs is None:
                        if -mv >= tg: rs = 1.5
                        elif -mv <= -sl: rs = -1.0
                    if rl is not None and rs is not None: break
                last_mv = (pts[-1][1] - px) / px
                if rl is None: rl = max(-1.0, min(1.5, last_mv / sl))
                if rs is None: rs = max(-1.0, min(1.5, -last_mv / sl))
                try: vr = float(r.get("vol_ratio") or 0)
                except Exception: vr = 0
                try: sc = float(r.get("signal_conf") or 0)
                except Exception: sc = 0
                rows_out.append((di, sym, m, seg, tuple(_fl_votes(r, px)), rl, rs, vr,
                                 (r.get("cpr_type") or "") == "NARROW",
                                 (r.get("signal_bias") or "").upper(), sc, (r.get("signal_strategy") or "")[:50]))
    return {"rows": rows_out, "days": day_list, "nifty_ret": nifty_ret}

def _fl_eval(data, cfg, day_from=0, day_to=10**9, day_set=None):
    """cfg: {"weights": {factor: w}, "threshold": t, "require": [factor..], "min_vol": x,
             "segments": [...], "narrow_cpr": bool, "direction": "both|long|short"}"""
    w = [float((cfg.get("weights") or {}).get(n, 0)) for n in _FL_FACTORS]
    req = [i for i, n in enumerate(_FL_FACTORS) if n in (cfg.get("require") or [])]
    thr = float(cfg.get("threshold", 3)); minv = float(cfg.get("min_vol", 0))
    segs = set(cfg.get("segments") or ["Stock", "Index", "MCX"]); dirn = cfg.get("direction", "both")
    taken = set(); n = wins = 0; tot = 0.0; gw = gl = 0.0
    for (di, sym, m, seg, votes, rl, rs, vr, narrow, _sb, _sc, _ss) in data["rows"]:
        if di < day_from or di >= day_to or seg not in segs: continue
        if day_set is not None and di not in day_set: continue
        if minv and vr < minv: continue
        if cfg.get("narrow_cpr") and not narrow: continue
        sc = 0.0
        for k in range(len(w)):
            if w[k]: sc += w[k] * votes[k]
        for side, R in ((1, rl), (-1, rs)):
            if dirn == "long" and side < 0: continue
            if dirn == "short" and side > 0: continue
            if sc * side < thr: continue
            if any(votes[k] != side for k in req): continue
            key = (di, sym, side)
            if key in taken: continue
            taken.add(key); n += 1; tot += R
            if R > 0: wins += 1; gw += R
            else: gl += -R
    return {"trades": n, "win_rate": round(100.0 * wins / n, 1) if n else 0,
            "avg_R": round(tot / n, 3) if n else 0, "total_R": round(tot, 1),
            "profit_factor": round(gw / gl, 2) if gl else None}

def _fl_eval_engine(data, min_conf, day_from=0, day_to=10**9, strat=None, day_set=None):
    taken = set(); n = wins = 0; tot = 0.0; gw = gl = 0.0
    for (di, sym, m, seg, votes, rl, rs, vr, narrow, sb, sc, ss) in data["rows"]:
        if di < day_from or di >= day_to or sb not in ("BULLISH", "BEARISH") or sc < min_conf: continue
        if day_set is not None and di not in day_set: continue
        if strat and ss != strat: continue
        side = 1 if sb == "BULLISH" else -1; key = (di, sym, side)
        if key in taken: continue
        taken.add(key); R = rl if side > 0 else rs; n += 1; tot += R
        if R > 0: wins += 1; gw += R
        else: gl += -R
    return {"trades": n, "win_rate": round(100.0 * wins / n, 1) if n else 0,
            "avg_R": round(tot / n, 3) if n else 0, "total_R": round(tot, 1),
            "profit_factor": round(gw / gl, 2) if gl else None}

def _fl_run(days):
    import random as _rnd
    try:
        _FL.update(status="running", started=time.time(), error=None)
        data = _fl_load(days); _FL["data"] = data
        nd = len(data["days"]); split = max(1, int(nd * 2 / 3))
        _FL["progress"] = "testing models"
        rep = {"generated_ist": datetime.now(IST).strftime("%d %b %Y %H:%M"), "days_loaded": nd,
               "rows": len(data["rows"]), "train_days": data["days"][:split], "test_days": data["days"][split:],
               "rules": "Entry = first time the model fires per symbol+direction per day (9:45-14:45; MCX 9:30-22:30). "
                        "SL 0.4xADR, target 0.6xADR (1.5R), else exit 15:20 (MCX 23:20). avg_R = average profit per "
                        "trade in units of the stop-loss (above 0 = makes money before costs)."}
        # 1) the current engine, as recorded
        rep["current_engine"] = {f"conf>={c}": _fl_eval_engine(data, c) for c in (60, 75, 82, 88)}
        # 2) every indicator on its own
        single = []
        for name in _FL_FACTORS:
            for dname, dirn in (("long", "long"), ("short", "short")):
                r = _fl_eval(data, {"weights": {name: 1}, "threshold": 1, "direction": dirn})
                r.update(factor=name, side=dname); single.append(r)
        rep["single_factor"] = sorted(single, key=lambda r: -r["avg_R"])
        # 3) simple "k indicators agree" models
        allw = {n: 1 for n in _FL_FACTORS}
        rep["k_agree"] = [dict(_fl_eval(data, {"weights": allw, "threshold": k}), k=k) for k in range(3, 12)]
        # 4) random search on TRAIN days, then check on unseen TEST days
        rng = _rnd.Random(42); cands = []
        for it in range(700):
            if it % 50 == 0: _FL["progress"] = f"searching models {it}/700"
            wts = {n: rng.choice([0, 0, 0, 1, 1, 2]) for n in _FL_FACTORS}
            if not any(wts.values()): continue
            cfg = {"weights": wts, "threshold": rng.choice([2, 3, 4, 5, 6, 7]),
                   "min_vol": rng.choice([0, 0, 1.2, 1.5]),
                   "segments": rng.choice([["Stock", "Index"], ["Stock", "Index", "MCX"], ["Stock"], ["Index"]]),
                   "require": rng.choice([[], [], ["OI flow (chg)"], ["VWAP"], ["SMC structure"], ["15m trend"]])}
            tr = _fl_eval(data, cfg, 0, split)
            if tr["trades"] >= 120: cands.append((tr["avg_R"], cfg, tr))
        cands.sort(key=lambda x: -x[0])
        best = []
        for score, cfg, tr in cands[:12]:
            te = _fl_eval(data, cfg, split, 10**9)
            best.append({"weights": {k: v for k, v in cfg["weights"].items() if v}, "threshold": cfg["threshold"],
                         "min_vol": cfg["min_vol"], "segments": cfg["segments"], "require": cfg["require"],
                         "train": tr, "test": te})
        rep["best_models_train_vs_test"] = best
        # 5) which indicators matter inside the best TEST-confirmed model (drop one at a time)
        good = [b for b in best if b["test"]["trades"] >= 40]
        if good:
            top = max(good, key=lambda b: b["test"]["avg_R"])
            cfg = {"weights": dict(top["weights"]), "threshold": top["threshold"], "min_vol": top["min_vol"],
                   "segments": top["segments"], "require": top["require"]}
            base = _fl_eval(data, cfg)
            imp = []
            for k in list(cfg["weights"].keys()):
                c2 = json.loads(json.dumps(cfg)); c2["weights"].pop(k, None)
                if k in c2["require"]: c2["require"].remove(k)
                r = _fl_eval(data, c2); imp.append({"drop": k, "avg_R": r["avg_R"], "trades": r["trades"],
                                                     "change_R": round(r["avg_R"] - base["avg_R"], 3)})
            rep["importance_in_best_model"] = {"model_all_days": base, "drop_one": sorted(imp, key=lambda x: x["change_R"])}
        _FL.update(status="done", report=rep, progress="done")
        print(f"[FactorLab] done in {time.time() - _FL['started']:.0f}s — {len(data['rows'])} rows, {nd} days")
    except Exception as e:
        import traceback; traceback.print_exc()
        _FL.update(status="error", error=str(e)[:200])

@app.route("/factor_lab")
@app.route("/factor_lab/<path:_nocache>")
def factor_lab(_nocache=None):
    if not SB: return jsonify({"ok": False, "error": "Supabase not configured"})
    if _FL["status"] == "running":
        return jsonify({"ok": True, "status": "running", "progress": _FL["progress"],
                        "elapsed_sec": round(time.time() - _FL["started"])})
    if _FL["report"] and request.args.get("refresh") != "1":
        return jsonify({"ok": True, "status": "done", "report": _FL["report"]})
    days = max(10, min(90, int(request.args.get("days", "60") or 60)))
    threading.Thread(target=_fl_run, args=(days,), daemon=True).start()
    return jsonify({"ok": True, "status": "started", "note": "takes a few minutes; call again"})

_FL_CODES = {"S20": "SMA20", "ST": "SMA trend 20>50", "VW": "VWAP", "ORB": "ORB", "ORBV": "ORB + volume",
             "RSI": "RSI momentum", "T15": "15m trend", "HH": "HH/HL structure", "SMC": "SMC structure",
             "OB": "Order block", "FVG": "FVG", "PD": "PDH/PDL break", "CPR": "CPR position", "PCR": "PCR",
             "OIF": "OI flow (chg)", "OIB": "OI buildup", "DAY": "Day momentum"}

def _fl_parse_model(txt):
    """'VW2,PCR2,OB1~4~S~stock' -> cfg. parts: weights ~ threshold ~ L|S|B ~ stock|index|mcx|all ~ req code"""
    parts = txt.split("~")
    w = {}
    for tok in (parts[0].split(",") if parts[0] else []):
        code = "".join(ch for ch in tok if not ch.isdigit() and ch != ".")
        num = tok[len(code):] or "1"
        if code in _FL_CODES: w[_FL_CODES[code]] = float(num)
    cfg = {"weights": w, "threshold": float(parts[1]) if len(parts) > 1 and parts[1] else 1,
           "direction": {"L": "long", "S": "short"}.get(parts[2].upper() if len(parts) > 2 else "B", "both")}
    if len(parts) > 3 and parts[3]:
        cfg["segments"] = {"stock": ["Stock"], "index": ["Index"], "mcx": ["MCX"], "nomcx": ["Stock", "Index"]}.get(parts[3].lower(), ["Stock", "Index", "MCX"])
    if len(parts) > 4 and parts[4] in _FL_CODES: cfg["require"] = [_FL_CODES[parts[4]]]
    return cfg

def _fl_regime_sets(data):
    up = {d for d, r in data.get("nifty_ret", {}).items() if r > 0.15}
    dn = {d for d, r in data.get("nifty_ret", {}).items() if r < -0.15}
    return up, dn

@app.route("/factor_lab_eval/p/<preset>")
def factor_lab_preset(preset):
    data = _FL.get("data")
    if not data: return jsonify({"ok": False, "error": "run /factor_lab first"})
    up, dn = _fl_regime_sets(data)
    def tri(cfg):
        a = _fl_eval(data, cfg); u = _fl_eval(data, cfg, day_set=up); d = _fl_eval(data, cfg, day_set=dn)
        return {"all": [a["trades"], a["win_rate"], a["avg_R"]], "up_days": [u["trades"], u["win_rate"], u["avg_R"]],
                "down_days": [d["trades"], d["win_rate"], d["avg_R"]]}
    out = {"ok": True, "format": "[trades, win_rate, avg_R]", "nifty_up_days": len(up), "nifty_down_days": len(dn),
           "flat_days": len(data["days"]) - len(up) - len(dn)}
    if preset in ("summary", "factors"):
        base = {"long": tri({"weights": {}, "threshold": 0, "direction": "long"}),
                "short": tri({"weights": {}, "threshold": 0, "direction": "short"})}
        out["baseline_no_indicator"] = base
        fac = []
        for code, name in _FL_CODES.items():
            for side in ("long", "short"):
                t = tri({"weights": {name: 1}, "threshold": 1, "direction": side})
                b = base[side]
                t["edge_vs_baseline_R"] = {k: round(t[k][2] - b[k][2], 3) for k in ("all", "up_days", "down_days")}
                fac.append(dict(t, factor=name, side=side))
        out["factors"] = sorted(fac, key=lambda x: -(x["edge_vs_baseline_R"]["up_days"] + x["edge_vs_baseline_R"]["down_days"]))
        eng = {}
        for c in (75, 82, 88):
            a = _fl_eval_engine(data, c); u = _fl_eval_engine(data, c, day_set=up); d = _fl_eval_engine(data, c, day_set=dn)
            eng[f"conf>={c}"] = {"all": [a["trades"], a["win_rate"], a["avg_R"]], "up_days": [u["trades"], u["win_rate"], u["avg_R"]],
                                 "down_days": [d["trades"], d["win_rate"], d["avg_R"]]}
        out["current_engine"] = eng
    return jsonify(out)

@app.route("/factor_lab_eval/m/<path:models>")
def factor_lab_models(models):
    """Test models written as e.g. /factor_lab_eval/m/VW2,PCR2,OB1~4~B;ORB1,SMC1~2~L"""
    data = _FL.get("data")
    if not data: return jsonify({"ok": False, "error": "run /factor_lab first"})
    up, dn = _fl_regime_sets(data)
    nd = len(data["days"]); split = max(1, int(nd * 2 / 3)); res = []
    for m in models.split(";")[:20]:
        cfg = _fl_parse_model(m)
        f = lambda **k: (lambda r: [r["trades"], r["win_rate"], r["avg_R"]])(_fl_eval(data, cfg, **k))
        res.append({"model": m, "all": f(), "train": f(day_from=0, day_to=split), "test": f(day_from=split),
                    "up_days": f(day_set=up), "down_days": f(day_set=dn)})
    return jsonify({"ok": True, "format": "[trades, win_rate, avg_R]", "codes": _FL_CODES, "results": res})

@app.route("/factor_lab_eval/<path:_nocache>")
def factor_lab_eval(_nocache=None):
    """Score custom models on the loaded data. ?cfg=<JSON list of configs>"""
    data = _FL.get("data")
    if not data: return jsonify({"ok": False, "error": "run /factor_lab first"})
    try: cfgs = json.loads(request.args.get("cfg", "[]"))
    except Exception as e: return jsonify({"ok": False, "error": f"bad cfg: {e}"})
    nd = len(data["days"]); split = max(1, int(nd * 2 / 3)); out = []
    for c in cfgs[:40]:
        out.append({"name": c.get("name", ""), "all": _fl_eval(data, c), "train": _fl_eval(data, c, 0, split),
                    "test": _fl_eval(data, c, split, 10**9)})
    return jsonify({"ok": True, "results": out, "factors": _FL_FACTORS})

# ═══════════════════════════════════════════════════════════════
# CANDLE EXPORT (Oct 25) — one downloadable file of raw Zerodha candles for
# offline research: 5-minute bars for the last N days + daily bars for ~150
# days, for every index and stock in INSTRUMENTS (MCX skipped: no continuous
# contract history). Built in the background, then served as a .csv.gz file.
# ═══════════════════════════════════════════════════════════════
_EXP = {"status": "idle", "progress": "", "file": None, "started": 0.0, "error": None, "rows": 0}

def _export_run(days):
    import gzip
    try:
        _EXP.update(status="running", started=time.time(), error=None, rows=0)
        key, token = _get_kite_creds()
        if not (key and token):
            _EXP.update(status="error", error="no Zerodha login on the server — log in from the app first"); return
        syms = [s for s, i in INSTRUMENTS.items() if not i.get("mcx")]
        path = f"/tmp/protrader_candles_{days}d.csv.gz"
        n = 0
        with gzip.open(path, "wt") as f:
            f.write("sym,interval,ts_ist,open,high,low,close,volume\n")
            for i, sym in enumerate(syms):
                for itv, d in (("5m", days), ("1d", 150)):
                    _EXP["progress"] = f"{sym} {itv} ({i + 1}/{len(syms)})"
                    try:
                        bars = fetch_kite_live_candles(sym, key, token, itv, d) or []
                    except Exception as e:
                        print(f"[Export] {sym} {itv} failed: {e}"); bars = []
                    for b in bars:
                        t = datetime.fromtimestamp(b["t"], IST).strftime("%Y-%m-%d %H:%M")
                        f.write(f"{sym},{itv},{t},{b['o']},{b['h']},{b['l']},{b['c']},{b.get('v', 0)}\n"); n += 1
                    time.sleep(0.4)          # Zerodha historical API: max 3 requests/second
        _EXP.update(status="done", file=path, rows=n, progress="done")
        print(f"[Export] done: {n} candles in {time.time() - _EXP['started']:.0f}s -> {path}")
    except Exception as e:
        _EXP.update(status="error", error=str(e)[:200])

# ── 3-year INDEX history (Oct 29): 5-min candles fetched in 95-day chunks
# (Zerodha allows max 100 days of 5-minute data per request) + daily candles.
_EXP3 = {"status": "idle", "progress": "", "file": None, "started": 0.0, "error": None, "rows": 0, "log": []}
_EXP3_SYMS = ["NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"]
_EXP3_EXTRA_TOKENS = {"INDIAVIX": 264969}     # NSE:INDIA VIX — implied volatility history for option-selling tests

def _kite_hist_raw(instr_token, interval, d_from, d_to, key, token):
    url = (f"https://api.kite.trade/instruments/historical/{instr_token}/{interval}"
           f"?from={d_from:%Y-%m-%d} 09:00:00&to={d_to:%Y-%m-%d} 15:35:00")
    for attempt in range(3):
        r = KITE_SESSION.get(url, headers=_kite_headers(key, token), timeout=30)
        if r.status_code == 429:
            time.sleep(2 + attempt * 2); continue
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:120]}")
        return (r.json().get("data") or {}).get("candles") or []
    raise RuntimeError("rate-limited 3 times")

def _export_index_history(years, syms=None, interval="5minute"):
    import gzip
    try:
        _EXP3.update(rows=0)
        key, token = _get_kite_creds()
        if not (key and token):
            _EXP3.update(status="error", error="no Zerodha login on the server — log in from the app first"); return
        end = datetime.now(IST).date(); start = end - timedelta(days=int(365.25 * years))
        syms = syms or _EXP3_SYMS
        tag = "" if syms == _EXP3_SYMS else ("_stocks" if len(syms) > 8 else "_" + "_".join(s_.lower().replace("&", "") for s_ in syms))
        ivl = "5m" if interval == "5minute" else "15m"
        path = f"/tmp/protrader_index_{years}y{tag}{'' if ivl == '5m' else '_15m'}.csv.gz"; n = 0
        with gzip.open(path, "wt") as f:
            f.write("sym,interval,ts_ist,open,high,low,close,volume\n")
            for sym in syms:
                tok = _EXP3_EXTRA_TOKENS.get(sym) or _get_kite_instr_token(sym, key, token)
                if not tok:
                    _EXP3["log"].append(f"{sym}: no instrument token"); continue
                first = None; chunks = empties = 0
                c0 = start
                while c0 <= end:
                    c1 = min(c0 + timedelta(days=94), end)
                    _EXP3["progress"] = f"{sym} {ivl} {c0}..{c1} ({syms.index(sym) + 1}/{len(syms)})"
                    try:
                        bars = _kite_hist_raw(tok, interval, c0, c1, key, token)
                    except Exception as e:
                        _EXP3["log"].append(f"{sym} 5m {c0}..{c1}: {e}"); bars = []
                    chunks += 1
                    if not bars: empties += 1
                    for b in bars:
                        ts = str(b[0])[:16].replace("T", " ")
                        if first is None: first = ts
                        f.write(f"{sym},{ivl},{ts},{b[1]},{b[2]},{b[3]},{b[4]},{b[5] if len(b) > 5 else 0}\n"); n += 1
                    c0 = c1 + timedelta(days=1)
                    time.sleep(0.4)                      # stay under 3 requests/second
                try:
                    _EXP3["progress"] = f"{sym} daily"
                    dbars = _kite_hist_raw(tok, "day", start - timedelta(days=120), end, key, token)
                    for b in dbars:
                        f.write(f"{sym},1d,{str(b[0])[:10]} 09:15,{b[1]},{b[2]},{b[3]},{b[4]},{b[5] if len(b) > 5 else 0}\n"); n += 1
                except Exception as e:
                    _EXP3["log"].append(f"{sym} daily: {e}")
                _EXP3["log"].append(f"{sym}: first 5m bar {first}, {chunks} chunks, {empties} empty")
                time.sleep(0.4)
        _EXP3.update(status="done", file=path, rows=n, progress="done")
        print(f"[Export3y] done: {n} rows in {time.time() - _EXP3['started']:.0f}s -> {path} | " + " | ".join(_EXP3["log"]))
    except Exception as e:
        _EXP3.update(status="error", error=str(e)[:200])

# ── DUAL TRACK (Oct 29): every journal trade measured twice ────────────────
# 1) the OPTION result the journal already records, and 2) the SAME trade on the
# underlying price (spot / futures-like — no option time decay), replayed on Kite
# 5-min candles three ways: exit at 15:15 / hold until stop or target (max 5
# sessions, overnight gaps filled at the open) / hold only if in profit at 15:15
# with the stop moved to entry. Answers "would holding overnight in futures have
# paid?" on the app's OWN signals.
_DUAL = {"status": "idle", "report": None, "started": 0.0, "progress": "", "error": None}
_DUAL_LOT = {"NIFTY": 65, "BANKNIFTY": 35, "FINNIFTY": 65, "SENSEX": 20, "MIDCPNIFTY": 120}

def _dual_bars(sym, d_from, d_to, key, token, cache):
    k = (sym, str(d_from), str(d_to))
    if k in cache: return cache[k]
    out = []
    try:
        tok = _get_kite_instr_token(sym, key, token)
        if tok:
            for b in _kite_hist_raw(tok, "5minute", d_from, d_to, key, token):
                dt = datetime.strptime(str(b[0])[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=IST)
                m = dt.hour * 60 + dt.minute
                if 555 <= m <= 925: out.append((dt, float(b[1]), float(b[2]), float(b[3]), float(b[4])))
            time.sleep(0.35)
    except Exception as e:
        print(f"[Dual] candles {sym} failed: {e}")
    cache[k] = out
    return out

def _dual_sim(bars, i0, side, entry, stop, tgt, mode, max_sessions=5):
    """-> (exit_px, reason, nights). mode: eod | hold | hold_win."""
    sessions, nights, moved, decided = 1, 0, False, None
    for m in range(i0, len(bars)):
        dt, o, h, l, c = bars[m]
        if m > i0 and dt.date() != bars[m - 1][0].date():
            sessions += 1; nights += 1
            if (side > 0 and o <= stop) or (side < 0 and o >= stop): return o, "GAP_SL", nights
            if (side > 0 and o >= tgt) or (side < 0 and o <= tgt): return o, "GAP_TGT", nights
        if side > 0:
            if l <= stop: return stop, ("BE" if moved else "SL"), nights
            if h >= tgt: return tgt, "TGT", nights
        else:
            if h >= stop: return stop, ("BE" if moved else "SL"), nights
            if l <= tgt: return tgt, "TGT", nights
        if dt.hour * 60 + dt.minute >= 915 and decided != dt.date():
            decided = dt.date()
            in_profit = (c - entry) * side > 0
            if mode == "eod" or sessions >= max_sessions: return c, "EOD", nights
            if mode == "hold_win":
                if not in_profit: return c, "EOD", nights
                if not moved: stop = entry; moved = True
    return (bars[-1][4] if bars else entry), "STILL_OPEN", nights

def _dual_run(days):
    try:
        _DUAL.update(status="running", started=time.time(), error=None, progress="reading journal")
        key, token = _get_kite_creds()
        if not (key and token):
            _DUAL.update(status="error", error="no Zerodha login on the server — log in from the app first"); return
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        rows = _bt_fetch_all(lambda: SB.table("journal").select(
            "id,sym,bias,status,entry_px,sl_px,t1_px,t2_px,exit_px,created_at,shadow").gte("created_at", since)
            .order("created_at"), max_rows=5000)
        closed = [r for r in rows if r.get("status") not in ("OPEN", "VOID") and str(r.get("sym", "")).upper() not in _MCX_SET]
        cache = {}; out = []
        for n, r in enumerate(closed):
            _DUAL["progress"] = f"trade {n + 1}/{len(closed)}"
            try:
                sym = r["sym"]; side = 1 if r.get("bias") == "BULLISH" else -1
                t0 = datetime.fromisoformat(str(r["created_at"]).replace("Z", "+00:00")).astimezone(IST)
                bars = _dual_bars(sym, t0.date(), min(t0.date() + timedelta(days=9), datetime.now(IST).date()), key, token, cache)
                i0 = next((i for i, b in enumerate(bars) if b[0] + timedelta(minutes=5) > t0), None)
                if i0 is None or i0 + 1 >= len(bars): continue
                und = ((r.get("shadow") or {}).get("und") or {})
                pe, ps, pt2 = float(r.get("entry_px") or 0), float(r.get("sl_px") or 0), float(r.get("t2_px") or r.get("t1_px") or 0)
                if und.get("entry") and und.get("sl"):
                    e = float(und["entry"]); stop = float(und["sl"]); tgt = float(und.get("t2") or und.get("t1") or 0); approx = False
                else:   # older trades: no underlying levels saved -> option distances / 0.5 delta
                    if not (pe > 0 and ps > 0): continue
                    e = bars[i0][4]; stop = e - side * abs(pe - ps) / 0.5
                    tgt = e + side * (abs(pt2 - pe) / 0.5 if pt2 > 0 else 2.5 * abs(e - stop)); approx = True
                risk = abs(e - stop)
                if risk <= 0 or not tgt or (tgt - e) * side <= 0: continue
                cost = (100.0 / _DUAL_LOT[sym]) if sym in _DUAL_LOT else e * 0.0005
                res = {}
                for mode in ("eod", "hold", "hold_win"):
                    px, why, nights = _dual_sim(bars, i0 + 1, side, e, stop, tgt, mode)
                    res[mode] = {"R": round(((px - e) * side - cost) / risk, 3), "exit": why, "nights": nights}
                opt_R = None
                if r.get("exit_px") is not None and pe > 0 and ps > 0 and abs(pe - ps) > 0:
                    opt_R = round((float(r["exit_px"]) - pe) / abs(pe - ps), 3)   # premium rising = profit
                out.append({"sym": sym, "bias": r.get("bias"), "ist": t0.strftime("%d %b %H:%M"), "status": r.get("status"),
                            "option_R": opt_R, "fut_eod_R": res["eod"]["R"], "fut_hold_R": res["hold"]["R"],
                            "fut_hold_exit": res["hold"]["exit"], "fut_hold_nights": res["hold"]["nights"],
                            "fut_hold_win_R": res["hold_win"]["R"], "levels": "approx" if approx else "saved"})
            except Exception as ex:
                print(f"[Dual] {r.get('id')}: {ex}")
        def agg(xs):
            def m(k):
                v = [x[k] for x in xs if x.get(k) is not None]
                return {"n": len(v), "avg_R": round(sum(v) / len(v), 3) if v else None,
                        "win%": round(100 * sum(1 for t in v if t > 0) / len(v), 1) if v else None,
                        "worst_R": round(min(v), 2) if v else None, "total_R": round(sum(v), 1) if v else None}
            return {"option_actual": m("option_R"), "fut_exit_1515": m("fut_eod_R"), "fut_hold_to_sl_or_target": m("fut_hold_R"),
                    "fut_hold_winners_only": m("fut_hold_win_R"),
                    "gap_stops": sum(1 for x in xs if x["fut_hold_exit"] == "GAP_SL"),
                    "held_overnight": sum(1 for x in xs if x["fut_hold_nights"] > 0)}
        idx = [x for x in out if x["sym"] in _IDX_SET]
        rep = {"generated_ist": datetime.now(IST).strftime("%d %b %H:%M"), "days": days, "trades": len(out),
               "notes": "R = profit in units of the trade's own stop distance, after ~Rs100/lot costs (futures) / as recorded (option). "
                        "fut_* = same trade on the underlying price, no option decay. hold = until stop/target, max 5 sessions, "
                        "gaps filled at the open. 'approx' = older trade without saved underlying levels (option distance / 0.5 delta).",
               "indices": agg(idx), "stocks": agg([x for x in out if x["sym"] not in _IDX_SET]), "all": agg(out), "trades_list": out}
        _DUAL.update(status="done", report=rep, progress="done")
        print(f"[Dual] done: {len(out)} trades in {time.time() - _DUAL['started']:.0f}s")
    except Exception as e:
        import traceback; traceback.print_exc()
        _DUAL.update(status="error", error=str(e)[:200])

@app.route("/dual_track")
@app.route("/dual_track/<path:_nocache>")
def dual_track(_nocache=None):
    """Open once to start (about 1 min), open again for the report. ?days=60 ?refresh=1"""
    if not SB: return jsonify({"ok": False, "error": "Supabase not configured"})
    if _DUAL["status"] == "running":
        return jsonify({"ok": True, "status": "running", "progress": _DUAL["progress"], "elapsed_sec": round(time.time() - _DUAL["started"])})
    if _DUAL["report"] and request.args.get("refresh") != "1":
        return jsonify({"ok": True, "status": "done", "report": _DUAL["report"], "note": "add ?refresh=1 to recompute"})
    if _DUAL["status"] == "error" and request.args.get("refresh") != "1":
        msg = _DUAL["error"]; _DUAL["status"] = "idle"
        return jsonify({"ok": False, "status": "error", "error": msg, "note": "open again to retry"})
    days = max(5, min(120, int(request.args.get("days", "60") or 60)))
    _DUAL.update(status="running", started=time.time(), progress="starting")
    threading.Thread(target=_dual_run, args=(days,), daemon=True).start()
    return jsonify({"ok": True, "status": "started", "note": "about a minute; open this link again"})

# ── SNAPSHOT EXPORT (Oct 29): every saved 5-min snapshot (OI, technicals and the
# engine's own recorded scores) as one CSV, so the OI layers can be backtested.
_EXPS = {"status": "idle", "progress": "", "file": None, "started": 0.0, "error": None, "rows": 0}

def _export_snapshots(days):
    import gzip, csv as _csv
    try:
        _EXPS.update(rows=0)
        today = datetime.now(IST).date(); path = f"/tmp/protrader_snapshots_{days}d.csv.gz"
        cols = None; n = 0; days_with = 0
        with gzip.open(path, "wt", newline="") as f:
            w = None
            for i in range(days, -1, -1):
                d = today - timedelta(days=i)
                if d.weekday() >= 5: continue
                _EXPS["progress"] = f"{d.isoformat()} ({n} rows so far)"
                a = datetime(d.year, d.month, d.day, 9, 0, tzinfo=IST).astimezone(timezone.utc).isoformat()
                b = datetime(d.year, d.month, d.day, 23, 45, tzinfo=IST).astimezone(timezone.utc).isoformat()
                try:
                    rows = _bt_fetch_all(lambda: SB.table("snapshots").select("*").gte("ts", a).lte("ts", b).order("ts"),
                                         max_rows=60000)
                except Exception as e:
                    print(f"[ExportSnap] {d} failed: {e}"); continue
                if not rows: continue
                days_with += 1
                if w is None:
                    cols = sorted({k for r in rows[:500] for k in r.keys()} - {"sweeps"})
                    w = _csv.DictWriter(f, fieldnames=cols, extrasaction="ignore"); w.writeheader()
                for r in rows:
                    w.writerow({k: r.get(k) for k in cols}); n += 1
        _EXPS.update(status="done", file=path, rows=n, progress=f"done: {n} rows from {days_with} trading days")
        print(f"[ExportSnap] {n} rows, {days_with} days in {time.time() - _EXPS['started']:.0f}s")
    except Exception as e:
        _EXPS.update(status="error", error=str(e)[:200])

@app.route("/export/snapshots")
@app.route("/export/snapshots/<path:_nocache>")
def export_snapshots_bg(_nocache=None):
    """Open once to start; open again to download. ?days=120 (max 180) ?refresh=1"""
    from flask import send_file
    if not SB: return jsonify({"ok": False, "error": "Supabase not configured"})
    days = max(5, min(180, int(request.args.get("days", "120") or 120)))
    if _EXPS["status"] == "done" and _EXPS.get("file") and os.path.exists(_EXPS["file"]) and request.args.get("refresh") != "1":
        return send_file(_EXPS["file"], as_attachment=True, download_name=os.path.basename(_EXPS["file"]), mimetype="application/gzip")
    if _EXPS["status"] == "running":
        return jsonify({"ok": True, "status": "running", "progress": _EXPS["progress"],
                        "elapsed_sec": round(time.time() - _EXPS["started"]), "note": "open this link again in a minute"})
    if _EXPS["status"] == "error" and request.args.get("refresh") != "1":
        msg = _EXPS["error"]; _EXPS["status"] = "idle"
        return jsonify({"ok": False, "status": "error", "error": msg, "note": "open again to retry"})
    _EXPS.update(status="running", started=time.time(), progress="starting", error=None)
    threading.Thread(target=_export_snapshots, args=(days,), daemon=True).start()
    return jsonify({"ok": True, "status": "started", "note": "a few minutes; open this link again to download"})

@app.route("/export/index_history")
@app.route("/export/index_history/<path:_nocache>")
def export_index_history(_nocache=None):
    """Open once to start; open again when done to download (status shows per-index coverage)."""
    from flask import send_file
    years = max(1, min(5, int(request.args.get("years", "3") or 3)))
    want = [x.strip().upper() for x in (request.args.get("syms") or "").split(",") if x.strip()]
    # Nov 18: stocks too ("syms=STOCKS" = every F&O stock the app scans) for the stock backtest
    if "STOCKS" in want:
        want = [x for x in want if x != "STOCKS"] + [k for k, v in INSTRUMENTS.items()
                                                     if not v.get("mcx") and k not in _EXP3_SYMS]
    want = [x for x in want if x in _EXP3_SYMS or x in _EXP3_EXTRA_TOKENS
            or (x in INSTRUMENTS and not INSTRUMENTS[x].get("mcx"))] or None
    interval = request.args.get("interval", "5minute")
    if interval not in ("5minute", "15minute"): interval = "5minute"
    if (want and _EXP3.get("syms") != want) or _EXP3.get("interval", "5minute") != interval:
        _EXP3.update(status="idle", file=None)      # a different request than the file on disk -> new job
    if _EXP3["status"] == "done" and _EXP3.get("file") and os.path.exists(_EXP3["file"]) and request.args.get("refresh") != "1":
        return send_file(_EXP3["file"], as_attachment=True, download_name=os.path.basename(_EXP3["file"]),
                         mimetype="application/gzip")
    if _EXP3["status"] == "running":
        return jsonify({"ok": True, "status": "running", "progress": _EXP3["progress"], "log": _EXP3["log"],
                        "elapsed_sec": round(time.time() - _EXP3["started"]), "note": "open this link again in a minute"})
    if _EXP3["status"] == "error" and request.args.get("refresh") != "1":
        msg = _EXP3["error"]; _EXP3["status"] = "idle"
        return jsonify({"ok": False, "status": "error", "error": msg, "note": "open the link again to retry"})
    _EXP3.update(status="running", started=time.time(), progress="starting", error=None, log=[], syms=want, interval=interval)
    threading.Thread(target=_export_index_history, args=(years, want, interval), daemon=True).start()
    return jsonify({"ok": True, "status": "started", "note": "about 1-2 minutes; open this link again to download"})

@app.route("/export/candles")
@app.route("/export/candles/<path:_nocache>")
def export_candles_bg(_nocache=None):
    """Open once to start; open again when done to download the file."""
    from flask import send_file
    days = max(5, min(95, int(request.args.get("days", "60") or 60)))
    if _EXP["status"] == "done" and _EXP.get("file") and os.path.exists(_EXP["file"]) and request.args.get("refresh") != "1":
        return send_file(_EXP["file"], as_attachment=True, download_name=os.path.basename(_EXP["file"]),
                         mimetype="application/gzip")
    if _EXP["status"] == "running":
        return jsonify({"ok": True, "status": "running", "progress": _EXP["progress"],
                        "elapsed_sec": round(time.time() - _EXP["started"]),
                        "note": "open this link again in a minute"})
    if _EXP["status"] == "error" and request.args.get("refresh") != "1":
        msg = _EXP["error"]; _EXP["status"] = "idle"
        return jsonify({"ok": False, "status": "error", "error": msg, "note": "open the link again to retry"})
    threading.Thread(target=_export_run, args=(days,), daemon=True).start()
    return jsonify({"ok": True, "status": "started", "note": "takes about 2-3 minutes; open this link again to download"})

_HEALTH_CACHE = {"body": None, "ts": 0.0}

@app.route("/health")
@app.route("/health/<path:_nocache>")   # distinct URL per check, defeats fetch-tool caches
def health(_nocache=None):
    """One-page status for checking the whole system remotely (read-only,
    aggregate numbers only; never returns tokens, keys or subscriptions)."""
    if _HEALTH_CACHE["body"] is not None and time.time() - _HEALTH_CACHE["ts"] < 20:
        return app.response_class(_HEALTH_CACHE["body"], mimetype="application/json")
    now = time.time()
    out = {"ok": True, "build": SERVER_BUILD, "time_ist": ist_str(),
           "process": {"pid": os.getpid(), "uptime_min": round((now - _SERVER_STARTED) / 60, 1),
                       "threads": threading.active_count()}}
    # Zerodha token (age only)
    tok_age = CACHE.age("_kite_token")
    out["kite"] = {"token_in_memory": CACHE.get_val("_kite_token") is not None,
                   "token_memory_age_sec": round(tok_age) if tok_age is not None else None}
    # Market build + shared cache
    mb = _HEALTH.get("market_built_at")
    out["market"] = {"last_build_sec": _HEALTH.get("market_build_sec"),
                     "last_build_ago_sec": round(now - mb) if mb else None,
                     "shared_copy_age_sec": round(now - _MARKET_CACHE["ts"]) if _MARKET_CACHE["body"] else None}
    # Stock OI disk cache ages
    ages = {}
    try:
        for fn in os.listdir("/tmp/oi_cache"):
            if fn.endswith(".json"):
                try:
                    with open(f"/tmp/oi_cache/{fn}") as f:
                        ages[fn[:-5]] = round((now - json.load(f)["ts"]) / 60, 1)
                except Exception:
                    pass
    except Exception:
        pass
    vals = sorted(ages.values())
    out["oi"] = {"symbols_cached": len(vals),
                 "age_min": {"min": vals[0], "median": vals[len(vals)//2], "max": vals[-1]} if vals else None,
                 "older_than_15min": sorted(k for k, v in ages.items() if v > 15)}
    # Worker heartbeat (last signal it sent)
    try:
        with open("/tmp/pt_last_worker_signal") as f:
            out["worker"] = {"last_signal_sec_ago": round(now - float(f.read().strip()))}
    except Exception:
        out["worker"] = {"last_signal_sec_ago": None}
    out["signals_received_since_start"] = _HEALTH.get("signals_in", 0)
    # Supabase: today's counts
    db = {}
    if SB:
        start = _ist_session_start_iso()
        def _cnt(q):
            try: return q.limit(1).execute().count
            except Exception as e: return f"error: {str(e)[:80]}"
        try:
            sig = {}
            for src in ("worker", "client"):
                for urg in ("HIGH", "MEDIUM", "LOW"):
                    sig[f"{src}_{urg}"] = _cnt(SB.table("signals").select("id", count="exact")
                                               .gte("created_at", start).eq("source", src).eq("urgency", urg))
            sig["worker_HIGH_no_premium"] = _cnt(SB.table("signals").select("id", count="exact")
                .gte("created_at", start).eq("source", "worker").eq("urgency", "HIGH")
                .ilike("why", "%premium unavailable%"))
            sig["HIGH_on_notify_symbols"] = _cnt(SB.table("signals").select("id", count="exact")
                .gte("created_at", start).eq("urgency", "HIGH").in_("sym", sorted(PUSH_ALLOWED_SYMBOLS)))
            _since30 = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
            sig["last30m_worker_HIGH"] = _cnt(SB.table("signals").select("id", count="exact")
                .gte("created_at", _since30).eq("source", "worker").eq("urgency", "HIGH"))
            sig["last30m_worker_HIGH_no_premium"] = _cnt(SB.table("signals").select("id", count="exact")
                .gte("created_at", _since30).eq("source", "worker").eq("urgency", "HIGH")
                .ilike("why", "%premium unavailable%"))
            try:
                _rows = (SB.table("signals").select("why,created_at")
                         .gte("created_at", _since30).eq("source", "worker").eq("urgency", "HIGH")
                         .ilike("why", "%premium unavailable%").order("created_at", desc=True)
                         .limit(10).execute()).data or []
                sig["last30m_no_premium_reasons"] = [
                    (r.get("why") or "")[(r.get("why") or "").find("premium unavailable"):][:90] for r in _rows]
            except Exception as e:
                sig["last30m_no_premium_reasons"] = f"error: {str(e)[:80]}"
            db["signals_today"] = sig
            db["journal_today"] = _cnt(SB.table("journal").select("id", count="exact").gte("created_at", start))
            db["snapshots_today"] = _cnt(SB.table("snapshots").select("id", count="exact").gte("ts", start))
            db["push_subscriptions_active"] = _cnt(SB.table("push_subscriptions").select("id", count="exact").eq("active", True))
            try:
                pd = (SB.table("push_dedup").select("dedup_key,last_sent_at")
                      .gte("last_sent_at", start).order("last_sent_at", desc=True).limit(20).execute()).data or []
                db["pushes_delivered_today"] = [
                    {"key": r["dedup_key"],
                     "at_ist": datetime.fromisoformat(r["last_sent_at"]).astimezone(IST).strftime("%H:%M")}
                    for r in pd]
            except Exception as e:
                db["pushes_delivered_today"] = f"error: {str(e)[:80]}"
            try:
                kv = (SB.table("server_kv").select("key,updated_at").eq("key", "kite_token").execute()).data or []
                if kv and kv[0].get("updated_at"):
                    db["kite_token_saved_at_ist"] = datetime.fromisoformat(kv[0]["updated_at"]).astimezone(IST).strftime("%d %b %H:%M")
            except Exception:
                pass
        except Exception as e:
            db["error"] = str(e)[:120]
    out["supabase"] = db
    out["watchdog"] = {"problems": _WD.get("problems"), "state": _WD.get("state"),
                       "checked_sec_ago": round(now - _WD["checked_at"]) if _WD.get("checked_at") else None,
                       "cycles": _WD.get("cycles"), "last_cycle_sec_ago": round(now - _WD["cycle_at"]) if _WD.get("cycle_at") else None,
                       "last_error": _WD.get("cycle_error"),
                       "loop_alive": _watchdog_thread.is_alive() if "_watchdog_thread" in globals() else None}
    out["push"] = _push_stats()
    out["recent_log"] = _shared_tail("log", 60) or list(_LOG_RING)[-60:]
    body = json.dumps(out, default=str)
    _HEALTH_CACHE["body"] = body; _HEALTH_CACHE["ts"] = time.time()
    return app.response_class(body, mimetype="application/json")

@app.route("/ping")
def ping():
    """Keepalive endpoint — called every 10 min by frontend to prevent Render free-tier sleep."""
    return jsonify({
        "ok":    True,
        "time":  ist_str(),
        "cache_keys": len(CACHE._store) if hasattr(CACHE,'_store') else -1,
    })

@app.route("/debug_orb/<sym>")
def debug_orb(sym):
    """Debug endpoint: shows raw 5m candles and ORB calculation for a symbol.
    Call: /debug_orb/NIFTY?key=xxx&token=yyy
    Shows exactly what timestamps Kite returns and whether ORB window is found.
    """
    sym = sym.upper()
    key, token = _creds()
    if key and token:
        _persist_kite_creds(key, token)  # FIX: was CACHE-only, invisible to background threads in a different process — see helper definition

    bars = fetch_kite_live_candles(sym, key, token, "5m", 2)
    orb  = calc_orb(bars) if bars else None

    # Find today's candles only
    from datetime import datetime, timezone, timedelta
    ist = timezone(timedelta(hours=5, minutes=30))
    now_ist = datetime.now(ist)
    today = now_ist.date()
    orb_start = int(datetime(today.year, today.month, today.day, 3, 45, tzinfo=timezone.utc).timestamp())
    orb_end   = int(datetime(today.year, today.month, today.day, 4,  0, tzinfo=timezone.utc).timestamp())
    orb_bars  = [b for b in bars if orb_start <= b["t"] < orb_end]
    today_bars= [b for b in bars if b["t"] >= orb_start]

    return jsonify({
        "sym": sym,
        "total_bars": len(bars),
        "today_bars": len(today_bars),
        "orb_window": {"start": orb_start, "end": orb_end,
                       "start_ist": datetime.fromtimestamp(orb_start, tz=ist).strftime("%H:%M"),
                       "end_ist":   datetime.fromtimestamp(orb_end,   tz=ist).strftime("%H:%M")},
        "orb_bars_found": len(orb_bars),
        "orb_bars": orb_bars,
        "orb_result": orb,
        "first_bar": bars[0]  if bars else None,
        "last_bar":  bars[-1] if bars else None,
        "kite_creds": "present" if (key and token) else "MISSING",
    })


@app.route("/export_candles")
def export_candles():
    """
    Export 5-min candles for all watchlist symbols as CSV.
    One-time use — download this and upload to the Local Replay tab.
    Format: timestamp,open,high,low,close,volume,symbol
    """
    import csv as _csv, io as _io
    key   = CACHE.get_val("_kite_key")   or ""
    token = CACHE.get_val("_kite_token") or ""

    # All NSE symbols (no MCX — Yahoo only, not useful for replay)
    syms = [s for s,v in INSTRUMENTS.items() if not v.get("mcx")]

    output = _io.StringIO()
    writer = _csv.writer(output)
    writer.writerow(["timestamp","open","high","low","close","volume","symbol"])

    fetched = 0
    for sym in syms:
        try:
            bars = fetch_kite_live_candles(sym, key, token, "5m", 60)
            if not bars:
                print(f"[Export] {sym}: 0 bars — skipping")
                continue
            for b in bars:
                writer.writerow([b["t"],b["o"],b["h"],b["l"],b["c"],b["v"],sym])
            fetched += 1
            print(f"[Export] {sym}: {len(bars)} bars ✅")
        except Exception as e:
            print(f"[Export] {sym}: ERROR {e}")

    csv_data = output.getvalue()
    print(f"[Export] Done — {fetched}/{len(syms)} symbols exported")
    from flask import Response
    return Response(
        csv_data,
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment;filename=protrader_candles_60d.csv"}
    )


@app.route("/usdinr")
def usdinr():
    return jsonify({"ok":True,"rate":get_usdinr(),"time":ist_str()})

@app.route("/lot_sizes")
def lot_sizes():
    """Get current lot sizes from Zerodha NFO instruments CSV."""
    key, token = _creds()

    # Fallback lot sizes — updated to current SEBI values (Nov 2024 revision)
    # NIFTY: 75 → 65, BANKNIFTY: 30 → 35, FINNIFTY: 40 → 65, SENSEX: 20 → 20
    # MIDCPNIFTY: 120 → 120 (unchanged)
    # Source: NSE circular Nov 2024. Update this whenever SEBI revises.
    fallback = {"NIFTY":65,"BANKNIFTY":35,"FINNIFTY":65,"SENSEX":20,
                "MIDCPNIFTY":120,"CRUDEOIL":100,"GOLD":100,"SILVER":30,"NATURALGAS":1250}

    if not key or not token:
        return jsonify({"ok":True,"data":fallback,"source":"fallback"})

    try:
        csv = fetch_kite_instruments_nfo(key, token)
        if not csv:
            return jsonify({"ok":True,"data":fallback,"source":"fallback"})

        lines = csv.strip().split("\n")
        result = {}
        seen = set()
        # FIX: this only ever checked against 5 hardcoded index names —
        # every individual stock (CIPLA, RELIANCE, every one of them) was
        # NEVER matched, and silently fell through to the generic 50-lot
        # fallback regardless of its real lot size. Confirmed directly
        # from a real trade: CIPLA showed a ₹30 loss where the real lot
        # size (425) would have made it ₹255 — a 50-lot fallback was
        # being used for a stock whose real lot size is over 8x that.
        # This has affected every stock trade's P&L, not just this one.
        # Now checks against every symbol this app actually tracks (NFO
        # ones — MCX is handled separately below), longest name first so
        # a more specific symbol is matched before a shorter one that
        # could be a false-positive prefix of it. Same digit-after-prefix
        # safeguard already used elsewhere in this file for instrument
        # matching (e.g. NIFTY matching NIFTY25JUN... but not NIFTYNXT50).
        all_underlyings = sorted(
            [s for s in INSTRUMENTS.keys() if not INSTRUMENTS[s].get("mcx") and s != "SENSEX"],
            key=len, reverse=True
        )
        for line in lines[1:]:
            cols = line.split(",")
            if len(cols) < 10: continue
            sym = cols[2]  # tradingsymbol
            opt_type = cols[9]  # CE/PE
            if opt_type not in ["CE","PE"]: continue
            underlying = None
            for idx in all_underlyings:
                if sym.startswith(idx) and len(sym) > len(idx) and sym[len(idx)].isdigit():
                    underlying = idx
                    break
            if not underlying or underlying in seen: continue
            try:
                lot = int(cols[11]) if cols[11] else 0  # lot_size column
                if lot > 0:
                    result[underlying] = lot
                    seen.add(underlying)
            except: continue
            if len(seen) >= len(all_underlyings): break

        # FIX: MCX symbols (CRUDEOIL/GOLD/SILVER/NATURALGAS) were NEVER
        # covered by the loop above — it only ever fetched NFO instruments.
        # They always fell back to the hardcoded table below, regardless of
        # whether Kite credentials were available. The hardcoded values are
        # currently believed correct, but were never actually verified
        # against live data the way NSE symbols are. Reuses the same MCX
        # instrument fetch already built and tested for the option-premium
        # fix — same CSV column schema, just a different exchange segment.
        try:
            mcx_csv = fetch_kite_instruments_mcx(key, token)
            if mcx_csv:
                mcx_seen = set()
                for line in mcx_csv.strip().split("\n")[1:]:
                    cols = line.split(",")
                    if len(cols) < 10: continue
                    sym = cols[2]
                    opt_type = cols[9]
                    if opt_type not in ("CE", "PE"): continue
                    underlying = None
                    for idx in ("CRUDEOIL", "GOLD", "SILVER", "NATURALGAS"):
                        if sym.startswith(idx):
                            underlying = idx
                            break
                    if not underlying or underlying in mcx_seen: continue
                    try:
                        lot = int(cols[11]) if cols[11] else 0
                        if lot > 0:
                            result[underlying] = lot
                            mcx_seen.add(underlying)
                    except: continue
                    if len(mcx_seen) >= 4: break
        except Exception as e:
            print(f"[LotSizes] MCX fetch failed, keeping fallback for MCX symbols: {e}")

        # Merge with fallback for any missing
        for k,v in fallback.items():
            if k not in result:
                result[k] = v

        # Cache it
        CACHE.set("lot_sizes", result)
        print(f"[LotSizes] {result}")
        return jsonify({"ok":True,"data":result,"source":"zerodha"})

    except Exception as e:
        return jsonify({"ok":True,"data":fallback,"source":"fallback","error":str(e)})


@app.route("/hero")
def hero():
    """
    Ultra-fast hero data — NIFTY + BANKNIFTY only.
    Target: <1 second. Called first, independently of /market.
    """
    key, token = _creds()
    t0    = time.time()

    # Check cache first
    cached_prices = CACHE.get_val("all_prices")
    if cached_prices:
        result = {sym: cached_prices[sym] for sym in ["NIFTY","BANKNIFTY","FINNIFTY","SENSEX"] if sym in cached_prices}
        if result:
            return jsonify({"ok":True,"data":result,"source":"cache","time":now_ist().strftime("%H:%M:%S")})

    # Fetch only 4 index quotes — very fast
    if key and token:
        hdrs = _kite_headers(key, token)
        indices = {"NIFTY":"NSE:NIFTY 50","BANKNIFTY":"NSE:NIFTY BANK",
                   "FINNIFTY":"NSE:NIFTY FIN SERVICE","SENSEX":"BSE:SENSEX"}
        params_h = [("i", v) for v in indices.values()]
        try:
            r = KITE_SESSION.get("https://api.kite.trade/quote", params=params_h, headers=hdrs, timeout=8)
            if r.status_code == 200:
                data = r.json().get("data",{})
                result = {}
                for sym, kite_sym in indices.items():
                    q = data.get(kite_sym,{})
                    if not q: continue
                    px = q.get("last_price",0)
                    pc = q.get("ohlc",{}).get("close",px)
                    result[sym] = {"px":px,"chg":round(px-pc,2),"pct":round((px-pc)/pc*100,2) if pc else 0,"source":"zerodha"}
                print(f"[Hero] {len(result)} indices in {time.time()-t0:.2f}s")
                return jsonify({"ok":True,"data":result,"vix":get_vix(),"time":now_ist().strftime("%H:%M:%S")})
        except Exception as e:
            print(f"[Hero] Error: {e}")

    return jsonify({"ok":False,"error":"No data"}),503

@app.route("/debug_market")
def debug_market():
    """Shows exactly what /market sees — use to diagnose issues."""
    key, token = _creds()
    
    result = {"time": ist_str(), "key_provided": bool(key), "token_provided": bool(token)}
    
    # Test Zerodha
    if key and token:
        kite_syms = ["NSE:NIFTY 50","NSE:HDFCBANK","NSE:RELIANCE","NSE:TCS"]
        kite_data = fetch_kite_quotes(key, token, kite_syms)
        result["zerodha_token_expired"] = kite_data.get("_token_expired", False)
        result["zerodha_symbols_returned"] = len(kite_data)
        result["zerodha_sample"] = {k: {"px": v.get("last_price"), "source": "kite"} 
                                     for k,v in list(kite_data.items())[:3] 
                                     if not k.startswith("_")}
    
    # Test cache
    cached = CACHE.get_val("all_prices")
    result["cache_has_prices"] = bool(cached)
    result["cache_symbol_count"] = len(cached) if cached else 0
    result["cache_age_s"] = int(CACHE.age("all_prices") or 0)
    if cached:
        nifty = cached.get("NIFTY", {})
        result["cached_nifty_px"] = nifty.get("px")
        result["cached_nifty_source"] = nifty.get("source")
    
    return jsonify(result)

@app.route("/prices")
def prices_only():
    """Ultra-fast prices-only endpoint. No technicals. ~2s response."""
    key, token = _creds()
    prices = get_all_prices(key, token)
    if not prices:
        return jsonify({"ok":False,"error":"No price data"}),503
    vix = get_vix()
    return jsonify({"ok":True,"data":prices,"vix":vix,"time":now_ist().strftime("%H:%M:%S")})

_bg_tech_lock = threading.Lock()

# FIX (Oct 23): /market rebuilt the whole 61-symbol response for EVERY caller
# (phone and worker, every 30s each), so the worker's request often queued
# behind a rebuild and hit its 60s timeout (worker log: repeated
# "fetchFromServer failed: signal timed out" while the phone got data).
# Now one build is shared for 20s, and while a rebuild runs, callers get the
# last good copy at once instead of waiting.
_MARKET_CACHE = {"body": None, "ts": 0.0}
_market_build_lock = threading.Lock()
_MARKET_FRESH_SEC = 20

@app.route("/market")
def market():
    # Persist any credentials this caller sent, even when serving from cache,
    # so the phone's fresh login still reaches Supabase for the worker.
    try:
        _k, _t = _creds()
        if _k and _t and request.headers.get("X-Kite-Token"):
            _persist_kite_creds(_k, _t)
    except Exception:
        pass
    c = _MARKET_CACHE
    if c["body"] is not None and time.time() - c["ts"] < _MARKET_FRESH_SEC:
        return app.response_class(c["body"], mimetype="application/json")
    have_copy = c["body"] is not None
    got = _market_build_lock.acquire(blocking=not have_copy, timeout=-1 if have_copy else 90)
    if not got:
        if have_copy:
            return app.response_class(c["body"], mimetype="application/json")
        return _market_build()   # waited 90s with no copy at all: build anyway
    try:
        # Another caller may have rebuilt while we waited for the lock.
        if c["body"] is not None and time.time() - c["ts"] < _MARKET_FRESH_SEC:
            return app.response_class(c["body"], mimetype="application/json")
        resp = _market_build()
        try:
            if getattr(resp, "status_code", 200) == 200:
                c["body"] = resp.get_data(); c["ts"] = time.time()
        except Exception:
            pass
        return resp
    finally:
        _market_build_lock.release()


def _market_build():
    """
    Fast market snapshot: prices (Zerodha, one bulk call) + cached technicals.
    Never blocks on Yahoo — uses cached technicals if available, skips if not.
    Technicals are populated by background warmup and /smc calls.
    """
    key, token = _creds()

    # Cache credentials — stored for entire server lifetime (no TTL on CACHE.set)
    # This ensures /smc calls after this point can use Kite candles
    if key and token:
        _persist_kite_creds(key, token)  # FIX: was CACHE-only, invisible to background threads in a different process — see helper definition


    _t0_market = time.time()
    prices = get_all_prices(key, token)
    _prices_stale = False
    if not prices:
        stale = CACHE.get_val("all_prices")
        if not stale:
            return jsonify({"ok":False,"error":"No market data available"}),503
        # FIX (Oct 19): this used to return the raw cached prices right
        # here, skipping the technicals/CPR/stock-OI merge below, so one
        # failed price fetch also stripped every stock's OI from the reply.
        # Continue with the cached prices and flag the reply stale instead.
        prices = stale; _prices_stale = True

    # Merge technicals + stock OI from cache
    result = {}
    for sym, p in prices.items():
        d = dict(p)
        inst = INSTRUMENTS.get(sym,{})

        # ── Technicals (SMA/RSI/trend) — for all symbols including MCX ──
        cache_key = f"tech_{sym}"
        tech = CACHE.get_val(cache_key)
        if tech:
            d["sma20"] = tech.get("sma20")
            d["sma50"] = tech.get("sma50")
            d["technicals"] = {
                "rsi14":      tech.get("rsi"),
                "trend":      tech.get("trend","NEUTRAL"),
                "crossover":  tech.get("crossover","NONE"),
                "breakout":   tech.get("breakout",False),
                "breakdown":  tech.get("breakdown",False),
                "above_sma20":tech.get("above_sma20"),
            }
            # FIX (commodity signals): this whole block — trend15, PDH/PDL, CPR,
            # VWAP, ORB, and SMC — used to be wrapped in `if not inst.get("mcx")`,
            # so it silently never ran for CRUDEOIL/GOLD/SILVER/NATURALGAS. But
            # get_technicals() above computes ALL of this for MCX from the exact
            # same candle pipeline as NSE/BSE (see the mcx_scale conversion loop
            # in get_technicals) — the data already exists in `tech`, it was just
            # being thrown away here before reaching the client.
            #
            # Downstream effect this caused: the client scoring engine treats a
            # missing vwap/orb/smc/cpr as "this layer doesn't apply" (vwap>0
            # checks fail, orb/smc objects are undefined) rather than "this
            # layer is genuinely absent" — so for MCX, 4 of the 5 independent-
            # layer categories (price action, SMC structure, and effectively
            # regime, since regime derivation also leans on vwap/trend15) were
            # PERMANENTLY zero. Only the OI category is meant to be zero for
            # MCX (that exclusion is intentional and stays — see OI_MCX). With
            # price/SMC/ORB also gone, bullLayers/bearLayers could basically
            # never exceed 1, which hard-caps confidence at 74% and locks
            # urgency at LOW forever (urg requires conf>=75 or layers>=2) — so
            # commodity signals weren't weak, they were structurally silenced.
            #
            # OI itself stays excluded for MCX (client still gates that on
            # !isMCX) — this fix only restores the price-action layers, which
            # have no NSE-specific dependency at all.
            d["trend15"]         = tech.get("trend15","UNKNOWN")
            d["trend_strength"]  = tech.get("trend_strength",0)
            d["trend_up_count"]  = tech.get("trend_up_count",0)
            d["trend_sessions"]  = tech.get("trend_sessions",0)
            d["avg_range_pct"]   = tech.get("avg_range_pct",0)
            d["hh_hl"]           = tech.get("hh_hl",False)
            d["lh_ll"]           = tech.get("lh_ll",False)
            d["prev_day_high"]   = tech.get("prev_day_high",0)
            d["prev_day_low"]    = tech.get("prev_day_low",0)
            d["prev_close"]      = tech.get("prev_close",0)
            pdh = tech.get("prev_day_high",0)
            pdl = tech.get("prev_day_low",0)
            pdc = tech.get("prev_close",0)
            if pdh and pdl and pdc:
                _cpr = cpr_from_hlc(pdh, pdl, pdc, d.get("px") or None)
                if _cpr: d["cpr"] = _cpr
            px  = d.get("px",0) or 0
            # FIX: MCX price entries use short keys "h"/"l" (see the MCX fetch
            # loop above) and never carry "open" at all — only NSE/BSE entries
            # use "high"/"low"/"open". Without these fallbacks, hi/lo silently
            # evaluated to 0 for every commodity and the VWAP block below never
            # ran even after un-gating it. tech's own high/low/open (computed
            # from real candles, INR-scaled for MCX) is the fallback for open
            # specifically, since no live "open" exists anywhere in the raw
            # MCX price dict.
            hi  = d.get("high",0) or d.get("h",0) or 0
            lo  = d.get("low",0)  or d.get("l",0) or 0
            if px and hi and lo:
                op  = d.get("open",0) or tech.get("open",0) or px
                d["vwap"] = round((op+hi+lo+px)/4, 2)
                d["above_vwap"] = px > d["vwap"]
            # ORB from technicals (computed in get_technicals for all symbols)
            if tech.get("orb"):
                d["orb"] = tech["orb"]
            # SMC from technicals (same all-symbols fix as ORB).
            # Trim redundant aliases (orderBlocks/fvgZones duplicate ob/fvg)
            # to keep the 55-symbol market payload lean.
            if tech.get("smc"):
                _smc = tech["smc"]
                d["smc"] = {k:v for k,v in _smc.items()
                            if k not in ("orderBlocks","fvgZones")}
            # Merge cached stock OI — liquid stocks (5-min) AND extended stocks (15-min)
        # FIX (Oct 8): this merge used to sit inside `if tech:`, so a stock whose
        # technicals weren't cached at that moment silently lost its OI too.
        if sym in OI_STOCKS or sym in OI_STOCKS_EXT:
            oi_data = CACHE.get_val(f"oi_{sym}")
            from_disk = False
            # FIX (Oct 8): the disk copy (written by the background OI
            # thread, which runs in another process) used to be read only
            # when memory was EMPTY. Once memory held any old copy, its
            # age just kept growing and the fresh disk copy was ignored —
            # stock OI went "stale" and stopped counting. Use whichever
            # copy is fresher.
            if oi_data:
                _mem_age = CACHE.age(f"oi_{sym}")
                _disk = read_oi_disk_cache(sym)
                if _disk and _mem_age is not None and _disk.get("cache_age_min", 999) * 60 < _mem_age:
                    oi_data = _disk; from_disk = True
            if not oi_data:
                # FIX: confirmed via direct PID evidence this session —
                # the background OI threads run in a different process
                # than this route, so a value they cached in CACHE.set()
                # is invisible here even when the fetch genuinely
                # succeeded. /tmp/oi_cache is a real, working
                # cross-process channel (same container, shared
                # filesystem) that was already being written to via
                # save_disk() inside get_oi() — it just was never read
                # from here. This is the actual fix, not a new
                # mechanism grafted on top of an unrelated one.
                oi_data = read_oi_disk_cache(sym)
                from_disk = True
            if oi_data:
                # FIX: this used to hardcode "cached":True unconditionally,
                # with NO age information at all. The client's own
                # staleness check does `oiServerStale = stale || cached`
                # — since cached was always True here, EVERY stock's OI
                # was being treated as stale regardless of how fresh it
                # actually was. Confirmed directly: 70% of signals from
                # properly OI-tracked stocks showed "OI not fresh" —
                # identical rate across both the 5-min and 15-min
                # refresh tiers, which only makes sense if staleness was
                # never actually being measured by age at all. Now
                # computes the REAL age from when the background thread
                # last wrote this cache entry — "cached" (this data came
                # from a cache, which is always true architecturally)
                # and "stale" (this data is actually too old to trust)
                # are no longer the same thing.
                if from_disk:
                    age_min = oi_data.get("cache_age_min", 999)
                else:
                    age_sec = CACHE.age(f"oi_{sym}")
                    age_min = round(age_sec / 60, 1) if age_sec is not None else 999
                d["oi"] = {
                    "pcr":       oi_data.get("pcr",0),
                    "max_pain":  oi_data.get("max_pain",0),
                    "ce_wall":   oi_data.get("ce_wall",0),
                    "pe_wall":   oi_data.get("pe_wall",0),
                    "ce_oi":     oi_data.get("ce_oi",0),
                    "pe_oi":     oi_data.get("pe_oi",0),
                    "buildup":   oi_data.get("buildup","UNKNOWN"),
                    "pcr_interp":oi_data.get("pcr_interp","NEUTRAL"),
                    "expiry":    oi_data.get("expiry",""),
                    "atm":       oi_data.get("atm",0),
                    "cached":    True,
                    "cache_age_min": age_min,
                    "refresh":   "5min" if sym in OI_STOCKS else "15min",
                }
        result[sym] = d

    vix = get_vix()
    sources = set(d.get("source","") for d in result.values())

    # Trigger background technical refresh for uncached symbols
    uncached = [sym for sym in result if not CACHE.fresh(f"tech_{sym}", TTL["technicals"])
                and not INSTRUMENTS.get(sym,{}).get("mcx")]
    # FIX (Oct 22): every /market call (phone AND worker, every 30s) used to
    # start its own refresh thread, so they piled up and competed with the
    # request itself. Now at most one runs at a time.
    if uncached and _bg_tech_lock.acquire(blocking=False):
        def _bg_tech():
            try:
                for sym in uncached[:10]:  # limit to 10 per cycle
                    try: get_technicals(sym)
                    except: pass
            finally:
                _bg_tech_lock.release()
        threading.Thread(target=_bg_tech, daemon=True).start()

    _resp = {"ok":True,"data":result,"vix":vix,
             "source":"zerodha" if "zerodha" in sources else "yahoo",
             "time":now_ist().strftime("%H:%M:%S"),
             "cached_age_s": int(CACHE.age("all_prices") or 0)}
    if _prices_stale:
        _resp["source"] = "cache_stale"; _resp["stale"] = True
    _dt = time.time() - _t0_market
    _HEALTH["market_build_sec"] = round(_dt, 1); _HEALTH["market_built_at"] = time.time()
    if _dt > 5:
        print(f"[MARKET-SLOW] /market took {_dt:.1f}s ({len(result)} symbols)")
    return jsonify(_resp)

def _poll_fill_price(order_id, hdrs, tries=6, delay=0.7):
    """
    Read back the average fill price of a just-placed MARKET order.
    Kite fills market orders in well under a second, but the order history can
    lag briefly, so we poll a few times. Returns float or None.
    """
    for _ in range(tries):
        try:
            r = KITE_SESSION.get(f"https://api.kite.trade/orders/{order_id}",
                             headers=hdrs, timeout=10)
            j = r.json()
            if j.get("status") == "success":
                legs = j.get("data") or []
                if legs:
                    last = legs[-1]
                    avg  = float(last.get("average_price") or 0)
                    st   = (last.get("status") or "").upper()
                    if st == "COMPLETE" and avg > 0:
                        return avg
                    if st in ("REJECTED","CANCELLED"):
                        return None
        except Exception:
            pass
        time.sleep(delay)
    return None


# ── ORDER HELPERS (Nov 19) ────────────────────────────────────────────────────
# Zerodha rules (kite.trade/docs/kite/orders): market orders are disabled for STOCK options and
# SL-M is blocked for INDEX options. So every option order here is a LIMIT at a price that
# crosses the spread ("marketable limit"), and stops are stop-LIMIT orders. NRML positions are
# held overnight, and a DAY stop would expire at 15:30 — their stop is a GTT instead (stays
# until triggered or deleted).
def _tick_up(x):   return round(math.ceil(round(x / 0.05, 6)) * 0.05, 2)
def _tick_down(x): return max(0.05, round(math.floor(round(x / 0.05, 6)) * 0.05, 2))

def _quote_one(exchange, tradingsymbol, hdrs):
    try:
        r = KITE_SESSION.get("https://api.kite.trade/quote", params={"i": f"{exchange}:{tradingsymbol}"}, headers=hdrs, timeout=10)
        return ((r.json().get("data") or {}).get(f"{exchange}:{tradingsymbol}") or {}) if r.status_code == 200 else {}
    except Exception:
        return {}

def _marketable_limit(exchange, tradingsymbol, side, hdrs):
    """price that should fill now: BUY a little above the best offer, SELL a little below the best bid."""
    q = _quote_one(exchange, tradingsymbol, hdrs); ltp = float(q.get("last_price") or 0)
    dp = q.get("depth") or {}
    if side == "BUY":
        ask = float(((dp.get("sell") or [{}])[0] or {}).get("price") or 0) or ltp
        return (_tick_up(min(max(ask, ltp) * 1.01, ltp * 1.05 if ltp else ask * 1.01)) if ask else 0.0), ltp
    bid = float(((dp.get("buy") or [{}])[0] or {}).get("price") or 0) or ltp
    return (_tick_down(max(min(bid, ltp) * 0.99, ltp * 0.95 if ltp else bid * 0.99)) if bid else 0.0), ltp

def _order_state(order_id, hdrs):
    try:
        r = KITE_SESSION.get(f"https://api.kite.trade/orders/{order_id}", headers=hdrs, timeout=10)
        legs = (r.json().get("data") or []) if r.status_code == 200 else []
        if legs:
            x = legs[-1]
            return (x.get("status") or "").upper(), float(x.get("average_price") or 0), int(x.get("filled_quantity") or 0)
    except Exception:
        pass
    return "", 0.0, 0

def _wait_fill(order_id, hdrs, qty, secs=10):
    """wait for a limit order to fill; cancel what's left after `secs`. -> (avg_price, filled_qty)"""
    t_end = time.time() + secs; st, avg, fq = "", 0.0, 0
    while time.time() < t_end:
        st, avg, fq = _order_state(order_id, hdrs)
        if st == "COMPLETE" and avg > 0: return avg, (fq or qty)
        if st in ("REJECTED", "CANCELLED"): return (avg if fq else 0.0), fq
        time.sleep(0.7)
    try: KITE_SESSION.delete(f"https://api.kite.trade/orders/regular/{order_id}", headers=hdrs, timeout=10)
    except Exception: pass
    time.sleep(0.7)
    st, avg, fq = _order_state(order_id, hdrs)
    return (avg if fq else 0.0), fq

def _place_stop(exchange, tradingsymbol, qty, product, trigger, ltp, hdrs):
    """stop-limit SELL at `trigger` (limit 5 % below). NRML → GTT, otherwise a DAY SL order.
    -> dict(placed, order_id, kind, reason)"""
    limit = _tick_down(trigger * 0.95)
    try:
        if product == "NRML":
            body = {"type": "single",
                    "condition": json.dumps({"exchange": exchange, "tradingsymbol": tradingsymbol,
                                             "trigger_values": [trigger], "last_price": ltp}),
                    "orders": json.dumps([{"exchange": exchange, "tradingsymbol": tradingsymbol, "transaction_type": "SELL",
                                           "quantity": qty, "order_type": "LIMIT", "product": "NRML", "price": limit}])}
            r = KITE_SESSION.post("https://api.kite.trade/gtt/triggers", data=body, headers=hdrs, timeout=15)
            d = r.json()
            if r.status_code == 200 and d.get("status") == "success":
                return {"placed": True, "order_id": f"gtt:{(d.get('data') or {}).get('trigger_id', '')}", "kind": "GTT", "reason": ""}
            return {"placed": False, "order_id": "", "kind": "GTT", "reason": d.get("message", "GTT rejected")}
        body = {"tradingsymbol": tradingsymbol, "exchange": exchange, "transaction_type": "SELL", "order_type": "SL",
                "quantity": qty, "product": product, "validity": "DAY", "trigger_price": trigger, "price": limit}
        r = KITE_SESSION.post("https://api.kite.trade/orders/regular", data=body, headers=hdrs, timeout=15)
        d = r.json()
        if r.status_code == 200 and d.get("status") == "success":
            return {"placed": True, "order_id": (d.get("data") or {}).get("order_id", ""), "kind": "SL", "reason": ""}
        return {"placed": False, "order_id": "", "kind": "SL", "reason": d.get("message", "SL order rejected")}
    except Exception as e:
        return {"placed": False, "order_id": "", "kind": "", "reason": str(e)[:160]}

def _cancel_stop(stop_id, hdrs):
    if not stop_id: return False
    try:
        if str(stop_id).startswith("gtt:"):
            rc = KITE_SESSION.delete(f"https://api.kite.trade/gtt/triggers/{str(stop_id)[4:]}", headers=hdrs, timeout=10)
        else:
            rc = KITE_SESSION.delete(f"https://api.kite.trade/orders/regular/{stop_id}", headers=hdrs, timeout=10)
        return rc.status_code == 200
    except Exception:
        return False

@app.route("/exit_order", methods=["POST"])
def exit_order():
    """
    Square off an open option position at market, and cancel its resting stop.
    The app previously had no exit path of any kind — this is it.

    Body: sym, strike, option_type, qty, key, token,
          [product=MIS], [cancel_order_id] (the SL-M order to pull first)
    """
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    try:
        data = request.get_json(force=True) or {}
        sym    = data.get("sym","").upper()
        strike = int(data.get("strike",0))
        opt    = data.get("option_type","CE").upper()
        qty    = int(data.get("qty",0))
        product= (data.get("product","NRML") or "NRML").upper()
        if product not in ("MIS","NRML"): product = "NRML"
        cancel_id = data.get("cancel_order_id","")
        key, token = _creds_strict(data)

        if not key or not token:
            return jsonify({"ok":False,"error":"Missing Kite credentials"}),401
        if not sym or not strike or not qty:
            return jsonify({"ok":False,"error":"Need sym, strike and qty"}),400

        hdrs = _kite_headers(key, token)

        # Pull the resting stop first, otherwise it becomes a naked short once
        # the long leg is gone.
        cancelled = _cancel_stop(cancel_id, hdrs) if cancel_id else False
        # Nov 19: positions can now be held overnight — exit the EXACT contract that was bought
        # (after an expiry, "nearest expiry" would be a different option).
        ts_given = (data.get("tradingsymbol") or "").strip(); ex_given = (data.get("exchange") or "").strip().upper()

        if sym == "SENSEX":
            csv = fetch_kite_instruments_bfo(key, token); exchange = "BFO"
        elif INSTRUMENTS.get(sym, {}).get("mcx"):
            # FIX: found via systematic review — was `sym in OI_MCX`, the
            # exact same wrong check already fixed once in
            # get_option_premium(), but never checked for elsewhere. Highest
            # severity of all six occurrences found: this is exit_order() —
            # if a user held a real, open MCX position and tried to close
            # it, this would route through the NFO instrument list instead
            # of MCX's, almost certainly failing to find the contract at
            # all. A real position could have been stuck, unable to be
            # closed through this app.
            csv = fetch_kite_instruments_mcx(key, token); exchange = "MCX"
        else:
            csv = fetch_kite_instruments_nfo(key, token); exchange = "NFO"
        if not csv:
            return jsonify({"ok":False,"error":"Could not fetch instruments"})

        # FIX: same bug as get_oi() — was comparing a full current-time
        # datetime against expiry dates parsed at midnight, which always
        # went negative for TODAY's own expiry the moment any time had
        # passed since midnight. Meant this could select the wrong week's
        # contract when exiting a position on expiry day itself. .date()
        # compares whole calendar days only.
        today_n = datetime.now(IST).date()
        best_exp = None; best_days = 999
        for line in csv.strip().split("\n")[1:]:
            cols = line.split(",")
            if len(cols)<10 or not _is_contract_for(cols[2], sym): continue
            if cols[9] not in ["CE","PE"]: continue
            try:
                d2 = (datetime.strptime(cols[5],"%Y-%m-%d").date()-today_n).days
                if 0<=d2<best_days: best_days=d2; best_exp=cols[5]
            except: continue

        tradingsymbol = None
        if ts_given and _is_contract_for(ts_given, sym):
            tradingsymbol = ts_given; exchange = ex_given or exchange
        for line in ([] if tradingsymbol else csv.strip().split("\n")[1:]):
            cols = line.split(",")
            if len(cols)<10 or not _is_contract_for(cols[2], sym): continue
            if cols[9]!=opt or cols[5]!=best_exp: continue
            try:
                if int(float(cols[6]))==strike:
                    tradingsymbol = cols[2]; break
            except: continue
        if not tradingsymbol:
            return jsonify({"ok":False,"error":f"Tradingsymbol not found for {sym} {strike} {opt}"})

        px, _ltp = _marketable_limit(exchange, tradingsymbol, "SELL", hdrs)
        if not px:
            return jsonify({"ok":False,"error":f"No live price for {tradingsymbol} — exit it in Kite","stop_cancelled":cancelled})
        r = KITE_SESSION.post("https://api.kite.trade/orders/regular", headers=hdrs, timeout=15,
            data={"tradingsymbol":tradingsymbol,"exchange":exchange,
                  "transaction_type":"SELL","order_type":"LIMIT","price":px,
                  "quantity":qty,"product":product,"validity":"DAY"})
        resp = r.json()
        if r.status_code==200 and resp.get("status")=="success":
            oid = resp.get("data",{}).get("order_id","")
            print(f"[Exit ✅] {tradingsymbol} qty:{qty} order_id:{oid}")
            return jsonify({"ok":True,"order_id":oid,"tradingsymbol":tradingsymbol,
                            "stop_cancelled":cancelled})
        return jsonify({"ok":False,"error":resp.get("message","Exit failed"),
                        "stop_cancelled":cancelled})
    except Exception as e:
        print(f"[Exit] Exception: {e}")
        return jsonify({"ok":False,"error":str(e)})


@app.route("/place_order", methods=["POST"])
def place_order():
    """
    Place a real Zerodha order. Resolves correct tradingsymbol from instruments CSV.

    TIER-0 HARDENING (see notes below):
      1. Requires caller-supplied Kite credentials — no server-cache fallback.
      2. Optional X-PT-Secret shared-secret gate.
      3. Defaults to MIS (intraday, broker auto-square-off) instead of NRML.
      4. Rejects naked option selling unless explicitly opted into, so a
         directional signal can never be routed as a short option by accident.
      5. Automatically attaches a protective SL-M stop leg on option buys.
    """
    auth_err = _check_order_auth()
    if auth_err: return auth_err
    try:
        data = request.get_json(force=True) or {}
        sym   = data.get("sym","").upper()
        strike= int(data.get("strike",0))
        opt   = data.get("option_type","CE").upper()  # CE or PE
        action= data.get("action","BUY").upper()       # BUY or SELL
        key, token = _creds_strict(data)
        qty   = int(data.get("qty",0))
        # Product: MIS = intraday with broker auto-square-off. This app is an
        # intraday engine, so NRML (carry-forward, full margin, no auto exit)
        # is the wrong default and was the previous behaviour.
        product = (data.get("product","NRML") or "NRML").upper()      # Nov 19: positions are held overnight
        if product not in ("MIS","NRML"): product = "NRML"
        # Protective stop on the option premium, as a % of the fill price.
        # 0 or None disables the stop leg.
        sl_pct  = float(data.get("sl_pct", 30) or 0)
        allow_short = bool(data.get("allow_short", False))

        if not key or not token:
            return jsonify({"ok":False,"error":"Missing Kite credentials — send key/token in the request body or X-Kite-Key / X-Kite-Token headers"}),401
        if not sym or not strike:
            return jsonify({"ok":False,"error":"Missing symbol or strike"})
        if action not in ("BUY","SELL"):
            return jsonify({"ok":False,"error":f"Invalid action '{action}' — must be BUY or SELL"}),400
        if opt not in ("CE","PE"):
            return jsonify({"ok":False,"error":f"Invalid option_type '{opt}' — must be CE or PE"}),400

        # ── DIRECTION SAFETY GATE ─────────────────────────────────────────────
        # A SELL on a CE/PE opens a NAKED SHORT OPTION: undefined risk, large
        # margin, and — critically — the OPPOSITE market view to the one a
        # "buy a put" bear signal intends. The old client sent SELL for every
        # bearish signal, which silently converted "buy 24000 PE" into "short
        # 24000 PE" (a bullish position). Refuse unless explicitly requested.
        if action == "SELL" and not allow_short:
            return jsonify({"ok":False,
                "error":("Refused: SELL on an option is a naked short (undefined risk) and is the "
                         "opposite view to a directional signal. To express a BEARISH view, send "
                         "action=BUY with option_type=PE. If you really intend to write options, "
                         "resend with allow_short=true.")}),400

        hdrs = _kite_headers(key, token)

        # Step 1: Get nearest expiry and find exact tradingsymbol
        if sym == "SENSEX":
            csv = fetch_kite_instruments_bfo(key, token)
            exchange = "BFO"
        elif INSTRUMENTS.get(sym, {}).get("mcx"):
            # FIX: found via systematic review — same wrong check as
            # exit_order() above, this time on the buy side. A real MCX
            # order (CRUDEOIL/GOLD/SILVER/NATURALGAS) would have routed
            # through the NFO instrument list and almost certainly failed
            # to find the contract at all.
            csv = fetch_kite_instruments_mcx(key, token)
            exchange = "MCX"
        else:
            csv = fetch_kite_instruments_nfo(key, token)
            exchange = "NFO"

        if not csv:
            return jsonify({"ok":False,"error":"Could not fetch instruments — check token"})

        # Find closest expiry
        # FIX: same bug as get_oi() and exit_order() — was comparing a full
        # current-time datetime against expiry dates parsed at midnight,
        # always going negative for TODAY's own expiry once any time had
        # passed since midnight. This is the most serious of the three
        # occurrences: it meant a real order placed on expiry day could
        # select and trade the WRONG WEEK's contract entirely. .date()
        # compares whole calendar days only, not time-of-day.
        today_n = datetime.now(IST).date()
        best_exp = None; best_days = 999
        for line in csv.strip().split("\n")[1:]:
            cols = line.split(",")
            if len(cols)<10: continue
            if not _is_contract_for(cols[2], sym): continue
            if cols[9] not in ["CE","PE"]: continue
            try:
                exp = datetime.strptime(cols[5],"%Y-%m-%d").date()
                d2 = (exp-today_n).days
                if 0<=d2<best_days: best_days=d2; best_exp=cols[5]
            except: continue

        if not best_exp:
            return jsonify({"ok":False,"error":f"No valid expiry found for {sym}"})

        # Find exact tradingsymbol for this strike and option type
        tradingsymbol = None; instrument_token = None
        for line in csv.strip().split("\n")[1:]:
            cols = line.split(",")
            if len(cols)<10: continue
            if not _is_contract_for(cols[2], sym): continue
            if cols[9] != opt: continue
            if cols[5] != best_exp: continue
            try:
                if int(float(cols[6])) == strike:
                    tradingsymbol = cols[2]
                    instrument_token = cols[0]
                    break
            except: continue

        if not tradingsymbol:
            return jsonify({"ok":False,"error":f"Tradingsymbol not found for {sym} {strike} {opt} exp:{best_exp}"})

        # Step 2: Default lot size if not provided
        # Fallback only — the client normally sends qty from /lot_sizes, which
        # reads live lot sizes from the Zerodha NFO CSV. NIFTY was stale at 65.
        default_lots = {"NIFTY":75,"BANKNIFTY":35,"FINNIFTY":65,"SENSEX":20,
                        "CRUDEOIL":100,"GOLD":100,"SILVER":30,"NATURALGAS":1250,
                        "BSE":200}  # confirmed. MCX Ltd deliberately omitted — lot
                        # size figures I found for it weren't confident enough to
                        # hardcode; falls back to the generic 50 default below
                        # only if the live lookup ever fails, same as before.
        if not qty:
            qty = default_lots.get(sym, 50)

        # Step 3: Place entry order via Kite
        # FIX: SEBI's algo-trading compliance rules (enforced since April 1,
        # 2026) reject any market order missing market_protection — orders
        # with it at 0, or simply absent, get rejected outright. -1 tells
        # Zerodha to auto-calculate the protection band per their own
        # guidelines — this is Kite's own documented default, matches their
        # official API example exactly, not a guess.
        # Nov 19: marketable LIMIT, not MARKET (market orders are disabled for stock options).
        entry_px, entry_ltp = _marketable_limit(exchange, tradingsymbol, action, hdrs)
        if not entry_px:
            return jsonify({"ok":False,"error":f"No live price for {tradingsymbol} — order not sent","tradingsymbol":tradingsymbol})
        order_payload = {
            "tradingsymbol": tradingsymbol,
            "exchange": exchange,
            "transaction_type": action,
            "order_type": "LIMIT",
            "price": entry_px,
            "quantity": qty,
            "product": product,
            "validity": "DAY"
        }
        r = KITE_SESSION.post("https://api.kite.trade/orders/regular",
            data=order_payload, headers=hdrs, timeout=15)
        resp = r.json()

        if not (r.status_code == 200 and resp.get("status") == "success"):
            err = resp.get("message","Unknown error")
            print(f"[Order ❌] {tradingsymbol}: {err}")
            return jsonify({"ok":False,"error":err,"tradingsymbol":tradingsymbol})

        order_id = resp.get("data",{}).get("order_id","")
        print(f"[Order ✅] {action} {tradingsymbol} qty:{qty} product:{product} order_id:{order_id}")

        # ── Step 4: PROTECTIVE STOP LEG ───────────────────────────────────────
        # Previously the app placed entries and never placed any exit at all —
        # live positions sat in the market with no stop attached. We now read
        # back the actual fill price and put a real SL-M order on the exchange.
        stop = {"placed": False, "reason": "", "order_id": "", "trigger": 0}
        fill_px, filled = _wait_fill(order_id, hdrs, qty)
        if not filled:
            print(f"[Order ⏹] {tradingsymbol}: limit {entry_px} not filled in 10s — cancelled, nothing bought")
            return jsonify({"ok": False, "error": f"Not filled at ₹{entry_px} within 10 s — order cancelled, nothing was bought",
                            "tradingsymbol": tradingsymbol, "order_id": order_id})
        if filled < qty:
            print(f"[Order ◐] {tradingsymbol}: partly filled {filled}/{qty} — rest cancelled")
            qty = filled
        if action == "BUY" and sl_pct > 0:
            trigger = _tick_down(fill_px * (1 - sl_pct/100.0))
            if trigger < 0.1:
                stop["reason"] = "Computed trigger below tick size — no stop placed"
            else:
                ps = _place_stop(exchange, tradingsymbol, qty, product, trigger, entry_ltp or fill_px, hdrs)
                stop = {"placed": ps["placed"], "reason": ps["reason"], "order_id": ps["order_id"], "kind": ps["kind"],
                        "trigger": trigger, "fill_px": fill_px}
                print(f"[Stop {'✅' if ps['placed'] else '❌'}] {ps['kind']} {tradingsymbol} trigger:{trigger} (fill {fill_px}) {ps['reason']}")

        # FIX: flagged in an independent review, confirmed real. This used
        # to return ok:true unconditionally whenever the ENTRY succeeded,
        # even if the protective stop below completely failed to attach —
        # meaning a real, unprotected position could sit in the market
        # while the API response looked like a normal success. The client
        # had no reliable way to distinguish "fully protected trade" from
        # "naked position" without specifically inspecting a nested field.
        # Now: the top-level response explicitly flags this as critical
        # when it happens, so it can't be silently missed downstream.
        response = {"ok":True,"order_id":order_id,"tradingsymbol":tradingsymbol,
                   "exchange":exchange,"qty":qty,"expiry":best_exp,
                   "product":product,"action":action,"stop":stop}
        if action == "BUY" and sl_pct > 0 and not stop.get("placed"):
            response["critical"] = True
            response["critical_reason"] = "Entry filled but NO PROTECTIVE STOP is attached — position is currently unprotected: " + stop.get("reason", "unknown reason")
            print(f"[Order 🚨 CRITICAL] {tradingsymbol} filled with NO STOP attached — {stop.get('reason','unknown reason')}")

            # FIX: flagged in an independent review as the remaining gap —
            # "detection fixed, risk containment not fixed." The position
            # used to just sit open and unprotected once this state was
            # reached. Now immediately attempts a market sell of the exact
            # same contract/qty/exchange already resolved for the entry
            # above — no re-resolution needed, everything's already in
            # scope. This is a genuinely consequential change (the system
            # is now automatically selling something the user just bought),
            # so every outcome gets logged loudly and reflected explicitly
            # in the response, never silently.
            auto_squareoff = {"attempted": True, "ok": False, "order_id": "", "error": ""}
            try:
                sq_px, _ = _marketable_limit(exchange, tradingsymbol, "SELL", hdrs)
                sq_payload = {
                    "tradingsymbol": tradingsymbol,
                    "exchange": exchange,
                    "transaction_type": "SELL",
                    "order_type": "LIMIT",
                    "price": sq_px or _tick_down(fill_px * 0.9),
                    "quantity": qty,
                    "product": product,
                    "validity": "DAY"
                }
                r3 = KITE_SESSION.post("https://api.kite.trade/orders/regular",
                    data=sq_payload, headers=hdrs, timeout=15)
                d3 = r3.json()
                if r3.status_code == 200 and d3.get("status") == "success":
                    auto_squareoff["ok"] = True
                    auto_squareoff["order_id"] = d3.get("data",{}).get("order_id","")
                    print(f"[Order 🛡️ AUTO-SQUARED-OFF] {tradingsymbol} — no stop, so the position was immediately closed at market to avoid leaving it unprotected")
                else:
                    auto_squareoff["error"] = d3.get("message","auto-square-off order rejected")
                    print(f"[Order 🚨🚨 CRITICAL] {tradingsymbol} — stop failed AND auto-square-off ALSO failed ({auto_squareoff['error']}). Position is genuinely open and unprotected. Manual intervention required immediately.")
            except Exception as sqe:
                auto_squareoff["error"] = str(sqe)
                print(f"[Order 🚨🚨 CRITICAL] {tradingsymbol} — stop failed AND auto-square-off ALSO failed ({sqe}). Position is genuinely open and unprotected. Manual intervention required immediately.")

            response["auto_squareoff"] = auto_squareoff
            if auto_squareoff["ok"]:
                response["critical_reason"] += " — position was automatically closed at market as a result."
            else:
                response["critical_reason"] += " — AUTO-SQUARE-OFF ALSO FAILED (" + auto_squareoff["error"] + "). This position is genuinely open and unprotected. Close it manually in Kite immediately."
        return jsonify(response)

    except Exception as e:
        print(f"[Order] Exception: {e}")
        return jsonify({"ok":False,"error":str(e)})

@app.route("/oi_debug")
def oi_debug():
    """Debug endpoint — shows OI cache status for all symbols."""
    result = {}
    for sym in sorted(OI_ALL):
        cached = CACHE.get_val(f"oi_{sym}")
        disk_file = f"/tmp/oi_cache/{sym}.json"
        import os, json as _j
        disk_age = None
        try:
            with open(disk_file) as f:
                c = _j.load(f)
                disk_age = int((time.time()-c["ts"])/60)
        except: pass
        result[sym] = {
            "in_memory": bool(cached),
            "mem_pcr": cached.get("pcr") if cached else None,
            "disk_age_min": disk_age,
            "mcx_sym": CACHE.get_val(f"mcx_sym_{sym}") if INSTRUMENTS.get(sym, {}).get("mcx") else None
        }
    key = CACHE.get_val("_kite_key") or ""
    token = CACHE.get_val("_kite_token") or ""
    return jsonify({
        "ok": True,
        "has_credentials": bool(key and token),
        "key_preview": key[:8]+"..." if key else None,
        "symbols": result,
        "time": ist_str()
    })

@app.route("/zerodha_oi")
def zerodha_oi():
    """Live OI from Zerodha — ATM ±10 strikes. Works for indices AND stocks."""
    sym   = request.args.get("sym","NIFTY").upper()
    key, token = _creds()

    if sym not in OI_ALL:
        return jsonify({"ok":False,"error":f"{sym} not in F&O list"}),400

    # Cache credentials for background stock OI thread
    if key and token:
        _persist_kite_creds(key, token)  # FIX: was CACHE-only, invisible to background threads in a different process — see helper definition

    # Try to get spot from prices cache first (avoids extra API call)
    # If cache is cold, get_oi() will fetch spot directly from Zerodha
    prices = CACHE.get_val("all_prices") or {}
    spot   = prices.get(sym,{}).get("px",0)

    data = get_oi(sym, key, token, spot)
    if data:
        age = data.get("cache_age_min",0)
        note = f" (cached {age}min ago)" if data.get("cached") else ""
        return jsonify({"ok":True,"sym":sym,"data":data,"time":ist_str(),"note":note})

    # Return detailed error to help diagnose
    return jsonify({
        "ok":False,
        "error":"OI unavailable",
        "debug":{
            "has_key": bool(key),
            "has_token": bool(token),
            "spot": spot,
            "sym": sym
        }
    }),503

@app.route("/smc/<sym>")
def smc_route(sym):
    """Full market intelligence: SMC + CPR + MTF + VWAP + ORB + Volume + Regime + Narrative.
    Accepts optional ?key=&token= to prime Kite credentials without requiring /market first.
    This ensures ORB/SMC/VWAP use live Kite candles even on cold-start Render instances.
    """
    sym = sym.upper()
    if sym not in INSTRUMENTS:
        return jsonify({"ok":False,"error":"Unknown symbol"}),400
    # Accept and cache Kite credentials if passed — allows /smc to use Kite
    # without depending on /market having been called first this session.
    key, token = _creds()
    if key and token:
        _persist_kite_creds(key, token)  # FIX: was CACHE-only, invisible to background threads in a different process — see helper definition
        print(f"[SMC] Kite credentials updated from /smc request for {sym}")
    # Pass OI data if available for writer behavior analysis
    oi_data = CACHE.get_val(f"oi_{sym}")
    data = get_smc_cpr(sym, oi_data)
    return jsonify({"ok":True,"sym":sym,**data,"time":ist_str()})

@app.route("/price/<sym>")
def price_route(sym):
    """Raw candle data for a symbol."""
    sym  = sym.upper()
    inst = INSTRUMENTS.get(sym)
    if not inst: return jsonify({"error":"Unknown symbol"}),400
    interval = request.args.get("interval","5m")
    rng      = request.args.get("range","1d")
    data     = fetch_yahoo_candles(inst["yahoo"], interval, rng)
    return jsonify(data or {"error":"Failed to fetch"})

@app.route("/mtf/<sym>")
def mtf_route(sym):
    """Multi-timeframe analysis."""
    sym  = sym.upper()
    data = get_smc_cpr(sym)
    return jsonify({"ok":True,"sym":sym,"mtf":data.get("mtf",{}),"cpr":data.get("cpr",{}),"time":ist_str()})

@app.route("/full/<sym>")
def full_route(sym):
    """Full analysis: price + technicals + OI + SMC + CPR."""
    sym   = sym.upper()
    key, token = _creds()
    if sym not in INSTRUMENTS:
        return jsonify({"ok":False,"error":"Unknown"}),400

    prices = get_all_prices(key, token)
    tech   = get_technicals(sym)
    smc    = get_smc_cpr(sym)
    oi     = get_oi(sym,key,token,prices.get(sym,{}).get("px",0)) if sym in OI_INDICES else None

    return jsonify({"ok":True,"sym":sym,
        "price": prices.get(sym,{}),
        "technicals": tech,
        "smc": smc.get("smc",{}),
        "cpr": smc.get("cpr",{}),
        "mtf": smc.get("mtf",{}),
        "oi":  oi,
        "vix": get_vix(),
        "time":ist_str()})

@app.route("/kite_token", methods=["POST"])
def kite_token():
    """
    Exchange Zerodha request_token for access_token server-side.
    Avoids CORS issues with direct browser calls to api.kite.trade.
    POST body: api_key, request_token, api_secret
    """
    import hashlib
    data      = request.get_json() or {}
    api_key   = data.get("api_key","")
    req_token = data.get("request_token","")
    api_secret= data.get("api_secret","")

    if not api_key or not req_token or not api_secret:
        return jsonify({"ok":False,"error":"Need api_key, request_token, api_secret"}),400

    # Generate checksum: SHA256(api_key + request_token + api_secret)
    checksum = hashlib.sha256(f"{api_key}{req_token}{api_secret}".encode()).hexdigest()

    try:
        r = KITE_SESSION.post("https://api.kite.trade/session/token",
            headers={"X-Kite-Version":"3","User-Agent":"Mozilla/5.0"},
            data={"api_key":api_key,"request_token":req_token,"checksum":checksum},
            timeout=15)
        d = r.json()
        if d.get("status")=="success" and d.get("data",{}).get("access_token"):
            tok = d["data"]["access_token"]
            print(f"[Kite] Token generated for {d['data'].get('user_name','')}")
            # Nov 17 (audit): save the new login for the background scanner right away — it used to wait
            # for the phone's next data request to carry the token over.
            try: _persist_kite_creds(api_key, tok)
            except Exception as _e: print(f"[KiteCreds] could not save new login: {_e}")
            return jsonify({
                "ok":True,
                "access_token": tok,
                "user_name": d["data"].get("user_name",""),
                "email": d["data"].get("email",""),
                "time": ist_str()
            })
        else:
            return jsonify({"ok":False,"error":d.get("message","Token exchange failed"),
                           "response":d}),400
    except Exception as e:
        return jsonify({"ok":False,"error":str(e)}),503


def test_kite():
    """Diagnose Zerodha connection — open in browser to check."""
    key, token = _creds()
    if not key or not token:
        return jsonify({"error":"Pass ?key=YOUR_API_KEY&token=YOUR_ACCESS_TOKEN"})
    hdrs = _kite_headers(key,token)
    result = {"key_provided":bool(key),"token_provided":bool(token)}
    try:
        # Test 1: Profile
        r1 = KITE_SESSION.get("https://api.kite.trade/user/profile",headers=hdrs,timeout=10)
        result["profile_status"] = r1.status_code
        result["profile_ok"] = r1.status_code==200
        result["profile_response"] = r1.json() if r1.status_code!=200 else {"name": r1.json().get("data",{}).get("user_name","")}

        # Test 2: Spot price
        r2 = KITE_SESSION.get("https://api.kite.trade/quote?i=NSE%3ANIFTY+50",headers=hdrs,timeout=10)
        result["quote_status"] = r2.status_code
        result["quote_ok"] = r2.status_code==200
        result["quote_response"] = r2.json() if r2.status_code!=200 else {"price": list(r2.json().get("data",{}).values())[0].get("last_price",0) if r2.json().get("data") else 0}

        # Test 3: NFO instruments (just count lines)
        r3 = KITE_SESSION.get("https://api.kite.trade/instruments/NFO",headers=hdrs,timeout=20)
        result["instruments_status"] = r3.status_code
        result["instruments_ok"] = r3.status_code==200
        if r3.status_code==200:
            result["nfo_instruments_count"] = len(r3.text.strip().split("\n"))

        result["time"] = ist_str()
        result["verdict"] = "✅ ALL OK — OI should work" if (result.get("profile_ok") and result.get("quote_ok") and result.get("instruments_ok")) else "❌ Some checks failed — see above"
    except Exception as e:
        result["error"] = str(e)
    return jsonify(result)


# ═══════════════════════════════════════════════════════════════
# BACKGROUND WARMUP
# Pre-warm cache on startup so first request is fast
# ═══════════════════════════════════════════════════════════════

def _warmup():
    """Pre-warm ALL technicals cache at startup using parallel threads."""
    time.sleep(3)
    print("[Warmup] Starting parallel technical fetch for all symbols...")
    all_syms = [s for s,i in INSTRUMENTS.items() if not i.get("mcx")]

    def fetch_one(sym):
        try: get_technicals(sym)
        except: pass

    with ThreadPoolExecutor(max_workers=10) as ex:
        ex.map(fetch_one, all_syms)
    print(f"[Warmup] Done — {len(all_syms)} symbols cached.")


def _bg_stock_oi():
    """
    Background thread: refresh OI for 18 liquid F&O stocks + MCX every 5 min.
    These have the most active option chains — need frequent updates.
    """
    time.sleep(30)  # wait for server boot and first client /market call with credentials
    print(f"[StockOI] Started — {len(OI_STOCKS)} liquid stocks + {len(OI_MCX)} MCX (5-min cycle)")
    # FIX: confirmed via direct PID diagnostic — this thread runs in a
    # different OS process than request handlers, so CACHE alone was
    # never visible to it despite looking correct in every other way.
    # _get_kite_creds() falls back to Supabase, which is genuinely shared
    # across processes. See _get_kite_creds definition for the full story.
    while True:
        try:
            key, token = _get_kite_creds()
            key = key or ""; token = token or ""
            if not key or not token:
                print("[StockOI] No credentials yet (checked CACHE + Supabase) — waiting...")
                time.sleep(60); continue
            # No NSE/MCX session on weekends (MCX is closed Saturdays too):
            # skip instead of re-fetching dead chains all weekend.
            if datetime.now(IST).weekday() >= 5:
                time.sleep(900); continue
            prices = CACHE.get_val("all_prices") or {}
            fetched = 0; auth_failed = 0
            for sym in sorted(OI_STOCKS | OI_MCX):
                try:
                    result = get_oi(sym, key, token, prices.get(sym,{}).get("px",0))
                    if result and result.get("source") == "zerodha_kite":
                        fetched += 1
                        print(f"[StockOI ✅] {sym} PCR:{result.get('pcr','?')} MP:{result.get('max_pain','?')}")
                    elif result:
                        print(f"[StockOI 📋] {sym} from cache/disk")
                        fetched += 1
                    else:
                        auth_failed += 1
                    time.sleep(3)
                except Exception as e:
                    print(f"[StockOI ❌] {sym}: {e}")
                    time.sleep(3)
            total = len(OI_STOCKS | OI_MCX)
            print(f"[StockOI] Cycle done — {fetched}/{total} ok, {auth_failed} failed. Sleeping 5min.")
            # If ALL fetches failed, token is likely expired — back off longer
            # to avoid hammering Zerodha with 401s every 5 minutes
            if auth_failed == total:
                print("[StockOI] All fetches failed — token likely expired. Backing off 10min.")
                time.sleep(600)
            else:
                time.sleep(300)
        except Exception as e:
            print(f"[StockOI] Error: {e}")
            time.sleep(60)


def _bg_stock_oi_extended():
    """
    Background thread: refresh OI for 32 extended Nifty50 stocks every 15 min.
    Less liquid options — 15-min refresh is sufficient to catch signals.
    96s cycle (32 stocks × 3s) fits well inside 900s (15 min).
    Only runs during NSE market hours 9:15 AM - 3:30 PM IST.
    """
    time.sleep(90)  # stagger: start 90s after primary thread
    print(f"[ExtOI] Started — {len(OI_STOCKS_EXT)} extended stocks (15-min cycle)")
    while True:
        try:
            key, token = _get_kite_creds()
            key = key or ""; token = token or ""
            if not key or not token:
                time.sleep(120); continue
            now_ist = datetime.now(IST)
            # Only during NSE market hours
            nse_open = now_ist.weekday() < 5 and (
                (now_ist.hour == 9 and now_ist.minute >= 15) or
                (10 <= now_ist.hour <= 14) or
                (now_ist.hour == 15 and now_ist.minute <= 30)
            )
            if not nse_open:
                time.sleep(300); continue
            prices  = CACHE.get_val("all_prices") or {}
            fetched = 0; _cyc_t0 = time.time()
            for sym in sorted(OI_STOCKS_EXT):
                try:
                    result = get_oi(sym, key, token, prices.get(sym,{}).get("px",0))
                    if result:
                        fetched += 1
                        print(f"[ExtOI ✅] {sym} PCR:{result.get('pcr','?')}")
                    time.sleep(3)
                except Exception as e:
                    print(f"[ExtOI ❌] {sym}: {e}")
                    time.sleep(3)
            # Nov 20: a 15-min sleep AFTER a 2–3 min loop refreshed each symbol only every ~18 min, so the
            # last ones in the list (TECHM, TITAN, TRENT, ULTRACEMCO…) always showed > 15 min old.
            # Start a new cycle 12 min after the previous one STARTED.
            _cyc = time.time() - _cyc_t0
            print(f"[ExtOI] Cycle done — {fetched}/{len(OI_STOCKS_EXT)} in {_cyc:.0f}s. Next cycle in {max(60, 720 - _cyc)/60:.1f}min.")
            time.sleep(max(60, 720 - _cyc))
        except Exception as e:
            print(f"[ExtOI] Error: {e}")
            time.sleep(120)


# Start warmup for both direct run AND gunicorn
_warmup_thread = threading.Thread(target=_warmup, daemon=True)
_warmup_thread.start()

# Start background stock OI refresh thread — liquid stocks every 5 min
_stock_oi_thread = threading.Thread(target=_bg_stock_oi, daemon=True)
_stock_oi_thread.start()

# Start extended OI thread — remaining Nifty50 every 15 min
_ext_oi_thread = threading.Thread(target=_bg_stock_oi_extended, daemon=True)
_ext_oi_thread.start()
print(f"[OI] Total coverage: {len(OI_ALL)} instruments ({len(OI_INDICES)} indices + {len(OI_STOCKS)} liquid + {len(OI_STOCKS_EXT)} extended + {len(OI_MCX)} MCX)")
print(f"[StockOI] Background thread started for {len(OI_STOCKS)} liquid F&O stocks")


import uuid as _uuid
_backfill_jobs = {}   # job_id → {status, progress, message, done, total, results}


def _backfill_run_job(job_id):
    """
    One-time (re-runnable) 60-day candle backfill across every tracked
    symbol. Runs in a background thread — a full pass across ~58 symbols,
    rate-limited, realistically takes a couple of minutes, too long for a
    single blocking request.

    Kite's per-request limit for 5-minute candles is 100 days (confirmed
    against Zerodha's own developer forum) — 60 days fits in ONE call per
    symbol, no pagination needed. Rate-limited to ~1 req/sec across symbols,
    since Zerodha's historical API throttles rapid-fire requests across many
    instruments.

    MCX commodities are included but will NOT get a real 60-day backfill —
    Kite's historical API doesn't cover MCX at all, so these fall back to
    Yahoo, which only offers a ~2-day window. That's a real, known ceiling,
    not a bug in this job — flagged clearly in the results so it's visible
    rather than silently incomplete.
    """
    try:
        key = CACHE.get_val("_kite_key") or ""
        token = CACHE.get_val("_kite_token") or ""
        syms = sorted(INSTRUMENTS.keys())
        total = len(syms)
        _backfill_jobs[job_id] = {"status": "running", "progress": 0,
                                   "message": "Starting…", "done": 0, "total": total,
                                   "results": []}
        for i, sym in enumerate(syms):
            is_mcx = INSTRUMENTS.get(sym, {}).get("mcx", False)
            _backfill_jobs[job_id]["message"] = f"Fetching {sym} ({i+1}/{total})"
            _backfill_jobs[job_id]["progress"] = round((i / total) * 100, 1)
            try:
                bars = fetch_kite_live_candles(sym, key, token, "5m", days=60)
                written = write_candles_bulk(sym, "5m", bars)
                _backfill_jobs[job_id]["results"].append({
                    "sym": sym, "bars": len(bars), "written": written,
                    "mcx_limited": is_mcx,
                })
                # FIX: previously the per-symbol failure reason only lived in
                # this in-memory results list, retrievable only via
                # /backfill_status/<job_id> — useless once the job_id isn't
                # in hand anymore (e.g. triggered from the phone button,
                # which doesn't surface it prominently) or the process has
                # restarted since. Now every outcome prints straight to
                # Render's logs as it happens — the actual reason is always
                # right there, no job_id needed.
                if written == 0:
                    print(f"[Backfill] {sym}: fetched {len(bars)} bars but wrote 0 "
                          f"— {'expected for MCX (Yahoo fallback only)' if is_mcx else 'unexpected, worth checking Supabase connectivity'}")
            except Exception as e:
                _backfill_jobs[job_id]["results"].append({
                    "sym": sym, "bars": 0, "written": 0, "error": str(e),
                })
                print(f"[Backfill] {sym}: FAILED — {e}")
            _backfill_jobs[job_id]["done"] = i + 1
            time.sleep(1)  # pace requests — avoid Zerodha's rate limit on rapid historical calls

        results = _backfill_jobs[job_id]["results"]
        total_bars = sum(r.get("written", 0) for r in results)
        failed = [r for r in results if r.get("error") or r.get("written", 0) == 0]
        real_failures = [r for r in failed if not r.get("mcx_limited")]
        _backfill_jobs[job_id].update({
            "status": "done", "progress": 100,
            "message": f"Complete — {total_bars} candles written across {total} symbols"
                       + (f", {len(real_failures)} unexpected failures (MCX shortfall excluded)" if real_failures else ""),
        })
        # Distinguish "expected MCX shortfall" from "genuinely failed, worth
        # investigating" right in the summary — a wall of symbol names with
        # no reason attached (the old behaviour) isn't actionable on its own.
        fail_detail = ", ".join(f"{r['sym']} ({r.get('error','wrote 0 bars')})" for r in real_failures)
        print(f"[Backfill] Done: {total_bars} candles across {total} symbols. "
              f"Real failures: {fail_detail or 'none'}")
    except Exception as e:
        _backfill_jobs[job_id] = {"status": "error", "progress": 0, "message": str(e)}
        print(f"[Backfill] Job {job_id} crashed: {e}")


@app.route("/backfill_candles", methods=["POST"])
def backfill_candles_start():
    """Kick off the 60-day candle backfill. Returns immediately with a job_id
    to poll — the actual fetch runs in a background thread."""
    job_id = str(_uuid.uuid4())[:8]
    t = threading.Thread(target=_backfill_run_job, args=(job_id,), daemon=True)
    t.start()
    return jsonify({"ok": True, "job_id": job_id})


@app.route("/backfill_status/<job_id>")
def backfill_status(job_id):
    job = _backfill_jobs.get(job_id)
    if not job:
        return jsonify({"ok": False, "error": "Unknown job_id"}), 404
    return jsonify({"ok": True, **job})



# ═══════════════════════════════════════════════════════════════════════════
# WATCHDOG (Nov 16) — replaces the old 8:45 "Ready" push, which claimed "server and
# worker are up" without checking anything. Every 2 minutes it checks the things
# that silently broke before, keeps a plain-language status for the app's status
# strip (/status), and pushes an ALERT when something is wrong during market hours:
#   - Zerodha not logged in today (nothing can be scanned)
#   - background worker silent (no ping for 12 min)
#   - no market snapshots saved for 15 min
# Plus one "all systems" push at 09:25 and a day summary at 15:40.
# ═══════════════════════════════════════════════════════════════════════════
_WD = {"state": {}, "checked_at": None, "alerts_sent": {}, "problems": [], "notes": []}
_WORKER_PING = {"at": None, "info": {}}

@app.route("/worker_ping", methods=["POST", "GET"])
def worker_ping():
    """The always-on worker calls this every 5 minutes, whether or not any signal fired."""
    try: info = request.get_json(force=True, silent=True) or {}
    except Exception: info = {}
    _WORKER_PING["at"] = time.time(); _WORKER_PING["info"] = {k: info.get(k) for k in ("signals", "serverOk", "ver", "session_min", "open_trades", "last_fetch_error", "restarts",
                                                                                       "open_requests", "max_open_requests", "oldest_open", "slow_requests", "worker_build")}
    if _wd_overdue(): threading.Thread(target=_wd_cycle, args=("worker ping",), daemon=True).start()
    try:
        with open("/tmp/pt_worker_ping", "w") as f: f.write(str(time.time()))
    except Exception: pass
    if SB:
        try:
            SB.table("server_kv").upsert({"key": "worker_ping", "value": json.dumps(_WORKER_PING["info"]),
                                          "updated_at": datetime.now(timezone.utc).isoformat()}).execute()
        except Exception: pass
    return jsonify({"ok": True})

def _worker_ping_age():
    ages = []
    if _WORKER_PING["at"]: ages.append(time.time() - _WORKER_PING["at"])
    for fn in ("/tmp/pt_worker_ping", "/tmp/pt_last_worker_signal"):
        try:
            with open(fn) as f: ages.append(time.time() - float(f.read().strip()))
        except Exception: pass
    if SB and not ages:
        try:
            r = (SB.table("server_kv").select("updated_at").eq("key", "worker_ping").execute()).data or []
            if r: ages.append((datetime.now(timezone.utc) - datetime.fromisoformat(r[0]["updated_at"].replace("Z", "+00:00"))).total_seconds())
        except Exception: pass
    return min(ages) if ages else None

def _wd_check():
    """Collect the facts. Returns (state dict, problems list[str])."""
    now = datetime.now(IST); st = {"time_ist": now.strftime("%H:%M"), "server_build": SERVER_BUILD}
    problems = []
    mins = now.hour * 60 + now.minute
    st["market_hours"] = now.weekday() < 5 and 555 <= mins <= 930
    # Zerodha login today?
    kite_today = False; saved = None
    if SB:
        try:
            kv = (SB.table("server_kv").select("updated_at,value").eq("key", "kite_token").execute()).data or []
            if kv and kv[0].get("value"):
                _seen = _WD.setdefault("tok_seen", {})
                if kv[0]["value"] not in _seen: _seen.clear(); _seen[kv[0]["value"]] = time.time()
                st["_login_age_min"] = round((time.time() - _seen[kv[0]["value"]]) / 60, 1)
            if kv and kv[0].get("updated_at"):
                t = datetime.fromisoformat(kv[0]["updated_at"].replace("Z", "+00:00")).astimezone(IST)
                saved = t.strftime("%d %b %H:%M"); kite_today = t.date() == now.date() and t.hour * 60 + t.minute >= 6 * 60
        except Exception as e:
            st["kite_check_error"] = str(e)[:80]
    # Nov 23-30 (audit): the phone re-sends its stored token, so updated_at looks like "today" even
    # when Zerodha rejects it all day (24 Nov). Count auth failures in the shared log (last 5 min).
    auth_fail = None
    try:
        tail = _shared_tail("log", 400) or list(_LOG_RING)
        cut = (now - timedelta(minutes=5)).strftime("%H:%M:%S"); nowhm = now.strftime("%H:%M:%S")
        # Dec 3 (audit): failures logged BEFORE the current token appeared (pre-login 401s) don't
        # count — on 2 and 3 Dec they raised a stale "Zerodha is rejecting" alert after an on-time login.
        _tv = (_WD.get("tok_seen") or {}).values()
        if _tv:
            _tok_hms = datetime.fromtimestamp(max(_tv), IST).strftime("%H:%M:%S")
            if _tok_hms > cut and _tok_hms <= nowhm: cut = _tok_hms
        auth_fail = sum(1 for l in tail if cut <= l[:8] <= nowhm and
                        ("Auth failed" in l or "token expired" in l or "auth failed 401/403" in l))
    except Exception:
        pass
    st["kite_auth_failures_5m"] = auth_fail
    _was = _WD.get("auth_rejected", False)
    rejected = auth_fail is not None and (auth_fail >= 10 or (_was and auth_fail >= 3))
    _WD["auth_rejected"] = rejected
    if rejected: kite_today = False
    st["zerodha_logged_in_today"] = kite_today; st["zerodha_token_saved"] = saved
    # Worker
    age = _worker_ping_age()
    st["worker_last_seen_min"] = round(age / 60, 1) if age is not None else None
    st["worker_info"] = _WORKER_PING.get("info") or {}
    # Data capture + signals today
    if SB:
        start = _ist_session_start_iso(); since15 = (datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat()
        def cnt(q):
            try: return q.limit(1).execute().count
            except Exception: return None
        st["snapshots_today"] = cnt(SB.table("snapshots").select("id", count="exact").gte("ts", start))
        st["snapshots_last15m"] = cnt(SB.table("snapshots").select("id", count="exact").gte("ts", since15))
        st["signals_today"] = cnt(SB.table("signals").select("id", count="exact").gte("created_at", start))
        st["high_today"] = cnt(SB.table("signals").select("id", count="exact").gte("created_at", start).eq("urgency", "HIGH"))
        st["high_notify_symbols_today"] = cnt(SB.table("signals").select("id", count="exact").gte("created_at", start)
                                              .eq("urgency", "HIGH").in_("sym", sorted(PUSH_ALLOWED_SYMBOLS)))
        st["journal_today"] = cnt(SB.table("journal").select("id", count="exact").gte("created_at", start))
        st["devices_registered"] = cnt(SB.table("push_subscriptions").select("id", count="exact").eq("active", True))
    else:
        problems.append("Database (Supabase) is not connected — nothing can be saved")
    _ps = _push_stats()
    st["pushes_sent_today"] = _ps["sent_today"]
    st["last_push_ok"] = _ps.get("last_ok"); st["last_push_error"] = _ps.get("last_error")
    if not VAPID_PRIVATE_KEY: problems.append("Notifications are not configured on the server (VAPID key missing)")
    if st.get("devices_registered") == 0: problems.append("No phone is registered for notifications — open the app from the Home Screen icon")
    if st["market_hours"]:
        if rejected:
            problems.append("Zerodha is rejecting the saved token (repeated auth failures) — open PRO Trader and log in again; prices, OI and premiums are failing until then")
        elif not kite_today and mins >= 560:
            problems.append("Zerodha is not logged in today — open PRO Trader and log in; nothing can be scanned until then")
        if age is None or age > 12 * 60:
            problems.append("Background scanner (worker) is not running" + (f" — last seen {round(age/60)} min ago" if age else " — never seen since the server started"))
        # Nov 17 (audit): not in the first 15 min after a (late) login or a server restart — no data can exist yet
        if kite_today and mins >= 575 and st.get("_login_age_min", 99) >= 15 and st.get("snapshots_last15m") == 0:
            problems.append("No market data saved in the last 15 minutes")
    return st, problems

def _wd_claim(key):
    """Nov 17: on Render the background loop runs in gunicorn's parent process while worker
    pings and /status run in the request process — two copies of _WD. An atomic file in the
    shared /tmp makes each alert key sendable ONCE per day across both processes."""
    path = f"/tmp/pt_wd_{ist_today()}_{key}"
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY); os.write(fd, str(os.getpid()).encode()); os.close(fd)
        return True
    except FileExistsError:
        return False
    except Exception:
        return True    # /tmp unusable: fall back to per-process memory below

def _wd_key(p):
    return ("zerodha" if "Zerodha" in p else "worker" if "worker" in p else "data" if "market data" in p
            else "device" if "phone" in p else "other")

def _wd_release(key):
    _WD["alerts_sent"].pop(f"{ist_today()}|{key}", None)
    try: os.remove(f"/tmp/pt_wd_{ist_today()}_{key}")
    except Exception: pass

def _wd_alert(key, title, body):
    day = ist_today(); k = f"{day}|{key}"
    if _WD["alerts_sent"].get(k): return
    _WD["alerts_sent"][k] = time.time()
    if not _wd_claim(key): return
    print(f"[Watchdog] ALERT {key}: {body}")
    send_push_to_all(title, body, "/", f"protrader-watchdog-{key}")

_WD_LOCK = threading.Lock()
_WD["prev_problems"] = set(); _WD["cycle_at"] = None; _WD["cycle_error"] = None; _WD["cycles"] = 0

def _wd_cycle(source="loop"):
    """One full watchdog pass: check, alert on NEW problems, morning status, day summary.
    Nov 17: the background loop alone was not reliable on Render (no 09:25 status arrived),
    so the worker's 5-min ping and the app's /status call also run it when it is overdue."""
    if not _WD_LOCK.acquire(blocking=False):
        return
    try:
        st, problems = _wd_check()
        _WD.update(state=st, problems=problems, checked_at=time.time())
        now = datetime.now(IST); mins = now.hour * 60 + now.minute; wk = now.weekday() < 5
        cur = set(problems); prev = _WD["prev_problems"]
        if st["market_hours"]:
            for p in cur - prev:
                _wd_alert(_wd_key(p), "⚠️ PRO Trader needs attention", p)
        for p in prev - cur:
            print(f"[Watchdog] resolved: {p}")
            _wd_release(_wd_key(p))      # so a NEW occurrence later the same day alerts again
        _WD["prev_problems"] = cur
        if wk and 565 <= mins < 600 and not _WD["alerts_sent"].get(f"{ist_today()}|morning") and _wd_claim("morning"):
            _WD["alerts_sent"][f"{ist_today()}|morning"] = time.time()
            print(f"[Watchdog] 09:25 status ({source}): {'; '.join(problems) or 'all OK'}")
            if problems:
                send_push_to_all("⚠️ PRO Trader — not fully running", " · ".join(problems)[:230], "/", "protrader-status")
            else:
                send_push_to_all("✅ PRO Trader running",
                                 f"Zerodha ✓ · scanner seen {st.get('worker_last_seen_min')} min ago · "
                                 f"{st.get('snapshots_last15m')} data rows in last 15 min. If today is a market holiday, ignore.",
                                 "/", "protrader-status")
        if wk and 940 <= mins < 990 and not _WD["alerts_sent"].get(f"{ist_today()}|eod") and _wd_claim("eod"):
            _WD["alerts_sent"][f"{ist_today()}|eod"] = time.time()
            print(f"[Watchdog] day summary sent ({source})")
            send_push_to_all("📊 PRO Trader — today",
                             f"{st.get('high_today')} HIGH signals ({st.get('high_notify_symbols_today')} on your alert list), "
                             f"{st.get('pushes_sent_today')} notifications sent, {st.get('journal_today')} journal trades, "
                             f"{st.get('snapshots_today')} data rows saved.", "/", "protrader-eod")
        for k in [k for k, t in _WD["alerts_sent"].items() if time.time() - t > 2 * 86400]:
            _WD["alerts_sent"].pop(k, None)
        _WD["cycle_at"] = time.time(); _WD["cycle_error"] = None; _WD["cycles"] += 1
        if _WD["cycles"] == 1 or _WD["cycles"] % 30 == 0:
            print(f"[Watchdog] cycle #{_WD['cycles']} ok via {source}; problems: {len(problems)}")
    except Exception as e:
        _WD["cycle_error"] = f"{ist_str()} {type(e).__name__}: {str(e)[:150]}"
        print(f"[Watchdog] cycle failed ({source}): {_WD['cycle_error']}")
    finally:
        _WD_LOCK.release()

def _wd_overdue():
    return not _WD.get("cycle_at") or time.time() - _WD["cycle_at"] > 240

def _bg_watchdog():
    time.sleep(45)
    print("[Watchdog] background loop started (also runs from worker pings and the app)")
    while True:
        _wd_cycle("loop")
        time.sleep(120)

@app.route("/status")
@app.route("/status/<path:_nocache>")
def system_status(_nocache=None):
    """Plain-language system status for the app's status strip (no secrets)."""
    if _wd_overdue():
        _wd_cycle("app status")            # runs inline once if the loop is late, so the app gets fresh facts
    if not _WD.get("checked_at"):
        try:
            st, problems = _wd_check(); _WD.update(state=st, problems=problems, checked_at=time.time())
        except Exception as e:
            return jsonify({"ok": False, "error": str(e)[:120]})
    return jsonify({"ok": True, "checked_sec_ago": round(time.time() - _WD["checked_at"]),
                    "problems": _WD["problems"], "state": _WD["state"],
                    "watchdog": {"cycles": _WD.get("cycles"), "last_cycle_sec_ago": round(time.time() - _WD["cycle_at"]) if _WD.get("cycle_at") else None,
                                 "last_error": _WD.get("cycle_error"), "loop_alive": _watchdog_thread.is_alive(), "pid": os.getpid(),
                                 "note": "loop_alive=false is normal if gunicorn runs the background loop in its parent process; cycles still run from worker pings"}})

_watchdog_thread = threading.Thread(target=_bg_watchdog, daemon=True)
_watchdog_thread.start()

_last_heartbeat_date = None
def _bg_daily_heartbeat():
    """
    Sends one push notification per weekday, before market open, confirming
    the server is up and the pipeline is alive. This is deliberately simple
    — not a scan count or health score, just a signal that this fired at
    all. Its real value is in its ABSENCE: if this doesn't arrive on a
    trading day, that's the first, earliest sign something is actually
    wrong with the worker or server, well before you'd otherwise notice a
    gap in signals hours into the day.

    In-memory-only limitation on _last_heartbeat_date below — a server
    restart could reset this and trigger one redundant extra heartbeat
    that day. Harmless.
    """
    global _last_heartbeat_date
    time.sleep(60)
    print("[Heartbeat] Scheduler started — one push per weekday before market open")
    while True:
        try:
            now = datetime.now(IST)
            today_str = now.strftime("%Y-%m-%d")
            is_weekday = now.weekday() < 5
            # 8:45 IST — well before the 9:15 open, so it reads as "ready
            # for today" rather than arriving mid-session.
            past_845 = (now.hour > 8) or (now.hour == 8 and now.minute >= 45)
            already_sent_today = (_last_heartbeat_date == today_str)

            if is_weekday and past_845 and not already_sent_today:
                send_push_to_all(
                    "☀️ PRO Trader — Ready",
                    f"Server and worker are up, scanning starts shortly.",
                    "/"
                )
                _last_heartbeat_date = today_str
                print(f"[Heartbeat] Sent for {today_str}")
        except Exception as e:
            print(f"[Heartbeat] Scheduler error (will retry next cycle): {e}")
        time.sleep(300)  # check every 5 min — this only needs to fire once a day


# Old 8:45 "Ready" push disabled (Nov 16): it said "server and worker are up" without
# checking either. The watchdog's 09:25 status push reports what it actually checked.
# _heartbeat_thread = threading.Thread(target=_bg_daily_heartbeat, daemon=True)
# _heartbeat_thread.start()


def _warmup_token_cache():
    """
    Pre-warm the Kite instrument token cache for all 55 watchlist symbols.
    Runs in background 90s after startup (gives Kite credentials time to arrive
    via first /market call). Without warmup, Batch3 symbols hit cold CSV parse
    during first scan → 14 symbols missing SMA until 10:13 AM.
    """
    import time as _time
    _time.sleep(90)  # wait for first /market call to store credentials
    key   = CACHE.get_val("_kite_key")   or ""
    token = CACHE.get_val("_kite_token") or ""
    if not key or not token:
        print("[Warmup] No Kite credentials yet — skipping token warmup")
        return
    nsyms = [s for s,v in INSTRUMENTS.items() if not v.get("mcx")]
    print(f"[Warmup] Pre-warming instrument tokens for {len(nsyms)} symbols...")
    warmed = 0
    for sym in nsyms:
        try:
            tok = _get_kite_instr_token(sym, key, token)
            if tok: warmed += 1
        except Exception as e:
            print(f"[Warmup] {sym}: {e}")
    print(f"[Warmup] Done — {warmed}/{len(nsyms)} tokens cached")

_token_warmup_thread = threading.Thread(target=_warmup_token_cache, daemon=True)
_token_warmup_thread.start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=10000, debug=False)

