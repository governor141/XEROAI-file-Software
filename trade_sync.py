"""
trade_sync.py — reports the trading engine's trades to Firestore so the website's
"Recent Trade History" card updates live, and keeps the martingale state between runs.

  bot_trades/{contract_id}   one document per trade: written when the trade OPENS,
                             updated when it CLOSES (profit, result)
  bot_state/martingale       the loss streak per symbol, so a new run (GitHub Actions)
                             continues the stake ladder instead of starting at the base stake

Reporting and state only: it never places, changes or closes a trade. All network work runs on a
background thread, so trading is never slowed down. If the key or the network is missing,
the bot keeps trading normally and this module just logs a warning.

Setup: put your Firebase service-account key next to this file as serviceAccountKey.json
(or set XEROAI_FIREBASE_KEY). Needs:  pip install google-auth requests
"""
import os
import queue
import threading
import time
from datetime import datetime, timezone

try:
    from google.oauth2 import service_account
    from google.auth.transport.requests import AuthorizedSession
    _IMPORT_OK = True
except ImportError:
    _IMPORT_OK = False

SCOPES = ["https://www.googleapis.com/auth/datastore"]
HERE = os.path.dirname(os.path.abspath(__file__))

_enabled = False
_session = None
_pid = None
_base = None
_thread = None
_stop = threading.Event()
_q = queue.Queue(maxsize=500)
_closed = set()          # contract ids already reported closed (stops a late "open" overwriting)
_opened_at = {}          # contract id -> ISO time the trade opened

MARTINGALE_DOC = "bot_state/martingale"


def _log(msg):
    print(f"[{datetime.now():%H:%M:%S}] [trades] {msg}", flush=True)


def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _S(v): return {"stringValue": str(v)}
def _D(v): return {"doubleValue": float(v)}
def _I(v): return {"integerValue": str(int(v))}
def _T(v): return {"timestampValue": v}


def _exit_type(reason):
    """Public-safe label. The raw reason can describe strategy details, so it is never sent."""
    r = (reason or "").lower()
    if "stop-loss" in r or "stop loss" in r:
        return "Stop loss"
    if "take-profit" in r or "take profit" in r:
        return "Take profit"
    if r.startswith("exit"):
        return "Exit signal"
    if "trailing" in r or "profit lock" in r:
        return "Profit lock"
    if "htf" in r or "window" in r or "gate" in r:
        return "Strategy exit"
    if "breakeven" in r:
        return "Breakeven"
    return "Closed"


def _commit(fields, doc_path):
    body = {"writes": [{
        "update": {"name": f"projects/{_pid}/databases/(default)/documents/{doc_path}",
                   "fields": fields},
        "updateMask": {"fieldPaths": list(fields.keys())},
    }]}
    r = _session.post(f"{_base}:commit", json=body, timeout=20)
    if r.status_code != 200:
        raise RuntimeError(f"Firestore {r.status_code}: {r.text[:200]}")


def is_enabled():
    return _enabled


def init():
    """Connect to Firestore and start the background writer. Returns True if enabled."""
    global _enabled, _session, _pid, _base, _thread
    if not _IMPORT_OK:
        _log("google-auth is not installed (pip install google-auth requests) — trade reporting disabled.")
        return False
    key = os.environ.get("XEROAI_FIREBASE_KEY") or "serviceAccountKey.json"
    if not os.path.isabs(key):
        key = os.path.join(HERE, key)
    if not os.path.exists(key):
        _log(f"service account key not found at {key} — trade reporting disabled.")
        return False
    try:
        creds = service_account.Credentials.from_service_account_file(key, scopes=SCOPES)
        _pid = creds.project_id
        _session = AuthorizedSession(creds)
        _base = f"https://firestore.googleapis.com/v1/projects/{_pid}/databases/(default)/documents"
        r = _session.get(f"{_base}/bot_trades", params={"pageSize": 1}, timeout=20)
        if r.status_code != 200:
            raise RuntimeError(f"Firestore {r.status_code}: {r.text[:150]}")
    except Exception as e:
        _log(f"could not connect: {e} — trade reporting disabled.")
        return False
    _enabled = True
    _stop.clear()
    _thread = threading.Thread(target=_worker, daemon=True, name="trade-sync")
    _thread.start()
    _log("connected — trades will appear on the website.")
    return True


def trade_opened(contract_id, symbol, market, direction, stake, multiplier):
    if not _enabled or contract_id is None:
        return
    cid = str(contract_id)
    _opened_at[cid] = _now_iso()
    fields = {
        "contractId": _S(cid), "symbol": _S(symbol), "market": _S(market),
        "direction": _S(direction), "stake": _D(stake), "multiplier": _I(multiplier or 1),
        "platform": _S("Deriv"), "status": _S("open"), "openedAt": _T(_opened_at[cid]),
    }
    _enqueue(("open", f"bot_trades/{cid}", fields, 0))


def trade_closed(contract_id, symbol, market, direction, stake, profit, reason, multiplier=1):
    if not _enabled or contract_id is None:
        return
    cid = str(contract_id)
    profit = float(profit)
    fields = {
        "contractId": _S(cid), "symbol": _S(symbol), "market": _S(market),
        "direction": _S(direction), "stake": _D(stake), "multiplier": _I(multiplier or 1),
        "platform": _S("Deriv"), "status": _S("closed"), "profit": _D(profit),
        "result": _S("won" if profit > 0 else ("lost" if profit < 0 else "even")),
        "exitType": _S(_exit_type(reason)), "closedAt": _T(_now_iso()),
    }
    if cid in _opened_at:
        fields["openedAt"] = _T(_opened_at[cid])
    _closed.add(cid)
    _enqueue(("close", f"bot_trades/{cid}", fields, 0))


def save_martingale(losses):
    """Queue the loss streak per symbol, e.g. {"R_10": 2, "JD25": 0}, so the next run continues the ladder."""
    if not _enabled:
        return
    fields = {
        "losses": {"mapValue": {"fields": {s: _I(n) for s, n in losses.items()}}},
        "updatedAt": _T(_now_iso()),
    }
    _enqueue(("state", MARTINGALE_DOC, fields, 0))


def load_martingale():
    """Returns {symbol: losses} from the last run, {} if nothing is saved yet, or None if Firebase is not available."""
    if not _enabled:
        return None
    try:
        r = _session.get(f"{_base}/{MARTINGALE_DOC}", timeout=20)
        if r.status_code == 404:
            return {}
        if r.status_code != 200:
            raise RuntimeError(f"Firestore {r.status_code}: {r.text[:150]}")
        mv = r.json().get("fields", {}).get("losses", {}).get("mapValue", {}).get("fields", {})
        return {s: int(v.get("integerValue", 0)) for s, v in mv.items()}
    except Exception as e:
        _log(f"could not read the saved martingale state: {e}")
        return None


def shutdown():
    """Let queued writes finish (up to ~10s) before the bot exits."""
    if not _enabled:
        return
    _stop.set()
    if _thread:
        _thread.join(timeout=10)


def _enqueue(item):
    try:
        _q.put_nowait(item)
    except queue.Full:
        _log("queue full — dropped a write")


def _worker():
    while not (_stop.is_set() and _q.empty()):
        try:
            kind, key, fields, attempt = _q.get(timeout=1)
        except queue.Empty:
            continue
        if kind == "open" and key.split("/")[-1] in _closed:
            continue                      # the close already carries everything
        try:
            _commit(fields, key)
        except Exception as e:
            _log(f"write failed ({kind} {key}): {e}")
            if attempt < 6:
                time.sleep(5)
                _enqueue((kind, key, fields, attempt + 1))
