"""
XERO AI SOFTWARE — TICK-CANDLE SIGNAL MONITOR   (signals + DEMO auto-trading)
=========================================================================
Dashboard : http://localhost:8050

PURPOSE
  Check that the strategy logic gives the same signals as your MT5 chart,
  before going back to the two-timeframe trading bot.

MT5-EXACT INDICATOR (this version)
  Your MQL4 indicator REPAINTS: its moving average (icTma) also looks at NEWER
  candles, and MT5 recalculates the last ~90 candles on every tick. So the line
  you see for an older candle keeps changing until ~33 newer candles exist.
  This program reproduces that calculation exactly (MAP, SIGNAL, IntBB) so its
  lines match your MT5 chart candle for candle, including the repainting:
    * Bar 0 = the candle still forming (MT5's current candle), bar 1 = last closed.
    * The dashboard shows "Bar 0" and "Bar 1" numbers you can read against MT5's
      Data Window (Ctrl+D) while looking at the same candles.
    * Bands follow the MQL4 setting BB_on_DCE_MA: with the default "DCE" the
      bands are calculated on the SIGNAL line (see BB_ON_SIGNAL below).

WHAT IT DOES
  * Streams REAL ticks from Deriv's public WebSocket (the price stream needs no
    login; trading uses its own separate DEMO connection further down). Higher time frame = Deriv's own 5-minute candles (streamed by Deriv,
    HTF_GRANULARITY_SECONDS). Lower time frame = tick candles this script builds from the
    raw ticks (TICKS_PER_CANDLE_2 ticks each). A tick candle closes when the first tick of
    the NEXT candle arrives; a Deriv candle closes when Deriv starts the next one.
  * Gives signals only:
        BUY    MAP and SIGNAL both go below IntBB lower, MAP curves up, then MAP comes back
               inside, MAP rising (the SIGNAL line must go out with MAP, but it does NOT have to come back in: the signal fires when MAP re-enters)  (5-min: NO external BB, judged on candle close; 1-min: the candle HIGH must be above the external BB upper)
        SELL   mirror image
        EXIT   BUY  exits when MAP/SIGNAL cross while both are above the upper band
               SELL exits when they cross while both are below the lower band
        A repeat of the same direction is shown as IGNORED (BUY, SELL, BUY ...).
  * A live signal is judged when its candle closes, on the lines MT5 shows at that
    moment. Because the lines repaint, a signal can later disappear from MT5's
    history. The program tells you:
        REPAINTED AWAY  the signal no longer appears on the recalculated lines
        CONFIRMED       34+ candles later it is still there (the lines are final)
    (This re-judging is OPTIONAL and OFF by default - REPAINT_TRACKING = False below: a signal is
    final the moment its candle closes, and the 5-min direction gate stays open for the 1-min
    entry until a real EXIT cross, an INVALID cancel or a new 5-min signal.)
  * On start it replays the history Deriv sends, using the FINAL (repainted) lines
    like MT5's history chart. Those are marked HIST (no Telegram).

COMPARING WITH MT5
  * Times shown are UTC + TIME_OFFSET_HOURS. Set it so they match your MT5 clock.
  * Compare candle open/high/low/close first, then Bar 0 / Bar 1 values.
  * Files written to ./xero_signal_logs/ :
        <symbol>_candles.csv  every candle with MAP, SIGNAL, IntBB, ExtBB, events
        signals.csv           every BUY / SELL / EXIT / IGNORED / REPAINTED / CONFIRMED

Requirements:
    pip install websocket-client plotly dash dash-bootstrap-components requests
"""

import os
import io
import signal
import csv
import json
import time
import math
import itertools
import threading
import queue
import contextlib
import requests
import websocket
from collections import deque
from datetime import datetime, timedelta, timezone

import plotly.graph_objects as go
import dash
from dash import dcc, html
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc


def get_ts():
    return datetime.now().strftime("%H:%M:%S")


def get_dt():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


SIGNAL_LABEL = {'BUY': 'LONG BUY', 'SELL': 'SHORT SELL'}
SIGNAL_ICON  = {'BUY': '▲',        'SELL': '▼'}

# ============================================================
# CONFIGURATION
# ============================================================

# Deriv public market-data WebSocket (no authentication needed)
WS_URL        = "wss://api.derivws.com/trading/v1/options/ws/public"
HTF_GRANULARITY_SECONDS = 300  # HIGHER time frame = Deriv's OWN candles of this length, streamed by Deriv (not built from ticks). 300 = 5 minutes (120 = 2 minutes)
HTF_LABEL = (f"{HTF_GRANULARITY_SECONDS // 60}-min" if HTF_GRANULARITY_SECONDS % 60 == 0 else f"{HTF_GRANULARITY_SECONDS}s")
SYMBOLS_PER_CONNECTION = 14     # Deriv limits how many live subscriptions ONE connection may hold (about 50). Every symbol needs 2 (1-min candles + 5-min candles),
                               # so the symbols are split over several connections of this many symbols each (20 symbols = 40 subscriptions).
CONNECTION_START_GAP   = 2.0   # seconds between opening the connections
DUAL_TIME_FRAME = True         # True = a signal on the lower (tick) chart only counts as a DUAL signal when a signal in the SAME direction is already active
                               # (confirmed = its candle has closed) on the higher time frame. False = switch the dual logic off.
LONG_RUN_GUARD          = True    # True = a background guard keeps the program stable for days: trims memory that only grows, watches the feed, writes a heartbeat line
LONG_RUN_CHECK_SECONDS  = 300     # how often the guard runs (5 minutes)
LONG_RUN_KEEP_DAYS      = 7       # closed dual signals / ended 5-min intervals older than this are dropped from MEMORY (the CSV files keep everything)
LONG_RUN_MAX_SET_SIZE   = 20000   # per symbol: the duplicate-protection sets keep only this many of the NEWEST entries
LONG_RUN_MAX_DIAG_ROWS  = 100000  # per symbol: in-memory diagnostic rows (the CSV file keeps everything)
LONG_RUN_MAX_ERRORS     = 50      # per symbol: Deriv error texts kept
LONG_RUN_HEARTBEAT_EVERY = 3600   # seconds between heartbeat lines in the console (1 hour)
HTF_HARD_ENFORCE = True       # True = HARD RULE: a 1-min BUY/SELL fires only while a SAME-direction 5-min signal is active (confirmed, not cancelled or exited). Keep True. Needs DUAL_TIME_FRAME = True.
# After any 5-min EXIT / cancel / repaint, no 1-min signal can fire until a NEW 5-min signal appears.
TELEGRAM_DUAL_ONLY = True      # True = Telegram only sends DUAL BUY / DUAL SELL alerts (no plain higher-time-frame or tick-series signals, no exits). Needs DUAL_TIME_FRAME = True.
HTF_HISTORY_CANDLES = 500      # FLOOR for the number of past Deriv 5-min candles requested at start (max 5000; the signal review needs ~380, the 300-candle chart ~450)
LOAD_YESTERDAY = False         # False = OFF (normal start-up: last ~800 five-minute candles, ~5000 ticks for the lower time frame chart). True = also load back to HISTORY_DAYS_BACK
HISTORY_DAYS_BACK = 1          # how far back both charts start: 1 = from yesterday 00:00 up to now, 0 = today only (clock = UTC + TIME_OFFSET_HOURS)
QUICK_START_BATCHES = 1        # lower time frame chart: 1 batch of 5000 ticks (about 83 one-minute candles on the 1-second symbols, 166 on the 2-second ones); older ticks keep being added in the background
QUICK_START_MAX_SECONDS = 150  # ... and the chart appears after this many seconds at the latest, whatever Deriv does
TICK_HISTORY_MAX_SECONDS = 900 # then, in the BACKGROUND, older ticks keep being added (the 1-min chart grows to the left while you watch) for at most this long
ALTERNATE_SIGNALS = False   # False = EVERY setup that meets the rules opens a signal (nothing is IGNORED). True = old behaviour: BUY/SELL must alternate
INTRABAR_EVERY_N_TICKS  = 1  # the rules are re-checked on the current lines every N ticks (no waiting for a candle to close)
SIGNAL_CLUSTER_CANDLES  = 0  # 0 = NO signal is ever suppressed for being near another one (still max one per candle per direction). Old value was 2 # the SAME setup can be re-detected on the next 1-2 candles as the lines repaint = ONE setup. A genuinely new setup needs >= 3 candles (out, curve, back in), so it is never merged
LATE_SETTLE_CANDLES = 40     # a candle older than this is judged on settled lines; a signal that shows up only then is logged as LATE
DIAG_INCLUDE_REJECTS = True   # signal diagnostic CSV: also log candles where a setup was REJECTED (shows WHY a signal you expected never fired)
LTF_SECONDS = 60   # LOWER time frame length in SECONDS (60 = 1 minute; Deriv supports 60, 120, 180, 300, 600 ...), shown to the RIGHT with its own MAP / SIGNAL / bands. None = the old tick-count candles (TICKS_PER_CANDLE_2 ticks each)
LTF_STREAMED = True   # True (with LTF_SECONDS set) = the lower time frame candles are STREAMED by Deriv, exactly like the higher time frame (no tick subscription, no candles built from ticks). False = build them from raw ticks
LTF_LOAD_YESTERDAY = True   # True = the 1-min candles are loaded back to HISTORY_DAYS_BACK (1 = yesterday 00:00, clock = UTC + TIME_OFFSET_HOURS) at start-up, signals judged on all of them. False = only the last LTF_HISTORY_CANDLES. (The 5-min series is NOT affected: it follows LOAD_YESTERDAY.)
LTF_HISTORY_CANDLES = 1000   # past Deriv candles requested at start for the lower time frame when it is streamed (max 5000)
TICKS_PER_CANDLE_2 = 15  # ticks per candle - only used when LTF_SECONDS = None. LOWER time frame: candles this script builds itself from raw Deriv ticks, shown to the RIGHT (own MAP / SIGNAL / bands)
LTF_STREAM = bool(LTF_SECONDS) and bool(LTF_STREAMED)
LTF_SOURCE = "streamed by Deriv" if LTF_STREAM else "built from Deriv ticks"
if LTF_SECONDS:
    LTF_LABEL = f"{LTF_SECONDS // 60}-min" if LTF_SECONDS % 60 == 0 else f"{LTF_SECONDS}s"
    LTF_CAPS  = f"{LTF_SECONDS // 60}MIN" if LTF_SECONDS % 60 == 0 else f"{LTF_SECONDS}S"
    LTF_SHORT = f"{LTF_SECONDS // 60}m" if LTF_SECONDS % 60 == 0 else f"{LTF_SECONDS}s"
else:
    LTF_LABEL = f"{LTF_LABEL}"
    LTF_CAPS  = f"{LTF_CAPS}"
    LTF_SHORT = f"{TICKS_PER_CANDLE_2}t"
SLOW_REFRESH_LOG = True        # print a line in the console whenever one dashboard refresh takes longer than SLOW_REFRESH_SECONDS (helps find why switching symbols is slow)
SLOW_REFRESH_SECONDS = 0.8
CHART_DRAWN_CANDLES   = 300    # 5-min candles drawn so you can scroll back (drag the chart left/right). The sliders set how many are VISIBLE at first.
CHART_DRAWN_CANDLES_2 = 3000   # same for the 1-min chart (3000 so yesterday's 1-min candles can be scrolled back to; lower it to 250 if the dashboard feels slow). If the dashboard feels slow, lower these two numbers
HISTORY_COUNT = 800     # tick-candles wanted at start for the tick series (the MT5 calculation needs ~400); requested as ticks (max 5000 ticks)

# Extra (older) history. Deriv sends only about 1000 ticks in one answer, so after the first answer
# the program asks for several OLDER batches per symbol and joins them before building candles.
EXTRA_HISTORY_BATCHES = 0      # OFF: no background batches of older ticks (not needed for the chart or the signals). Was 400 (it stops earlier when the start of HISTORY_DAYS_BACK is reached)
OLDER_BATCH_TICKS     = 1000   # ticks asked for in each older batch (1000 is what Deriv answers reliably)
OLDER_REQUEST_GAP     = 0.5    # seconds between two older-batch requests (keeps under Deriv's rate limit)
OLDER_WAIT_SECONDS    = 12     # longest wait for the answers of one round before moving on

# Shift the times shown by this many hours (UTC + offset) to match your MT5 clock
TIME_OFFSET_HOURS = 0

# Leave empty to watch every symbol below, or list a few, e.g. ["R_50", "1HZ30V"]
ONLY_SYMBOLS = []

LOG_DIR = "xero_signal_logs"

# Deriv recommends a `ping` request every 30-60 s so proxies / firewalls do not drop an idle connection
KEEPALIVE_SECONDS = 30

# Telegram alerts for live signals (optional; environment variables override)
TELEGRAM_TOKEN   = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

# MT5 input BB_on_DCE_MA: in the MQL4 code `if(BB_on_DCE_MA)` is FALSE for "DCE" (the default),
# which puts the bands on the SIGNAL line. Set False if your MT5 input says "DCE smoothed"
# (bands on MAP).
BB_ON_SIGNAL    = True
MT5_REPLAY_BARS = 250   # how many candles are re-judged each time a candle closes

# ---- Repaint tracking (the REPAINTED AWAY / CONFIRMED messages) ----
# False = DEFAULT: a signal is FINAL the moment its candle closes on the live lines (recent candles
#         only). The 5-min direction gate then stays OPEN for the 1-min entry until a real EXIT cross,
#         an INVALID cancel or a new 5-min signal. No REPAINTED AWAY messages are ever sent and
#         repainting can no longer cancel a valid 5-min setup that is waiting for its 1-min entry.
# True  = old behaviour: every live signal is re-judged afterwards on the recalculated (repainted)
#         MT5 lines; a signal that disappears there is declared REPAINTED AWAY, which ALSO closes
#         the 5-min direction gate and blocks pending 1-min entries.
REPAINT_TRACKING = False

# ---- MAP parameters (MQL4 DCE) ----
PERIOD1       = 34
PERIOD2       = 22
PERIOD3       = 18
PERIOD4       = 33
PERIOD5       = 29
PERIOD6       = 14
SIGNAL_PERIOD = 5

# ---- Internal Bollinger Bands on MAP ----
BB_PERIOD    = 89
BB_DEVIATION = 1.0

# ---- External Bollinger Band on PRICE — entry filter on the 1-min series ONLY ----
EXT_BB_PERIOD    = 60
EXT_BB_DEVIATION = 0.400

# ---- EXTERNAL BB SCOPE ----
# The external BB (entry filter AND chart lines) is ON for the 1-min series only; the 5-min series has none:
# BUY needs the candle HIGH above ExtBB upper, SELL needs the candle LOW below ExtBB lower (the close itself is irrelevant).
# HTF_RULES_ONLY keeps its role of enabling the 5-min invalidation / active-signal tracking below.
HTF_RULES_ONLY = True
# True : the 1-min series is judged ONLY when its candle closes (no intrabar scan on the forming candle).
HTF_JUDGE_ON_CLOSE_ONLY = True
# True : the 5-min EXIT cross (MAP/SIGNAL crossing OUTSIDE the band) is judged on the FORMING
#        5-min candle the moment it appears - no waiting for the candle to close. The 5-min
#        ENTRIES (BUY/SELL) still wait for the close (HTF_JUDGE_ON_CLOSE_ONLY). This keeps the
#        higher-time-frame direction gate honest: once the lines cross outside the band, the
#        5-min direction is over immediately, the gate closes and NO 1-min entry can fire after it.
HTF_EXIT_INTRABAR = True
# True : a 1-min BUY/SELL is CANCELLED the moment it becomes invalid (only if the lines never reached the
#        opposite band after the signal):
#          inside cross : BUY  -> MAP crosses below SIGNAL while both lines are inside the bands
#                         SELL -> MAP crosses above SIGNAL while both lines are inside the bands
#          pull-out     : BUY  -> MAP and SIGNAL both back below the lower band on the same candle
#                         SELL -> MAP and SIGNAL both back above the upper band on the same candle
#        The next signal then needs all five conditions again, starting from a new dip / peak.
HTF_INVALIDATION = True

# ---- Strict re-entry rule ----
# (NO LONGER USED for entries: SIGNAL must go outside with MAP, but a BUY/SELL fires as soon as MAP re-enters the band; SIGNAL need not be back inside.)
# Old text - True : a BUY/SELL fires ONLY when BOTH MAP and SIGNAL are back INSIDE the band after the
#        excursion - exactly the rule in the header. While MAP itself is still outside the band
#        the excursion stays open and NO evaluation / signal happens.
# False: old behaviour - the trade fired the moment SIGNAL re-entered even while MAP was still
#        outside the band (so a signal could appear with MAP never having come back in, and a
#        rejected fire destroyed the excursion mid-dip and rebuilt it shallow).
STRICT_BOTH_INSIDE = True

# ---- Minimum excursion depth ----
# How far MAP must go beyond the band edge before it turns, as a fraction of the band width (upper - lower).
# 0.15 = 15%: with bands at +10 / -10 (width 20) a SELL needs MAP to reach +13 before turning. Same for BUY, both series.
MIN_EXCURSION_DEPTH_FRAC = 0.06       # 5-min series
MIN_EXCURSION_DEPTH_FRAC_LTF = 0.09   # lower (1-min) series
TURN_CAN_COMPLETE_INSIDE_BAND = True   # True : MAP's high/low point is the turn, even if the very next candle is already back inside the band
                                       #        (a sharp V / inverted-V that re-enters in ONE candle still counts)
                                       # False: the candle that proves the turn must itself still be outside the band (strict)

MIN_CANDLES       = max(PERIOD1, PERIOD2, PERIOD3, PERIOD4,
                        PERIOD5, PERIOD6, BB_PERIOD) + 30
PRICE_WINDOW_SIZE = MIN_CANDLES + 100
MAP_WINDOW_SIZE   = BB_PERIOD + SIGNAL_PERIOD + 50

# ============================================================
# SYMBOL LIST
# ============================================================

TRADING_SYMBOLS = [
    {"symbol": "R_10",    "name": "Volatility 10 Index"},
    {"symbol": "R_25",    "name": "Volatility 25 Index"},
    {"symbol": "R_50",    "name": "Volatility 50 Index"},
    {"symbol": "R_75",    "name": "Volatility 75 Index"},
    {"symbol": "R_100",   "name": "Volatility 100 Index"},
    {"symbol": "1HZ10V",  "name": "Volatility 10 (1s) Index"},
    {"symbol": "1HZ15V",  "name": "Volatility 15 (1s) Index"},
    {"symbol": "1HZ25V",  "name": "Volatility 25 (1s) Index"},
    {"symbol": "1HZ30V",  "name": "Volatility 30 (1s) Index"},
    {"symbol": "1HZ50V",  "name": "Volatility 50 (1s) Index"},
    {"symbol": "1HZ75V",  "name": "Volatility 75 (1s) Index"},
    {"symbol": "1HZ90V",  "name": "Volatility 90 (1s) Index"},
    {"symbol": "1HZ100V", "name": "Volatility 100 (1s) Index"},
    {"symbol": "JD10",    "name": "Jump 10 Index"},
    {"symbol": "JD25",    "name": "Jump 25 Index"},
    {"symbol": "JD50",    "name": "Jump 50 Index"},
    {"symbol": "JD75",    "name": "Jump 75 Index"},
    {"symbol": "JD100",   "name": "Jump 100 Index"},
    {"symbol": "stpRNG",  "name": "Step Index 100"},
    {"symbol": "stpRNG2", "name": "Step Index 200"},
    {"symbol": "stpRNG3", "name": "Step Index 300"},
    {"symbol": "stpRNG4", "name": "Step Index 400"},
    {"symbol": "stpRNG5", "name": "Step Index 500"},
]


def monitored_symbols():
    allowed = [s['symbol'] for s in TRADING_SYMBOLS]
    if ONLY_SYMBOLS:
        return [s for s in ONLY_SYMBOLS if s in allowed] or allowed
    return allowed


# ============================================================
# RUNTIME STATE
# ============================================================

symbol_data    = {}
ind_cache      = {}                # symbol / symbol+T5 -> cached FINAL indicator values (see mt5_series)
symbol_data5   = {}                # the 5-tick series has its OWN signal state per symbol (key = symbol + T5)
T5             = "_5t"            # suffix that marks the 5-tick series in logs / dashboard keys
data_lock      = threading.RLock()
running        = True
ws_app         = None

dashboard_data = {
    'scratch':       {},   # symbol -> 1-row scratch deque the strategy code writes to
    'candles':       {},   # (unused)
    'signals':       {},   # symbol -> deque of events, newest first
    'sym_decisions': {},   # symbol -> deque of FIRE / REJECT decisions, newest first
    'decisions':     [],   # scratch list the strategy code writes to (drained every candle)
}

conn = {'connected': False, 'fmt': None, 'last_msg': 0.0, 'last_error': '', 'connects': 0, 'opened_at': 0.0}   # SUMMARY of all connections (the dashboard reads this)
connections = []   # one dict per Deriv WebSocket connection (see _make_connection)
backfill_load = {}  # symbol -> older ticks collected in the background AFTER the 1-min chart first appeared
_slow_log   = {'last': 0.0}   # time of the last slow-refresh message
sym_errors  = {}   # symbol -> last Deriv error texts for that symbol (shown in the status report)
req_counter = itertools.count(1)
req_map     = {}     # req_id -> symbol
sub_map     = {}     # subscription id -> symbol

# older-history loading (start-up only)
hist_load     = {}                # symbol -> {'ticks': {epoch: price}, 'buf': [live ticks meanwhile], 'exhausted': bool}
older_req     = {}                # req_id -> symbol  (older-batch requests)
candle_req    = set()             # req_ids of the Deriv candle-stream requests (higher time frame)
ltf_candle_req = set()            # req_ids of the Deriv candle-stream requests of the LOWER time frame (when LTF_STREAM)
sub_ltf       = set()             # subscription ids that belong to the lower time frame candle stream
csv_lock    = threading.Lock()

# ============================================================
# STRATEGY CODE — copied unchanged from the trading bot
# ============================================================

def get_symbol_name(symbol):
    if symbol.endswith(T5):
        return get_symbol_name(symbol[:-len(T5)]) + f" ({LTF_LABEL})"
    for s in TRADING_SYMBOLS:
        if s['symbol'] == symbol:
            return s['name']
    return symbol


def ic_tma(prices_list, period):
    n = len(prices_list)
    if n < period:
        return None
    sumw  = period + 1
    total = sumw * prices_list[-1]
    for j in range(1, period):
        k   = period - j + 1   # MQL4: k starts at `period` for j=1 (was period - j, off by one)
        idx = n - 1 - j
        sumw  += k
        total += k * (prices_list[idx] if idx >= 0 else prices_list[0])
    return total / sumw


def compute_map(prices_list):
    a1 = ic_tma(prices_list, PERIOD2)
    a2 = ic_tma(prices_list, PERIOD1)
    a3 = ic_tma(prices_list, PERIOD4)
    a4 = ic_tma(prices_list, PERIOD3)
    a5 = ic_tma(prices_list, PERIOD6)
    a6 = ic_tma(prices_list, PERIOD5)
    if None in (a1, a2, a3, a4, a5, a6):
        return None
    return (a1 - a2) + (a3 - a4) + (a5 - a6)


def calc_sma(dq, period):
    lst = list(dq)
    if len(lst) < period:
        return None
    return sum(lst[-period:]) / period


def calc_bb(values_list, period, deviation):
    lst = list(values_list)
    if len(lst) < period:
        return None, None
    seg      = lst[-period:]
    mean     = sum(seg) / period
    variance = sum((x - mean) ** 2 for x in seg) / period
    std      = math.sqrt(variance)
    return mean + deviation * std, mean - deviation * std


def calc_confidence(depth_cleared, min_depth, excursion_candles):
    """
    Heuristic 0-100 confidence score for a FIRE signal, built entirely from
    values the strategy already computes — NOT a machine-learning output,
    just a transparent composite of two signal-strength factors:

      - depth:   how far the excursion exceeded the minimum required
                 depth before curving back (deeper = more conviction)
      - candles: how many candles the excursion sustained before
                 re-entry (more confirmation, up to a point)

    Each factor is capped and weighted, then combined. Can be re-tuned
    later without touching anything else that depends on it.
    """
    depth_ratio  = min(depth_cleared / min_depth, 2.0) / 2.0 if min_depth > 0 else 0.5
    candle_score = min(excursion_candles / 5.0, 1.0)

    confidence = (depth_ratio * 0.6 + candle_score * 0.4) * 100
    return round(max(5.0, min(99.0, confidence)), 1)


def _log_decision(symbol, direction, decision, confidence, detail):
    """decision is 'FIRE' or 'REJECT'. confidence is None for rejects."""
    dashboard_data['decisions'].insert(0, {
        'time': get_dt(), 'ts': datetime.now(),
        'symbol': symbol, 'direction': direction,
        'decision': decision, 'confidence': confidence, 'detail': detail,
    })
    if len(dashboard_data['decisions']) > 200:
        dashboard_data['decisions'].pop()


def _exc_peak_init(tf, side, map_val, bb_up, bb_dn):
    """A new excursion starts on this candle: remember how far MAP is beyond the band AT THIS MOMENT
    (and what 5% of the band width is at this moment). The high/low point is judged against the band of
    the candle it happened on, not against the band of a later candle (the band keeps moving)."""
    tf['exc_peak_depth'] = (map_val - bb_up) if side == 'above' else (bb_dn - map_val)
    tf['exc_peak_min']   = (bb_up - bb_dn) * tf.get('depth_frac', MIN_EXCURSION_DEPTH_FRAC)
    tf['exc_prev_out']   = True


def _make_tf_state(label='HTF'):
    return {
        'label':        label,
        'prev_rel':     None,    # sign of (MAP - SIGNAL) on the previous candle
        'wait_logged':  False,   # MAP is back inside, waiting for SIGNAL
        'candle_count': 0,
        'close_prices': deque(maxlen=PRICE_WINDOW_SIZE),
        'map_window':   deque(maxlen=MAP_WINDOW_SIZE),

        'prev_map':   None,
        'prev_bb_up': None,
        'prev_bb_dn': None,
        'prev_sig':   None,
        'prev_close': None,

        'warming_up': True,

        'last_map':        None,
        'last_sig':        None,
        'last_bb_up':      None,
        'last_bb_dn':      None,

        'excursion_state':   None,
        'excursion_candles': 0,
        'excursion_extreme': None,
        'excursion_curved':  False,
        'excursion_both_out': False,  # MAP and SIGNAL were outside the band on the SAME candle
    }


def _process_candle(tf, candle, symbol, dashboard_key, ts, inject=None):
    tf['depth_frac'] = MIN_EXCURSION_DEPTH_FRAC_LTF if str(symbol).endswith(T5) else MIN_EXCURSION_DEPTH_FRAC
    """
    Process one closed tick-based candle for ONE engine (HTF gate or LTF trigger).
    The indicator maths and the excursion logic are identical for both engines.

    Returns (fire_result, cross_event)
      fire_result : 'BUY' / 'SELL' / None
          BUY  = MAP and SIGNAL excursion below IntBB lower, curve, then MAP is back inside
                 the band (MAP rising on that candle). SIGNAL need not be back inside.
          SELL = mirror image above IntBB upper.
      cross_event : 'CROSS_ABOVE_UPPER' / 'CROSS_BELOW_LOWER' / None
          MAP and SIGNAL crossed each other while BOTH lines were outside the
          upper / lower band. The HTF gate uses this as the window exit.
    """
    lbl         = tf.get('label', 'HTF')
    close_price = float(candle['close'])

    tf['close_prices'].append(close_price)

    close_list = list(tf['close_prices'])

    is_htf = HTF_RULES_ONLY and not str(symbol).endswith(T5)   # the 5-min (higher time frame) series
    is_htf_series = not str(symbol).endswith(T5)               # this engine IS the 5-min series (regardless of HTF_RULES_ONLY)
    # External Bollinger Band on price (period 60, deviation 0.4): entry filter on the 1-min series ONLY.
    # The 5-min (higher time frame) series has NO external BB: no filter, no chart lines.
    if is_htf_series:
        ext_up = ext_dn = None
    else:
        ext_up, ext_dn = calc_bb(close_list, EXT_BB_PERIOD, EXT_BB_DEVIATION)
    tf['last_ext_up'] = ext_up
    tf['last_ext_dn'] = ext_dn

    if inject is not None:
        # MT5-exact mode: MAP / SIGNAL / IntBB arrive precomputed from the MQL4 formulas
        map_val, sig_val = inject['map'], inject['sig']
        bb_up, bb_dn     = inject['bb_up'], inject['bb_dn']
    else:
        map_val = compute_map(close_list) if len(close_list) >= PERIOD1 else None

        if map_val is not None:
            tf['map_window'].append(map_val)
            mlen    = len(tf['map_window'])
            sig_val = calc_sma(tf['map_window'], SIGNAL_PERIOD) if mlen >= SIGNAL_PERIOD else None
            bb_up, bb_dn = (
                calc_bb(tf['map_window'], BB_PERIOD, BB_DEVIATION)
                if mlen >= BB_PERIOD else (None, None)
            )
        else:
            sig_val = bb_up = bb_dn = None

    tf['last_map']       = map_val
    tf['last_sig']       = sig_val
    tf['last_bb_up']     = bb_up
    tf['last_bb_dn']     = bb_dn

    if lbl == 'HTF' and map_val is not None and tf['candle_count'] % 10 == 0:
        if bb_up is not None:
            print(f"   [{symbol}] {lbl} MAP={map_val:.4f}  "
                  f"BB↑={bb_up:.4f}  BB↓={bb_dn:.4f}")
        else:
            print(f"   [{symbol}] {lbl} MAP={map_val:.4f}  BB=warming")

    all_ready = None not in (map_val, sig_val, bb_up, bb_dn)
    if all_ready and tf['warming_up']:
        tf['warming_up'] = False
        print(f"[{get_ts()}] [{symbol}] {lbl} READY — {tf['candle_count']} candles")
    elif tf['candle_count'] % 20 == 0 and tf['warming_up'] and lbl == 'HTF':
        print(f"[{get_ts()}] [{symbol}] {lbl} warming  "
              f"candles:{tf['candle_count']}/{MIN_CANDLES}")

    # ── MAP / SIGNAL cross detection (used for the HTF exit) ─────────────
    # HARD RULE (exit): MAP and SIGNAL swap places (cross) while BOTH are outside the band on the far side.
    #   BUY  exit = cross while both are ABOVE the upper band.   SELL exit = cross while both are BELOW the lower band.
    # The previous difference is stored on every candle (also during warm-up), so no cross can be missed.
    cross_event = None
    if map_val is not None and sig_val is not None:
        diff = map_val - sig_val
        rel  = 1 if diff > 0 else (-1 if diff < 0 else 0)
        # Sign state machine: a cross = flip of the LAST NONZERO sign. A candle where
        # MAP == SIGNAL exactly (diff == 0, happens on step indices) can no longer
        # swallow the cross that follows it (the old prev_diff * diff < 0 test lost it).
        prev_sign = tf.get('xsign_prev') or 0
        if rel != 0:
            tf['xsign_prev'] = rel
        if (prev_sign != 0 and rel != 0 and rel != prev_sign
                and bb_up is not None and bb_dn is not None):
            if map_val > bb_up and sig_val > bb_up:
                cross_event = 'CROSS_ABOVE_UPPER'
            elif map_val < bb_dn and sig_val < bb_dn:
                cross_event = 'CROSS_BELOW_LOWER'
        if rel != 0:
            tf['prev_rel'] = rel

    # Store in dashboard
    dashboard_data[dashboard_key][symbol].append({
        'time':       ts,
        'open':       float(candle['open']),
        'high':       float(candle['high']),
        'low':        float(candle['low']),
        'close':      float(candle['close']),
        'map':        map_val,
        'signal':     sig_val,
        'bb_up':      bb_up,
        'bb_dn':      bb_dn,
        'ext_up':     ext_up,
        'ext_mid':    ((ext_up + ext_dn) / 2) if ext_up is not None else None,
        'ext_dn':     ext_dn,
    })

    prev_map   = tf['prev_map']
    prev_bb_up = tf['prev_bb_up']
    prev_bb_dn = tf['prev_bb_dn']

    if map_val is not None:
        tf['prev_map']   = map_val
        tf['prev_bb_up'] = bb_up
        tf['prev_bb_dn'] = bb_dn
    if sig_val is not None:
        tf['prev_sig'] = sig_val
    tf['prev_close'] = close_price

    # ── 1-min only: a fired BUY/SELL becomes INVALID (cancelled right away on this candle) ──
    if (is_htf and not tf['warming_up']
            and None not in (map_val, sig_val, bb_up, bb_dn)):
        a = tf.get('htf_act')
        if a:
            rel_now = 1 if map_val > sig_val else (-1 if map_val < sig_val else 0)
            both_inside = (bb_dn <= map_val <= bb_up) and (bb_dn <= sig_val <= bb_up)
            inv = None
            if a['dir'] == 'BUY':
                if map_val >= bb_up or sig_val >= bb_up:
                    a['reached'] = True                       # lines reached the upper band: no invalidation any more
                if a['prev_rel'] > 0 and rel_now < 0 and both_inside:
                    inv = 'INVALID_INSIDE_CROSS'          # ENFORCED: any swap while both are inside the band cancels
                elif (not a['reached']) and map_val < bb_dn and sig_val < bb_dn:
                    inv = 'INVALID_PULL_OUT'
            else:
                if map_val <= bb_dn or sig_val <= bb_dn:
                    a['reached'] = True                       # lines reached the lower band
                if a['prev_rel'] < 0 and rel_now > 0 and both_inside:
                    inv = 'INVALID_INSIDE_CROSS'          # ENFORCED: any swap while both are inside the band cancels
                elif (not a['reached']) and map_val > bb_up and sig_val > bb_up:
                    inv = 'INVALID_PULL_OUT'
            if rel_now != 0:
                a['prev_rel'] = rel_now
            if inv:
                tf['htf_act'] = None
                cross_event = inv
                print(f"   [{symbol}] {lbl} ✖ {a['dir']} INVALID ({'inside cross' if inv.endswith('CROSS') else 'pull-out'}) "
                      f"MAP={map_val:.4f}  SIG={sig_val:.4f}")

    if tf['warming_up']:
        return None, cross_event
    if None in (map_val, bb_up, bb_dn, prev_map, prev_bb_up, prev_bb_dn):
        return None, cross_event

    fire_result = None
    _curve_at_fire = False   # HARD RULE: stays False unless a real curve was confirmed on the fire candle
    state       = tf['excursion_state']

    if state is None:
        # Start a BUY excursion when MAP drops below the lower band
        if map_val < bb_dn:
            tf['excursion_state']   = 'below'
            tf['excursion_both_out'] = (sig_val is not None and sig_val < bb_dn)
            tf['excursion_candles'] = 1
            tf['excursion_extreme'] = map_val
            tf['excursion_curved']  = False
            _exc_peak_init(tf, 'below', map_val, bb_up, bb_dn)
            tf['wait_logged']       = False
        # Start a SELL excursion when MAP rises above the upper band
        elif map_val > bb_up:
            tf['excursion_state']   = 'above'
            tf['excursion_both_out'] = (sig_val is not None and sig_val > bb_up)
            tf['excursion_candles'] = 1
            tf['excursion_extreme'] = map_val
            tf['excursion_curved']  = False
            _exc_peak_init(tf, 'above', map_val, bb_up, bb_dn)
            tf['wait_logged']       = False

    elif state == 'below':
        band_width = (bb_up - bb_dn) if (bb_up and bb_dn) else 0
        min_depth  = band_width * (MIN_EXCURSION_DEPTH_FRAC_LTF if str(symbol).endswith(T5) else MIN_EXCURSION_DEPTH_FRAC)

        map_out = map_val < bb_dn
        sig_out = (sig_val is not None) and (sig_val < bb_dn)

        # The low point counts once it was >= 5% of the band width BELOW THE BAND AT THAT MOMENT, and the turn is the
        # first higher MAP after that low - even if that higher MAP is already back inside the band.
        pk_ok = tf.get('exc_peak_depth') is not None and tf['exc_peak_depth'] >= tf.get('exc_peak_min', 0.0)
        if (not map_out) and TURN_CAN_COMPLETE_INSIDE_BAND and tf.get('exc_prev_out') and map_val > prev_map and pk_ok:
            tf['excursion_curved'] = True
        tf['exc_prev_out'] = map_out

        # HARD RULE: once MAP and SIGNAL have both been outside, the SIGNAL line coming back INSIDE
        # (with the curve and the turn in place) fires the trade - it must not wait for MAP as well.
        sig_back_inside = ((not sig_out) and tf['excursion_both_out'] and tf['excursion_curved']
                           and map_val >  prev_map)
        _log_exc({'time': ts, 'symbol': symbol, 'tf': lbl, 'state': 'below', 'event': 'candle', 'map': _r(map_val), 'signal': _r(sig_val), 'bb_up': _r(bb_up), 'bb_dn': _r(bb_dn), 'prev_map': _r(prev_map), 'map_out': int(bool(map_out)), 'sig_out': int(bool(sig_out)), 'sig_back_inside': int(bool(sig_back_inside)), 'both_out': int(bool(tf['excursion_both_out'])), 'curved': int(bool(tf['excursion_curved'])), 'candles': tf['excursion_candles'], 'peak': _r(tf['excursion_extreme'])})
        if map_out:   # the excursion lasts while MAP is outside; the signal fires when MAP re-enters (SIGNAL is not waited for)
            tf['wait_logged'] = False
            if sig_out:
                tf['excursion_both_out'] = True
            tf['excursion_candles'] += 1
            if map_val < tf['excursion_extreme']:
                tf['excursion_extreme'] = map_val
                tf['exc_peak_depth'] = bb_dn - map_val
                tf['exc_peak_min']   = min_depth
                tf['excursion_curved'] = False   # a LOWER low cancels the earlier micro-turn; the curve
                                                 # must now form after the FINAL low, not before it
            elif map_val > prev_map:
                if tf.get('exc_peak_depth') is not None and tf['exc_peak_depth'] >= tf.get('exc_peak_min', min_depth):
                    tf['excursion_curved'] = True
        else:
            # MAP is back inside the lower band - SIGNAL need not be back inside (it only had to go out with MAP)
            curved = tf['excursion_curved']
            rising = map_val > prev_map
            ext_ok = is_htf_series or ((ext_up is not None) and (float(candle['high']) > ext_up))   # BUY: the candle HIGH must be above the external BB upper (the close itself is irrelevant)
            both_out = tf['excursion_both_out']   # the SIGNAL line MUST have gone outside the band together with MAP
            inside_ok = (map_val <= bb_up)   # MAP truly INSIDE, not through the other side (SIGNAL not required)
            _reasons = ';'.join(name for name, ok in [('curve', curved), ('turn', rising), ('ext_band', ext_ok), ('both_out', both_out), ('inside', inside_ok)] if not ok)
            _log_exc({'time': ts, 'symbol': symbol, 'tf': lbl, 'state': 'below', 'event': 'EVAL', 'map': _r(map_val), 'signal': _r(sig_val), 'bb_up': _r(bb_up), 'bb_dn': _r(bb_dn), 'prev_map': _r(prev_map), 'both_out': int(bool(both_out)), 'curved': int(bool(curved)), 'turn': int(bool(rising)), 'ext_ok': int(bool(ext_ok)), 'inside_ok': int(bool(inside_ok)), 'decision': 'FIRE' if (curved and rising and ext_ok and both_out and inside_ok) else 'REJECT', 'candles': tf['excursion_candles'], 'peak': _r(tf['excursion_extreme']), 'reasons': _reasons})
            if curved and rising and ext_ok and both_out and inside_ok and str(symbol).endswith(T5):
                _mark_ltf_entry(symbol, ts, candle, 'BUY')
            if curved and rising and ext_ok and both_out and inside_ok:
                print(f"   [{symbol}] {lbl} ▲ LONG BUY FIRE  "
                      f"MAP={map_val:.4f}  SIG={sig_val:.4f}  BB↓={bb_dn:.4f}  "
                      f"exc={tf['excursion_candles']}c  trough={tf['excursion_extreme']:.4f}  "
                      f"Price={close_price:.5f}")
                fire_result = 'BUY'
                _curve_at_fire = bool(curved)
                if is_htf:
                    tf['htf_act'] = {'dir': 'BUY', 'reached': False,
                                     'prev_rel': (1 if map_val > sig_val else (-1 if map_val < sig_val else 0))}
                depth_cleared = bb_dn - tf['excursion_extreme']
                confidence = calc_confidence(depth_cleared, min_depth, tf['excursion_candles'])
                _log_decision(symbol, 'BUY', 'FIRE', confidence,
                               f"[{lbl}] Excursion curved after {tf['excursion_candles']} candles, "
                               f"MAP re-entered above BB↓ while rising, "
                               + (f"price above external BB↑ ({ext_up:.5f})" if ext_up is not None else (f"external-BB filter not ready" if not is_htf_series else f"no external-BB filter ({HTF_LABEL} rules)")))
            else:
                reasons = []
                if not curved: reasons.append("no curve (too shallow or still falling)")
                if not rising: reasons.append("not rising on re-entry")
                if not both_out: reasons.append("SIGNAL never went outside the band together with MAP")
                if not inside_ok: reasons.append("MAP jumped past the upper band instead of coming back inside")
                if not ext_ok:
                    reasons.append("candle high not above external BB↑ "
                                   + (f"({float(candle['high']):.5f} <= {ext_up:.5f})" if ext_up is not None else "(band not ready)"))
                print(f"   [{symbol}] {lbl} ▲ LONG BUY re-entry REJECTED — {', '.join(reasons)}")
                _log_decision(symbol, 'BUY', 'REJECT', None, f"[{lbl}] " + ', '.join(reasons))
            tf['excursion_state']   = None
            tf['excursion_both_out'] = False
            tf['excursion_candles'] = 0
            tf['excursion_extreme'] = None
            tf['excursion_curved']  = False
            tf['wait_logged']       = False
            if map_val > bb_up:     # jumped clean through: this candle already begins a SELL excursion (rule 1 must not miss it)
                tf['excursion_state']    = 'above'
                tf['excursion_both_out'] = (sig_val is not None and sig_val > bb_up)
                tf['excursion_candles']  = 1
                tf['excursion_extreme']  = map_val
                _exc_peak_init(tf, 'above', map_val, bb_up, bb_dn)

    elif state == 'above':
        band_width = (bb_up - bb_dn) if (bb_up and bb_dn) else 0
        min_depth  = band_width * (MIN_EXCURSION_DEPTH_FRAC_LTF if str(symbol).endswith(T5) else MIN_EXCURSION_DEPTH_FRAC)

        map_out = map_val > bb_up
        sig_out = (sig_val is not None) and (sig_val > bb_up)

        # The high point counts once it was >= 5% of the band width ABOVE THE BAND AT THAT MOMENT, and the turn is the
        # first lower MAP after that high - even if that lower MAP is already back inside the band.
        pk_ok = tf.get('exc_peak_depth') is not None and tf['exc_peak_depth'] >= tf.get('exc_peak_min', 0.0)
        if (not map_out) and TURN_CAN_COMPLETE_INSIDE_BAND and tf.get('exc_prev_out') and map_val < prev_map and pk_ok:
            tf['excursion_curved'] = True
        tf['exc_prev_out'] = map_out

        # HARD RULE: once MAP and SIGNAL have both been outside, the SIGNAL line coming back INSIDE
        # (with the curve and the turn in place) fires the trade - it must not wait for MAP as well.
        sig_back_inside = ((not sig_out) and tf['excursion_both_out'] and tf['excursion_curved']
                           and map_val < prev_map)
        _log_exc({'time': ts, 'symbol': symbol, 'tf': lbl, 'state': 'above', 'event': 'candle', 'map': _r(map_val), 'signal': _r(sig_val), 'bb_up': _r(bb_up), 'bb_dn': _r(bb_dn), 'prev_map': _r(prev_map), 'map_out': int(bool(map_out)), 'sig_out': int(bool(sig_out)), 'sig_back_inside': int(bool(sig_back_inside)), 'both_out': int(bool(tf['excursion_both_out'])), 'curved': int(bool(tf['excursion_curved'])), 'candles': tf['excursion_candles'], 'peak': _r(tf['excursion_extreme'])})
        if map_out:   # the excursion lasts while MAP is outside; the signal fires when MAP re-enters (SIGNAL is not waited for)
            tf['wait_logged'] = False
            if sig_out:
                tf['excursion_both_out'] = True
            tf['excursion_candles'] += 1
            if map_val > tf['excursion_extreme']:
                tf['excursion_extreme'] = map_val
                tf['exc_peak_depth'] = map_val - bb_up
                tf['exc_peak_min']   = min_depth
                tf['excursion_curved'] = False   # a HIGHER high cancels the earlier micro-turn; the curve
                                                 # must now form after the FINAL high, not before it
            elif map_val < prev_map:
                if tf.get('exc_peak_depth') is not None and tf['exc_peak_depth'] >= tf.get('exc_peak_min', min_depth):
                    tf['excursion_curved'] = True
        else:
            # MAP is back inside the upper band - SIGNAL need not be back inside (it only had to go out with MAP)
            curved  = tf['excursion_curved']
            falling = map_val < prev_map
            ext_ok  = is_htf_series or ((ext_dn is not None) and (float(candle['low']) < ext_dn))   # SELL: the candle LOW must be below the external BB lower (the close itself is irrelevant)
            both_out = tf['excursion_both_out']   # the SIGNAL line MUST have gone outside the band together with MAP
            inside_ok = (map_val >= bb_dn)   # MAP truly INSIDE, not through the other side (SIGNAL not required)
            _reasons = ';'.join(name for name, ok in [('curve', curved), ('turn', falling), ('ext_band', ext_ok), ('both_out', both_out), ('inside', inside_ok)] if not ok)
            _log_exc({'time': ts, 'symbol': symbol, 'tf': lbl, 'state': 'above', 'event': 'EVAL', 'map': _r(map_val), 'signal': _r(sig_val), 'bb_up': _r(bb_up), 'bb_dn': _r(bb_dn), 'prev_map': _r(prev_map), 'both_out': int(bool(both_out)), 'curved': int(bool(curved)), 'turn': int(bool(falling)), 'ext_ok': int(bool(ext_ok)), 'inside_ok': int(bool(inside_ok)), 'decision': 'FIRE' if (curved and falling and ext_ok and both_out and inside_ok) else 'REJECT', 'candles': tf['excursion_candles'], 'peak': _r(tf['excursion_extreme']), 'reasons': _reasons})
            if curved and falling and ext_ok and both_out and inside_ok and str(symbol).endswith(T5):
                _mark_ltf_entry(symbol, ts, candle, 'SELL')
            if curved and falling and ext_ok and both_out and inside_ok:
                print(f"   [{symbol}] {lbl} ▼ SHORT SELL FIRE  "
                      f"MAP={map_val:.4f}  SIG={sig_val:.4f}  BB↑={bb_up:.4f}  "
                      f"exc={tf['excursion_candles']}c  peak={tf['excursion_extreme']:.4f}  "
                      f"Price={close_price:.5f}")
                fire_result = 'SELL'
                _curve_at_fire = bool(curved)
                if is_htf:
                    tf['htf_act'] = {'dir': 'SELL', 'reached': False,
                                     'prev_rel': (1 if map_val > sig_val else (-1 if map_val < sig_val else 0))}
                depth_cleared = tf['excursion_extreme'] - bb_up
                confidence = calc_confidence(depth_cleared, min_depth, tf['excursion_candles'])
                _log_decision(symbol, 'SELL', 'FIRE', confidence,
                               f"[{lbl}] Excursion curved after {tf['excursion_candles']} candles, "
                               f"MAP re-entered below BB↑ while falling, "
                               + (f"price below external BB↓ ({ext_dn:.5f})" if ext_dn is not None else (f"external-BB filter not ready" if not is_htf_series else f"no external-BB filter ({HTF_LABEL} rules)")))
            else:
                reasons = []
                if not curved:  reasons.append("no curve (too shallow or still rising)")
                if not falling: reasons.append("not falling on re-entry")
                if not both_out: reasons.append("SIGNAL never went outside the band together with MAP")
                if not inside_ok: reasons.append("MAP jumped past the lower band instead of coming back inside")
                if not ext_ok:
                    reasons.append("candle low not below external BB↓ "
                                   + (f"({float(candle['low']):.5f} >= {ext_dn:.5f})" if ext_dn is not None else "(band not ready)"))
                print(f"   [{symbol}] {lbl} ▼ SHORT SELL re-entry REJECTED — {', '.join(reasons)}")
                _log_decision(symbol, 'SELL', 'REJECT', None, f"[{lbl}] " + ', '.join(reasons))
            tf['excursion_state']   = None
            tf['excursion_both_out'] = False
            tf['excursion_candles'] = 0
            tf['excursion_extreme'] = None
            tf['excursion_curved']  = False
            tf['wait_logged']       = False
            if map_val < bb_dn:     # jumped clean through: this candle already begins a BUY excursion
                tf['excursion_state']    = 'below'
                tf['excursion_both_out'] = (sig_val is not None and sig_val < bb_dn)
                tf['excursion_candles']  = 1
                tf['excursion_extreme']  = map_val
                _exc_peak_init(tf, 'below', map_val, bb_up, bb_dn)

    # ── HARD-CODED RULE (cannot be switched off): NO BUY / SELL signal without a confirmed CURVE ──
    # The curve = MAP reached its low (BUY) / high (SELL) outside the band, then turned back, and
    # that turn was confirmed before MAP re-entered the band. Every signal on BOTH the
    # 5-min and the 1-min series (live, forming candle and history replay) passes through this
    # single exit point, so a signal with no curve is dropped here whatever any setting says.
    if fire_result is not None and not _curve_at_fire:
        print(f"   [{symbol}] {lbl} ✖ {fire_result} BLOCKED — no confirmed curve (hard rule)")
        fire_result = None
        tf['htf_act'] = None
    return fire_result, cross_event


# ============================================================
# TELEGRAM (signals only)
# ============================================================

def send_telegram(message: str, on_fail=None):
    """Send in the background; retry up to 3 times. on_fail() is called only if every attempt failed."""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    def _send():
        url     = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        payload = {"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"}
        for attempt in range(1, 4):
            try:
                r = requests.post(url, json=payload, timeout=10)
                if r.status_code == 200:
                    print(f"[{get_ts()}] Telegram sent ✓")
                    return
                print(f"[{get_ts()}] Telegram error (try {attempt}/3): {r.text}")
            except Exception as e:
                print(f"[{get_ts()}] Telegram exception (try {attempt}/3): {e}")
            if attempt < 3:
                time.sleep(attempt)
        if on_fail:
            on_fail()
    threading.Thread(target=_send, daemon=True).start()


def _run_label():
    if os.environ.get("GITHUB_ACTIONS") == "true":
        return f"GitHub Actions (run #{os.environ.get('GITHUB_RUN_NUMBER', '?')})"
    return "local machine"


# ============================================================
# PER-SYMBOL STATE
# ============================================================

def init_symbol(symbol):
    if symbol in symbol_data:
        return
    symbol_data[symbol] = {
        'tf':                    _make_tf_state('1M'),
        'closed':                deque(maxlen=1000),   # 5-min closed candles, oldest -> newest (1000 = all 800 loaded at start + chart window 300 + margin)
        'pending_check':         [],      # live signals waiting to be confirmed / repainted away
        'forming':               None,    # bar 0: candle still being built
        'closed5':               deque(maxlen=12000),  # 5-tick candles, closed, oldest -> newest
        'forming5':              None,    # 5-tick bar 0
        'last_closed_open_time': None,
        'active':                None,    # 'BUY' / 'SELL' until its exit cross
        'last_dir':              None,    # last accepted signal (BUY/SELL alternation)
        'csv_ready':             False,
        'live_candles':          0,
    }
    dashboard_data['scratch'][symbol]       = deque(maxlen=1)
    dashboard_data['signals'][symbol]       = deque(maxlen=300)
    dashboard_data['sym_decisions'][symbol] = deque(maxlen=200)
    # the 5-tick series: same strategy, its own state, signals and logs
    k5 = symbol + T5
    symbol_data5[symbol] = {
        'tf':                    _make_tf_state('5T'),
        'closed':                symbol_data[symbol]['closed5'],   # the very same deque of 5-tick candles
        'pending_check':         [],
        'forming':               None,    # kept in step with symbol_data[symbol]['forming5']
        'last_closed_open_time': None,
        'active':                None,
        'last_dir':              None,
        'csv_ready':             False,
        'live_candles':          0,
    }
    dashboard_data['scratch'][k5]       = deque(maxlen=1)
    dashboard_data['signals'][k5]       = deque(maxlen=300)
    dashboard_data['sym_decisions'][k5] = deque(maxlen=200)


def _open_dt(open_time):
    """Candle open time as a naive datetime: UTC + TIME_OFFSET_HOURS."""
    return (datetime.fromtimestamp(int(open_time), tz=timezone.utc).replace(tzinfo=None)
            + timedelta(hours=TIME_OFFSET_HOURS))


def _fmt_t(dt):
    return dt.strftime("%Y-%m-%d %H:%M")


# ============================================================
# CSV LOGS
# ============================================================

def _fnum(x):
    return "" if x is None else repr(float(x))


def _csv_path(name):
    return os.path.join(LOG_DIR, name)


_csv_warned = set()
diag_rows = {}      # symbol -> rows of the signal diagnostic (kept in memory, so the dashboard download always works)


def _csv_safe(path, mode, rows, enc="utf-8"):
    """Write rows; if the file is locked (e.g. open in Excel) warn ONCE and carry on instead of crashing."""
    try:
        with open(path, mode, newline="", encoding=enc) as f:
            w = csv.writer(f)
            for r in rows:
                w.writerow(r)
        return True
    except OSError as e:
        if path not in _csv_warned:
            _csv_warned.add(path)
            print(f"[{get_ts()}] WARNING: cannot write {path} ({type(e).__name__}) - is it open in Excel? "
                  f"Close it. The dashboard keeps running.")
        return False


def _init_csv(symbol):
    os.makedirs(LOG_DIR, exist_ok=True)
    with csv_lock:
        _csv_safe(_csv_path(f"{symbol}_candles.csv"), "w", [
            ["time", "open_time_epoch", "open", "high", "low", "close", "map", "signal",
             "intbb_up", "intbb_dn", "extbb_up", "extbb_mid", "extbb_dn", "events", "historical"]])
        diag_rows[symbol] = []
        _csv_safe(_diag_path(symbol), "w", [DIAG_COLS], enc="utf-8-sig")
        sig_path = _csv_path("signals.csv")
        if not os.path.exists(sig_path):
            _csv_safe(sig_path, "w", [
                ["time", "symbol", "event", "close", "map", "signal", "intbb_up", "intbb_dn",
                 "extbb_up", "extbb_dn", "note", "historical"]])


def _write_candle_csv(symbol, c, ts, vals, kinds, historical):
    eu, ed = vals.get('ext_up'), vals.get('ext_dn')
    mid = ((eu + ed) / 2) if eu is not None and ed is not None else None
    with csv_lock:
        _csv_safe(_csv_path(f"{symbol}_candles.csv"), "a", [[
            _fmt_t(ts), c['open_time'], _fnum(c['open']), _fnum(c['high']), _fnum(c['low']),
            _fnum(c['close']), _fnum(vals.get('map')), _fnum(vals.get('sig')),
            _fnum(vals.get('bb_up')), _fnum(vals.get('bb_dn')),
            _fnum(eu), _fnum(mid), _fnum(ed), " | ".join(kinds), 1 if historical else 0]])


# ============================================================
# DUAL TIME FRAME: higher time frame (direction) + tick series (entry)
#   * a higher-time-frame BUY/SELL is ACTIVE from the moment its candle CLOSES until it is cancelled (inside cross / pull-out),
#     exited (MAP/SIGNAL cross past the opposite band), replaced by a new signal, or repainted away
#   * a tick-series BUY/SELL that fires while a SAME-direction higher-time-frame signal is active = DUAL BUY / DUAL SELL
#   * the dual signal ends when the tick series exits / is cancelled, or when the higher time frame signal ends (whichever is first)
# ============================================================
dual_lock      = threading.RLock()
dual_intervals = {}     # base symbol -> list of {'dir','signal_ts','start','end'}   (higher time frame signals)
dual_list      = []     # every dual signal found (dicts)
_dual_rows     = {}     # key -> csv row (also keeps rows of earlier runs)
_dual_loaded   = {'done': False}
DUAL_COLS = ["symbol", "direction", "htf_signal_time", "htf_confirmed_time", "ltf_signal_time", "gap_minutes",
             "ltf_price", "status", "exit_time", "exit_reason"]


def _ltf_time(c, ts):
    """When the tick candle ended (time of its last tick); falls back to the candle open time."""
    try:
        e = c.get('end') if isinstance(c, dict) else None
        return _open_dt(int(e)) if e else ts
    except Exception:
        return ts


def _fmt_ts(dt_):
    return dt_.strftime('%Y-%m-%d %H:%M:%S') if dt_ else ""


def _dual_write_csv():
    path = _csv_path("dual_signals.csv")
    with csv_lock:
        os.makedirs(LOG_DIR, exist_ok=True)
        if not _dual_loaded['done']:
            _dual_loaded['done'] = True
            if os.path.exists(path):
                try:
                    with open(path, newline="", encoding="utf-8") as fh:
                        for r in list(csv.reader(fh))[1:]:
                            if len(r) >= len(DUAL_COLS):
                                _dual_rows[f"{r[0]}|{r[1]}|{r[4]}"] = r
                except OSError:
                    pass
        for d in dual_list:
            gap = round((d['ltf_candle_ts'] - d['htf_confirm']).total_seconds() / 60.0, 1)
            _dual_rows[f"{d['base']}|{d['dir']}|{_fmt_ts(d['ltf_candle_ts'])}"] = [
                d['base'], d['dir'], _fmt_ts(d['htf_signal_ts']), _fmt_ts(d['htf_confirm']), _fmt_ts(d['ltf_candle_ts']), gap,
                f"{d['price']:.5f}".rstrip('0').rstrip('.'), "CLOSED" if d['exit_time'] else "OPEN",
                _fmt_ts(d['exit_time']), d['exit_reason']]
        rows = sorted(_dual_rows.values(), key=lambda r: (r[4], r[0]))
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(DUAL_COLS)
                w.writerows(rows)
            os.replace(tmp, path)
        except OSError as e:
            print(f"[{get_ts()}] ⚠ could not write dual_signals.csv ({e}) - is it open in Excel?")


def _dual_close(d, t, reason):
    """End a dual signal at time t (an earlier end wins)."""
    if d['exit_time'] is None or t < d['exit_time']:
        d['exit_time'], d['exit_reason'] = t, reason
        return True
    return False


def _dual_on_event(symbol, kind, ts, c, vals, historical):
    """Called for EVERY event of both series. Returns extra text for the note of a tick-series BUY/SELL."""
    if not DUAL_TIME_FRAME:
        return ""
    try:
        is_ltf = symbol.endswith(T5)
        base   = symbol[:-len(T5)] if is_ltf else symbol
        parts  = kind.split()
        d_     = parts[-1] if parts and parts[-1] in ('BUY', 'SELL') else None
        gap    = timedelta(seconds=HTF_GRANULARITY_SECONDS)
        changed = False
        note = ""
        with dual_lock:
            ivs = dual_intervals.setdefault(base, [])
            if not is_ltf:                                    # ---- higher time frame event ----
                tclose = ts + gap
                # HARD GATE: every 5-min event updates the gate used by the 1-min entries
                if kind in ('BUY', 'SELL'):
                    _htf_gate[base] = {'dir': kind, 'since': tclose}
                elif d_ and parts[0] in ('EXIT', 'INVALID', 'REPAINTED'):
                    _htf_gate[base] = {'dir': None, 'since': None}
                if kind in ('BUY', 'SELL'):
                    if any(i['dir'] == kind and i['signal_ts'] == ts for i in ivs):
                        return ""
                    for i in ivs:
                        if i['end'] is None:
                            i['end'] = tclose
                            for d in dual_list:
                                if d['iv'] is i:
                                    changed |= _dual_close(d, tclose, f"{HTF_LABEL} signal replaced by a new {kind}")
                    ivs.append({'dir': kind, 'signal_ts': ts, 'start': tclose, 'end': None})
                elif d_ and parts[0] in ('EXIT', 'INVALID'):
                    why = f"{HTF_LABEL} " + ("signal cancelled" if parts[0] == 'INVALID' else "exit")
                    for i in ivs:
                        if i['dir'] == d_ and i['end'] is None and i['start'] <= tclose:
                            i['end'] = tclose
                            for d in dual_list:
                                if d['iv'] is i:
                                    changed |= _dual_close(d, tclose, why)
                elif d_ and parts[0] == 'REPAINTED' and REPAINT_TRACKING:
                    for i in [i for i in ivs if i['dir'] == d_ and i['signal_ts'] == ts]:
                        ivs.remove(i)
                        for d in dual_list:
                            if d['iv'] is i:
                                changed |= _dual_close(d, i['start'], f"{HTF_LABEL} signal repainted away")
            else:                                             # ---- tick series event ----
                tl = _ltf_time(c, ts)
                if kind in ('BUY', 'SELL'):
                    iv = next((i for i in ivs if i['dir'] == kind and i['start'] <= tl and (i['end'] is None or tl < i['end'])), None)
                    if iv is None:
                        return f"  ·  not confirmed by {HTF_LABEL} (no active {HTF_LABEL} {kind})"
                    if any(d['base'] == base and d['dir'] == kind and d['ltf_ts'] == tl for d in dual_list):
                        return f"  ·  DUAL {kind} (with {HTF_LABEL} {kind} from {_fmt_t(iv['signal_ts'])})"
                    d = {'base': base, 'dir': kind, 'iv': iv, 'htf_signal_ts': iv['signal_ts'], 'htf_confirm': iv['start'],
                         'ltf_ts': tl, 'ltf_candle_ts': ts, 'price': c['close'], 'exit_time': None, 'exit_reason': ''}
                    if iv['end'] is not None:
                        _dual_close(d, iv['end'], f"{HTF_LABEL} signal ended")
                    dual_list.append(d)
                    changed = True
                    note = f"  ·  DUAL {kind} (with {HTF_LABEL} {kind} from {_fmt_t(iv['signal_ts'])})"
                    _dual_publish(d, symbol, c, ts, vals, historical)
                elif d_ and parts[0] in ('EXIT', 'INVALID'):
                    why = f"{LTF_LABEL} " + ("signal cancelled" if parts[0] == 'INVALID' else "exit")
                    for d in dual_list:
                        if d['base'] == base and d['dir'] == d_ and d['ltf_ts'] <= tl:
                            changed |= _dual_close(d, tl, why)
                elif d_ and parts[0] == 'REPAINTED' and REPAINT_TRACKING:
                    for d in [d for d in dual_list if d['base'] == base and d['dir'] == d_ and d['ltf_candle_ts'] == ts]:
                        dual_list.remove(d)
                        _dual_rows.pop(f"{d['base']}|{d['dir']}|{_fmt_ts(d['ltf_candle_ts'])}", None)
                        changed = True
        if changed:
            _dual_write_csv()
        return note
    except Exception as e:
        print(f"[{get_ts()}] ⚠ dual time frame error: {type(e).__name__}: {e}")
        return ""


def _htf_caps():
    mins = max(1, HTF_GRANULARITY_SECONDS // 60)
    return f"{mins}MIN" + ("S" if mins > 1 else "")


def _disp_sym(base):
    return base[3:] if base.startswith('frx') else base


def _trade_footer():
    """Truthful Telegram footer: is the order actually being traded or not, and why."""
    if TRADING_ENABLED:
        return (f"<i>🤖 Auto-trading ON — the order is being placed on your Deriv DEMO account "
                f"({TRADES_PER_SIGNAL} × stake, TP {TAKE_PROFIT} / SL {STOP_LOSS})</i>")
    return ("<i>⚠ Auto-trading OFF — no trade is placed. Set DERIV_APP_ID and DERIV_PAT "
            "(in a .env file next to this script, or as environment variables) to enable it.</i>")

def _dual_publish(d, symbol, c, ts, vals, historical):
    """Show a new dual signal: table + chart marker (always), console + Telegram (live only)."""
    ev = {'ts': ts, 'symbol': symbol, 'kind': 'DUAL ' + d['dir'], 'close': c['close'],
          'map': vals.get('map'), 'sig': vals.get('sig'), 'bb_up': vals.get('bb_up'), 'bb_dn': vals.get('bb_dn'),
          'ext_up': vals.get('ext_up'), 'ext_dn': vals.get('ext_dn'),
          'note': f"{HTF_LABEL} {d['dir']} (candle {_fmt_t(d['htf_signal_ts'])}, confirmed {_fmt_ts(d['htf_confirm'])}) + "
                  f"{LTF_LABEL} {d['dir']} at {_fmt_ts(d['ltf_candle_ts'])}",
          'historical': historical}
    _dq = dashboard_data['signals'].get(symbol)
    if _dq is not None:
        _dq.appendleft(ev)
    _write_signal_csv(ev)
    if historical:
        return
    base = d['base']
    icon = SIGNAL_ICON.get(d['dir'], '')
    print(f"[{get_ts()}] [{base}] 🔗 DUAL {d['dir']} — {ev['note']}  price={c['close']}")
    send_telegram(
        f"✅ <b>ENTRY POINT — {LTF_CAPS} — {_disp_sym(base)} {d['dir']} SIGNAL</b> {icon}\n━━━━━━━━━━━━━━━━━━━━\n"
        f"Pair: <b>{get_symbol_name(base)}</b>\nSymbol: {base}\n"
        f"{_htf_caps()} {d['dir']}: candle {_fmt_t(d['htf_signal_ts'])} (confirmed {_fmt_ts(d['htf_confirm'])})\n"
        f"{LTF_CAPS} {d['dir']}: {_fmt_ts(d['ltf_candle_ts'])} — confirms the {_htf_caps()} {d['dir']}\n"
        f"Price: {c['close']}\nTime: {get_dt()}\n━━━━━━━━━━━━━━━━━━━━\n"
        f"{_trade_footer()}")


def _write_signal_csv(ev):
    with csv_lock:
        _csv_safe(_csv_path("signals.csv"), "a", [[
            _fmt_t(ev['ts']), ev['symbol'], ev['kind'], _fnum(ev['close']), _fnum(ev['map']),
            _fnum(ev['sig']), _fnum(ev['bb_up']), _fnum(ev['bb_dn']),
            _fnum(ev['ext_up']), _fnum(ev['ext_dn']), ev['note'], 1 if ev['historical'] else 0]])


def _diag_path(symbol):
    return _csv_path(f"{symbol}_signal_diagnostic.csv")


DIAG_COLS = [
    "symbol", "time", "open_time_epoch", "historical",
    "open", "high", "low", "close",
    "map", "signal", "intbb_up", "intbb_dn", "band_width", "min_depth_5pct",
    "extbb_up", "extbb_dn",
    # where MAP / SIGNAL are relative to the internal bands on THIS candle
    "map_above_up", "sig_above_up", "map_below_dn", "sig_below_dn",
    "prev_map", "map_rising", "map_falling",
    "candle_high_above_extbb_up", "candle_low_below_extbb_dn",
    # the excursion state machine (before / after this candle)
    "exc_state_before", "exc_state_after",
    "exc_candles_after", "exc_extreme_after", "exc_depth_after",
    "exc_curved_after", "exc_both_out_after",
    # outcome
    "strategy_result",      # BUY / SELL / REJECT BUY / REJECT SELL / blank
    "decision_detail",      # the program's own FIRE / REJECT explanation
    "cross_event", "detected",          # MAP/SIGNAL cross outside the band (used for EXIT)
    "last_dir_before", "last_signal_time", "active_before",
    "final_events",         # BUY / SELL / IGNORED x / EXIT x actually recorded
    "why_ignored",
    "last_dir_after", "active_after",
]


def _tf_snap(tf):
    return {k: tf.get(k) for k in ('excursion_state', 'excursion_candles', 'excursion_extreme',
                                    'excursion_curved', 'excursion_both_out', 'prev_map')}


def _b(x):
    return "" if x is None else (1 if x else 0)


def _write_diag(symbol, sd, c, ts, o, kinds, last_dir_before, active_before, historical):
    """One row per closed candle: every value and condition the strategy used, and what came out."""
    v, pre, post = o['vals'], o['pre'], o['post']
    mp, sg, up, dn = v.get('map'), v.get('sig'), v.get('bb_up'), v.get('bb_dn')
    eu, ed = v.get('ext_up'), v.get('ext_dn')
    width  = (up - dn) if (up is not None and dn is not None) else None
    pm     = pre.get('prev_map')
    ext    = post.get('excursion_extreme')
    state  = post.get('excursion_state')
    depth  = None
    if ext is not None and up is not None and dn is not None:
        depth = (ext - up) if state == 'above' else ((dn - ext) if state == 'below' else None)
    decs   = o.get('decs') or []
    result = ""
    for d in decs:
        if d.startswith('FIRE'):
            result = o['fire'] or ""
        elif d.startswith('REJECT'):
            result = "REJECT " + ("SELL" if pre.get('excursion_state') == 'above' else "BUY")
    if o['fire']:
        result = o['fire']
    late = any(k.startswith('LATE') for k in kinds)
    if late:
        result = "LATE " + str(o['fire'])
    is_sig = any(k in ('BUY', 'SELL') or k.startswith(('IGNORED', 'REPAINTED', 'LATE', 'EXIT', 'INVALID')) for k in kinds)
    if not (is_sig or (DIAG_INCLUDE_REJECTS and result.startswith('REJECT'))):
        return                      # this file only records signals and IGNORED signals
    ignored = any(k.startswith('IGNORED') for k in kinds)
    last_sig_time = sd.get('last_dir_time') if ignored else sd.get('prev_dir_time')
    last_sig_time = _fmt_t(last_sig_time) if last_sig_time else ""
    why = ""
    if late:
        why = (f"On the lines as they were when this candle closed there was NO {o['fire']} (so nothing fired live). "
               f"On the settled lines (as the chart shows them now) it IS a {o['fire']}. "
               f"The indicator repaints, so a live trade would not have seen it.")
    if ignored:
        why = (f"strategy fired {o['fire']} but the last accepted signal was ALSO {last_dir_before} "
               f"(at {last_sig_time}); BUY/SELL must alternate. "
               + ("That trade had already EXITED, but the direction memory is not reset by an exit."
                  if not active_before else f"That {active_before} signal is still active (no exit yet)."))
    row = [
        symbol, _fmt_t(ts), c['open_time'], 1 if historical else 0,
        _fnum(c['open']), _fnum(c['high']), _fnum(c['low']), _fnum(c['close']),
        _fnum(mp), _fnum(sg), _fnum(up), _fnum(dn), _fnum(width),
        _fnum(width * MIN_EXCURSION_DEPTH_FRAC if width is not None else None),
        _fnum(eu), _fnum(ed),
        _b(None if mp is None or up is None else mp > up), _b(None if sg is None or up is None else sg > up),
        _b(None if mp is None or dn is None else mp < dn), _b(None if sg is None or dn is None else sg < dn),
        _fnum(pm), _b(None if mp is None or pm is None else mp > pm), _b(None if mp is None or pm is None else mp < pm),
        _b(None if eu is None else c['high'] > eu), _b(None if ed is None else c['low'] < ed),
        pre.get('excursion_state') or "", state or "",
        post.get('excursion_candles') or 0, _fnum(ext), _fnum(depth),
        _b(post.get('excursion_curved')), _b(post.get('excursion_both_out')),
        result, " || ".join(decs), o.get('cross') or "", o.get('detected', 'candle close'),
        last_dir_before or "", last_sig_time, active_before or "",
        " | ".join(kinds), why,
        sd['last_dir'] or "", sd['active'] or "",
    ]
    with csv_lock:
        diag_rows.setdefault(symbol, []).append(row)
        _csv_safe(_diag_path(symbol), "a", [row])


# ============================================================
# SIGNAL LOGIC — a live lower-time-frame BUY / SELL here is handed to the trading engine (DEMO account) further down
# ============================================================

def _emit(symbol, sd, kind, c, ts, note, historical, vals):
    dual_note = _dual_on_event(symbol, kind, ts, c, vals, historical)     # dual time frame bookkeeping (adds a short tag to tick-series signals)
    if (TRADING_ENABLED and not historical and symbol.endswith(T5)
            and kind in ('BUY', 'SELL') and 'not confirmed' not in dual_note):
        # Place the trade THE MOMENT the dual conditions are met: the 5-min gate was verified
        # just before this in _signal_update and the dual was confirmed in _dual_on_event.
        # No waiting for the candle to close, no re-judging on shifted lines - a fired signal is final.
        base = symbol[:-len(T5)]
        keys = sd.setdefault('traded_keys', set())
        tkey = (c['open_time'], kind)
        if tkey not in keys:                     # one trade per candle per direction - never duplicated
            keys.add(tkey)
            if len(keys) > 500:
                keys.clear()                   # bound the set; a candle this old can never fire again anyway
            trade_signal(base, kind)
            print(f"[{get_ts()}] [{symbol}] {kind} conditions met with an active 5-min {kind} - "
                  f"{TRADES_PER_SIGNAL} order(s) queued for {base}")
    elif TRADING_ENABLED and not historical and symbol.endswith(T5) and kind.startswith(('EXIT', 'INVALID')):
        _strategy_exit(symbol[:-len(T5)], kind)
    note = note + dual_note
    ev = {
        'ts': ts, 'symbol': symbol, 'kind': kind, 'close': c['close'],
        'map': vals.get('map'), 'sig': vals.get('sig'),
        'bb_up': vals.get('bb_up'), 'bb_dn': vals.get('bb_dn'),
        'ext_up': vals.get('ext_up'), 'ext_dn': vals.get('ext_dn'),
        'note': note, 'historical': historical,
    }
    dashboard_data['signals'][symbol].appendleft(ev)
    _write_signal_csv(ev)

    if historical:
        return ev
    if not symbol.endswith(T5) and kind.startswith(('BUY', 'SELL', 'EXIT', 'INVALID', 'REPAINTED')):
        _log_event(ev, sent=True, why="live 5-min event")

    name = get_symbol_name(symbol)
    tfl  = f"{LTF_LABEL}" if symbol.endswith(T5) else f"{HTF_LABEL}"
    base = kind.split()[-1]
    if kind in ('BUY', 'SELL'):
        head = f"🟢 {SIGNAL_ICON[kind]} {SIGNAL_LABEL[kind]} SIGNAL"
    elif kind.startswith('EXIT'):
        head = f"🚪 EXIT {SIGNAL_LABEL[base]}"
    elif kind.startswith('INVALID'):
        head = f"❌ {SIGNAL_LABEL[base]} signal INVALID — cancelled"
    elif kind.startswith('REPAINTED'):
        head = f"♻ {SIGNAL_LABEL[base]} signal REPAINTED AWAY"
    elif kind.startswith('CONFIRMED'):
        head = f"✅ {SIGNAL_LABEL[base]} signal CONFIRMED (lines are final)"
    else:
        head = f"⚪ {SIGNAL_LABEL[base]} ignored"
    print(f"[{get_ts()}] [{symbol}] {head}  candle={_fmt_t(ts)}  close={c['close']}  "
          f"MAP={_fnum(ev['map'])}  SIG={_fnum(ev['sig'])}  — {note}")

    if DUAL_TIME_FRAME and TELEGRAM_DUAL_ONLY:
        # dual mode: Telegram gets (1) this "start watching" message when a HIGHER-time-frame BUY/SELL is confirmed
        #            and (2) the ENTRY POINT message when the tick series confirms it (sent from _dual_publish)
        if kind in ('BUY', 'SELL') and not symbol.endswith(T5):
            _icon = SIGNAL_ICON[kind]
            send_telegram(
                f"🟢 <b>{kind} SIGNAL — {_disp_sym(symbol)} — FROM {_htf_caps()}</b> {_icon}\n━━━━━━━━━━━━━━━━━━━━\n"
                f"Pair: <b>{name}</b>\nSymbol: {symbol}\nCandle: {_fmt_t(ts)} (confirmed {_fmt_ts(ts + timedelta(seconds=HTF_GRANULARITY_SECONDS))})\n"
                f"Close: {c['close']}\n⏳ <b>Wait for confirmation from the {LTF_LABEL}.</b>\n"
                f"Time: {get_dt()}\n━━━━━━━━━━━━━━━━━━━━\n{_trade_footer()}",
                on_fail=lambda: sd.__setitem__('alert_failed', True))
        if kind.startswith(('EXIT', 'INVALID', 'REPAINTED')) and not symbol.endswith(T5):
            send_telegram(
                f"📡 <b>XERO SIGNAL — {head}</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                f"Pair: <b>{name}</b>\nSymbol: {symbol}\nTimeframe: {tfl}\nCandle: {_fmt_t(ts)}\n"
                f"Close: {c['close']}\nMAP: {_fnum(ev['map'])}   SIGNAL: {_fnum(ev['sig'])}\n"
                f"Note: {note}\nTime: {get_dt()}\n━━━━━━━━━━━━━━━━━━━━\n"
                f"<i>Signal only — no trade is placed</i>")
    elif (kind in ('BUY', 'SELL') or (kind.startswith(('EXIT', 'INVALID')) and not symbol.endswith(T5))):
        send_telegram(
            f"📡 <b>XERO SIGNAL — {head}</b>\n━━━━━━━━━━━━━━━━━━━━\n"
            f"Pair: <b>{name}</b>\nSymbol: {symbol}\nTimeframe: {tfl}\nCandle: {_fmt_t(ts)}\n"
            f"Close: {c['close']}\nMAP: {_fnum(ev['map'])}   SIGNAL: {_fnum(ev['sig'])}\n"
            f"Note: {note}\nTime: {get_dt()}\n━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Signal only — no trade is placed</i>",
            on_fail=(lambda: sd.__setitem__('alert_failed', True)) if kind in ('BUY', 'SELL') else None)
    return ev


EVENTS_CSV = "exit_cancel_monitor.csv"   # every 5-min BUY / SELL / EXIT / INVALID (cancelled) / REPAINTED event and whether it was sent to Telegram
EXCURSION_CSV = "excursion_eval.csv"     # every 5-min curve / re-entry candle and every SELL/BUY decision, for checking the logic
_exc_cols = ["time", "symbol", "tf", "state", "event", "map", "signal", "bb_up", "bb_dn", "prev_map",
             "map_out", "sig_out", "sig_back_inside", "both_out", "curved", "turn", "ext_ok", "inside_ok",
             "decision", "candles", "peak", "reasons"]
_event_cols = ["logged_at", "candle_time", "symbol", "event", "close", "map", "signal", "telegram", "why"]

# All CSV writes happen on ONE background thread, so the market-data thread never waits on the disk.
_csv_q = queue.Queue(maxsize=200000)


def _csv_writer():
    while True:
        path, header, values = _csv_q.get()
        try:
            new = not os.path.exists(path)
            with open(path, "a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(header)
                w.writerow(values)
        except Exception as e:
            print(f"[{get_ts()}] csv write error ({path}): {type(e).__name__}: {e}")


threading.Thread(target=_csv_writer, daemon=True).start()


def _log_event(ev, sent, why):
    try:
        _csv_q.put_nowait((EVENTS_CSV, _event_cols, [
            _fmt_t(datetime.now()), _fmt_t(ev['ts']), ev['symbol'], ev['kind'], ev['close'],
            _fnum(ev['map']), _fnum(ev['sig']), "sent" if sent else "not sent", why]))
    except queue.Full:
        pass


def _log_exc(row):
    try:
        _csv_q.put_nowait((EXCURSION_CSV, _exc_cols, [row.get(c, "") for c in _exc_cols]))
    except queue.Full:
        pass


def _mark_ltf_entry(symbol, ts, candle, kind):
    """DUAL signal = a lower-series entry that fires while a 5-min signal of the SAME direction is active.
    Only those get the cyan asterisk."""
    if not _htf_allows_entry(symbol, kind, candle, ts):
        return
    dq = dashboard_data.setdefault('ltf_marks', {}).setdefault(symbol, deque(maxlen=500))
    dq.append({'ts': ts, 'close': candle['close'], 'kind': kind, 'symbol': symbol})
    print(f"[{get_ts()}] [{symbol}] DUAL {kind} (entry inside active 5-min {kind}) at candle {ts} close {candle['close']}")


def _r(x, n=4):
    return round(float(x), n) if x is not None else ""


_htf_gate = {}   # base symbol -> {'dir': 'BUY' | 'SELL' | None, 'since': datetime or None}


def _htf_gate_set(base, direction, since):
    with dual_lock:
        _htf_gate[base] = {'dir': direction, 'since': since}


def _htf_gate_close(base):
    with dual_lock:
        _htf_gate[base] = {'dir': None, 'since': None}


def _htf_allows_entry(symbol, direction, c, ts):
    """HARD RULE check: is a same-direction 5-min signal active at the moment this 1-min candle ended?
    Uses the same interval bookkeeping as the DUAL logic (start = 5-min candle close, end = cancel / exit / replace)."""
    base = symbol[:-len(T5)] if symbol.endswith(T5) else symbol
    tl = _ltf_time(c, ts)
    with dual_lock:
        g = _htf_gate.get(base)
        return bool(g) and g['dir'] == direction and g['since'] is not None and g['since'] <= tl


def _signal_update(symbol, sd, c, ts, fire, cross, historical, vals):
    """BUY / SELL alternation + exit on the MAP/SIGNAL cross outside the opposite band.

    An EXIT is only SENT (Telegram) when the trade it closes was opened by a LIVE alert that was delivered.
    A trade opened while replaying history at start-up (never alerted) or whose entry alert failed to deliver
    is still closed internally, but its exit is recorded as HIST and nothing is sent."""
    kinds = []
    act = sd['active']
    if DUAL_TIME_FRAME and not symbol.endswith(T5):
        g_dir = _htf_gate.get(symbol, {}).get('dir')
        if (g_dir == 'BUY' and cross == 'CROSS_ABOVE_UPPER') or (g_dir == 'SELL' and cross == 'CROSS_BELOW_LOWER'):
            _htf_gate_close(symbol)           # 5-min exit: no 1-min entry may follow it
    alerted    = sd.get('active_live', False) and not sd.get('alert_failed', False)   # you were TOLD about this open trade
    quiet_exit = not alerted        # an exit is only ever sent for a trade you were told about ...
    late       = historical and alerted   # ... including one whose exit cross happened while the connection was down
    sfx = ("  [found after a reconnect: this cross happened at the candle time shown, while the connection was down]"
           if late else ("" if (historical or alerted) else "  [no live entry alert for this trade — exit not sent]"))

    if act in ('BUY', 'SELL') and cross in ('INVALID_INSIDE_CROSS', 'INVALID_PULL_OUT'):
        why = ("MAP crossed " + ("below" if act == 'BUY' else "above") + " SIGNAL inside the bands"
               if cross == 'INVALID_INSIDE_CROSS' else
               "MAP and SIGNAL both back " + ("below the lower" if act == 'BUY' else "above the upper") + " band")
        _emit(symbol, sd, 'INVALID ' + act, c, ts,
              why + f" — {act} cancelled (lines never reached the "
              + ("upper" if act == 'BUY' else "lower") + " band)" + sfx, historical, vals)
        kinds.append('INVALID ' + act); sd['active'] = None; sd['active_live'] = False; sd['last_dir'] = None
    elif act == 'BUY' and cross == 'CROSS_ABOVE_UPPER':
        _emit(symbol, sd, 'EXIT BUY', c, ts, "MAP/SIGNAL crossed above the upper band" + sfx, historical, vals)
        kinds.append('EXIT BUY'); sd['active'] = None; sd['active_live'] = False
    elif act == 'SELL' and cross == 'CROSS_BELOW_LOWER':
        _emit(symbol, sd, 'EXIT SELL', c, ts, "MAP/SIGNAL crossed below the lower band" + sfx, historical, vals)
        kinds.append('EXIT SELL'); sd['active'] = None; sd['active_live'] = False

    if fire and HTF_HARD_ENFORCE and DUAL_TIME_FRAME and symbol.endswith(T5):
        if not _htf_allows_entry(symbol, fire, c, ts):
            # HARD RULE: no active same-direction 5-min signal (none yet, or it was cancelled/exited) -> the 1-min entry is dropped entirely
            fire = None
    if fire:
        if ALTERNATE_SIGNALS and fire == sd['last_dir']:
            _emit(symbol, sd, 'IGNORED ' + fire, c, ts,
                  "same direction as the last signal — waiting for the opposite", historical, vals)
            kinds.append('IGNORED ' + fire)
        else:
            if sd['active'] is not None and sd['active'] != fire:
                _emit(symbol, sd, 'EXIT ' + sd['active'], c, ts, "opposite signal arrived" + sfx, historical, vals)
                kinds.append('EXIT ' + sd['active'])
            sd['active'] = fire
            sd['active_live'] = not historical      # only a LIVE entry may later send an exit
            sd['alert_failed'] = False
            sd['last_dir'] = fire
            sd['prev_dir_time'] = sd.get('last_dir_time')
            sd['last_dir_time'] = ts
            note = ("MAP & SIGNAL out, curved, MAP back inside, MAP "
                    + ("rising" if fire == 'BUY' else "falling")
                    + "")
            _emit(symbol, sd, fire, c, ts, note, historical, vals)
            kinds.append(fire)
    return kinds


def _drain_decisions(symbol, ts):
    """Move the strategy's FIRE/REJECT notes into a per-symbol list, stamped with the candle time."""
    d = dashboard_data['decisions']
    fresh = list(d)
    d.clear()
    for e in reversed(fresh):
        e['time'] = _fmt_t(ts)
        dashboard_data['sym_decisions'][symbol].appendleft(e)


# ============================================================
# MT5-EXACT INDICATOR  (the MQL4 formulas, repainting included)
# ============================================================

def _tma_mt5(c, t, period):
    """
    icTma() from the MQL4 indicator. c = closes oldest -> newest, c[-1] is bar 0.
    It averages OLDER candles and, where they exist, NEWER candles too (`if (j<=i)`),
    which is why MT5's line for a candle keeps changing as new candles arrive.
    """
    last = len(c) - 1
    sumw = period + 1
    s    = sumw * c[t]
    for j in range(1, period):
        k     = period - j + 1      # MQL4: for(j=1,k=period; ...; j++,k--)
        s    += k * c[t - j]
        sumw += k
        if t + j <= last:
            s    += k * c[t + j]
            sumw += k
    return s / sumw


def mt5_series(c, keys=None, cache=None, settled=-1):
    """
    MAP, SIGNAL and the two IntBB bands for every candle, as MT5 draws them now.
    MAP    = (TMA22-TMA34) + (TMA33-TMA18) + (TMA14-TMA29)
    SIGNAL = SMA(5) of MAP
    bands  = Bollinger(89, 1.0) on SIGNAL (BB_ON_SIGNAL) or on MAP; MT5 draws none on bar 0.

    Speed-up (the numbers are identical, nothing is approximated): a bar whose MAP already has all the
    NEWER candles it will ever use (index <= `settled`) can never change again. Those final values are kept
    in `cache` (keyed by the candle's open time `keys[t]`) so only the last ~35 bars are recalculated.
    """
    n         = len(c)
    first_map = max(PERIOD1, PERIOD2, PERIOD3, PERIOD4, PERIOD5, PERIOD6) - 1
    use_cache = cache is not None and keys is not None
    cm = cache['mp'] if use_cache else None
    cs = cache['sg'] if use_cache else None
    cb = cache['bb'] if use_cache else None
    mp = [None] * n
    sg = [None] * n
    up = [None] * n
    dn = [None] * n
    for t in range(first_map, n):
        if use_cache and t <= settled and keys[t] in cm:
            mp[t] = cm[keys[t]]
            continue
        mp[t] = (_tma_mt5(c, t, PERIOD2) - _tma_mt5(c, t, PERIOD1)
                 + _tma_mt5(c, t, PERIOD4) - _tma_mt5(c, t, PERIOD3)
                 + _tma_mt5(c, t, PERIOD6) - _tma_mt5(c, t, PERIOD5))
        if use_cache and t <= settled:
            cm[keys[t]] = mp[t]
    first_sig = first_map + SIGNAL_PERIOD - 1
    for t in range(first_sig, n):
        if use_cache and t <= settled and keys[t] in cs:
            sg[t] = cs[keys[t]]
            continue
        sg[t] = sum(mp[t - SIGNAL_PERIOD + 1:t + 1]) / SIGNAL_PERIOD
        if use_cache and t <= settled:
            cs[keys[t]] = sg[t]
    src      = sg if BB_ON_SIGNAL else mp
    first_bb = (first_sig if BB_ON_SIGNAL else first_map) + BB_PERIOD - 1
    for t in range(first_bb, n - 1):
        if use_cache and t <= settled and keys[t] in cb:
            up[t], dn[t] = cb[keys[t]]
            continue
        seg  = src[t - BB_PERIOD + 1:t + 1]
        mean = sum(seg) / BB_PERIOD
        std  = math.sqrt(sum((x - mean) ** 2 for x in seg) / BB_PERIOD)
        up[t] = mean + BB_DEVIATION * std
        dn[t] = mean - BB_DEVIATION * std
        if use_cache and t <= settled:
            cb[keys[t]] = (up[t], dn[t])
    return mp, sg, up, dn


def _tail_len():
    """Candles needed to judge the last MT5_REPLAY_BARS bars (MAP 33 + SIGNAL 4 + bands 88 + margin)."""
    return MT5_REPLAY_BARS + 130


def _mt5_eval(symbol, closed_list, forming, keep_from, print_last, with_forming=False):
    """
    Judge the strategy on the lines exactly as MT5 draws them right now.
    closed_list : closed candles oldest -> newest;  forming : bar 0 (or None).
    The same strategy code as the trading bot is run bar by bar over the recalculated lines.
    Decisions are kept only for bars at index >= keep_from; the last bar prints only if print_last.
    Returns (state, [per closed bar: open_time, fire, cross, vals]).
    """
    tf  = _make_tf_state('MT5')
    out = []
    n_closed = len(closed_list)
    if n_closed == 0:
        return tf, out
    bars   = list(closed_list) + ([forming] if forming else [])
    closes = [b['close'] for b in bars]
    cache  = ind_cache.setdefault(symbol, {'mp': {}, 'sg': {}, 'bb': {}})
    if len(cache['mp']) > 6000:                       # keep it bounded; it simply refills
        for part in cache.values():
            part.clear()
    keys    = [b['open_time'] for b in bars]
    span    = max(PERIOD1, PERIOD2, PERIOD3, PERIOD4, PERIOD5, PERIOD6) - 1   # newest candle a bar's MAP can look at
    settled = n_closed - 1 - span                     # bars up to here have all their newer candles: final
    mp, sg, up, dn = mt5_series(closes, keys, cache, settled)
    dashboard_data['scratch'].setdefault(symbol, deque(maxlen=1))
    dashboard_data['decisions'].clear()

    for t in range(n_closed):
        b      = bars[t]
        candle = {'open': b['open'], 'high': b['high'], 'low': b['low'], 'close': b['close']}
        ts     = _open_dt(b['open_time'])
        inject = {'map': mp[t], 'sig': sg[t], 'bb_up': up[t], 'bb_dn': dn[t]}
        pre = _tf_snap(tf)
        if print_last and t == n_closed - 1:
            fire, cross = _process_candle(tf, candle, symbol, 'scratch', ts, inject)
        else:
            with contextlib.redirect_stdout(io.StringIO()):
                fire, cross = _process_candle(tf, candle, symbol, 'scratch', ts, inject)
        out.append({
            'open_time': b['open_time'], 'fire': fire, 'cross': cross,
            'pre': pre, 'post': _tf_snap(tf),
            'decs': [f"{e['decision']}: {e['detail']}" for e in reversed(dashboard_data['decisions'])],
            'vals': {'map': tf['last_map'], 'sig': tf['last_sig'],
                     'bb_up': tf['last_bb_up'], 'bb_dn': tf['last_bb_dn'],
                     'ext_up': tf.get('last_ext_up'), 'ext_dn': tf.get('last_ext_dn')},
        })
        if t >= keep_from:
            _drain_decisions(symbol, ts)
        else:
            dashboard_data['decisions'].clear()

    if with_forming and forming:
        # The forming candle is judged too: its close is the CURRENT price (no need to wait for it to close).
        # MT5 draws no IntBB on bar 0, so it uses the band of the last closed candle.
        t      = n_closed
        b      = bars[t]
        candle = {'open': b['open'], 'high': b['high'], 'low': b['low'], 'close': b['close']}
        ts     = _open_dt(b['open_time'])
        bu = up[t] if up[t] is not None else up[t - 1]
        bd = dn[t] if dn[t] is not None else dn[t - 1]
        inject = {'map': mp[t], 'sig': sg[t], 'bb_up': bu, 'bb_dn': bd}
        pre = _tf_snap(tf)
        with contextlib.redirect_stdout(io.StringIO()):
            fire, cross = _process_candle(tf, candle, symbol, 'scratch', ts, inject)
        out.append({
            'open_time': b['open_time'], 'fire': fire, 'cross': cross,
            'pre': pre, 'post': _tf_snap(tf),
            'decs': [f"{e['decision']}: {e['detail']}" for e in reversed(dashboard_data['decisions'])],
            'vals': {'map': tf['last_map'], 'sig': tf['last_sig'],
                     'bb_up': tf['last_bb_up'], 'bb_dn': tf['last_bb_dn'],
                     'ext_up': tf.get('last_ext_up'), 'ext_dn': tf.get('last_ext_dn')},
        })
        dashboard_data['decisions'].clear()
    return tf, out


def _history_pass(symbol, sd, n_new):
    """Judge newly received past candles on the final (repainted) lines, like MT5's history chart."""
    closed = list(sd['closed'])
    use    = closed[-(n_new + _tail_len()):]
    tf, out = _mt5_eval(symbol, use, sd['forming'], keep_from=len(use) - n_new, print_last=False)
    sd['tf'] = tf
    fk = sd.setdefault('fired_keys', set())
    for o in out:                                   # history signals must not be signalled a second time by the live scan
        if o['fire']:
            fk.add((o['open_time'], o['fire']))
            _remember_fired(sd, o['fire'], o['open_time'])
    for o, c in zip(out[-n_new:], use[-n_new:]):
        ts    = _open_dt(c['open_time'])
        ld, ac = sd['last_dir'], sd['active']
        kinds = _signal_update(symbol, sd, c, ts, o['fire'], o['cross'], True, o['vals'])
        _write_candle_csv(symbol, c, ts, o['vals'], kinds, True)
        _write_diag(symbol, sd, c, ts, o, kinds, ld, ac, True)


def _repaint_check(symbol, sd, fire_by_time):
    """Compare live signals with the lines as MT5 has recalculated them since.
    SKIPPED entirely when REPAINT_TRACKING is False - a signal is final at candle close."""
    if not REPAINT_TRACKING:
        sd['pending_check'] = []
        return
    keep = []
    now_n = len(sd['closed'])
    for p in sd['pending_check']:
        cur = fire_by_time.get(p['open_time'])
        age = now_n - p['born']
        if cur != p['kind']:
            _emit(symbol, sd, 'REPAINTED AWAY ' + p['kind'], p['candle'], p['ts'],
                  f"the {p['kind']} signal of this candle is gone after {age} newer candle(s) — MT5's line changed",
                  False, p['vals'])
        elif age >= 34:
            _emit(symbol, sd, 'CONFIRMED ' + p['kind'], p['candle'], p['ts'],
                  f"still present after {age} newer candles — the lines are final", False, p['vals'])
        else:
            keep.append(p)
    sd['pending_check'] = keep


def _near_fired(sd, direction, open_time, order):
    """True if this direction was already signalled on a candle within SIGNAL_CLUSTER_CANDLES of this one."""
    pos = order.get(open_time)
    if pos is None:
        return False
    for ot in sd.setdefault('fired_dir', {}).get(direction, ()):
        p2 = order.get(ot)
        if p2 is not None and abs(p2 - pos) <= SIGNAL_CLUSTER_CANDLES:
            return True
    return False


def _remember_fired(sd, direction, open_time):
    dq = sd.setdefault('fired_dir', {}).setdefault(direction, deque(maxlen=40))
    dq.append(open_time)


def _scan_signals(symbol, sd):
    """
    Judge the trading rules on the lines as they are RIGHT NOW, including the forming candle (no close needed).
    Only the forming candle (bar 0) is judged here - older candles are never scanned for signals.
    A setup on the forming candle is signalled once (BUY/SELL alternation still applies).
    On the 5-min series with HTF_JUDGE_ON_CLOSE_ONLY, only the EXIT / INVALID cross is acted on
    intrabar (HTF_EXIT_INTRABAR) - 5-min entries are still judged only when the candle closes.
    """
    closed  = list(sd['closed'])[-_tail_len():]
    forming = dict(sd['forming']) if sd['forming'] else None
    if len(closed) < 5 or forming is None:
        return
    _, out = _mt5_eval(symbol, closed, forming, keep_from=10 ** 9, print_last=False, with_forming=True)
    n = len(out)
    if n < 2:
        return
    cands = closed + [forming]
    order = {c['open_time']: i for i, c in enumerate(cands)}
    fired = sd.setdefault('fired_keys', set())
    if len(fired) > 3000:
        fired.clear()
    idx = n - 1                                     # the forming candle, nothing older
    o = out[idx]
    if o['cross'] and not o['fire'] and (sd['active'] is not None
            or (DUAL_TIME_FRAME and not symbol.endswith(T5))):
        # EXIT is judged on EVERY tick as well (not only when a candle closes): the MAP/SIGNAL cross outside
        # the band is caught the moment the live lines show it, instead of waiting for a close that may
        # never show it (the lines repaint, so a cross seen on the final chart may not exist at close time).
        # For the 5-min series this also closes the higher-time-frame direction gate immediately, so no
        # 1-min entry can fire after the cross even when there is no active trade to exit.
        cnd0 = cands[idx]
        ts0  = _open_dt(cnd0['open_time'])
        ld0, ac0 = sd['last_dir'], sd['active']
        kinds0 = _signal_update(symbol, sd, cnd0, ts0, None, o['cross'], False, o['vals'])
        if kinds0:
            o['detected'] = "intrabar: forming candle, no close needed"
            _write_diag(symbol, sd, cnd0, ts0, o, kinds0, ld0, ac0, False)
    if not symbol.endswith(T5) and HTF_JUDGE_ON_CLOSE_ONLY:
        return      # 5-min ENTRIES are judged only when the candle closes (only the exit cross runs intrabar)
    if not o['fire']:
        return
    key = (o['open_time'], o['fire'])
    if key in fired:
        return
    fired.add(key)
    if _near_fired(sd, o['fire'], o['open_time'], order):
        return                                      # same setup, already signalled on a neighbouring candle
    _remember_fired(sd, o['fire'], o['open_time'])
    sd.setdefault('live_fired', set()).add(o['open_time'])
    cnd  = cands[idx]
    ts   = _open_dt(cnd['open_time'])
    o['detected'] = "intrabar: forming candle, no close needed"
    ld, ac = sd['last_dir'], sd['active']
    kinds = _signal_update(symbol, sd, cnd, ts, o['fire'], None, False, o['vals'])
    print(f"[{get_ts()}] [{symbol}] {o['fire']} detected - {o['detected']}  (candle {_fmt_t(ts)})")
    _write_diag(symbol, sd, cnd, ts, o, kinds, ld, ac, False)
    if REPAINT_TRACKING and o['fire'] in kinds:
        sd['pending_check'].append({'open_time': cnd['open_time'], 'kind': o['fire'], 'born': len(sd['closed']),
                                    'candle': dict(cnd), 'ts': ts, 'vals': o['vals']})


def _late_check(symbol, sd, tail, out):
    """Hindsight: a candle that nothing fired on when it closed, but that the settled lines now show as a signal."""
    live_times = sd.setdefault('live_times', set())
    fired      = sd.setdefault('live_fired', set())
    logged     = sd.setdefault('late_logged', set())
    n = len(tail)
    if n <= LATE_SETTLE_CANDLES or len(out) < n:
        return
    for o, cnd in zip(out[-n:-LATE_SETTLE_CANDLES], tail[:-LATE_SETTLE_CANDLES]):
        ot = cnd['open_time']
        if not o['fire'] or ot not in live_times or ot in fired or ot in logged:
            continue
        logged.add(ot)
        ts = _open_dt(ot)
        print(f"[{get_ts()}] [{symbol}] LATE {o['fire']} at {_fmt_t(ts)}: not seen live, visible only after the lines repainted")
        _write_diag(symbol, sd, cnd, ts, o, [f"LATE {o['fire']}"], sd['last_dir'], sd['active'], False)


def _live_eval(symbol, sd, c):
    """A candle has just closed: judge it on the lines MT5 shows right now (bar 0 = the new candle)."""
    tail = list(sd['closed'])[-_tail_len():]
    tf, out = _mt5_eval(symbol, tail, sd['forming'], keep_from=len(tail) - 1, print_last=True)
    sd['tf'] = tf
    if not out:
        return
    last  = out[-1]
    ts    = _open_dt(c['open_time'])
    ld, ac = sd['last_dir'], sd['active']
    fire_now = last['fire']
    if fire_now:                                    # already signalled intrabar / by the scan? then don't repeat it
        fk = sd.setdefault('fired_keys', set())
        order = {x['open_time']: i for i, x in enumerate(tail)}
        if (last['open_time'], fire_now) in fk:
            fire_now = None
        else:
            fk.add((last['open_time'], fire_now))
            if _near_fired(sd, fire_now, last['open_time'], order):
                fire_now = None
            else:
                _remember_fired(sd, fire_now, last['open_time'])
    kinds = _signal_update(symbol, sd, c, ts, fire_now, last['cross'], False, last['vals'])
    # trades are placed the moment the dual conditions are met (in _emit) - nothing to do at candle close
    _write_candle_csv(symbol, c, ts, last['vals'], kinds, False)
    _write_diag(symbol, sd, c, ts, last, kinds, ld, ac, False)
    sd['live_candles'] += 1
    sd.setdefault('live_times', set()).add(c['open_time'])
    if last['fire']:
        sd.setdefault('live_fired', set()).add(c['open_time'])
    if REPAINT_TRACKING and last['fire'] and last['fire'] in kinds:
        sd['pending_check'].append({'open_time': c['open_time'], 'kind': last['fire'], 'born': len(sd['closed']),
                                    'candle': dict(c), 'ts': ts, 'vals': last['vals']})
    _repaint_check(symbol, sd, {o['open_time']: o['fire'] for o in out})
    if REPAINT_TRACKING:
        _late_check(symbol, sd, tail, out)


# ============================================================
# CANDLE STREAM (history + live updates)
# ============================================================

def _new_candle(epoch, price):
    """Start a tick candle. open_time = epoch of its first tick, end = epoch of its latest tick, n = ticks so far."""
    return {'open_time': int(epoch), 'open': price, 'high': price, 'low': price, 'close': price,
            'n': 1, 'end': int(epoch)}


def _ltf_same(c, epoch, tpc=None):
    """True while `epoch` still belongs to candle `c`: same clock bucket (LTF_SECONDS) or fewer than tpc ticks so far."""
    if LTF_SECONDS:
        return int(epoch) // LTF_SECONDS == int(c['open_time']) // LTF_SECONDS
    return c['n'] < (tpc or TICKS_PER_CANDLE_2)


def _add_to_candle(c, epoch, price):
    c['high']  = max(c['high'], price)
    c['low']   = min(c['low'], price)
    c['close'] = price
    c['n']    += 1
    c['end']   = int(epoch)


def _last_end(sd):
    """Epoch of the newest tick already used (forming candle first, else the last closed candle)."""
    if sd['forming'] is not None:
        return sd['forming']['end']
    if sd['closed']:
        return sd['closed'][-1]['end']
    return None


def _ticks_to_candles(ticks, cutoff, tpc=None):
    """
    ticks : [(epoch, price), ...]. Ticks at or before `cutoff` (end of the last closed candle) are skipped.
    Groups the rest into candles of tpc ticks, oldest -> newest; the last one may be incomplete.
    """
    uniq = {}
    for e, pr in ticks:
        uniq[int(e)] = float(pr)
    tpc = tpc or TICKS_PER_CANDLE_2
    out, cur = [], None
    for e in sorted(uniq):
        if cutoff is not None and e <= cutoff:
            continue
        if cur is None or not _ltf_same(cur, e, tpc):
            cur = _new_candle(e, uniq[e])
            out.append(cur)
        else:
            _add_to_candle(cur, e, uniq[e])
    return out


def _last_end5(sd):
    if sd['forming5'] is not None:
        return sd['forming5']['end']
    if sd['closed5']:
        return sd['closed5'][-1]['end']
    return None


def _ingest_history5(symbol, ticks):
    """Build the 5-tick candles from the same history ticks. The newest one is bar 0 (forming)."""
    sd = symbol_data[symbol]
    cutoff  = sd['closed5'][-1]['end'] if sd['closed5'] else None
    candles = _ticks_to_candles(ticks, cutoff, TICKS_PER_CANDLE_2)
    if not candles:
        return
    for c in candles[:-1]:
        sd['closed5'].append(c)
    sd['forming5'] = candles[-1]
    print(f"[{get_ts()}] [{symbol}] {LTF_LABEL} history: {len(sd['closed5'])} closed candles")
    sd5 = symbol_data5[symbol]
    sd5['forming'] = sd['forming5']
    k5 = symbol + T5
    if not sd5['csv_ready']:
        _init_csv(k5)
        sd5['csv_ready'] = True
    n_new = len(candles) - 1
    if n_new > 0:
        _history_pass(k5, sd5, min(n_new, 500))    # HIST signals only; marks them so the live scan never repeats them


def _ingest_tick5(symbol, sd, epoch, price):
    """Live tick for the 5-tick series: same rules as the 1-min one (the next tick opens the new bar 0)."""
    le = _last_end5(sd)
    if le is not None and epoch <= le:
        return
    f = sd['forming5']
    just_closed = None
    if f is None:
        sd['forming5'] = _new_candle(epoch, price)
    elif _ltf_same(f, epoch):
        _add_to_candle(f, epoch, price)
    else:
        sd['closed5'].append(f)
        sd['forming5'] = _new_candle(epoch, price)
        just_closed = f
    sd5 = symbol_data5.get(symbol)
    if sd5 is None:
        return
    sd5['forming'] = sd['forming5']
    k5 = symbol + T5
    if not sd5['csv_ready']:
        _init_csv(k5)
        sd5['csv_ready'] = True
    if just_closed is not None:
        try:
            _live_eval(k5, sd5, just_closed)
        except Exception as e:
            print(f"[{get_ts()}] [{k5}] close-eval error: {type(e).__name__}: {e}")
    sd5['tick_n'] = sd5.get('tick_n', 0) + 1
    if sd5['tick_n'] % INTRABAR_EVERY_N_TICKS == 0:
        try:
            _scan_signals(k5, sd5)
        except Exception as e:
            print(f"[{get_ts()}] [{k5}] scan error: {type(e).__name__}: {e}")


def _ingest_history(symbol, candles):
    """First response: past candles. The newest one is still forming (bar 0); the rest are closed."""
    sd = symbol_data[symbol]
    uniq = {}
    for c in candles:
        uniq[c['open_time']] = c
    cs = [uniq[k] for k in sorted(uniq)]
    if not cs:
        return
    last  = cs[-1]
    lp    = sd['last_closed_open_time']
    newly = [c for c in cs[:-1] if lp is None or c['open_time'] > lp]
    for c in newly:
        sd['closed'].append(c)
    if newly:
        sd['last_closed_open_time'] = newly[-1]['open_time']
    sd['forming'] = last
    if not sd['csv_ready']:
        _init_csv(symbol)
        sd['csv_ready'] = True
    if newly:
        _history_pass(symbol, sd, len(newly))
    print(f"[{get_ts()}] [{symbol}] history loaded: {len(cs)} candles "
          f"({len(newly)} new)  forming={_fmt_t(_open_dt(last['open_time']))}")


def _norm_candle(c):
    """A Deriv candle (history entry: epoch = open time; ohlc update: open_time) -> the script's candle dict."""
    try:
        ot = c.get('open_time', c.get('epoch'))
        if ot is None:
            return None
        return {'open_time': int(ot), 'open': float(c['open']), 'high': float(c['high']), 'low': float(c['low']),
                'close': float(c['close']), 'n': 0, 'end': int(c.get('epoch', ot))}
    except Exception:
        return None


def _ingest_ohlc(symbol, o):
    """Live Deriv candle update. Same candle -> update bar 0; a NEWER candle -> the previous one has closed (judged now)."""
    c = _norm_candle(o)
    if c is None:
        return
    sd = symbol_data[symbol]
    f  = sd['forming']
    if f is None:
        sd['forming'] = c
        return
    if c['open_time'] == f['open_time']:
        f['open'], f['high'], f['low'], f['close'], f['end'] = c['open'], c['high'], c['low'], c['close'], c['end']
    elif c['open_time'] > f['open_time']:
        sd['forming'] = c                                    # the new candle is bar 0 BEFORE judging, as in MT5
        lp = sd['last_closed_open_time']
        if lp is None or f['open_time'] > lp:
            sd['closed'].append(f)
            sd['last_closed_open_time'] = f['open_time']
            try:
                _live_eval(symbol, sd, f)
            except Exception as e:
                print(f"[{get_ts()}] [{symbol}] close-eval error: {type(e).__name__}: {e}")
    else:
        return                                               # stale update
    if (not HTF_JUDGE_ON_CLOSE_ONLY) or HTF_EXIT_INTRABAR:
        try:
            _scan_signals(symbol, sd)
        except Exception as e:
            print(f"[{get_ts()}] [{symbol}] scan error: {type(e).__name__}: {e}")


def _ingest_history_ltf(symbol, candles):
    """First answer of the LOWER time frame candle stream: past Deriv candles. The newest is still forming (bar 0), the rest are closed."""
    sd = symbol_data[symbol]
    uniq = {}
    for c in candles:
        uniq[c['open_time']] = c
    cs = [uniq[k] for k in sorted(uniq)]
    if not cs:
        return
    last  = cs[-1]
    lp    = sd['closed5'][-1]['open_time'] if sd['closed5'] else None
    newly = [c for c in cs[:-1] if lp is None or c['open_time'] > lp]
    for c in newly:
        sd['closed5'].append(c)
    sd['forming5'] = last
    sd5 = symbol_data5[symbol]
    sd5['forming'] = last
    k5 = symbol + T5
    if not sd5['csv_ready']:
        _init_csv(k5)
        sd5['csv_ready'] = True
    print(f"[{get_ts()}] [{symbol}] {LTF_LABEL} history loaded: {len(cs)} candles ({len(newly)} new)  forming={_fmt_t(_open_dt(last['open_time']))}")
    if newly:
        _history_pass(k5, sd5, len(newly) if LTF_LOAD_YESTERDAY else min(len(newly), 500))    # HIST signals only (all loaded candles when yesterday is loaded); marks them so the live scan never repeats them


def _ingest_ohlc_ltf(symbol, o):
    """Live Deriv candle update of the LOWER time frame. Same candle -> update bar 0; a NEWER candle -> the previous one has closed (judged now)."""
    c = _norm_candle(o)
    if c is None:
        return
    sd = symbol_data[symbol]
    sd5 = symbol_data5.get(symbol)
    f = sd['forming5']
    just_closed = None
    if f is None:
        sd['forming5'] = c
    elif c['open_time'] == f['open_time']:
        f['open'], f['high'], f['low'], f['close'], f['end'] = c['open'], c['high'], c['low'], c['close'], c['end']
    elif c['open_time'] > f['open_time']:
        sd['forming5'] = c                                   # the new candle is bar 0 BEFORE judging, as in MT5
        if not sd['closed5'] or f['open_time'] > sd['closed5'][-1]['open_time']:
            sd['closed5'].append(f)
            just_closed = f
    else:
        return                                               # stale update
    if sd5 is None:
        return
    sd5['forming'] = sd['forming5']
    k5 = symbol + T5
    if not sd5['csv_ready']:
        _init_csv(k5)
        sd5['csv_ready'] = True
    if just_closed is not None:
        try:
            _live_eval(k5, sd5, just_closed)
        except Exception as e:
            print(f"[{get_ts()}] [{k5}] close-eval error: {type(e).__name__}: {e}")
    sd5['tick_n'] = sd5.get('tick_n', 0) + 1
    if sd5['tick_n'] % INTRABAR_EVERY_N_TICKS == 0:
        try:
            _scan_signals(k5, sd5)
        except Exception as e:
            print(f"[{get_ts()}] [{k5}] scan error: {type(e).__name__}: {e}")


def _ingest_tick(symbol, epoch, price):
    """
    Live tick. Feeds ONLY the tick-candle series (TICKS_PER_CANDLE_2 ticks per candle).
    """
    hl = hist_load.get(symbol)
    if hl is not None:                  # start-up history still being collected: park the tick, replay it afterwards
        hl['buf'].append((epoch, price))
        return
    sd = symbol_data[symbol]
    _ingest_tick5(symbol, sd, epoch, price)     # the tick series is built from the ticks; the higher time frame comes from Deriv's candle stream


def _make_connection(idx, symbols):
    """State of ONE Deriv WebSocket connection. Each connection owns its own group of symbols."""
    return {'idx': idx, 'symbols': list(symbols), 'ws': None, 'connected': False, 'fmt': 1,
            'last_msg': 0.0, 'last_error': '', 'connects': 0, 'opened_at': 0.0,
            'probe': {'event': threading.Event(), 'ok': False, 'error': None, 'req_id': None},
            'older_pending': set(),    # req_ids of the current older-history round still waiting for an answer
            'hist_open': False}        # True while this connection's start-up history is being collected


def _update_conn_summary():
    cs = connections
    if not cs:
        return
    conn['connected'] = all(c['connected'] for c in cs)
    conn['connects']  = sum(c['connects'] for c in cs)
    conn['last_msg']  = max(c['last_msg'] for c in cs)
    fm = [c['fmt'] for c in cs if c['fmt'] is not None]
    conn['fmt'] = fm[0] if fm else None


def _symbol_for(data, rid, sub_id, extra=None):
    sym = req_map.get(rid) or sub_map.get(sub_id)
    if sym:
        return sym
    echo = data.get('echo_req') or {}
    for cand in (extra, echo.get('underlying_symbol'), echo.get('ticks_history')):
        if isinstance(cand, str) and cand in symbol_data:
            return cand
    return None


def on_message(cn, message):
    cn['last_msg'] = conn['last_msg'] = time.time()
    try:
        data = json.loads(message)
    except Exception:
        return
    rid = data.get('req_id') or (data.get('echo_req') or {}).get('req_id')

    if 'error' in data:
        err  = data['error']
        text = f"{err.get('code', '')}: {err.get('message', err)}"
        cn['last_error'] = conn['last_error'] = text
        _e_sym = req_map.get(rid)
        if _e_sym:
            sym_errors.setdefault(_e_sym, []).append(text)
            del sym_errors[_e_sym][:-3]
        if rid in older_req:
            _older_batch_failed(cn, rid)
            print(f"[{get_ts()}] ❌ Deriv error on an older-history request for {req_map.get(rid, '?')}: {text}")
            return
        if cn['probe']['req_id'] is not None and rid == cn['probe']['req_id']:
            cn['probe']['error'] = text
            cn['probe']['event'].set()
        elif rid in ltf_candle_req:
            print(f"[{get_ts()}] ❌ Deriv refused the {LTF_LABEL} CANDLE request for {req_map.get(rid, '?')}: {text}\n"
                  f"   Request sent: {json.dumps(_build_ltf_candle_request(req_map.get(rid, '?'), cn['fmt'] or 0, 0))}")
        elif rid in candle_req:
            print(f"[{get_ts()}] ❌ Deriv refused the {HTF_LABEL} CANDLE request for {req_map.get(rid, '?')}: {text}\n"
                  f"   Request sent: {json.dumps(_build_candle_request(req_map.get(rid, '?'), cn['fmt'] or 0, 0))}\n"
                  f"   Paste these two lines to Claude so the request can be fixed.")
        else:
            print(f"[{get_ts()}] ❌ Deriv error for {req_map.get(rid, '?')}: {text}")
        return

    try:
        if isinstance(data.get('history'), dict):
            if rid in older_req:                 # answer to an older-batch request
                _on_older_batch(cn, rid, data['history'])
                return
            sub_id = (data.get('subscription') or {}).get('id')
            sym    = _symbol_for(data, rid, sub_id)
            if sym and sub_id:
                sub_map[sub_id] = sym
            if cn['probe']['req_id'] is not None and rid == cn['probe']['req_id']:
                cn['probe']['ok'] = True
                cn['probe']['event'].set()
            if sym:
                h     = data['history']
                ticks = list(zip(h.get('times') or [], h.get('prices') or []))
                with data_lock:
                    sd = symbol_data[sym]
                    if EXTRA_HISTORY_BATCHES > 0 and cn['hist_open'] and not sd['closed5']:
                        # first load: keep the ticks, older batches are added before candles are built
                        hl = hist_load.setdefault(sym, {'ticks': {}, 'buf': [], 'exhausted': False})
                        for e, pr in ticks:
                            hl['ticks'][int(e)] = float(pr)
                    else:
                        # continue exactly after the last CLOSED tick candle (a reconnect re-sends old ticks)
                        _ingest_history5(sym, ticks)

        elif isinstance(data.get('candles'), list):          # Deriv candle history (first answer of the candle stream)
            sub_id = (data.get('subscription') or {}).get('id')
            sym    = _symbol_for(data, rid, sub_id)
            if sym and sub_id:
                sub_map[sub_id] = sym
            if sym:
                cs = [x for x in (_norm_candle(c) for c in data['candles']) if x]
                _is_ltf = LTF_STREAM and (rid in ltf_candle_req or int((data.get('echo_req') or {}).get('granularity') or 0) == LTF_SECONDS)
                if _is_ltf and sub_id:
                    sub_ltf.add(sub_id)
                with data_lock:
                    if _is_ltf:
                        _ingest_history_ltf(sym, cs)
                    else:
                        _ingest_history(sym, cs)

        elif isinstance(data.get('ohlc'), dict):             # Deriv live candle update
            o      = data['ohlc']
            sub_id = (data.get('subscription') or {}).get('id') or o.get('id')
            sym    = _symbol_for(data, rid, sub_id, o.get('symbol') or o.get('underlying_symbol'))
            if sym:
                _is_ltf = LTF_STREAM and (int(o.get('granularity') or 0) == LTF_SECONDS or sub_id in sub_ltf)
                with data_lock:
                    if _is_ltf:
                        _ingest_ohlc_ltf(sym, o)
                    else:
                        _ingest_ohlc(sym, o)

        elif isinstance(data.get('tick'), dict):
            t      = data['tick']
            sub_id = t.get('id') or (data.get('subscription') or {}).get('id')
            sym    = _symbol_for(data, rid, sub_id, t.get('symbol') or t.get('underlying_symbol'))
            if sym:
                if sub_id:
                    sub_map[sub_id] = sym
                with data_lock:
                    _ingest_tick(sym, int(t['epoch']), float(t['quote']))
    except Exception as e:
        print(f"[{get_ts()}] ⚠ message handling error: {type(e).__name__}: {e}")


# ============================================================
# WEBSOCKET CONNECTION
# ============================================================

# Request layouts tried in this order until Deriv accepts one (the first that works is remembered).
#   0: ticks_history = 1  + underlying_symbol          (new style, as used for proposals)
#   1: ticks_history = "<symbol>"                      (as in the published ticks_history schema)
#   2: ticks_history = "<symbol>" + underlying_symbol
FORMAT_ORDER = (0, 1, 2)


def _build_request(symbol, fmt, req_id):
    req = {
        "style":       "ticks",
        "end":         "latest",
        "count":       min(HISTORY_COUNT * TICKS_PER_CANDLE_2, 5000),
        "subscribe":   1,
        "req_id":      req_id,
    }
    if fmt == 0:
        req["ticks_history"] = 1
        req["underlying_symbol"] = symbol
    elif fmt == 1:
        req["ticks_history"] = symbol
    else:
        req["ticks_history"] = symbol
        req["underlying_symbol"] = symbol
    return req


def _history_start_epoch():
    """Epoch (seconds) of 00:00 on the first day to show: HISTORY_DAYS_BACK days before today (clock = UTC + TIME_OFFSET_HOURS)."""
    off  = int(TIME_OFFSET_HOURS * 3600)
    day0 = int(time.time() + off) // 86400 * 86400 - off
    return day0 - int(HISTORY_DAYS_BACK) * 86400


def _build_candle_request(symbol, fmt, req_id):
    """Deriv's own candles (history + live updates) for the higher time frame."""
    req = _build_request(symbol, fmt, req_id)
    req["style"]       = "candles"
    req["granularity"] = HTF_GRANULARITY_SECONDS
    req["count"]       = (min(5000, max(HTF_HISTORY_CANDLES, (int(time.time()) - _history_start_epoch()) // HTF_GRANULARITY_SECONDS + 2))
                          if LOAD_YESTERDAY else HTF_HISTORY_CANDLES)
    return req


def _build_ltf_candle_request(symbol, fmt, req_id):
    """Deriv's own candles (history + live updates) for the LOWER time frame."""
    req = _build_request(symbol, fmt, req_id)
    req["style"]       = "candles"
    req["granularity"] = LTF_SECONDS
    req["count"]       = (min(5000, max(LTF_HISTORY_CANDLES, (int(time.time()) - _history_start_epoch()) // LTF_SECONDS + 2))
                          if (LTF_LOAD_YESTERDAY or LOAD_YESTERDAY) else min(5000, LTF_HISTORY_CANDLES))
    return req


def _send_ltf_candle_sub(cn, symbol, fmt):
    rid = next(req_counter)
    req_map[rid] = symbol
    ltf_candle_req.add(rid)
    cn['ws'].send(json.dumps(_build_ltf_candle_request(symbol, fmt, rid)))
    return rid


def _send_candle_sub(cn, symbol, fmt):
    rid = next(req_counter)
    req_map[rid] = symbol
    candle_req.add(rid)
    cn['ws'].send(json.dumps(_build_candle_request(symbol, fmt, rid)))
    return rid


def _send_sub(cn, symbol, fmt):
    rid = next(req_counter)
    req_map[rid] = symbol
    cn['ws'].send(json.dumps(_build_request(symbol, fmt, rid)))
    return rid


# ------------------------------------------------------------
# OLDER HISTORY (start-up only): fetch extra batches of older ticks, join them, then build candles
# ------------------------------------------------------------

def _build_older_request(symbol, fmt, req_id, end_epoch):
    """Same request as the first one, but ending at `end_epoch`, a fixed size, and no live subscription."""
    req = _build_request(symbol, fmt, req_id)
    req["end"]   = int(end_epoch)
    req["count"] = OLDER_BATCH_TICKS
    req.pop("subscribe", None)
    return req


def _on_older_batch(cn, rid, h):
    """An older batch arrived: add its ticks to that symbol's collection."""
    with data_lock:
        sym = older_req.pop(rid, None)
        cn['older_pending'].discard(rid)
        hl = hist_load.get(sym) or backfill_load.get(sym)
        if hl is None:
            return                      # loading already finished (late answer): ignore
        added = 0
        if 'oldest' not in hl and hl['ticks']:
            hl['oldest'] = min(hl['ticks'])
        for e, pr in zip(h.get('times') or [], h.get('prices') or []):
            e = int(e)
            if e not in hl['ticks']:
                hl['ticks'][e] = float(pr)
                added += 1
                if e < hl.get('oldest', e + 1):
                    hl['oldest'] = e
        if added == 0:
            hl['exhausted'] = True      # nothing older available: stop asking for this symbol


def _older_batch_failed(cn, rid):
    with data_lock:
        older_req.pop(rid, None)
        cn['older_pending'].discard(rid)


def _finish_history(sym):
    """Build the candles from ALL collected ticks, then replay the live ticks that arrived meanwhile."""
    with data_lock:
        hl = hist_load.pop(sym, None)       # removed first, so replayed ticks are processed normally
        if hl is None:
            return
        ticks   = sorted(hl['ticks'].items())
        if ticks:
            backfill_load[sym] = {'ticks': {}, 'exhausted': hl['exhausted'], 'oldest': hl.get('oldest') or ticks[0][0]}
        print(f"[{get_ts()}] [{sym}] {len(ticks)} ticks joined -> {len(_ticks_to_candles(ticks, None, TICKS_PER_CANDLE_2))} {LTF_LABEL} candles")
        _ingest_history5(sym, ticks)
        for e, pr in hl['buf']:
            _ingest_tick(sym, e, pr)


def _prepend_history5(sym, bf):
    """Turn the older ticks collected in the background into candles and put them BEFORE the oldest candle of the 1-min chart."""
    if not bf['ticks']:
        return 0
    sd = symbol_data.get(sym)
    if not sd or not sd['closed5']:
        return 0
    boundary = sd['closed5'][0]['open_time']
    if LTF_SECONDS:
        # time candles: only whole clock buckets BEFORE the oldest candle; the oldest bucket may be cut by the batch, so it waits for the next batch
        older = sorted((e, p) for e, p in bf['ticks'].items() if e // LTF_SECONDS < boundary // LTF_SECONDS)
        if not older:
            return 0
        _first_b = older[0][0] // LTF_SECONDS
        _keep = [(e, p) for e, p in older if e // LTF_SECONDS == _first_b]
        _body = [(e, p) for e, p in older if e // LTF_SECONDS != _first_b]
        cs = _ticks_to_candles(_body, None, None) if _body else []
        r = None
    else:
        older = sorted((e, p) for e, p in bf['ticks'].items() if e < boundary)
        k = TICKS_PER_CANDLE_2
        r = len(older) % k                      # the oldest few ticks that do not fill a candle wait for the next batch
        cs = [c for c in _ticks_to_candles(older[r:], None, k) if c['n'] >= k] if older[r:] else []
    if not cs:
        return 0
    room = (sd['closed5'].maxlen or 10 ** 9) - len(sd['closed5'])
    cs = cs[-room:] if 0 < room < len(cs) else cs
    if room <= 0 or not cs:
        return 0
    cur = list(sd['closed5'])
    sd['closed5'].clear()                   # same deque object (the 1-min signal state shares it)
    sd['closed5'].extend(cs + cur)
    bf['ticks'] = dict(_keep) if LTF_SECONDS else dict(older[:r])
    return len(cs)


def _page_older(cn, my_conn, store, rounds, start_ep, max_seconds, tag, on_round=None):
    """Ask Deriv for older tick batches (each ends where the last one began) for this connection's symbols."""
    def alive():
        return running and cn['connected'] and cn['connects'] == my_conn
    syms    = cn['symbols']
    t_begin = time.time()
    for rnd in range(1, rounds + 1):
        with data_lock:
            cn['older_pending'].clear()
        sent = 0
        for s in syms:
            if not alive():
                return False
            with data_lock:
                hl = store.get(s)
                if not hl or hl['exhausted']:
                    continue
                if 'oldest' not in hl:
                    if not hl['ticks']:
                        continue
                    hl['oldest'] = min(hl['ticks'])
                oldest = hl['oldest']
                if oldest <= start_ep:
                    continue                    # this symbol already reaches the start of the period
                rid = next(req_counter)
                req_map[rid]   = s
                older_req[rid] = s
                cn['older_pending'].add(rid)
            cn['ws'].send(json.dumps(_build_older_request(s, cn['fmt'], rid, oldest - 1)))
            sent += 1
            time.sleep(OLDER_REQUEST_GAP)
        if sent == 0:
            break                               # every symbol reached the start of the period (or has no older ticks)
        t1 = time.time()
        while time.time() - t1 < OLDER_WAIT_SECONDS:
            if not alive():
                return False
            with data_lock:
                if not cn['older_pending']:
                    break
            time.sleep(0.2)
        if on_round:
            on_round(rnd)
        if rnd <= 3 or rnd % 5 == 0:
            with data_lock:
                done = sum(1 for x in syms if x in store and (store[x].get('oldest') or 1 << 62) <= start_ep)
            print(f"[{get_ts()}] [connection {cn['idx']}] Older tick history ({tag}), round {rnd}: asked {sent} symbols, "
                  f"{done}/{len(syms)} already reach {_fmt_t(_open_dt(start_ep))}")
        if time.time() - t_begin > max_seconds:
            print(f"[{get_ts()}] [connection {cn['idx']}] Older tick history ({tag}): time limit of {int(max_seconds)}s reached "
                  f"- using the ticks collected so far")
            break
    return alive()


def _load_older_history(cn, my_conn):
    """Phase 1 (quick): first answers + a few older batches, then the 1-min candles are built and the chart appears.
       Phase 2 (background): keep fetching older ticks and add them as candles to the LEFT of the chart."""
    def alive():
        return running and cn['connected'] and cn['connects'] == my_conn
    try:
        syms = cn['symbols']
        # wait (at most 20 s) for the first answers
        t0 = time.time()
        while time.time() - t0 < 20:
            if not alive():
                return
            with data_lock:
                missing = [s for s in syms if s not in hist_load]
            if not missing:
                break
            time.sleep(0.3)
        start_ep = _history_start_epoch() if LOAD_YESTERDAY else 0
        if not _page_older(cn, my_conn, hist_load, QUICK_START_BATCHES, start_ep, QUICK_START_MAX_SECONDS, "quick start"):
            return
        with data_lock:
            names = [x for x in cn['symbols'] if x in hist_load]
        for s in names:
            _finish_history(s)
        print(f"[{get_ts()}] [connection {cn['idx']}] History ready for {len(names)} symbols - the {LTF_LABEL} charts are up"
              + ("; older ticks keep loading in the background" if LOAD_YESTERDAY else ""))
        if cn['connects'] == my_conn:
            cn['hist_open'] = False

        def apply_backfill(rnd):
            if rnd % 5:
                return
            with data_lock:
                n = sum(_prepend_history5(x, backfill_load[x]) for x in syms if x in backfill_load)
            if n:
                print(f"[{get_ts()}] [connection {cn['idx']}] +{n} older {LTF_LABEL} candles added to the left of the charts")
        if LOAD_YESTERDAY and EXTRA_HISTORY_BATCHES > 0:
            _page_older(cn, my_conn, backfill_load, EXTRA_HISTORY_BATCHES, start_ep, TICK_HISTORY_MAX_SECONDS, "background", apply_backfill)
            with data_lock:
                n = sum(_prepend_history5(x, backfill_load[x]) for x in syms if x in backfill_load)
            print(f"[{get_ts()}] [connection {cn['idx']}] Background history finished (+{n} candles in the last step)")
    finally:
        if cn['connects'] == my_conn:
            cn['hist_open'] = False


def _subscribe_all(cn):
    """Runs in its own thread after the socket opens."""
    my_conn = cn['connects']
    try:
        syms = cn['symbols']
        if False:   # layout is fixed (fmt 1); the old probing caused the failures
            first = syms[0]
            for fmt in FORMAT_ORDER:
                cn['probe']['event'].clear(); cn['probe']['ok'] = False; cn['probe']['error'] = None
                cn['probe']['req_id'] = _send_sub(cn, first, fmt)
                print(f"[{get_ts()}] [connection {cn['idx']}] Trying candle request layout {fmt} on {first} ...")
                cn['probe']['event'].wait(10)
                if cn['probe']['ok']:
                    cn['fmt'] = fmt
                    print(f"[{get_ts()}] ✓ Candle request layout {fmt} accepted by Deriv: "
                          f"{json.dumps(_build_request(first, fmt, 0))}")
                    break
                print(f"[{get_ts()}] ✗ Layout {fmt} not accepted: {cn['probe']['error'] or 'no response in 10s'}")
            cn['probe']['req_id'] = None
            if cn['fmt'] is None:
                print(f"[{get_ts()}] ❌ None of the candle request layouts worked. Last error: "
                      f"{cn['last_error'] or 'none'}\n   Paste this line to Claude so the request can be fixed.")
                return
            syms = syms[1:]
        if not LTF_STREAM:
            for s in syms:
                if not running or not cn['connected']:
                    return
                _send_sub(cn, s, cn['fmt'])
                time.sleep(0.25)
        for s in cn['symbols']:
            if not running or not cn['connected']:
                return
            _send_candle_sub(cn, s, cn['fmt'])
            time.sleep(0.25)
            if LTF_STREAM:
                _send_ltf_candle_sub(cn, s, cn['fmt'])
                time.sleep(0.25)
        if LTF_STREAM:
            print(f"[{get_ts()}] [connection {cn['idx']}] Subscribed to Deriv {LTF_LABEL} and {HTF_LABEL} candles for {len(cn['symbols'])} symbols")
        else:
            print(f"[{get_ts()}] [connection {cn['idx']}] Subscribed to {LTF_LABEL} data and to Deriv {HTF_LABEL} candles for {len(cn['symbols'])} symbols")
        if EXTRA_HISTORY_BATCHES > 0 and not LTF_STREAM:
            print(f"[{get_ts()}] Fetching older history ({EXTRA_HISTORY_BATCHES} extra batches per symbol) - this takes about a minute ...")
            _load_older_history(cn, my_conn)
    except Exception as e:
        print(f"[{get_ts()}] Subscribe error: {type(e).__name__}: {e}")


def _keepalive(cn, conn_id):
    """Send Deriv's API-level ping on a schedule while this connection is the current one."""
    while running and cn['connected'] and cn['connects'] == conn_id:
        time.sleep(KEEPALIVE_SECONDS)
        if not (running and cn['connected'] and cn['connects'] == conn_id):
            break
        try:
            cn['ws'].send(json.dumps({"ping": 1, "req_id": next(req_counter)}))
        except Exception:
            break


def on_open(cn):
    cn['connected'] = True
    cn['connects'] += 1
    cn['last_msg']  = time.time()
    cn['opened_at'] = time.time()
    _update_conn_summary()
    threading.Thread(target=_keepalive, args=(cn, cn['connects']), daemon=True).start()
    own = set(cn['symbols'])
    for k, v in list(req_map.items()):
        if v in own:
            req_map.pop(k, None)
    for k, v in list(sub_map.items()):
        if v in own:
            sub_map.pop(k, None)
    with data_lock:
        for k, v in list(older_req.items()):
            if v in own:
                older_req.pop(k, None)
        cn['older_pending'].clear()
        for sym in own:
            hist_load.pop(sym, None)
        cn['hist_open'] = not LTF_STREAM
        for sym in own:
            sd = symbol_data.get(sym)
            if sd is not None:
                sd['forming'] = None      # history will be re-sent and fills any gap
                sd['forming5'] = None
            sd5 = symbol_data5.get(sym)
            if sd5 is not None:
                sd5['forming'] = None
    print(f"[{get_ts()}] [connection {cn['idx']}] Connected to Deriv public WebSocket ({len(own)} symbols)")
    threading.Thread(target=_subscribe_all, args=(cn,), daemon=True).start()


def on_error(cn, error):
    print(f"[{get_ts()}] [connection {cn['idx']}] WebSocket error: {error}")


def on_close(cn, code, msg):
    cn['connected'] = False
    _update_conn_summary()
    up = int(time.time() - cn['opened_at']) if cn['opened_at'] else 0
    print(f"[{get_ts()}] [connection {cn['idx']}] WebSocket closed: {code} {msg}  (connection had been up {up}s)")


def _msg_worker(cn):
    """Processes this connection's messages in order, away from the socket thread,
    so the socket can always answer Deriv's ping and never times out."""
    while True:
        m = cn['msgq'].get()
        try:
            on_message(cn, m)
        except Exception as e:
            print(f"[{get_ts()}] [connection {cn['idx']}] message error: {type(e).__name__}: {e}")


def _run_ws(cn, delay=0.0):
    if delay:
        time.sleep(delay)
    cn['msgq'] = queue.Queue()
    threading.Thread(target=_msg_worker, args=(cn,), daemon=True).start()
    while running:
        cn['ws'] = websocket.WebSocketApp(
            WS_URL,
            on_open=lambda w, cn=cn: on_open(cn),
            on_message=lambda w, m, cn=cn: cn['msgq'].put(m),
            on_error=lambda w, e, cn=cn: on_error(cn, e),
            on_close=lambda w, c, m, cn=cn: on_close(cn, c, m))
        cn['ws'].run_forever(ping_interval=30, ping_timeout=10)
        cn['connected'] = False
        _update_conn_summary()
        if not running:
            break
        print(f"[{get_ts()}] [connection {cn['idx']}] Reconnecting in 3s ...")
        time.sleep(3)


def _watchdog():
    """If a connection gets no data for 90s, drop it so it reconnects."""
    while running:
        time.sleep(15)
        for cn in connections:
            if cn['connected'] and cn['last_msg'] and time.time() - cn['last_msg'] > 90:
                print(f"[{get_ts()}] [connection {cn['idx']}] No data for 90s — reconnecting")
                try:
                    cn['ws'].close()
                except Exception:
                    pass


def _status_report():
    """Twice after start-up: lists every symbol that still has too few candles for the indicator, with the Deriv errors seen for it."""
    need = 130
    for delay in (100, 200):
        time.sleep(delay)
        if not running:
            return
        with data_lock:
            bad = [(sy, len(symbol_data[sy]['closed5']), len(symbol_data[sy]['closed'])) for sy in monitored_symbols()
                   if len(symbol_data[sy]['closed5']) < need or len(symbol_data[sy]['closed']) < need]
        total = len(monitored_symbols())
        if not bad:
            print(f"[{get_ts()}] ✓ STATUS: all {total} symbols have enough {HTF_LABEL} and {LTF_LABEL} candles")
            continue
        print(f"[{get_ts()}] ⚠ STATUS: {len(bad)} of {total} symbols do not have {need}+ candles yet "
              f"(paste this block to Claude if it stays like this):")
        for sy, n_t, n_h in bad:
            cn_ = next((c for c in connections if sy in c['symbols']), None)
            print(f"   {sy:12s} {LTF_LABEL} candles: {n_t:4d}   {HTF_LABEL} candles: {n_h:4d}   "
                  f"connection {cn_['idx'] if cn_ else '?'}   Deriv errors: {sym_errors.get(sy) or 'none'}")


def start_ws():
    syms = monitored_symbols()
    for s in syms:
        with data_lock:
            init_symbol(s)
    n = max(1, int(SYMBOLS_PER_CONNECTION))
    groups = [syms[i:i + n] for i in range(0, len(syms), n)]
    for i, g in enumerate(groups, 1):
        connections.append(_make_connection(i, g))
    print(f"[{get_ts()}] {len(syms)} symbols -> {len(connections)} Deriv connection(s) of up to {n} symbols "
          f"({2 * n} live subscriptions each)")
    for i, cn in enumerate(connections):
        threading.Thread(target=_run_ws, args=(cn, i * CONNECTION_START_GAP), daemon=True).start()
    threading.Thread(target=_watchdog, daemon=True).start()
    threading.Thread(target=_status_report, daemon=True).start()
    if LONG_RUN_GUARD:
        threading.Thread(target=_long_run_guard, daemon=True).start()
    threading.Thread(target=_diag_loop, daemon=True).start()
    if TRADING_ENABLED:
        threading.Thread(target=_trade_worker, daemon=True).start()
        threading.Thread(target=_trade_keeper, daemon=True).start()
        threading.Thread(target=_pending_watchdog, daemon=True).start()
        print(f"[{get_ts()}] TRADING ON - DEMO account - stake {BASE_STAKE}, x{TRADE_MULTIPLIER} after a loss, TP {TAKE_PROFIT}, SL {STOP_LOSS}, trail {'arm ' + str(TRAIL_ARM_AT) + ' / giveback ' + str(TRAIL_GIVEBACK) if TRAIL_ENABLED else 'off'}, {TRADES_PER_SIGNAL} trades per signal, max {MAX_OPEN_TRADES} open, "
              f"reset after {TRADE_MAX_LOSSES} losses, MULTUP/MULTDOWN with the per-symbol multiplier")


# ============================================================
# DASH DASHBOARD
# ============================================================

app = dash.Dash(__name__, external_stylesheets=[dbc.themes.DARKLY])

# Crosshair vertical line that runs through BOTH panes (price + indicator) of the chart under the mouse, like MT5.
# It is a thin overlay drawn by the browser on top of the chart, so it never touches the figure and survives the 1-second refresh.
CROSSHAIR_JS = """
(function () {
  var line = null;
  function ensureLine() {
    if (line) { return line; }
    line = document.createElement('div');
    line.style.cssText = 'position:fixed;width:0;border-left:1px dotted #9fb3c8;pointer-events:none;display:none;z-index:99999;';
    document.body.appendChild(line);
    return line;
  }
  function hide() { if (line) { line.style.display = 'none'; } }
  document.addEventListener('mousemove', function (ev) {
    var host = (ev.target && ev.target.closest) ? ev.target.closest('#main-chart') : null;
    if (!host) { hide(); return; }
    var gd = host.querySelector('.js-plotly-plot');
    if (!gd || !gd._fullLayout) { hide(); return; }
    var fl = gd._fullLayout, sz = fl._size, rect = gd.getBoundingClientRect();
    var px = ev.clientX - rect.left, hit = false;
    [fl.xaxis, fl.xaxis2].forEach(function (ax) {
      if (ax && ax.domain) {
        var x0 = sz.l + sz.w * ax.domain[0], x1 = sz.l + sz.w * ax.domain[1];
        if (px >= x0 && px <= x1) { hit = true; }
      }
    });
    if (!hit || !fl.yaxis || !fl.yaxis3) { hide(); return; }
    var yTop = sz.t + sz.h * (1 - fl.yaxis.domain[1]);
    var yBot = sz.t + sz.h * (1 - fl.yaxis3.domain[0]);
    var l = ensureLine();
    l.style.display = 'block';
    l.style.left   = ev.clientX + 'px';
    l.style.top    = (rect.top + yTop) + 'px';
    l.style.height = (yBot - yTop) + 'px';
  }, true);
  window.addEventListener('scroll', hide, true);
  console.log('[xero] crosshair overlay ready');
})();
"""
CROSSHAIR_THROUGH_PANES = True   # True = the crosshair's vertical line runs through the price pane AND the indicator pane. False = switch it off
if CROSSHAIR_THROUGH_PANES:
  app.index_string = """<!DOCTYPE html>
<html>
    <head>
        {%metas%}
        <title>{%title%}</title>
        {%favicon%}
        {%css%}
    </head>
    <body>
        {%app_entry%}
        <footer>
            {%config%}
            {%scripts%}
            {%renderer%}
        </footer>
        <script>""" + CROSSHAIR_JS + """</script>
    </body>
</html>"""

_sym_options = [{"label": f"{s['name']}  ({s['symbol']})", "value": s['symbol']} for s in TRADING_SYMBOLS]

app.layout = dbc.Container([
    dbc.Row(dbc.Col(html.H1(
        f"XERO AI SOFTWARE  ·  {HTF_LABEL.upper()} + {LTF_LABEL.upper()} SIGNAL MONITOR  ·  signals only (no trading)",
        className="text-center text-primary mb-1",
        style={"fontSize": "1.3rem", "letterSpacing": "2px"}))),
    dbc.Row(dbc.Col(html.H6(
        f"{HTF_LABEL} candles streamed by Deriv + {LTF_LABEL} candles {LTF_SOURCE}  |  MT5-exact lines (repainting included)  |  IntBB({BB_PERIOD},{BB_DEVIATION}) on {'SIGNAL' if BB_ON_SIGNAL else 'MAP'}  |  "
        f"ExtBB({EXT_BB_PERIOD},{EXT_BB_DEVIATION}) on price (1-min series only)  |  times = UTC{TIME_OFFSET_HOURS:+d}h",
        className="text-center text-secondary mb-2", style={"fontSize": "0.75rem"}))),
    dbc.Row(dbc.Col(html.H4(id='live-time', className="text-center text-warning mb-2"))),
    dbc.Row(dbc.Col(html.Div(id='status-bar', className="mb-2"))),
    dbc.Row(dbc.Col(html.Div(id='map-readout', className="mb-2"))),

    dbc.Row([
        dbc.Col([html.Label("Symbol:", className="text-white fw-bold"),
                 dcc.Dropdown(id='sym-dd', options=_sym_options,
                              value=monitored_symbols()[0], clearable=False,
                              style={"color": "#000"})], md=3),
        dbc.Col([html.Label("Why signals fired / exited / were IGNORED:", className="text-white fw-bold"),
                 html.Div([dbc.Button(f"⬇ {HTF_LABEL} diagnostic CSV", id='dl-btn', color='info', size='sm', className="me-2"),
                           dbc.Button(f"⬇ {LTF_LABEL} diagnostic CSV", id='dl-btn5', color='info', size='sm'),
                           dcc.Download(id='dl-csv'), dcc.Download(id='dl-csv5')])], md=3),
        dbc.Col([html.Label(f"{HTF_LABEL} candles to display:", className="text-white fw-bold"),
                 dcc.Slider(id='candle-window', min=20, max=300, step=10, value=100,
                            marks={20: '20', 100: '100', 200: '200', 300: '300'})], md=3),
        dbc.Col([html.Label(f"{LTF_LABEL} candles to display:", className="text-white fw-bold"),
                 dcc.Slider(id='candle-window-5', min=30, max=600, step=10, value=200,
                            marks={30: '30', 200: '200', 400: '400', 600: '600'})], md=3),
    ], className="mb-2"),

    dcc.Store(id='vlines', storage_type='local', data={}),      # vertical lines you placed, per symbol (kept in your browser)
    html.Div([dbc.Button("⏭ Jump to latest candle", id='jump-btn', color='warning', size='sm', className="me-3"),
              dcc.Checklist(id='vline-mode', options=[{'label': ' Vertical-line mode (click a candle)', 'value': 'on'}], value=[],
                            inline=True, className="text-white me-3", style={"display": "inline-block", "fontSize": "0.85rem"}),
              dbc.Button("↶ Undo line", id='vline-undo', color='secondary', size='sm', className="me-2"),
              dbc.Button("✖ Clear lines", id='vline-clear', color='secondary', size='sm', className="me-3"),
              html.Span("Drag = scroll back · wheel = zoom · double-click = reset zoom · the crosshair follows your mouse",
                        className="text-secondary", style={"fontSize": "0.8rem"})],
             className="mb-1"),
    dcc.Graph(id='main-chart', style={'height': '980px', 'width': '100%'},
              config={'responsive': True, 'scrollZoom': True, 'displaylogo': False}),

    dbc.Row([
        dbc.Col([html.H6("Signals for this symbol (newest first)", className="text-info mt-3"),
                 html.Div(id='signals-table')], md=7),
        dbc.Col([html.H6("Why setups fired or were rejected", className="text-info mt-3"),
                 html.Div(id='decisions-table')], md=5),
    ]),

    dcc.Interval(id='interval', interval=5000, n_intervals=0),   # 5 s: a chart build takes ~2.5-4 s, so 1 s piled up requests and kept the page on 'Updating...'
], fluid=True, className="bg-dark p-3")


def _draw_panel(fig, col, closed, forming, candle_win, tpc, events, show_legend, draw_ext=True):
    """
    Draws ONE tick-candle panel into column `col`: price + ExtBB on row 1, MAP / SIGNAL / IntBB on row 2.
    MAP, SIGNAL and the bands are calculated from THIS panel's own candles (MT5-exact, repainting included).
    Returns an info dict for the readout (empty if there are no candles yet).
    """
    if not closed:
        return {}
    bars     = closed + ([forming] if forming else [])
    closes   = [b['close'] for b in bars]
    mp, sg, up, dn = mt5_series(closes)
    n        = len(bars)
    n_closed = len(closed)
    times    = [_open_dt(b['open_time']) for b in bars]
    lo       = max(0, n_closed - candle_win)
    t0       = times[lo]
    idx_all  = range(lo, n)
    sl       = show_legend

    fig.add_trace(go.Candlestick(
        x=[times[i] for i in range(lo, n_closed)],
        open=[bars[i]['open'] for i in range(lo, n_closed)], high=[bars[i]['high'] for i in range(lo, n_closed)],
        low=[bars[i]['low'] for i in range(lo, n_closed)], close=[bars[i]['close'] for i in range(lo, n_closed)],
        name=f'{tpc} candles', showlegend=sl,
        increasing_line_color='#26a69a', decreasing_line_color='#ef5350'), row=1, col=col)
    if forming:
        fig.add_trace(go.Candlestick(
            x=[times[n_closed]], open=[forming['open']], high=[forming['high']], low=[forming['low']],
            close=[forming['close']], name=f'{tpc} bar 0 (forming)', showlegend=sl,
            increasing=dict(line=dict(color='#ffd54f', width=2), fillcolor='rgba(255,213,79,0.15)'),
            decreasing=dict(line=dict(color='#ffd54f', width=2), fillcolor='rgba(255,213,79,0.15)')),
            row=1, col=col)

    # external Bollinger on price — drawn on both panels
    ex_t, ex_u, ex_m, ex_d = [], [], [], []
    for i in (idx_all if draw_ext else []):
        if i >= EXT_BB_PERIOD - 1:
            u_, d_ = calc_bb(closes[i - EXT_BB_PERIOD + 1:i + 1], EXT_BB_PERIOD, EXT_BB_DEVIATION)
            ex_t.append(times[i]); ex_u.append(u_); ex_d.append(d_); ex_m.append((u_ + d_) / 2)
    if ex_t:
        nm = f'ExtBB({EXT_BB_PERIOD},{EXT_BB_DEVIATION})'
        fig.add_trace(go.Scatter(x=ex_t, y=ex_u, mode='lines', name=nm + ' upper', showlegend=sl,
            line=dict(color='#4caf50', width=1.2)), row=1, col=col)
        fig.add_trace(go.Scatter(x=ex_t, y=ex_m, mode='lines', name=nm + ' mid', showlegend=sl,
            line=dict(color='#4caf50', width=1, dash='dot')), row=1, col=col)
        fig.add_trace(go.Scatter(x=ex_t, y=ex_d, mode='lines', name=nm + ' lower', showlegend=sl,
            line=dict(color='#4caf50', width=1.2)), row=1, col=col)

    # signal markers (each panel shows the signals of its own series)
    if events:
        for kind, (sym_, colr, label) in {'BUY': ('triangle-up', '#00e676', 'BUY signal'),
                                          'SELL': ('triangle-down', '#ff5252', 'SELL signal')}.items():
            ev = [e for e in events if e['kind'] == kind and e['ts'] >= t0]
            if ev:
                fig.add_trace(go.Scatter(x=[e['ts'] for e in ev], y=[e['close'] for e in ev], mode='markers',
                    name=label, showlegend=sl, marker=dict(symbol=sym_, size=15, color=colr,
                                            line=dict(color='white', width=1))), row=1, col=col)
        for pref, nm, mk in (('EXIT', 'EXIT', dict(symbol='x', size=12, color='#ffffff')),
                             ('INVALID', 'invalid (cancelled)', dict(symbol='x-thin-open', size=16, color='#ff1744')),
                             ('IGNORED', 'ignored', dict(symbol='circle-open', size=11, color='#9e9e9e')),
                             ('REPAINTED', 'repainted away', dict(symbol='x', size=18, color='#ff9800')),
                             ('CONFIRMED', 'confirmed', dict(symbol='diamond-open', size=14, color='#00e5ff')),
                             ('DUAL', 'DUAL signal', dict(symbol='star', size=19, color='#ffd54f', line=dict(color='white', width=1)))):
            ev = [e for e in events if e['kind'].startswith(pref) and e['ts'] >= t0]
            if ev:
                fig.add_trace(go.Scatter(x=[e['ts'] for e in ev], y=[e['close'] for e in ev], mode='markers',
                    name=nm, showlegend=sl, marker=mk), row=1, col=col)

    def line(vals, nm, **kw):
        pts = [(times[i], vals[i]) for i in idx_all if vals[i] is not None]
        if pts:
            fig.add_trace(go.Scatter(x=[p[0] for p in pts], y=[p[1] for p in pts],
                                     mode='lines', name=nm, showlegend=sl, **kw), row=2, col=col)
    line(mp, 'MAP',    line=dict(color='#ffd700', width=2))
    line(sg, 'Signal', line=dict(color='#42a5f5', width=1.5, dash='dot'))
    bb_src = 'SIGNAL' if BB_ON_SIGNAL else 'MAP'
    line(up, f'IntBB↑({BB_PERIOD},{BB_DEVIATION}) on {bb_src}', line=dict(color='#26a69a', width=1, dash='dash'))
    line(dn, f'IntBB↓({BB_PERIOD},{BB_DEVIATION}) on {bb_src}', line=dict(color='#ef5350', width=1, dash='dash'))
    fig.add_hline(y=0, line=dict(color='rgba(255,255,255,0.15)', width=1, dash='dash'), row=2, col=col)

    # y axes: fit the visible candles (price) and the visible indicator lines (MAP row) with some air
    pv = [bars[i]['low'] for i in idx_all] + [bars[i]['high'] for i in idx_all] + ex_u + ex_d
    if pv:
        lo_p, hi_p = min(pv), max(pv)
        pad_p = (hi_p - lo_p) * 0.08 or 0.01
        fig.update_yaxes(range=[lo_p - pad_p, hi_p + pad_p], autorange=False, row=1, col=col)
    ind = [v[i] for v in (mp, sg, up, dn) for i in idx_all if v[i] is not None]
    if ind:
        lo_, hi_ = min(ind), max(ind)
        rng = (hi_ - lo_) or 1.0
        fig.update_yaxes(range=[lo_ - rng * 0.15, hi_ + rng * 0.15], autorange=False, row=2, col=col)

    # x axis: average candle spacing (tick candles are not equally long) + a little room on the right
    gap = (times[-1] - times[lo]) / max(1, n - 1 - lo)
    if gap.total_seconds() <= 0:
        gap = timedelta(seconds=10)
    shown = n_closed - lo
    pad = max(4, int(shown * 0.08))
    fig.update_xaxes(range=[times[lo] - gap, times[-1] + gap * pad], row=1, col=col)
    fig.update_xaxes(range=[times[lo] - gap, times[-1] + gap * pad], row=2, col=col)

    ext_last = (ex_u[-1], ex_d[-1]) if ex_t else (None, None)
    i1, i0 = n_closed - 1, (n_closed if forming else None)
    return {'bar1_time': times[i1], 'bar1': bars[i1], 'bar1_vals': (mp[i1], sg[i1], up[i1], dn[i1]),
            'bar0_time': times[i0] if i0 is not None else None,
            'bar0': forming, 'bar0_vals': (mp[i0], sg[i0]) if i0 is not None else None,
            'ext': ext_last, 'tpc': tpc}


def _vlines_next(trig, click, mode, store, sym):
    """New vertical-line store after a click / Undo / Clear. Returns None when nothing changes."""
    store = dict(store or {})
    lines = list(store.get(sym, []))
    if trig.startswith('vline-clear'):
        lines = []
    elif trig.startswith('vline-undo'):
        lines = lines[:-1]
    elif trig.startswith('main-chart') and mode and 'on' in mode and click and click.get('points'):
        x = click['points'][0].get('x')
        if x is None:
            return None
        x = str(x)[:19]                                   # 'YYYY-MM-DD HH:MM:SS' = the candle you clicked
        if x in lines:
            return None
        lines.append(x)
    else:
        return None
    store[sym] = lines
    return store


def _vline_shapes(vlines):
    """A vertical line through the price pane and the indicator pane of BOTH charts, like MT5's vertical line object."""
    out = []
    for x in vlines or []:
        for idx in (1, 2, 3, 4):                          # the 4 panes of the 2 x 2 grid: x, x2, x3, x4
            sfx = '' if idx == 1 else str(idx)
            out.append(dict(type='line', xref=f'x{sfx}', yref=f'y{sfx} domain', x0=x, x1=x, y0=0, y1=1,
                            line=dict(color='#ffd54f', width=1.2, dash='dash'), layer='above'))
    return out


def _build_chart(sel_sym, candle_win, candle_win5, jumps=0, vlines=()):
    """
    Returns (figure, info15, info5).
    Left half  = 1-min candles + their own MAP/SIGNAL/IntBB.
    Right half = 5-tick candles  + their own MAP/SIGNAL/IntBB (calculated from the 5-tick closes).
    """
    from plotly.subplots import make_subplots
    view_win, view_win5 = candle_win, candle_win5            # candles VISIBLE at first (the sliders)
    candle_win  = max(candle_win,  CHART_DRAWN_CANDLES)       # candles DRAWN, so you can scroll back
    candle_win5 = max(candle_win5, CHART_DRAWN_CANDLES_2)
    with data_lock:
        sd       = symbol_data.get(sel_sym)
        closed   = list(sd['closed'])[-(candle_win + _tail_len()):] if sd else []
        forming  = dict(sd['forming']) if sd and sd['forming'] else None
        closed5  = list(sd['closed5'])[-(candle_win5 + _tail_len()):] if sd else []
        forming5 = dict(sd['forming5']) if sd and sd['forming5'] else None
        events   = list(dashboard_data['signals'].get(sel_sym, []))
        events5  = list(dashboard_data['signals'].get(sel_sym + T5, []))

    fig = make_subplots(rows=2, cols=2, shared_xaxes=True,
                        column_widths=[0.5, 0.5], row_heights=[0.62, 0.38],
                        horizontal_spacing=0.035, vertical_spacing=0.05)
    info  = _draw_panel(fig, 1, closed,  forming,  candle_win,  HTF_LABEL,   events, True,  draw_ext=False)
    info5 = _draw_panel(fig, 2, closed5, forming5, candle_win5, f"{LTF_LABEL}", events5, False, draw_ext=True)
    try:
        marks5 = list(dashboard_data.get('ltf_marks', {}).get(sel_sym + T5, []))
        if marks5:
            fig.add_trace(go.Scatter(x=[m['ts'] for m in marks5], y=[m['close'] for m in marks5], mode='markers',
                name='DUAL signal', showlegend=True,
                marker=dict(symbol='asterisk', size=26, color='#00ffff', line=dict(color='#00ffff', width=3))),
                row=1, col=2)
    except Exception as e_mk:
        print(f"[{get_ts()}] chart: DUAL marker error: {type(e_mk).__name__}: {e_mk}")

    if not info and not info5:
        fig.add_annotation(text="Waiting for candles from Deriv ...", xref="paper", yref="paper",
                           x=0.5, y=0.5, showarrow=False, font=dict(size=14, color="orange"))
    for x_, txt, colr in ((0.24, f"{HTF_LABEL.upper()} CANDLES", "#42a5f5"),
                          (0.76, f"{LTF_LABEL.upper()} CANDLES", "#80deea")):
        fig.add_annotation(text=f"<b>{txt}</b>", xref="paper", yref="paper", x=x_, y=1.035,
                           showarrow=False, font=dict(size=13, color=colr), xanchor="center", yanchor="bottom")

    fig.update_layout(template='plotly_dark', hovermode='x unified', height=980,
                      margin=dict(l=55, r=20, t=45, b=85), plot_bgcolor='#0d1117', paper_bgcolor='#080c10',
                      showlegend=True,
                      legend=dict(orientation='h', y=-0.07, x=0.5, xanchor='center', font=dict(size=10)),
                      dragmode='pan',
                      uirevision=f"{sel_sym}-{view_win}-{view_win5}-{jumps}")   # your scroll/zoom is kept until you move a slider, change symbol or press Jump
    fig.update_xaxes(gridcolor='#161e28', rangeslider_visible=False)
    # initial view = the last N candles (+ a little room on the right), exactly what the sliders ask for
    for col_, cl_, fm_, vw_ in ((1, closed, forming, view_win), (2, closed5, forming5, view_win5)):
        if cl_:
            x0 = _open_dt(cl_[max(0, len(cl_) - vw_)]['open_time'])
            x1 = _open_dt((fm_ or cl_[-1])['open_time'])
            x1 = x1 + max((x1 - x0) * 0.04, timedelta(seconds=2))
            for row_ in (1, 2):
                fig.update_xaxes(range=[x0.strftime('%Y-%m-%d %H:%M:%S'), x1.strftime('%Y-%m-%d %H:%M:%S')],
                                 row=row_, col=col_)
    fig.update_yaxes(gridcolor='#161e28')
    # crosshair like MT5: a dotted line across the pane that follows the mouse, vertical and horizontal
    spike = dict(showspikes=True, spikemode='across', spikesnap='cursor', spikethickness=1, spikedash='dot', spikecolor='#9fb3c8')
    fig.update_xaxes(**spike)
    fig.update_yaxes(**spike)
    for sh in _vline_shapes(vlines):
        fig.add_shape(**sh)
    return fig, info, info5


def _table(header, body_rows):
    return dbc.Table([html.Thead(html.Tr([html.Th(h) for h in header])), html.Tbody(body_rows)],
                     bordered=True, color="dark", hover=True, size='sm', className="table-dark",
                     style={"fontSize": "0.75rem"})


def _diag_csv_text(key):
    """The signal diagnostic of one series (key = symbol, or symbol + T5), built from memory so it is never locked."""
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(DIAG_COLS)
    with csv_lock:
        for r in diag_rows.get(key, []):
            w.writerow(r)
    return "\ufeff" + buf.getvalue()


@app.callback(Output('vlines', 'data'),
              [Input('main-chart', 'clickData'), Input('vline-clear', 'n_clicks'), Input('vline-undo', 'n_clicks')],
              [State('vline-mode', 'value'), State('vlines', 'data'), State('sym-dd', 'value')])
def edit_vlines(click, n_clear, n_undo, mode, store, sym):
    ctx  = dash.callback_context
    trig = ctx.triggered[0]['prop_id'] if ctx.triggered else ''
    new  = _vlines_next(trig, click, mode, store, sym)
    if new is None:
        raise PreventUpdate
    return new


@app.callback(Output('dl-csv', 'data'), Input('dl-btn', 'n_clicks'),
              State('sym-dd', 'value'), prevent_initial_call=True)
def download_diag(n_clicks, sel_sym):
    """1-min series: signals, exits, IGNORED and rejected setups."""
    return dcc.send_string(_diag_csv_text(sel_sym), f"{sel_sym}_signal_diagnostic.csv")


@app.callback(Output('dl-csv5', 'data'), Input('dl-btn5', 'n_clicks'),
              State('sym-dd', 'value'), prevent_initial_call=True)
def download_diag5(n_clicks, sel_sym):
    """5-tick series: signals, exits, IGNORED and rejected setups."""
    return dcc.send_string(_diag_csv_text(sel_sym + T5), f"{sel_sym}{T5}_signal_diagnostic.csv")


@app.callback(
    [Output('live-time', 'children'), Output('status-bar', 'children'), Output('map-readout', 'children'),
     Output('main-chart', 'figure'), Output('signals-table', 'children'), Output('decisions-table', 'children')],
    [Input('interval', 'n_intervals'), Input('sym-dd', 'value'), Input('candle-window', 'value'),
     Input('candle-window-5', 'value'), Input('jump-btn', 'n_clicks'), Input('vlines', 'data')])
def refresh(n, sel_sym, cw, cw5, jumps, vl):
    _t_start = time.time()
    with data_lock:
        sd      = symbol_data.get(sel_sym)
        events  = sorted(list(dashboard_data['signals'].get(sel_sym, []))[:60]
                         + list(dashboard_data['signals'].get(sel_sym + T5, []))[:60],
                         key=lambda e: e['ts'], reverse=True)[:80]
        decs    = sorted(list(dashboard_data['sym_decisions'].get(sel_sym, []))[:40]
                         + [dict(e, direction=e['direction'] + f" ({LTF_SHORT})")
                            for e in list(dashboard_data['sym_decisions'].get(sel_sym + T5, []))[:40]],
                         key=lambda e: e['ts'], reverse=True)[:60]
        sd5     = symbol_data5.get(sel_sym)
        n_ready = sum(1 for s in symbol_data.values() if not s['tf']['warming_up'])
        n_syms  = len(symbol_data)
        live    = sum(s['live_candles'] for s in symbol_data.values())
    tf = sd['tf'] if sd else {}

    status = html.Div([
        html.Span("● CONNECTED" if conn['connected'] else "● DISCONNECTED",
                  className=("text-success" if conn['connected'] else "text-danger") + " fw-bold me-4"),
        html.Span(f"Request layout: {conn['fmt'] if conn['fmt'] is not None else 'negotiating'}  ·  Connections: {sum(1 for c_ in connections if c_['connected'])}/{len(connections)}", className="text-secondary me-4"),
        html.Span(f"Symbols ready: {n_ready}/{n_syms}", className="text-info me-4"),
        html.Span(f"Live candles closed: {live}", className="text-info me-4"),
        html.Span(f"Last data: {int(time.time() - conn['last_msg'])}s ago" if conn['last_msg'] else "No data yet",
                  className="text-secondary me-4"),
        html.Span(f"Last error: {conn['last_error']}" if conn['last_error'] else "", className="text-danger"),
    ], className="d-flex flex-wrap p-2", style={"backgroundColor": "#0a0f16", "border": "1px solid #1e2d3d",
                                                 "borderRadius": "4px", "fontSize": "0.8rem"})

    _t_chart0 = time.time()
    fig, info, info5 = _build_chart(sel_sym, cw, cw5, jumps or 0, (vl or {}).get(sel_sym, []))
    _t_chart = time.time() - _t_chart0

    def f5(x):
        return "—" if x is None else f"{x:.5f}"
    if info:
        b1, b0 = info['bar1'], info['bar0']
        m1, s1, u1, d1 = info['bar1_vals']
        lines = [html.Div(f"Bar 1 (last closed, {_fmt_t(info['bar1_time'])})   "
                          f"O {b1['open']}  H {b1['high']}  L {b1['low']}  C {b1['close']}   |   "
                          f"MAP {f5(m1)}   SIGNAL {f5(s1)}   IntBB↑ {f5(u1)}   IntBB↓ {f5(d1)}", className="text-warning")]
        if b0:
            m0, s0 = info['bar0_vals']
            lines.append(html.Div(f"Bar 0 (forming, {_fmt_t(info['bar0_time'])})   "
                                  f"O {b0['open']}  H {b0['high']}  L {b0['low']}  C {b0['close']}   |   "
                                  f"MAP {f5(m0)}   SIGNAL {f5(s0)}   (changes with every tick, as in MT5)",
                                  style={"color": "#ffd54f"}))
        mid = (f"ExtBB↑ {tf.get('last_ext_up'):.5f}  ExtBB↓ {tf.get('last_ext_dn'):.5f}"
               if tf.get('last_ext_up') is not None
               else "no external BB on this series (or not ready yet)")
        lines.append(html.Div(mid, style={"color": "#4caf50"}))
    else:
        lines = [html.Div("no data yet", className="text-secondary")]
    if info5:
        b1, b0 = info5['bar1'], info5['bar0']
        m1, s1, u1, d1 = info5['bar1_vals']
        t5 = info5['tpc']
        lines.append(html.Div(f"[{t5}] Bar 1 ({_fmt_t(info5['bar1_time'])})   "
                              f"O {b1['open']}  H {b1['high']}  L {b1['low']}  C {b1['close']}   |   "
                              f"MAP {f5(m1)}   SIGNAL {f5(s1)}   IntBB↑ {f5(u1)}   IntBB↓ {f5(d1)}",
                              style={"color": "#80deea"}))
        if b0:
            m0, s0 = info5['bar0_vals']
            lines.append(html.Div(f"[{t5}] Bar 0 (forming)   C {b0['close']}   |   MAP {f5(m0)}   SIGNAL {f5(s0)}",
                                  style={"color": "#b2ebf2"}))
    state = (f"Active: {sd['active'] or 'none'}   Last signal: {sd['last_dir'] or 'none'}   "
             f"Excursion: {tf.get('excursion_state') or 'none'}   "
             f"Bands on: {'SIGNAL' if BB_ON_SIGNAL else 'MAP'}") if sd else ""
    lines.append(html.Div(state, className="text-info"))
    if sd5:
        tf5s = sd5['tf']
        lines.append(html.Div(f"[{LTF_LABEL}] Active: {sd5['active'] or 'none'}   Last signal: {sd5['last_dir'] or 'none'}   "
                              f"Excursion: {tf5s.get('excursion_state') or 'none'}", style={"color": "#80deea"}))
    readout = html.Div(lines, className="p-2", style={"backgroundColor": "#0a0f16", "border": "1px solid #1e2d3d",
                                                      "borderRadius": "4px", "fontSize": "0.8rem"})

    kind_cls = {'BUY': 'text-success', 'SELL': 'text-danger', 'DUAL BUY': 'text-warning fw-bold', 'DUAL SELL': 'text-warning fw-bold'}
    sig_rows = [html.Tr([
        html.Td(_fmt_t(e['ts'])),
        html.Td(e['kind'], className=kind_cls.get(e['kind'], 'text-secondary' if e['kind'].startswith('IGN') else 'text-white')),
        html.Td(f"{e['close']}"), html.Td(f"{e['map']:.4f}" if e['map'] is not None else ""),
        html.Td(f"{e['sig']:.4f}" if e['sig'] is not None else ""),
        html.Td("HIST" if e['historical'] else "LIVE", className="text-secondary"),
        html.Td((f"[{LTF_LABEL}] " if e['symbol'].endswith(T5) else f"[{HTF_LABEL}] ") + e['note'],
                className="text-secondary"),
    ]) for e in events] or [html.Tr([html.Td("No signals yet", colSpan=7, className="text-secondary")])]
    dec_rows = [html.Tr([
        html.Td(e['time']), html.Td(e['direction'], className=kind_cls.get(e['direction'], '')),
        html.Td(e['decision'], className="text-success" if e['decision'] == 'FIRE' else "text-warning"),
        html.Td(e['detail'], className="text-secondary"),
    ]) for e in decs] or [html.Tr([html.Td("Nothing yet", colSpan=4, className="text-secondary")])]

    _t_all = time.time() - _t_start
    if SLOW_REFRESH_LOG and _t_all > SLOW_REFRESH_SECONDS and time.time() - _slow_log['last'] > 10:
        _slow_log['last'] = time.time()
        print(f"[{get_ts()}] ⏱ dashboard refresh for {sel_sym} took {_t_all:.2f}s (building the chart {_t_chart:.2f}s, "
              f"symbols ready {n_ready}/{n_syms}) - send this line to Claude if switching symbols feels slow")
    return (datetime.now().strftime("%Y-%m-%d %H:%M:%S"), status, readout,
            fig,
            _table(["Candle", "Event", "Close", "MAP", "SIGNAL", "", "Note"], sig_rows),
            _table(["Candle", "Dir", "Result", "Detail"], dec_rows))


# ============================================================
# LONG-RUN GUARD  (keeps the trading conditions stable for 72 hours and beyond)
# ============================================================
# Everything here is SAFE: it never changes a signal decision. It only
#   1. trims memory that would otherwise grow forever (old duplicate-protection keys, old dual signals,
#      old diagnostic rows, old error texts) - the CSV files on disk keep the full history;
#   2. checks that the Deriv connections are still receiving data and reports it;
#   3. prints a heartbeat line every hour so you can see the program is healthy;
#   4. catches its own errors, so a problem in the guard can never stop the monitor.

_guard_stats = {'started': None, 'last_heartbeat': 0.0, 'trimmed_total': 0, 'errors': 0}


def _trim_set(st, key):
    """Keep only the newest LONG_RUN_MAX_SET_SIZE entries of a set (entries are times / tuples that start with a time)."""
    items = st.get(key)
    if not items or len(items) <= LONG_RUN_MAX_SET_SIZE:
        return 0
    try:
        keep = set(sorted(items)[-LONG_RUN_MAX_SET_SIZE:])
    except TypeError:
        return 0                     # unsortable entries: leave them alone rather than risk a duplicate signal
    removed = len(items) - len(keep)
    st[key] = keep
    return removed


def _trim_dual_memory():
    """Drop dual signals and higher-time-frame intervals that ended more than LONG_RUN_KEEP_DAYS ago (memory only)."""
    removed = 0
    cutoff = datetime.now() - timedelta(days=LONG_RUN_KEEP_DAYS)
    with dual_lock:
        for base, ivs in dual_intervals.items():
            keep = []
            for i in ivs:
                if i['end'] is None or i['end'] >= cutoff:
                    keep.append(i)
                else:
                    removed += 1
            dual_intervals[base] = keep
        before = len(dual_list)
        dual_list[:] = [d for d in dual_list
                        if d.get('exit_time') is None or d['exit_time'] >= cutoff]
        removed += before - len(dual_list)
    return removed


def _trim_diag_and_errors():
    removed = 0
    for sym, rows in list(diag_rows.items()):
        if len(rows) > LONG_RUN_MAX_DIAG_ROWS:
            removed += len(rows) - LONG_RUN_MAX_DIAG_ROWS
            del rows[:len(rows) - LONG_RUN_MAX_DIAG_ROWS]
    for sym, errs in list(sym_errors.items()):
        if len(errs) > LONG_RUN_MAX_ERRORS:
            removed += len(errs) - LONG_RUN_MAX_ERRORS
            del errs[:len(errs) - LONG_RUN_MAX_ERRORS]
    return removed


def _feed_health():
    """Returns (connected connections, total connections, seconds since the newest message on any connection)."""
    now = time.time()
    up = sum(1 for cn in connections if cn.get('connected'))
    ages = [now - cn['last_msg'] for cn in connections if cn.get('last_msg')]
    return up, len(connections), (min(ages) if ages else None)


def _memory_mb():
    try:
        import resource
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0   # peak resident size (Linux: KB)
    except Exception:
        return None


def _long_run_pass():
    removed = 0
    with data_lock:
        for st in list(symbol_data.values()) + list(symbol_data5.values()):
            for key in ('fired_keys', 'live_fired', 'live_times', 'late_logged'):
                removed += _trim_set(st, key)
    removed += _trim_dual_memory()
    removed += _trim_diag_and_errors()
    _guard_stats['trimmed_total'] += removed
    return removed


def _heartbeat(force=False):
    now = time.time()
    if not force and now - _guard_stats['last_heartbeat'] < LONG_RUN_HEARTBEAT_EVERY:
        return
    _guard_stats['last_heartbeat'] = now
    up, total, age = _feed_health()
    mem = _memory_mb()
    uptime_h = (now - _guard_stats['started']) / 3600 if _guard_stats['started'] else 0
    warn = ""
    if total and up < total:
        warn = f"  ⚠ {total - up} connection(s) down (reconnecting automatically)"
    print(f"[{get_ts()}] ♥ HEARTBEAT  uptime {uptime_h:.1f} h  feed {up}/{total} connections up"
          f"  last message {('%.0f s ago' % age) if age is not None else 'none yet'}"
          f"  memory peak {('%.0f MB' % mem) if mem else 'n/a'}"
          f"  trimmed {_guard_stats['trimmed_total']} old items so far{warn}")


def _logic_audit():
    """Runs inside the long-run guard. READ-ONLY checks that the live strategy state still obeys the
    trading rules; warns loudly on drift so you can restart before it trades wrong. It NEVER changes a
    decision and NEVER places or closes a trade.

    Checks, per symbol:
      1. 5-min candle continuity - a reconnect gap desynchronises every state machine (the MAP / SIGNAL
         lines are then computed across a hole in time as if the candles were consecutive);
      2. the hard direction gate (_htf_gate) agrees with the open 5-min interval in dual_intervals;
      3. an active 1-min signal has an open DUAL entry, and an open DUAL entry has an active 1-min signal;
      4. the repaint-confirmation queue is not growing forever.
    """
    issues = 0
    for base in monitored_symbols():
        sd  = symbol_data.get(base)
        sd5 = symbol_data5.get(base)
        if sd and len(sd['closed']) >= 2:
            recent = list(sd['closed'])[-201:]
            gaps = sum(1 for a, b in zip(recent, recent[1:])
                       if b['open_time'] - a['open_time'] != HTF_GRANULARITY_SECONDS)
            if gaps:
                issues += 1
                print(f"[{get_ts()}] ⚠ AUDIT [{base}]: {gaps} non-contiguous 5-min candle(s) in the last 200 - "
                      f"strategy state may be desynchronised after a reconnect gap. Restart recommended.")
        with dual_lock:
            gate = _htf_gate.get(base) or {}
            ivs  = dual_intervals.get(base, [])
            live = next((i for i in reversed(ivs) if i['end'] is None), None)
        if gate.get('dir') != (live or {}).get('dir'):
            issues += 1
            print(f"[{get_ts()}] ⚠ AUDIT [{base}]: direction gate ({gate.get('dir')}) disagrees with the open "
                  f"5-min interval ({(live or {}).get('dir')}) - 1-min entries may fire against a dead direction.")
        open_duals = [d for d in dual_list if d['base'] == base and d['exit_time'] is None]
        if sd5 and sd5['active'] and not open_duals:
            issues += 1
            print(f"[{get_ts()}] ⚠ AUDIT [{base}]: 1-min signal {sd5['active']} is active but no open DUAL entry exists.")
        if open_duals and (not sd5 or not sd5['active']):
            issues += 1
            print(f"[{get_ts()}] ⚠ AUDIT [{base}]: {len(open_duals)} DUAL entr(y/ies) open but the 1-min series has no active signal.")
        if sd and len(sd['pending_check']) > 200:
            issues += 1
            print(f"[{get_ts()}] ⚠ AUDIT [{base}]: {len(sd['pending_check'])} unresolved repaint checks - "
                  f"the confirm / repaint step may have stalled.")
    return issues


def _long_run_guard():
    """Background thread. Runs for as long as the program runs. Never raises."""
    _guard_stats['started'] = time.time()
    while running:
        time.sleep(LONG_RUN_CHECK_SECONDS)
        if not running:
            return
        try:
            _long_run_pass()
            _logic_audit()
            _heartbeat()
        except Exception as e:
            _guard_stats['errors'] += 1
            print(f"[{get_ts()}] ⚠ long-run guard error ({type(e).__name__}: {e}) - monitoring continues")


# ============================================================
# AUTOMATIC TRADING - Deriv Options DEMO account only
# ============================================================
# A confirmed signal on a symbol places a trade on that symbol:
#   BUY  -> MULTUP,  SELL -> MULTDOWN  (multiplier contracts, closed by take profit / stop loss).
# Martingale (per symbol): start at BASE_STAKE. After a LOSS the next stake is x TRADE_MULTIPLIER.
# After a WIN it goes back to the base stake. After TRADE_MAX_LOSSES losses in a row it goes back to the base stake.
# Every confirmed signal opens TRADES_PER_SIGNAL identical trades (one 'batch') on that symbol. A new signal on the same symbol
# waits until the whole previous batch has closed. The martingale moves ONCE per batch (batch total profit > 0 = win).
# Every trade is written to TRADES_CSV.
import queue

def _load_dotenv(path=".env"):
    """Read KEY=VALUE lines from a .env file next to this script into os.environ
    (only for keys that are not already set for real)."""
    try:
        if not os.path.exists(path):
            return
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                if line.startswith("export "):
                    line = line[7:].strip()
                k, _, v = line.partition("=")
                k, v = k.strip(), v.strip().strip('"').strip("'")
                if k and v and k not in os.environ:
                    os.environ[k] = v
        print(f"[{get_ts()}] Loaded settings from {os.path.abspath(path)}")
    except Exception as e:
        print(f"[{get_ts()}] Could not read {path}: {e}")


_load_dotenv()   # <-- put DERIV_APP_ID / DERIV_PAT / DERIV_ACCOUNT_ID in a .env file OR in the environment


def _env(*names):
    for n in names:
        v = os.environ.get(n, "").strip()
        if v:
            return v
    return ""


TRADING_ENABLED       = True
DERIV_APP_ID          = _env("DERIV_APP_ID", "DERIV_APPID", "APP_ID")
DERIV_DEMO_TOKEN      = _env("DERIV_PAT", "DERIV_TOKEN", "DERIV_API_TOKEN", "DERIV_DEMO_TOKEN")  # DEMO Personal Access Token (trade scope)
DERIV_DEMO_ACCOUNT_ID = _env("DERIV_ACCOUNT_ID", "DERIV_DEMO_ACCOUNT_ID")   # optional: empty = find the DEMO account automatically
BASE_STAKE            = 2
TAKE_PROFIT           = 1         # close the trade early when it is up this much
STOP_LOSS             = 2         # close the trade early when it is down this much
TRAIL_ENABLED         = True      # trailing stop: lock in profit if the trade rises then falls back before reaching take profit
TRAIL_ARM_AT          = 0.60      # the trailing stop switches on once the trade has been up this much at some point
TRAIL_GIVEBACK        = 0.15      # once armed, close if profit falls this far below the highest profit reached
MAX_OPEN_TRADES       = 10        # at most this many trades open at the same time, across all symbols (counts every trade, not every symbol)
TRADES_PER_SIGNAL     = 1         # every confirmed signal opens only this many trades (1 = a single trade per signal; same stake, TP, SL and trailing stop)
TRADE_MULTIPLIER      = 2         # martingale factor: the stake is multiplied by this after a LOSS (not the contract multiplier below)
TRADE_MAX_LOSSES      = 5
MAX_STAKE             = 7       # the martingale stake never goes above this (ladder: 2, 4, then 7 = the cap)
SYMBOL_MULTIPLIER    = {                            # multiplier used for each symbol (MULTUP / MULTDOWN). A symbol NOT listed here places NO trade.
    "R_10":    400,
    "R_25":    160,
    "R_50":    80,
    "R_75":    50,
    "R_100":   40,
    "1HZ10V":  400,
    "1HZ15V":  300,
    "1HZ25V":  160,
    "1HZ30V":  140,
    "1HZ50V":  80,
    "1HZ75V":  50,
    "1HZ90V":  45,
    "1HZ100V": 40,
    "JD10":    100,
    "JD25":    50,
    "JD50":    20,
    "JD75":    15,
    "JD100":   10,
    "stpRNG":  750,
    "stpRNG2": 400,
    "stpRNG3": 300,
    "stpRNG4": 200,
    "stpRNG5": 100,
}
TRADE_CURRENCY        = "USD"
TRADE_SYMBOL_MAP      = {}                           # optional rename, e.g. {"1HZ10V": "R_10"}
TRADES_CSV            = "trades_log.csv"

if TRADING_ENABLED and (not DERIV_DEMO_TOKEN or not DERIV_APP_ID):
    TRADING_ENABLED = False
    print("⚠⚠ AUTO-TRADING IS OFF — DERIV_APP_ID and/or DERIV_PAT not found anywhere (environment or .env).")
    print("    Add them to a file named .env next to this script:")
    print("        DERIV_APP_ID=your_new_api_app_id")
    print("        DERIV_PAT=your_demo_personal_access_token_with_trade_scope")
    print("    (also accepted: DERIV_TOKEN / DERIV_API_TOKEN, DERIV_ACCOUNT_ID)")
else:
    print(f"✓ AUTO-TRADING ARMED — Deriv DEMO, app ID {DERIV_APP_ID}, token found, "
          f"account {DERIV_DEMO_ACCOUNT_ID or 'auto-detect'}")

try:
    import trade_sync          # trades -> "Recent Trade History" on the website (reporting only)
except Exception as _e:
    trade_sync = None
    print(f"[trades] trade_sync not loaded: {_e}")

# ---- trading engine: safety settings ----
PENDING_TIMEOUT_SECONDS = 30     # a buy with no reply after this long is checked on the portfolio, then its symbol is released
TIMED_OUT_HOLD_SECONDS  = 60     # a timed-out buy keeps its symbol blocked this long (a slow reply must not cause a second order)
SIGNAL_EXPIRE_SECONDS   = 300    # a queued entry keeps retrying for this long before it is given up (5 minutes)
TRADE_PING_SECONDS      = 30     # application ping on the trading socket (Deriv asks for one every 30-60 s)
TRADE_IDLE_SECONDS      = 90     # no message from the trading socket for this long = dead, reconnect
CLOSE_ON_EXIT           = False  # False: EXIT / INVALID are logged and the open trade keeps its take profit / stop loss.
                                 # True : an EXIT closes the open trade on that symbol at market.

_trade_queue        = queue.Queue()
_trade_lock         = threading.Lock()      # guards sending on the trading socket and the request counter
_trade_connect_lock = threading.Lock()
_trade_state        = {}                    # symbol -> {'losses': int}   (martingale streak)
_trade_pending      = {}                    # req_id -> (sym, direction, stake, base, tries, born)  buy sent, no reply yet
_pending_t          = {}                    # req_id -> time the buy was sent
_timed_out          = {}                    # req_id -> ((sym, direction, stake, base, tries, born), time it timed out)
_contract_sym       = {}                    # contract_id -> symbol (open contracts)
_contract_info      = {}                    # contract_id -> {'direction', 'stake', 'mult'}
_close_why          = {}                    # contract_id -> why the script closed it
_closing            = set()                 # contract_ids we already asked Deriv to sell
_peak_pl            = {}                    # contract_id -> highest running profit seen (for the trailing stop)
_trade_conn         = {'ws': None, 'ok': False, 'req': 0, 'last_msg': 0.0, 'retry_at': 0.0}
_waiting            = []                    # entries waiting to be placed: [base, direction, tries, last_reason, born]
_waiting_lock       = threading.Lock()
_batch              = {}                    # symbol -> {'born', 'stake', 'placed', 'closed', 'profit'}  the batch currently being traded
_batch_lock         = threading.Lock()


def _is_trade_symbol(sym):
    return sym in SYMBOL_MULTIPLIER


def _tstate(sym):
    return _trade_state.setdefault(sym, {'losses': 0})


def _next_stake(sym):
    return round(min(MAX_STAKE, BASE_STAKE * (TRADE_MULTIPLIER ** _tstate(sym)['losses'])), 2)


def _next_req():
    with _trade_lock:
        _trade_conn['req'] += 1
        return _trade_conn['req']


def _trade_send(obj):
    ws = _trade_conn['ws']
    if not _trade_conn['ok'] or ws is None:
        raise RuntimeError("trading connection is not open")
    with _trade_lock:
        ws.send(json.dumps(obj))


def _busy_syms():
    """Symbols that already have a trade: open on Deriv, buy sent but not answered, or timed out recently."""
    now = time.time()
    busy = set(_contract_sym.values())
    busy.update(v[0] for v in list(_trade_pending.values()))
    busy.update(info[0] for info, t in list(_timed_out.values()) if now - t < TIMED_OUT_HOLD_SECONDS)
    return busy


def _open_count():
    """Number of trades that are open, being bought, or recently timed out (every trade counts, not every symbol)."""
    now = time.time()
    n = len(_contract_sym) + len(_trade_pending)
    n += sum(1 for info, t in list(_timed_out.values()) if now - t < TIMED_OUT_HOLD_SECONDS)
    return n


def _batch_try_finish(sym):
    """Ends the batch on `sym` once none of its trades is open, being bought or waiting. The martingale then moves ONCE:
    batch total profit > 0 = win (back to the base stake), otherwise one loss (stake x TRADE_MULTIPLIER)."""
    with _batch_lock:
        b = _batch.get(sym)
        if b is None:
            return
        born = b['born']
        now = time.time()
        if any(i.get('batch') == born and c in _contract_sym for c, i in list(_contract_info.items())):
            return
        if any(v[0] == sym and v[5] == born for v in list(_trade_pending.values())):
            return
        if any(inf[0] == sym and inf[5] == born and now - t < TIMED_OUT_HOLD_SECONDS
               for inf, t in list(_timed_out.values())):
            return
        with _waiting_lock:
            if any(TRADE_SYMBOL_MAP.get(w[0], w[0]) == sym and w[4] == born for w in _waiting):
                return
        _batch.pop(sym, None)
        if b['closed'] == 0:
            print(f"[{get_ts()}] TRADING: {sym} batch ended with no closed trades - stake unchanged")
            return
        st = _tstate(sym)
        total = b['profit']
        if total > 0:
            st['losses'] = 0
        else:
            st['losses'] += 1
            if st['losses'] >= TRADE_MAX_LOSSES:
                print(f"[{get_ts()}] TRADING: {sym} hit {TRADE_MAX_LOSSES} losses in a row - stake back to {BASE_STAKE}")
                st['losses'] = 0
        _persist_losses()
        result = "WIN" if total > 0 else "LOSS"
        print(f"[{get_ts()}] TRADING: BATCH {result} {sym} - {b['closed']} trade(s) closed, total {total:+.2f}, "
              f"next stake {_next_stake(sym):.2f} per trade")
        _log_trade([_fmt_t(datetime.now()), sym, "BATCH", result, f"{total:.2f}", f"{_next_stake(sym):.2f}"])
        send_telegram(
            f"{'✅' if total > 0 else '❌'} <b>TRADE BATCH {'WIN' if total > 0 else 'LOSS'} — {sym}</b>\n"
            f"{b['closed']} trade(s) closed · total {total:+.2f} USD · next stake ${_next_stake(sym):.2f} per trade\n"
            f"Time: {get_dt()}")


def _persist_losses():
    """Save the martingale streaks so the next GitHub Actions run starts where this one stopped."""
    if trade_sync and TRADING_ENABLED:
        try:
            trade_sync.save_martingale({s: v['losses'] for s, v in list(_trade_state.items())})
        except Exception as e:
            print(f"[{get_ts()}] [trades] could not save martingale state: {e}")


def _load_martingale_state():
    if not (trade_sync and TRADING_ENABLED):
        return
    if not trade_sync.is_enabled():
        print(f"[{get_ts()}] [trades] no Firebase connection - martingale starts from the base stake")
        return
    saved = trade_sync.load_martingale()
    if saved is None:
        print(f"[{get_ts()}] [trades] could not read the saved martingale state - starting from the base stake")
        return
    for sym, n in saved.items():
        if _is_trade_symbol(sym):
            _tstate(sym)['losses'] = max(0, min(TRADE_MAX_LOSSES - 1, int(n)))
    shown = {s: v for s, v in saved.items() if v}
    print(f"[{get_ts()}] [trades] martingale restored from the last run: {shown or 'all at base stake'}")


def trade_signal(base_symbol, direction):
    """Queues an entry. Called the moment a 1-min BUY/SELL fires while a same-direction 5-min signal is active."""
    born = time.time()                     # the same value on every entry of this signal = the batch id
    with _waiting_lock:
        for _ in range(max(1, int(TRADES_PER_SIGNAL))):
            _waiting.append([base_symbol, direction, 0, "", born])


def _find_demo_account(headers):
    r = requests.get("https://api.derivws.com/trading/v1/options/accounts", headers=headers, timeout=20)
    r.raise_for_status()
    data = r.json()
    items = data.get("data", data)
    if isinstance(items, dict):
        items = items.get("accounts", items.get("data", []))
    for it in items or []:
        if "demo" in json.dumps(it).lower():
            return it.get("account_id") or it.get("id")
    raise RuntimeError(f"no DEMO account found for this token (will NOT use a real account): {r.text[:300]}")


def _trade_connect():
    headers = {"Deriv-App-ID": DERIV_APP_ID, "Authorization": f"Bearer {DERIV_DEMO_TOKEN}"}
    acc = DERIV_DEMO_ACCOUNT_ID or _find_demo_account(headers)
    r = requests.post(f"https://api.derivws.com/trading/v1/options/accounts/{acc}/otp",
                      headers=headers, timeout=20)
    r.raise_for_status()
    url = r.json()["data"]["url"]                  # one-time URL, valid 120 s: connect right away
    ws = websocket.WebSocketApp(url, on_open=_trade_on_open, on_message=_trade_on_message,
                                on_close=_trade_on_close, on_error=_trade_on_error)
    _trade_conn['ok'] = False
    _trade_conn['ws'] = ws
    threading.Thread(target=ws.run_forever, kwargs={"ping_interval": 20}, daemon=True).start()
    t0 = time.time()
    while not _trade_conn['ok'] and time.time() - t0 < 20:
        time.sleep(0.2)
    if not _trade_conn['ok']:
        raise RuntimeError("trading connection did not open")
    print(f"[{get_ts()}] TRADING: connected to DEMO account {acc}")


def _ensure_trade_conn():
    """Opens the trading socket if it is not open. Retries are spaced 10 s apart."""
    if _trade_conn['ok']:
        return
    with _trade_connect_lock:
        if _trade_conn['ok']:
            return
        if time.time() < _trade_conn['retry_at']:
            raise RuntimeError("waiting for the trading connection")
        try:
            _trade_connect()
        except Exception:
            _trade_conn['retry_at'] = time.time() + 10
            raise


def _trade_on_open(ws):
    if ws is not _trade_conn['ws']:
        return
    _trade_conn['ok'] = True
    _trade_conn['last_msg'] = time.time()
    # re-watch every contract we track, then ask Deriv which contracts are really open (reconciliation)
    for cid in list(_contract_sym):
        _trade_send({"proposal_open_contract": 1, "contract_id": cid, "subscribe": 1, "req_id": _next_req()})
    _trade_send({"portfolio": 1, "req_id": _next_req()})


def _trade_on_close(ws, code, msg):
    if ws is not _trade_conn['ws']:
        return
    _trade_conn['ok'] = False
    print(f"[{get_ts()}] TRADING: connection closed ({code}) - reconnecting")


def _trade_on_error(ws, err):
    if ws is not _trade_conn['ws']:
        return
    _trade_conn['ok'] = False
    print(f"[{get_ts()}] TRADING: connection error: {err}")


def _adopt_contract(c):
    """A contract that is open on the DEMO account but not tracked here (opened in an earlier run, or after a lost reply)."""
    cid = c.get("contract_id")
    sym = c.get("underlying_symbol") or c.get("symbol")
    ctype = c.get("contract_type")
    if cid is None or ctype not in ("MULTUP", "MULTDOWN") or not _is_trade_symbol(sym):
        return False
    if cid in _contract_sym:
        return False
    direction = "BUY" if ctype == "MULTUP" else "SELL"
    stake = float(c.get("buy_price") or 0)
    mult = SYMBOL_MULTIPLIER.get(sym)
    _contract_sym[cid] = sym
    _contract_info[cid] = {'direction': direction, 'stake': stake, 'mult': mult}
    print(f"[{get_ts()}] TRADING: tracking open contract {cid} {sym} {direction} stake {stake:.2f} (found on the portfolio)")
    if trade_sync:
        try:
            trade_sync.trade_opened(cid, sym, get_symbol_name(sym), direction, stake, mult)
        except Exception as e:
            print(f"[{get_ts()}] [trades] could not report the adopted trade: {e}")
    _trade_send({"proposal_open_contract": 1, "contract_id": cid, "subscribe": 1, "req_id": _next_req()})
    return True


def _trade_on_message(ws, raw):
    if ws is not _trade_conn['ws']:
        return                                   # a socket we already replaced
    _trade_conn['last_msg'] = time.time()
    try:
        msg = json.loads(raw)
    except Exception:
        return
    try:
        _handle_trade_msg(msg)
    except Exception as e:
        print(f"[{get_ts()}] TRADING: message handling error: {type(e).__name__}: {e}")


def _handle_trade_msg(msg):
    mt = msg.get("msg_type")
    if mt in ("ping", "pong"):
        return
    if mt == "sell":
        if "error" in msg:
            print(f"[{get_ts()}] TRADING: early close refused: {msg['error'].get('message')}")
            _closing.discard(msg.get("echo_req", {}).get("sell"))
        return
    if mt == "portfolio" and "error" not in msg:
        for c in (msg.get("portfolio") or {}).get("contracts", []) or []:
            _adopt_contract(c)
        return
    if "error" in msg:
        req = msg.get("req_id")
        info = _trade_pending.get(req)
        reason = msg["error"].get("message")
        if info is not None:
            sym, direction, stake, base, tries, born = info
            if tries < 3:
                with _waiting_lock:
                    _waiting.insert(0, [base, direction, tries + 1, "", born])
                _trade_pending.pop(req, None)
                _pending_t.pop(req, None)
                print(f"[{get_ts()}] TRADING: order rejected for {sym} ({reason}) - will retry (attempt {tries + 2} of 4)")
            else:
                _trade_pending.pop(req, None)
                _pending_t.pop(req, None)
                print(f"[{get_ts()}] TRADING: FAILED {sym} {direction} after 4 attempts: {reason}")
                send_telegram(
                    f"🚫 <b>TRADE FAILED — {sym} {direction}</b>\n"
                    f"Deriv refused the order after 4 attempts:\n<code>{reason}</code>\n"
                    f"Check DERIV_APP_ID / DERIV_PAT (trade scope, new API app ID) and the DEMO balance.\n"
                    f"Time: {get_dt()}")
                _batch_try_finish(sym)
            return
        _pending_t.pop(req, None)
        if _timed_out.pop(req, None) is not None:
            print(f"[{get_ts()}] TRADING: a timed-out buy was rejected ({reason}) - no trade was placed")
            return
        print(f"[{get_ts()}] TRADING: error: {reason}")
        return
    if mt == "buy" and "buy" in msg:
        req = msg.get("req_id")
        info = _trade_pending.pop(req, None)
        _pending_t.pop(req, None)
        if info is None:
            late = _timed_out.pop(req, None)
            if late is None:
                return
            info = late[0]
            print(f"[{get_ts()}] TRADING: the buy for {info[0]} answered after its timeout - tracking it")
        sym, direction, stake, base, tries, born = info
        cid = msg["buy"]["contract_id"]
        if cid in _contract_sym:
            return                               # already adopted from the portfolio
        _contract_sym[cid] = sym
        mult_ = SYMBOL_MULTIPLIER.get(sym)
        _contract_info[cid] = {'direction': direction, 'stake': stake, 'mult': mult_, 'batch': born}
        print(f"[{get_ts()}] TRADING: OPENED {direction} ({'MULTUP' if direction == 'BUY' else 'MULTDOWN'}) "
              f"{sym} stake {stake:.2f} x{mult_} contract {cid}")
        with _batch_lock:
            _b = _batch.get(sym)
            if _b is not None and _b.get('born') == born and not _b.get('notified'):
                _b['notified'] = True
                send_telegram(
                    f"🟢 <b>TRADE PLACED — {sym} {direction}</b>\n"
                    f"Deriv acknowledged the order (contract {cid}, stake ${stake:.2f}).\n"
                    f"Up to {TRADES_PER_SIGNAL} contract(s) · TP {TAKE_PROFIT} / SL {STOP_LOSS} active.\n"
                    f"Time: {get_dt()}")
        if trade_sync:
            try:
                trade_sync.trade_opened(cid, sym, get_symbol_name(sym), direction, stake, mult_)
            except Exception as e:
                print(f"[{get_ts()}] [trades] could not report the opened trade: {e}")
        _trade_send({"proposal_open_contract": 1, "contract_id": cid, "subscribe": 1, "req_id": _next_req()})
        return
    if mt == "proposal_open_contract":
        poc = msg.get("proposal_open_contract", {})
        cid = poc.get("contract_id")
        if cid not in _contract_sym:
            return
        if poc.get("is_sold"):
            _closing.discard(cid)
            _peak_pl.pop(cid, None)
            sym = _contract_sym.pop(cid)
            profit = float(poc.get("profit", 0))
            info_ = _contract_info.pop(cid, {})
            why_ = _close_why.pop(cid, None) or ("take profit" if profit > 0 else "stop loss")
            if trade_sync:
                try:
                    trade_sync.trade_closed(cid, sym, get_symbol_name(sym), info_.get('direction', '?'),
                                            info_.get('stake', BASE_STAKE), profit, why_, info_.get('mult') or 1)
                except Exception as e:
                    print(f"[{get_ts()}] [trades] could not report the closed trade: {e}")
            result = "WIN" if profit > 0 else "LOSS"
            b = _batch.get(sym)
            if b is not None and info_.get('batch') == b['born']:
                b['closed'] += 1
                b['profit'] += profit
                print(f"[{get_ts()}] TRADING: {result} {sym} contract {cid} profit {profit:.2f} "
                      f"(batch: {b['closed']} closed, total {b['profit']:+.2f})")
                _log_trade([_fmt_t(datetime.now()), sym, cid, result, f"{profit:.2f}", "-"])
                _batch_try_finish(sym)
                return
            st = _tstate(sym)
            if profit > 0:
                st['losses'] = 0
            else:
                st['losses'] += 1
                if st['losses'] >= TRADE_MAX_LOSSES:
                    print(f"[{get_ts()}] TRADING: {sym} hit {TRADE_MAX_LOSSES} losses in a row - stake back to {BASE_STAKE}")
                    st['losses'] = 0
            _persist_losses()
            print(f"[{get_ts()}] TRADING: {result} {sym} contract {cid} profit {profit:.2f} "
                  f"next stake {_next_stake(sym):.2f}")
            _log_trade([_fmt_t(datetime.now()), sym, cid, result, f"{profit:.2f}", f"{_next_stake(sym):.2f}"])
            return
        if cid in _closing:
            return
        bid, buy = poc.get("bid_price"), poc.get("buy_price")
        if bid is not None and buy is not None:
            running_pl = float(bid) - float(buy)
            peak = max(_peak_pl.get(cid, running_pl), running_pl)
            _peak_pl[cid] = peak
            trail_hit = (TRAIL_ENABLED and peak >= TRAIL_ARM_AT and running_pl < TAKE_PROFIT
                         and running_pl <= peak - TRAIL_GIVEBACK)
            if running_pl >= TAKE_PROFIT or running_pl <= -STOP_LOSS or trail_hit:
                if running_pl >= TAKE_PROFIT:
                    why = "TAKE PROFIT"
                elif running_pl <= -STOP_LOSS:
                    why = "STOP LOSS"
                else:
                    why = f"TRAILING STOP (peak {peak:+.2f})"
                _closing.add(cid)
                _close_why[cid] = why
                print(f"[{get_ts()}] TRADING: {why} on {_contract_sym[cid]} contract {cid} "
                      f"at {running_pl:+.2f} - closing at market")
                try:
                    _trade_send({"sell": cid, "price": 0, "req_id": _next_req()})
                except Exception as e:
                    _closing.discard(cid)
                    print(f"[{get_ts()}] TRADING: could not send the close for {cid}: {e}")


def _log_trade(row):
    header = not os.path.exists(TRADES_CSV)
    with open(TRADES_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if header:
            w.writerow(["time", "symbol", "contract_id", "result", "profit", "next_stake"])
        w.writerow(row)


def _place_trade(base, direction, tries=0, born=None):
    """Returns (True, '') if the order was sent, or (False, reason) if it must wait."""
    sym = TRADE_SYMBOL_MAP.get(base, base)
    if sym not in SYMBOL_MULTIPLIER:
        return False, f"no multiplier set for {sym} in SYMBOL_MULTIPLIER"
    multiplier = SYMBOL_MULTIPLIER[sym]
    if born is None:
        born = time.time()
    b = _batch.get(sym)
    if b is not None and b['born'] != born:
        _batch_try_finish(sym)                    # an older batch: ends only when all of its trades are done
        b = _batch.get(sym)
        if b is not None and b['born'] != born:
            return False, f"{sym} previous batch still open"
    if b is None and sym in _busy_syms():
        return False, f"{sym} has an open trade"
    if _open_count() >= MAX_OPEN_TRADES:
        return False, f"{_open_count()} trades open (max {MAX_OPEN_TRADES})"
    try:
        _ensure_trade_conn()
    except Exception as e:
        return False, f"trading connection failed ({type(e).__name__}: {e})"
    with _batch_lock:
        b = _batch.get(sym)
        if b is None:
            b = _batch[sym] = {'born': born, 'stake': _next_stake(sym), 'placed': 0, 'closed': 0, 'profit': 0.0}
    stake = b['stake']                            # one stake for the whole batch
    req = _next_req()
    _trade_pending[req] = (sym, direction, stake, base, tries, born if born is not None else time.time())
    _pending_t[req] = time.time()
    try:
        _trade_send({
            "buy": 1,
            "price": stake,
            "req_id": req,
            "parameters": {
                "amount": stake,
                "basis": "stake",
                "contract_type": "MULTUP" if direction == "BUY" else "MULTDOWN",
                "currency": TRADE_CURRENCY,
                "multiplier": multiplier,
                "underlying_symbol": sym,
                "limit_order": {"take_profit": TAKE_PROFIT, "stop_loss": STOP_LOSS},
            },
        })
    except Exception as e:
        _trade_pending.pop(req, None)
        _pending_t.pop(req, None)
        _trade_conn['ok'] = False
        if b['placed'] == 0:
            _batch.pop(sym, None)
        return False, f"send failed ({type(e).__name__}: {e})"
    b['placed'] += 1
    return True, ""


def _trade_worker():
    """Places every waiting entry, in order. An entry leaves the list when its order is sent or when it expires."""
    while running:
        with _waiting_lock:
            items = list(_waiting)
        if not items:
            time.sleep(0.5)
            continue
        now = time.time()
        blocked = set()
        for item in items:
            base, direction, tries, last, born = item
            sym = TRADE_SYMBOL_MAP.get(base, base)
            if now - born > SIGNAL_EXPIRE_SECONDS:
                with _waiting_lock:
                    if item in _waiting:
                        _waiting.remove(item)
                print(f"[{get_ts()}] TRADING: {sym} {direction} entry EXPIRED after {SIGNAL_EXPIRE_SECONDS}s - not placed")
                send_telegram(
                    f"⚠️ <b>TRADE SKIPPED — {sym} {direction}</b>\n"
                    f"The order could not be placed within {SIGNAL_EXPIRE_SECONDS}s.\n"
                    f"Reason it kept waiting: {item[3] or 'trading socket unreachable'}\n"
                    f"No trade was opened for this signal - check the console.\n"
                    f"Time: {get_dt()}")
                _batch_try_finish(sym)
                continue
            if sym in blocked:
                continue
            try:
                ok, reason = _place_trade(base, direction, tries, born)
            except Exception as e:
                ok, reason = False, f"{type(e).__name__}: {e}"
            if ok:
                with _waiting_lock:
                    if item in _waiting:
                        _waiting.remove(item)
                print(f"[{get_ts()}] TRADING: {sym} {direction} order sent (waiting now: {len(_waiting)})")
            else:
                blocked.add(sym)
                if reason != last:
                    item[3] = reason
                    print(f"[{get_ts()}] TRADING: {sym} {direction} waiting - {reason}")
        time.sleep(1)


def _pending_watchdog():
    """A buy with no reply after PENDING_TIMEOUT_SECONDS is checked on the portfolio instead of blocking its symbol forever."""
    while running:
        time.sleep(5)
        now = time.time()
        for req, t in list(_pending_t.items()):
            if now - t < PENDING_TIMEOUT_SECONDS:
                continue
            info = _trade_pending.pop(req, None)
            _pending_t.pop(req, None)
            if info is None:
                continue
            _timed_out[req] = (info, now)
            print(f"[{get_ts()}] TRADING: {info[0]} {info[1]} buy got no reply in {PENDING_TIMEOUT_SECONDS}s - "
                  f"checking the portfolio before releasing {info[0]}")
            try:
                _trade_send({"portfolio": 1, "req_id": _next_req()})
            except Exception:
                pass                             # socket down: the reconnect asks the portfolio anyway
        for req, (info, t) in list(_timed_out.items()):
            if now - t > 600:
                _timed_out.pop(req, None)


def _trade_keeper():
    """Keeps the trading socket alive: connects it, pings it, and reconnects it when it goes quiet or drops."""
    last_ping = 0.0
    last_problem = ""
    while running:
        time.sleep(5)
        try:
            if _trade_conn['ok']:
                now = time.time()
                if now - _trade_conn['last_msg'] > TRADE_IDLE_SECONDS:
                    print(f"[{get_ts()}] TRADING: no message for {TRADE_IDLE_SECONDS}s - reconnecting")
                    _trade_conn['ok'] = False
                    try:
                        _trade_conn['ws'].close()
                    except Exception:
                        pass
                    continue
                if now - last_ping >= TRADE_PING_SECONDS:
                    _trade_send({"ping": 1})
                    last_ping = now
            else:
                _ensure_trade_conn()
                last_ping = 0.0
            last_problem = ""
        except Exception as e:
            problem = f"{type(e).__name__}: {e}"
            if problem != last_problem:
                print(f"[{get_ts()}] TRADING: connection problem - {problem} (retrying)")
                last_problem = problem


def _strategy_exit(base, kind):
    """EXIT / INVALID from the signal logic. Logged always; closes the trade only when CLOSE_ON_EXIT is True."""
    direction = kind.split()[-1]
    cids = [c for c, s in _contract_sym.items()
            if s == base and _contract_info.get(c, {}).get('direction') == direction and c not in _closing]
    if not cids:
        return
    if not CLOSE_ON_EXIT:
        print(f"[{get_ts()}] TRADING: {kind} on {base} - {len(cids)} contract(s) kept open (take profit / stop loss still active)")
        return
    for cid in cids:
        _closing.add(cid)
        _close_why[cid] = "exit signal"
        print(f"[{get_ts()}] TRADING: {kind} on {base} - closing contract {cid} at market")
        try:
            _trade_send({"sell": cid, "price": 0, "req_id": _next_req()})
        except Exception as e:
            _closing.discard(cid)
            _close_why.pop(cid, None)
            print(f"[{get_ts()}] TRADING: could not close {cid}: {e}")



def _diag_loop():
    """Prints one status line every 30 s: candles loaded per symbol and feed state, so a blank dashboard shows its cause."""
    while running:
        time.sleep(30)
        try:
            parts = []
            for sy in monitored_symbols():
                c5 = len(symbol_data[sy]['closed'])
                c15 = len(symbol_data[sy]['closed5'])
                fwd = symbol_data[sy].get('forming')
                last = datetime.fromtimestamp(fwd['open_time']).strftime('%Y-%m-%d %H:%M') if fwd else 'none'
                parts.append(f"{sy}: {HTF_LABEL} {c5} (last {last}) / {LTF_LABEL} {c15}")
            up, total, age = _feed_health()
            print(f"[{get_ts()}] DIAG feed {up}/{total} up, last msg {('%.0f s ago' % age) if age is not None else 'none'} | "
                  + " | ".join(parts[:6]))
        except Exception as e:
            print(f"[{get_ts()}] DIAG error: {type(e).__name__}: {e}")


def run_dashboard():
    print(f"\n{'='*70}\n[{get_ts()}] Dashboard → http://localhost:8050\n{'='*70}\n")
    app.run(debug=False, host='0.0.0.0', port=8050)


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    print("\n" + "=" * 70)
    print(f"XERO AI SOFTWARE — {HTF_LABEL.upper()} SIGNAL MONITOR  ({'signals + DEMO auto-trading' if TRADING_ENABLED else 'signals only'})")
    print("=" * 70)
    print(f"  Candles     : {HTF_LABEL} candles streamed by Deriv  +  {LTF_LABEL} candles {LTF_SOURCE} (public, no login)")
    print(f"  Endpoint    : {WS_URL}")
    print(f"  Symbols     : {len(monitored_symbols())}")
    print(f"  Indicator   : MT5-exact (repainting included), IntBB({BB_PERIOD},{BB_DEVIATION}) on {'SIGNAL' if BB_ON_SIGNAL else 'MAP'},"
          f"  ExtBB({EXT_BB_PERIOD},{EXT_BB_DEVIATION}) on price (1-min series only)")
    print(f"  Signals: the {HTF_LABEL} series is judged when its candle closes; the {LTF_LABEL} series is judged on every tick of the forming candle and again when it closes;")
    print("  later you are told if a signal was REPAINTED AWAY or CONFIRMED.")
    print(f"  Times shown : UTC{TIME_OFFSET_HOURS:+d}h   Logs: ./{LOG_DIR}/")
    print(f"  Diagnostics : ./{LOG_DIR}/<symbol>_signal_diagnostic.csv  (candles where a signal fired, EXITED or was IGNORED, plus rejected setups; <symbol>_5t_... is the 5-tick series; both downloadable from the dashboard)")
    print(f"  {HTF_LABEL} BUY  : MAP & SIGNAL below IntBB lower, MAP curves up (>={MIN_EXCURSION_DEPTH_FRAC:.0%} band width), MAP back in, MAP rising (SIGNAL need not be back in)")
    print(f"  {HTF_LABEL} SELL : MAP & SIGNAL above IntBB upper, MAP curves down (>={MIN_EXCURSION_DEPTH_FRAC:.0%} band width), MAP back in, MAP falling (SIGNAL need not be back in)")
    print(f"  {LTF_LABEL} BUY/SELL : same rules as the {HTF_LABEL}, entered only while a same-direction {HTF_LABEL} signal is active")
    print("  EXIT : BUY  -> MAP/SIGNAL cross while both above the upper band")
    print("         SELL -> MAP/SIGNAL cross while both below the lower band")
    print("=" * 70 + "\n")
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("  ⚠ Telegram not configured — alerts are printed only\n")
    elif os.environ.get("GITHUB_ACTIONS") != "true":
        send_telegram(
            f"🚀 <b>XERO BOT STARTED</b>\n"
            f"Auto-trading : {'✅ ON — Deriv DEMO (app ' + str(DERIV_APP_ID) + ')' if TRADING_ENABLED else '⚠ OFF — DERIV_APP_ID / DERIV_PAT missing'}\n"
            f"Repaint tracking : {'ON' if REPAINT_TRACKING else 'OFF — signals are final at candle close'}\n"
            f"Time: {get_dt()}")

    if trade_sync and TRADING_ENABLED:
        trade_sync.init()                      # trades -> website (needs the Firebase key; otherwise just logs a warning)
        _load_martingale_state()
    start_ws()
    threading.Thread(target=run_dashboard, daemon=True).start()
    time.sleep(2)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        send_telegram(f"🚀 <b>XERO {_htf_caps()}/{LTF_CAPS} BOT — STARTED ✅</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                      f"Auto-trading : {'ON — DEMO account' if TRADING_ENABLED else 'OFF (signals only)'}\n"
                      f"Symbols      : {len(monitored_symbols())}\n"
                      f"Running on   : {_run_label()}\nTime         : {get_dt()}")
    try:
        while running:
            time.sleep(30)
    except KeyboardInterrupt:
        running = False
        signal.signal(signal.SIGINT, signal.SIG_IGN)   # a second Ctrl+C must not cut the shutdown short
        if os.environ.get("GITHUB_ACTIONS") == "true":
            _nxt = (datetime.now() + timedelta(minutes=5)).strftime("%H:%M")
            send_telegram(f"⏹ <b>XERO {_htf_caps()}/{LTF_CAPS} BOT — STOPPED</b>\nRunning on: {_run_label()}\nTime: {get_dt()}\n"
                          f"Next run starts at about {_nxt} (in about 5 minutes).\n"
                          f"Trades still open keep their take profit / stop loss on Deriv.")
            time.sleep(3)
        if trade_sync:
            trade_sync.shutdown()
        for cn_ in connections:
            try:
                cn_['ws'].close()
            except Exception:
                pass
