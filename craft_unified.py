from __future__ import annotations

import os
import sys
import bisect
import json
import csv
import io
import sqlite3
import hashlib
import hmac
import logging
import statistics
import re
import threading
from datetime import datetime, timedelta, date
from typing import Dict, List, Optional, Tuple, Any
from dataclasses import dataclass, field, asdict
from collections import defaultdict
from contextlib import contextmanager
from enum import Enum
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
try:
    import requests
except ImportError:
    requests = None
try:
    from flask import Flask, jsonify, request
    from flask_cors import CORS
    HAS_FLASK = True
except ImportError:
    HAS_FLASK = False
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
log = logging.getLogger('craft')

def _normalize_event_pattern(name: str, include_season: bool = False) -> str:
    """Single source of truth for event pattern extraction.

    Normalizes event names so 'Philly Cocktail Festival 2025' and 'Philly Cocktail Fest 2026'
    produce the same pattern. Used for matching past editions, timed-entry grouping, and pacing curves.
    """
    name_lower = name.lower()
    name_lower = re.sub(r'20\d{2}', '', name_lower)
    replacements = {
        'philadelphia': 'philly', 'washington dc': 'dc', 'district': 'dc',
        'new york': 'nyc', 'los angeles': 'la', 'san francisco': 'sf', 'san diego': 'sd',
        'festival': 'fest', 'experience': 'exp', 'celebration': 'fest',
        'tasting event': 'tasting', 'pop-up': 'popup', 'pop up': 'popup',
    }
    for old, new in replacements.items():
        name_lower = name_lower.replace(old, new)
    season = ''
    if include_season:
        if 'winter' in name_lower: season = '_winter'
        elif 'spring' in name_lower: season = '_spring'
        elif 'fall' in name_lower: season = '_fall'
    name_lower = re.sub(r'[^a-z\s]', '', name_lower)
    name_lower = '_'.join(name_lower.split())
    name_lower = re.sub(r'_edition|_+', '_', name_lower).strip('_')
    return name_lower + season

def festival_edition_key(event_name: str, event_date: str):
    """Identity of the thing Meta actually advertises: one festival edition.

    Meta campaigns promote "Austin Coffee Festival 2026". Eventbrite splits that
    into several timed-entry rows (six, in Austin's case) which are ticket
    inventory, not advertising targets. This collapses those rows to the unit a
    campaign is bought against: normalized pattern + edition year.

    Deliberately built on _normalize_event_pattern(include_season=True) and
    PATTERN_ALIASES — the same primitive DecisionEngine._get_pattern() uses for
    timed-entry grouping and pacing curves — so Meta attribution and historical
    pacing can never disagree about what one edition is. Season is included, so
    DC Wine Fest Spring and Fall stay separate editions within a year.

    Edition year comes from an explicit 4-digit year in the event name when one
    is present, and from the event date otherwise. The name is preferred because
    it states the edition directly: "Austin Coffee Festival 2025" belongs to the
    2025 edition even if its stored date drifted into another calendar year, and
    relying on the date alone would merge two editions that the organiser
    clearly named apart.

    Returns (pattern, year), or None when neither source yields a year.
    """
    pattern = _normalize_event_pattern(event_name or '', include_season=True)
    pattern = PATTERN_ALIASES.get(pattern, pattern)
    named = re.search(r'\b(20[2-3]\d)\b', event_name or '')
    if named:
        return (pattern, int(named.group(1)))
    try:
        year = datetime.fromisoformat(event_date).date().year
    except Exception:
        return None
    return (pattern, year)


def command_auth_error():
    """Shared COMMAND_API_KEY gate.

    Returns (payload, status) when the request must be refused, or None when it
    may proceed. Defined here rather than in craft_v2 so the Flask app built by
    craft_unified and the V2 layer enforce exactly one implementation — if the
    two ever diverged, one surface would be protected and the other would not.
    """
    expected = os.environ.get("COMMAND_API_KEY", "")
    if not expected:
        return ({
            "error": "command_api_not_configured",
            "message": "COMMAND_API_KEY must be configured before using this endpoint.",
        }, 503)
    auth = request.headers.get("Authorization", "")
    supplied = auth.removeprefix("Bearer ").strip() if auth.startswith("Bearer ") else ""
    if not supplied or not hmac.compare_digest(supplied, expected):
        return ({"error": "unauthorized"}, 401)
    return None


def _analysis_edition_identity(db, a):
    """Resolve an analysis to its festival edition, from the DATABASE.

    Identity must not be re-derived from the analysis's display name. A grouped
    day analysis is labelled "Austin Coffee Festival - Saturday", which
    normalises to `austin_coffee_fest_saturday` — a different key from the
    Sunday view of the very same edition. Deriving identity that way deduped
    nothing, and the portfolio counted one festival's spend once per day view
    ($88,403.98 displayed against $49,580.99 stored).

    Those grouped analyses already carry the real constituent event ids, so the
    edition is resolved through `edition_sibling_ids`, the same authority the
    spend readers use. The sibling set is identical for Saturday's constituents,
    Sunday's constituents and any raw session of that edition, and differs
    across festivals and across years.

    Falls back to the name-derived key only when there is nothing in the
    database to resolve, and to a per-analysis unique identity after that —
    unrelated analyses are never merged on a fuzzy name.
    """
    seeds = list(getattr(a, 'constituent_event_ids', None) or [])
    seeds.append(getattr(a, 'event_id', None))
    resolver = getattr(db, 'edition_sibling_ids', None)
    if resolver is not None:
        for seed in seeds:
            if not seed:
                continue
            try:
                siblings = resolver(seed)
            except Exception:
                continue
            if siblings:
                # Every constituent of an edition resolves to the same set, so
                # Saturday's ids and Sunday's ids agree. An id the database has
                # never seen resolves to just itself, which keeps two unknown
                # analyses apart instead of merging them.
                return ('edition', tuple(sorted(set(siblings))))
    try:
        key = festival_edition_key(a.event_name, a.event_date)
    except Exception:
        key = None
    if key is not None:
        return key
    return ('__unkeyed__', getattr(a, 'event_id', None) or id(a))


def portfolio_spend_total(db, analyses) -> float:
    """Portfolio spend with festival editions counted once.

    Each analysis reports its FESTIVAL EDITION's spend, and several analyses can
    belong to one edition — Saturday and Sunday of the same festival, or a
    grouped day view alongside its raw sessions. Summing them would multiply a
    single stored spend stream by the number of views of it, so spend is taken
    once per distinct edition.
    """
    seen = {}
    for a in analyses:
        key = _analysis_edition_identity(db, a)
        spend = float(getattr(a, 'ad_spend', 0) or 0)
        if spend > seen.get(key, 0.0):
            seen[key] = spend
    return round(sum(seen.values()), 2)


def canonical_edition_event(events):
    """Pick the one event row that carries an edition's ad spend.

    ad_spend.event_id is a raw Eventbrite id and the dashboard SUMS spend over
    a day-group's constituent rows, so writing an edition's spend to every
    session row would multiply it. One deterministic representative — earliest
    date, then lowest id — keeps a Meta dollar stored exactly once while
    remaining stable across re-syncs and across editions.
    """
    if not events:
        return None
    return min(events, key=lambda e: (str(e.get('event_date') or ''), str(e.get('event_id') or '')))


# Pattern aliases: map current Eventbrite names to their historical pattern equivalents.
# "DC Wine Fest" (2026) was previously listed as "DC Wine Fest! Fall Edition" (2022-2025).
PATTERN_ALIASES = {
    'dc_wine_fest': 'dc_wine_fest_fall_fall',
}

# Patterns that should be combined across ALL days into one event, not split by day-of-week.
MULTI_DAY_COMBINE = {'dc_wine_fest_fall_fall'}

def _json_key_match(json_field, key: str) -> bool:
    """Check if key exists in a JSON dict field — safe, no substring false positives."""
    if not key or not json_field:
        return False
    try:
        d = json.loads(json_field) if isinstance(json_field, str) else json_field
        if isinstance(d, dict):
            return key in d
    except (json.JSONDecodeError, TypeError):
        pass
    return False
# =============================================================================
# DATA MODELS
# =============================================================================
class Decision(Enum):
    PIVOT = "pivot"
    PUSH = "push"
    MAINTAIN = "maintain"
    COAST = "coast"
    NOT_STARTED = "not_started"
@dataclass
class Customer:
    """Complete customer record with LTV."""
    email: str
    # Lifetime stats
    total_orders: int = 0
    total_tickets: int = 0
    total_spent: float = 0
    total_events_attended: int = 0
    # Dates
    first_order_date: str = ""
    last_order_date: str = ""
    days_since_last_order: int = 0
    customer_tenure_days: int = 0
    # Averages
    avg_order_value: float = 0
    avg_tickets_per_order: float = 0
    avg_days_between_orders: float = 0
    # Preferences
    favorite_event_type: str = ""
    favorite_city: str = ""
    event_types: Dict[str, int] = field(default_factory=dict)
    cities: Dict[str, int] = field(default_factory=dict)
    # Timing behavior
    avg_days_before_event: float = 0
    timing_segment: str = ""  # super_early_bird, early_bird, planner, spontaneous, last_minute
    # RFM Scoring
    rfm_recency: int = 0      # 1-5
    rfm_frequency: int = 0    # 1-5
    rfm_monetary: int = 0     # 1-5
    rfm_segment: str = ""     # champion, loyal, at_risk, etc.
    # Lifetime Value
    ltv_score: float = 0      # 0-100 composite
    ltv_projected: float = 0  # Projected future value
    # Lists
    events_attended: List[str] = field(default_factory=list)
@dataclass
class EventPacing:
    """Pacing analysis for an event."""
    event_id: str
    event_name: str
    event_date: str
    days_until: int
    # Current state
    tickets_sold: int
    capacity: int
    revenue: float
    ad_spend: float
    sell_through: float
    cac: float
    # Historical comparison
    historical_median_at_point: float
    historical_range: Tuple[float, float]
    pace_vs_historical: float
    comparison_events: List[str]
    comparison_years: List[int]
    # Projection
    projected_final: int
    projected_range: Tuple[int, int]
    confidence: float
    # Decision
    decision: Decision
    urgency: int
    rationale: str
    actions: List[str]
    # Targeting
    high_value_targets: int
    reactivation_targets: int
    # Historical year-by-year comparisons
    historical_comparisons: List[dict] = field(default_factory=list)
    # For timed-entry groups: the real DB event_ids that make up this grouped event
    constituent_event_ids: List[str] = field(default_factory=list)
    # Spend data status: current_has_spend, current_zero_spend, stale, no_records, unavailable
    spend_status: str = "unknown"
# =============================================================================
# DATABASE - UNIFIED SCHEMA
# =============================================================================
UNIFIED_SCHEMA = """
-- Events (current and historical)
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    event_type TEXT,
    city TEXT,
    event_date TEXT NOT NULL,
    capacity INTEGER DEFAULT 0,
    status TEXT DEFAULT 'upcoming',  -- upcoming, live, completed
    platform TEXT DEFAULT 'eventbrite',
    meta_campaign_id TEXT,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
-- All orders (historical + current)
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    email TEXT NOT NULL,
    order_timestamp TEXT NOT NULL,
    ticket_count INTEGER DEFAULT 1,
    gross_amount REAL DEFAULT 0,
    net_amount REAL DEFAULT 0,
    ticket_type TEXT,
    promo_code TEXT,
    days_before_event INTEGER,
    FOREIGN KEY (event_id) REFERENCES events(event_id)
);
-- Customers (built from orders)
CREATE TABLE IF NOT EXISTS customers (
    email TEXT PRIMARY KEY,
    total_orders INTEGER DEFAULT 0,
    total_tickets INTEGER DEFAULT 0,
    total_spent REAL DEFAULT 0,
    total_events INTEGER DEFAULT 0,
    first_order_date TEXT,
    last_order_date TEXT,
    days_since_last INTEGER DEFAULT 0,
    tenure_days INTEGER DEFAULT 0,
    avg_order_value REAL DEFAULT 0,
    avg_tickets_per_order REAL DEFAULT 0,
    avg_days_between_orders REAL DEFAULT 0,
    avg_days_before_event REAL DEFAULT 0,
    favorite_event_type TEXT,
    favorite_city TEXT,
    event_types TEXT,  -- JSON
    cities TEXT,       -- JSON
    events_attended TEXT,  -- JSON list
    timing_segment TEXT,
    rfm_r INTEGER DEFAULT 0,
    rfm_f INTEGER DEFAULT 0,
    rfm_m INTEGER DEFAULT 0,
    rfm_segment TEXT,
    ltv_score REAL DEFAULT 0,
    ltv_projected REAL DEFAULT 0,
    updated_at TEXT
);
-- Daily snapshots (for pacing curves)
CREATE TABLE IF NOT EXISTS daily_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    snapshot_date TEXT NOT NULL,
    days_before_event INTEGER NOT NULL,
    tickets_cumulative INTEGER DEFAULT 0,
    revenue_cumulative REAL DEFAULT 0,
    tickets_that_day INTEGER DEFAULT 0,
    revenue_that_day REAL DEFAULT 0,
    orders_that_day INTEGER DEFAULT 0,
    sell_through_pct REAL DEFAULT 0,
    ad_spend_cumulative REAL DEFAULT 0,
    UNIQUE(event_id, snapshot_date)
);
-- Sync runs. Durable because the in-memory flag died with the container: a
-- 74-minute Eventbrite sync was killed mid-traversal by a deploy, and
-- afterwards /api/sync-status reported "not running" with no trace that
-- anything had been interrupted. A row with finished_at NULL is a sync that
-- never completed, and it survives the restart that hid the last one.
CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL DEFAULT 'running',
    detail TEXT
);
-- Pacing curves (aggregated from past events)
CREATE TABLE IF NOT EXISTS pacing_curves (
    pattern TEXT PRIMARY KEY,
    event_type TEXT,
    source_events TEXT,  -- JSON
    curve_data TEXT,     -- JSON: {days_before: {median, p25, p75, samples}}
    avg_final_sell_through REAL,
    sample_count INTEGER,
    updated_at TEXT
);
-- Ad spend by day
CREATE TABLE IF NOT EXISTS ad_spend (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    campaign_id TEXT,
    campaign_name TEXT,
    spend_date TEXT NOT NULL,
    spend REAL DEFAULT 0,
    impressions INTEGER DEFAULT 0,
    clicks INTEGER DEFAULT 0,
    UNIQUE(event_id, spend_date, campaign_id)
);
-- Customer event profiles: per-(event_type, city) scoped metrics
-- This is the SOURCE OF TRUTH for retargeting — every query scopes through this table
CREATE TABLE IF NOT EXISTS customer_event_profiles (
    email TEXT NOT NULL,
    event_type TEXT NOT NULL,
    city TEXT NOT NULL,
    orders_in_scope INTEGER DEFAULT 0,
    tickets_in_scope INTEGER DEFAULT 0,
    spent_in_scope REAL DEFAULT 0,
    events_in_scope INTEGER DEFAULT 0,
    first_order_date TEXT,
    last_order_date TEXT,
    days_since_last INTEGER DEFAULT 0,
    avg_order_value REAL DEFAULT 0,
    avg_tickets_per_order REAL DEFAULT 0,
    avg_days_between_orders REAL DEFAULT 0,
    avg_days_before_event REAL DEFAULT 0,
    timing_segment TEXT,
    rfm_r INTEGER DEFAULT 0,
    rfm_f INTEGER DEFAULT 0,
    rfm_m INTEGER DEFAULT 0,
    rfm_segment TEXT,
    ltv_score REAL DEFAULT 0,
    is_superspreader INTEGER DEFAULT 0,
    is_vip INTEGER DEFAULT 0,
    churn_risk_level TEXT,
    days_until_churn INTEGER,
    gap_ratio REAL DEFAULT 0,
    price_sensitivity REAL DEFAULT 0,
    social_influence_score REAL DEFAULT 0,
    cross_event_affinity REAL DEFAULT 0,
    buying_momentum TEXT,
    purchase_velocity REAL DEFAULT 0,
    upgrade_likelihood REAL DEFAULT 0,
    daypart_preference TEXT,
    group_size_segment TEXT,
    updated_at TEXT,
    PRIMARY KEY (email, event_type, city)
);
-- Analysis cache
CREATE TABLE IF NOT EXISTS analysis_cache (
    event_id TEXT PRIMARY KEY,
    analysis_json TEXT,
    updated_at TEXT
);
-- Auto-exports: milestone-triggered exports
CREATE TABLE IF NOT EXISTS auto_exports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    milestone TEXT NOT NULL,
    export_type TEXT NOT NULL,
    audience_count INTEGER DEFAULT 0,
    audience_emails TEXT,
    created_at TEXT,
    sent_notified INTEGER DEFAULT 0,
    UNIQUE(event_id, milestone, export_type)
);
-- Alert log: tracking sent alerts
CREATE TABLE IF NOT EXISTS alert_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_type TEXT NOT NULL,
    event_id TEXT,
    message TEXT,
    sent_at TEXT,
    sent_to TEXT
);
-- Indexes
CREATE INDEX IF NOT EXISTS idx_orders_event ON orders(event_id);
CREATE INDEX IF NOT EXISTS idx_orders_email ON orders(email);
CREATE INDEX IF NOT EXISTS idx_orders_timestamp ON orders(order_timestamp);
CREATE INDEX IF NOT EXISTS idx_snapshots_event ON daily_snapshots(event_id);
CREATE INDEX IF NOT EXISTS idx_snapshots_days ON daily_snapshots(days_before_event);
CREATE INDEX IF NOT EXISTS idx_customers_segment ON customers(rfm_segment);
CREATE INDEX IF NOT EXISTS idx_customers_ltv ON customers(ltv_score DESC);
CREATE INDEX IF NOT EXISTS idx_events_date ON events(event_date);
CREATE INDEX IF NOT EXISTS idx_cep_type_city ON customer_event_profiles(event_type, city);
CREATE INDEX IF NOT EXISTS idx_cep_segment ON customer_event_profiles(rfm_segment);
CREATE INDEX IF NOT EXISTS idx_cep_superspreader ON customer_event_profiles(is_superspreader);
CREATE INDEX IF NOT EXISTS idx_cep_vip ON customer_event_profiles(is_vip);
CREATE INDEX IF NOT EXISTS idx_cep_churn ON customer_event_profiles(churn_risk_level);
CREATE INDEX IF NOT EXISTS idx_cep_momentum ON customer_event_profiles(buying_momentum);
CREATE INDEX IF NOT EXISTS idx_cep_group ON customer_event_profiles(group_size_segment);
CREATE INDEX IF NOT EXISTS idx_cep_price_sens ON customer_event_profiles(price_sensitivity);
"""
#: How long a writer waits for the write lock before giving up. A batched
#: profile phase holds it for ~1.5s, so anything near this ceiling means a code
#: path leaked an uncommitted write; failing loudly beats hanging the worker
#: until gunicorn's 120s watchdog kills it.
WRITE_LOCK_TIMEOUT = float(os.environ.get("CRAFT_WRITE_LOCK_TIMEOUT", "60"))


class WriteLockTimeout(RuntimeError):
    """A writer could not obtain exclusive write access in time."""


# Statements that only read. Everything else is treated as a write, so an
# unrecognised verb fails safe into serialization rather than out of it.
_READ_ONLY_SQL = re.compile(
    r"""^(?:\s|--[^\n]*\n|/\*.*?\*/)*      # leading whitespace and comments
        (SELECT|PRAGMA\s+\w+\s*(?:\(|$|;)|EXPLAIN|VALUES|WITH\b(?!.*\b(?:INSERT|UPDATE|DELETE)\b))""",
    re.IGNORECASE | re.VERBOSE | re.DOTALL,
)

# Any run of non-word, non-space characters. Campaign and event names are
# normalised by REPLACING these with a space rather than deleting them, so a
# delimiter separates tokens instead of fusing them. See
# MetaAdsSync._tokenize_name for why that distinction decides whether real
# spend is attributed or silently dropped.
_PUNCT_RUN = re.compile(r'[^\w\s]+')


class _WriteSerializingConnection:
    """Gives an open write transaction exclusive ownership of the connection.

    A SQLite connection has exactly ONE transaction. Two threads writing
    through the same connection are therefore in the *same* transaction
    whether they intend to be or not, and either one's commit commits both.
    That was harmless while every writer committed its own row immediately;
    batching a whole profile phase into one transaction made it unsafe:

      * a request thread's unrelated write joined the phase transaction and
        was discarded when the phase rolled back, and
      * a request thread's plain ``conn.commit()`` committed the half-built
        phase, destroying the atomicity the batching exists to provide.

    Both were reproduced against the unguarded implementation.

    Rather than edit the ~60 ``db.conn.execute(...)``/``db.conn.commit()``
    pairs spread across craft_engine, campaign_adapter, intervention_model,
    suppression_guard and the SQLite v2_state_repository, this wraps the one
    object they all reach SQLite through. Coverage is then structural: a new
    writer added later is serialized without knowing this class exists.

    A thread takes the lock on its first write and holds it until it commits
    or rolls back — the lifetime of SQLite's own deferred transaction — so an
    ``execute``/``commit`` pair is indivisible even though the caller never
    declared it as a unit. The lock is re-entrant per thread, so
    ``transaction()`` nested inside ``deferred_commit()`` does not deadlock.

    Reads never take the lock. Under WAL a reader is not blocked by a writer,
    so the dashboard keeps serving during a phase.
    """

    __slots__ = ("_conn", "_lock", "_local", "_timeout")

    def __init__(self, conn, timeout: float = None):
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "_lock", threading.RLock())
        object.__setattr__(self, "_local", threading.local())
        object.__setattr__(self, "_timeout", WRITE_LOCK_TIMEOUT if timeout is None else timeout)

    # -- write-transaction ownership ---------------------------------------
    def _holding(self) -> bool:
        return getattr(self._local, "holding", False)

    def begin_write(self):
        """Claim exclusive write access, blocking until the holder finishes."""
        if self._holding():
            return  # already ours; re-entrant
        if not self._lock.acquire(timeout=self._timeout):
            raise WriteLockTimeout(
                f"waited {self._timeout}s for the analytics write lock; "
                "another thread is holding an uncommitted write transaction"
            )
        self._local.holding = True

    def end_write(self):
        """Release write access. Called after commit/rollback closes the txn."""
        if not self._holding():
            return
        self._local.holding = False
        self._lock.release()

    # -- intercepted operations --------------------------------------------
    def execute(self, sql, *args, **kwargs):
        if _READ_ONLY_SQL.match(sql or ""):
            return self._conn.execute(sql, *args, **kwargs)
        self.begin_write()
        try:
            return self._conn.execute(sql, *args, **kwargs)
        except Exception:
            # The statement never opened a transaction, so holding the lock
            # would strand every other writer behind a failure.
            if not self._conn.in_transaction:
                self.end_write()
            raise

    def executemany(self, sql, *args, **kwargs):
        self.begin_write()
        try:
            return self._conn.executemany(sql, *args, **kwargs)
        except Exception:
            if not self._conn.in_transaction:
                self.end_write()
            raise

    def executescript(self, sql, *args, **kwargs):
        self.begin_write()
        try:
            return self._conn.executescript(sql, *args, **kwargs)
        finally:
            # executescript COMMITs any pending transaction itself, so the
            # transaction it opened is already closed when it returns.
            if not self._conn.in_transaction:
                self.end_write()

    def commit(self):
        self.begin_write()
        try:
            return self._conn.commit()
        finally:
            self.end_write()

    def rollback(self):
        self.begin_write()
        try:
            return self._conn.rollback()
        finally:
            self.end_write()

    # -- everything else passes straight through ---------------------------
    def __getattr__(self, name):
        return getattr(self._conn, name)

    def __setattr__(self, name, value):
        if name in self.__slots__:
            object.__setattr__(self, name, value)
        else:
            setattr(self._conn, name, value)

    def __enter__(self):
        return self._conn.__enter__()

    def __exit__(self, *exc):
        return self._conn.__exit__(*exc)


class Database:
    """Unified database for all Craft data."""
    def __init__(self, path: str = "craft_unified.db"):
        self.path = path
        raw = sqlite3.connect(path, check_same_thread=False, timeout=30)
        raw.row_factory = sqlite3.Row
        raw.execute("PRAGMA foreign_keys = ON")
        raw.execute("PRAGMA journal_mode = WAL")
        raw.execute("PRAGMA busy_timeout = 30000")  # 30s retry on lock
        # Every module reaches SQLite through this attribute, so wrapping it
        # is what makes write serialization cover writers this class has never
        # heard of. See _WriteSerializingConnection.
        self.conn = _WriteSerializingConnection(raw)
        # Whether THIS thread is inside a deferred_commit() block. Thread-local
        # on purpose: a shared flag let one thread's phase suppress another
        # thread's commit, which is one of the two races this fixes.
        self._defer_state = threading.local()
        self._init_schema()
    @property
    def _defer_commits(self) -> bool:
        return getattr(self._defer_state, "active", False)
    @_defer_commits.setter
    def _defer_commits(self, value: bool):
        self._defer_state.active = bool(value)
    def _init_schema(self):
        self.conn.executescript(UNIFIED_SCHEMA)
        self.conn.commit()
    def _maybe_commit(self):
        """Commit unless a deferred_commit() block owns the transaction."""
        if not self._defer_commits:
            self.conn.commit()
    @contextmanager
    def deferred_commit(self):
        """Run a batch of row writes inside ONE transaction.

        Writers that normally commit per row call _maybe_commit(), which does
        nothing while this is active; the single commit happens here on exit.

        Why: building customer profiles issued one commit per row — 63,675 for
        the global phase and 64,997 for the event-scoped phase, ~128,672 for a
        rebuild. Each commit fsyncs the WAL, and on a network-backed volume
        that dominated the phase: measured at ~90% of its runtime.

        Failure semantics change deliberately. Per-row commits left a half-
        rebuilt table behind when an exception hit partway; one transaction per
        phase rolls the phase back whole, so the table keeps its previous
        complete contents instead of a silent mixture of old and new rows.

        WAL readers are not blocked by a write transaction, so the dashboard
        keeps serving during the phase. Other *writers* wait, which is already
        the case under a single gunicorn worker.

        Re-entrant: nesting yields without taking a second transaction, so the
        outermost block owns the commit.

        Exclusivity: the block claims the connection's write lock up front and
        holds it until its single commit or rollback. Other threads' writes
        queue behind it instead of landing inside the phase transaction, which
        is what makes "one transaction per phase" true rather than aspirational.
        Readers are unaffected. See _WriteSerializingConnection.
        """
        if self._defer_commits:
            yield self
            return
        # Claim write ownership before the first statement, so a writer that
        # is mid-transaction right now is drained before the phase begins.
        self.conn.begin_write()
        self._defer_commits = True
        try:
            yield self
        except Exception:
            # Undo the whole phase, not just the row that failed.
            self._defer_commits = False
            self.conn.rollback()  # releases the write lock
            raise
        else:
            self._defer_commits = False
            self.conn.commit()  # releases the write lock
    @contextmanager
    def transaction(self):
        try:
            yield self.conn
            self._maybe_commit()
        except Exception as e:
            # Inside deferred_commit() the enclosing block owns the rollback;
            # rolling back here would be redundant and would hide the scope of
            # what was discarded.
            if not self._defer_commits:
                self.conn.rollback()
            raise e
    # === Events ===
    def upsert_event(self, event: dict):
        """Insert or MERGE an event. A None field means "not observed".

        Same rule as insert_order, and for the same reason. Two fields were
        being destroyed on every single sync: `capacity` fell back to 0 when the
        ticket_availability expansion was absent (which zeroes sell-through),
        and `meta_campaign_id` was never returned by _parse_event at all, so the
        old REPLACE wrote NULL over any stored value every time.
        """
        with self.transaction() as conn:
            conn.execute("""
                INSERT INTO events
                (event_id, name, event_type, city, event_date, capacity, status, platform, meta_campaign_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    name             = COALESCE(excluded.name,             events.name),
                    event_type       = COALESCE(excluded.event_type,       events.event_type),
                    city             = COALESCE(excluded.city,             events.city),
                    event_date       = COALESCE(excluded.event_date,       events.event_date),
                    capacity         = COALESCE(excluded.capacity,         events.capacity),
                    status           = COALESCE(excluded.status,           events.status),
                    platform         = COALESCE(excluded.platform,         events.platform),
                    meta_campaign_id = COALESCE(excluded.meta_campaign_id, events.meta_campaign_id)
            """, (
                event['event_id'], event['name'], event.get('event_type'),
                event.get('city'), event['event_date'], event.get('capacity'),
                event.get('status'), event.get('platform', 'eventbrite'),
                event.get('meta_campaign_id')
            ))
    def get_event(self, event_id: str) -> Optional[dict]:
        row = self.conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
        return dict(row) if row else None
    def get_events(self, status: str = None, upcoming_only: bool = False) -> List[dict]:
        query = "SELECT * FROM events"
        params = []
        conditions = []
        if status:
            conditions.append("status = ?")
            params.append(status)
        if upcoming_only:
            conditions.append("event_date >= ?")
            params.append(date.today().isoformat())
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        query += " ORDER BY event_date"
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]
    def get_past_events(self, pattern: str = None) -> List[dict]:
        query = "SELECT * FROM events WHERE event_date < ? AND status = 'completed'"
        params = [date.today().isoformat()]
        if pattern:
            query += " AND name LIKE ?"
            params.append(f"%{pattern}%")
        query += " ORDER BY event_date DESC"
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]
    # === Orders ===
    def insert_order(self, order: dict):
        """Insert or MERGE an order. A None field means "not observed".

        This used to be INSERT OR REPLACE, which let an incomplete API response
        overwrite good data with a default. A sync whose `attendees` expansion
        came back empty rewrote real multi-ticket orders as 1 ticket, and
        Saturday counts collapsed (Austin 462 -> 316) while revenue stayed
        intact, so nothing looked broken.

        Now every optional column is COALESCEd against what is already stored:
        an unobserved value keeps the stored one, while an OBSERVED change --
        including a refund taking 4 tickets to 2 -- is still written. Absent
        keys are treated as unobserved rather than as zero.
        """
        with self.transaction() as conn:
            conn.execute("""
                INSERT INTO orders
                (order_id, event_id, email, order_timestamp, ticket_count,
                 gross_amount, net_amount, ticket_type, promo_code, days_before_event)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    event_id          = excluded.event_id,
                    email             = excluded.email,
                    order_timestamp   = COALESCE(excluded.order_timestamp,   orders.order_timestamp),
                    ticket_count      = COALESCE(excluded.ticket_count,      orders.ticket_count),
                    gross_amount      = COALESCE(excluded.gross_amount,      orders.gross_amount),
                    net_amount        = COALESCE(excluded.net_amount,        orders.net_amount),
                    ticket_type       = COALESCE(excluded.ticket_type,       orders.ticket_type),
                    promo_code        = COALESCE(excluded.promo_code,        orders.promo_code),
                    days_before_event = COALESCE(excluded.days_before_event, orders.days_before_event)
            """, (
                order['order_id'], order['event_id'], order['email'].lower().strip(),
                order['order_timestamp'], order.get('ticket_count'),
                order.get('gross_amount'), order.get('net_amount'),
                order.get('ticket_type'), order.get('promo_code'),
                order.get('days_before_event')
            ))
    # === Durable sync-run state ===
    def start_sync_run(self, kind: str = 'eventbrite') -> int:
        with self.transaction() as conn:
            cur = conn.execute(
                "INSERT INTO sync_runs (kind, started_at, status) VALUES (?, ?, 'running')",
                (kind, datetime.now().isoformat()))
            return int(cur.lastrowid)

    def finish_sync_run(self, run_id: int, status: str = 'completed', detail: str = None):
        with self.transaction() as conn:
            conn.execute(
                "UPDATE sync_runs SET finished_at = ?, status = ?, detail = ? WHERE id = ?",
                (datetime.now().isoformat(), status, detail, run_id))

    def interrupted_sync_runs(self) -> List[dict]:
        """Runs that started and never finished — a killed or crashed sync."""
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM sync_runs WHERE finished_at IS NULL AND status = 'running' "
            "ORDER BY started_at DESC")]

    def mark_orphaned_sync_runs(self) -> int:
        """At startup, any still-'running' row belongs to a process that is gone.

        Called on boot so an interrupted sync is visible as `interrupted`
        instead of masquerading as in-flight forever.
        """
        rows = self.interrupted_sync_runs()
        if rows:
            with self.transaction() as conn:
                conn.execute(
                    "UPDATE sync_runs SET status = 'interrupted', finished_at = ? "
                    "WHERE finished_at IS NULL AND status = 'running'",
                    (datetime.now().isoformat(),))
            log.error("INTEGRITY: %d sync run(s) were interrupted and never finished: %s. "
                      "Data may be partially updated — re-run a full sync before "
                      "trusting these numbers.",
                      len(rows), ', '.join(f"{r['kind']}@{r['started_at']}" for r in rows))
        return len(rows)

    def last_sync_run(self, kind: str = 'eventbrite') -> Optional[dict]:
        row = self.conn.execute(
            "SELECT * FROM sync_runs WHERE kind = ? ORDER BY started_at DESC LIMIT 1",
            (kind,)).fetchone()
        return dict(row) if row else None

    def event_ticket_totals(self) -> Dict[str, int]:
        """Tickets currently stored per event — the before/after integrity probe."""
        return {r['event_id']: int(r['t'] or 0) for r in self.conn.execute(
            "SELECT event_id, COALESCE(SUM(ticket_count), 0) AS t FROM orders GROUP BY event_id")}

    def unknown_ticket_count_orders(self) -> int:
        """Orders whose ticket count was never observed.

        These are honest unknowns rather than fabricated 1s, but a rising count
        means the attendees expansion is failing and the data is thinning out.
        """
        row = self.conn.execute(
            "SELECT COUNT(*) AS c FROM orders WHERE ticket_count IS NULL").fetchone()
        return int(row['c']) if row else 0

    @staticmethod
    def ticket_total_regressions(before: Dict[str, int], after: Dict[str, int],
                                 min_drop: int = 10, min_fraction: float = 0.05):
        """Events whose stored ticket total FELL materially during a sync.

        Ticket totals essentially never fall: refunds are rare and small. A
        double-digit percentage drop means a write destroyed data, which is
        exactly what went unnoticed when Austin went 483 -> 316 while its
        revenue stayed put. Cheap, assumption-free, and it catches the whole
        class rather than the one field that failed last time.
        """
        out = []
        for event_id, was in before.items():
            now = after.get(event_id, 0)
            drop = was - now
            if was > 0 and drop >= min_drop and (drop / was) >= min_fraction:
                out.append({'event_id': event_id, 'before': was, 'after': now,
                            'lost': drop, 'pct': round(drop / was * 100, 1)})
        return sorted(out, key=lambda r: r['lost'], reverse=True)

    def get_orders_for_event(self, event_id: str) -> List[dict]:
        rows = self.conn.execute(
            "SELECT * FROM orders WHERE event_id = ? ORDER BY order_timestamp",
            (event_id,)
        ).fetchall()
        return [dict(r) for r in rows]
    def get_orders_for_customer(self, email: str) -> List[dict]:
        rows = self.conn.execute("""
            SELECT o.*, e.name as event_name, e.event_type, e.city, e.event_date
            FROM orders o
            JOIN events e ON o.event_id = e.event_id
            WHERE o.email = ?
            ORDER BY o.order_timestamp DESC, o.rowid
        """, (email.lower().strip(),)).fetchall()
        return [dict(r) for r in rows]
    def get_orders_grouped_by_customer(self) -> Dict[str, List[dict]]:
        """Every customer's orders in ONE query, keyed by normalized email.

        Bulk equivalent of calling get_orders_for_customer() once per address:
        same columns, same normalized key, same per-customer ordering. Building
        profiles one customer at a time issued a query per distinct email —
        tens of thousands of round trips against a single SQLite connection,
        which is what pushed the startup sync past gunicorn's worker timeout.

        `rowid` is the tiebreak in both this query and get_orders_for_customer
        so that orders sharing a timestamp come back in the same order either
        way. SQLite left that case unspecified before; pinning it costs
        nothing and makes the two paths provably identical.
        """
        rows = self.conn.execute("""
            SELECT o.*, e.name as event_name, e.event_type, e.city, e.event_date
            FROM orders o
            JOIN events e ON o.event_id = e.event_id
            ORDER BY o.email, o.order_timestamp DESC, o.rowid
        """).fetchall()
        grouped: Dict[str, List[dict]] = defaultdict(list)
        for r in rows:
            # Mirror get_orders_for_customer's lookup key exactly. Writes have
            # normalized email since insert_order(), but rows predating that
            # must still resolve the same way through both paths.
            grouped[(r['email'] or '').lower().strip()].append(dict(r))
        return grouped
    def get_all_emails(self) -> List[str]:
        rows = self.conn.execute("SELECT DISTINCT email FROM orders").fetchall()
        return [r['email'] for r in rows]
    def get_event_purchasers(self, event_id: str) -> List[str]:
        rows = self.conn.execute(
            "SELECT DISTINCT email FROM orders WHERE event_id = ?", (event_id,)
        ).fetchall()
        return [r['email'] for r in rows]
    def get_event_tickets(self, event_id: str) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(ticket_count), 0) as total FROM orders WHERE event_id = ?",
            (event_id,)
        ).fetchone()
        return row['total'] if row else 0
    def get_event_revenue(self, event_id: str) -> float:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(gross_amount), 0) as total FROM orders WHERE event_id = ?",
            (event_id,)
        ).fetchone()
        return row['total'] if row else 0
    # === Customers ===
    def upsert_customer(self, customer: Customer):
        with self.transaction() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO customers
                (email, total_orders, total_tickets, total_spent, total_events,
                 first_order_date, last_order_date, days_since_last, tenure_days,
                 avg_order_value, avg_tickets_per_order, avg_days_between_orders,
                 avg_days_before_event, favorite_event_type, favorite_city,
                 event_types, cities, events_attended, timing_segment,
                 rfm_r, rfm_f, rfm_m, rfm_segment, ltv_score, ltv_projected, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                customer.email, customer.total_orders, customer.total_tickets,
                customer.total_spent, customer.total_events_attended,
                customer.first_order_date, customer.last_order_date,
                customer.days_since_last_order, customer.customer_tenure_days,
                customer.avg_order_value, customer.avg_tickets_per_order,
                customer.avg_days_between_orders, customer.avg_days_before_event,
                customer.favorite_event_type, customer.favorite_city,
                json.dumps(customer.event_types), json.dumps(customer.cities),
                json.dumps(customer.events_attended), customer.timing_segment,
                customer.rfm_recency, customer.rfm_frequency, customer.rfm_monetary,
                customer.rfm_segment, customer.ltv_score, customer.ltv_projected,
                datetime.now().isoformat()
            ))
    def get_customer(self, email: str) -> Optional[Customer]:
        row = self.conn.execute("SELECT * FROM customers WHERE email = ?", (email.lower(),)).fetchone()
        if not row:
            return None
        return Customer(
            email=row['email'],
            total_orders=row['total_orders'],
            total_tickets=row['total_tickets'],
            total_spent=row['total_spent'],
            total_events_attended=row['total_events'],
            first_order_date=row['first_order_date'] or '',
            last_order_date=row['last_order_date'] or '',
            days_since_last_order=row['days_since_last'],
            customer_tenure_days=row['tenure_days'],
            avg_order_value=row['avg_order_value'],
            avg_tickets_per_order=row['avg_tickets_per_order'],
            avg_days_between_orders=row['avg_days_between_orders'],
            avg_days_before_event=row['avg_days_before_event'],
            favorite_event_type=row['favorite_event_type'] or '',
            favorite_city=row['favorite_city'] or '',
            event_types=json.loads(row['event_types'] or '{}'),
            cities=json.loads(row['cities'] or '{}'),
            events_attended=json.loads(row['events_attended'] or '[]'),
            timing_segment=row['timing_segment'] or '',
            rfm_recency=row['rfm_r'],
            rfm_frequency=row['rfm_f'],
            rfm_monetary=row['rfm_m'],
            rfm_segment=row['rfm_segment'] or '',
            ltv_score=row['ltv_score'],
            ltv_projected=row['ltv_projected']
        )
    def get_customers(self, segment: str = None, min_ltv: float = None,
                      limit: int = 100, offset: int = 0,
                      sort_by: str = 'ltv_score', order: str = 'DESC',
                      search: str = None, city: str = None,
                      event_type: str = None) -> List[dict]:
        query = "SELECT * FROM customers WHERE 1=1"
        params = []
        if segment:
            query += " AND rfm_segment = ?"
            params.append(segment)
        if min_ltv is not None:
            query += " AND ltv_score >= ?"
            params.append(min_ltv)
        if search:
            query += " AND email LIKE ?"
            params.append(f"%{search.lower()}%")
        if city:
            query += " AND favorite_city = ?"
            params.append(city)
        if event_type:
            query += " AND favorite_event_type = ?"
            params.append(event_type)
        # Validate sort column
        valid_sorts = ['ltv_score', 'total_spent', 'total_orders', 'days_since_last',
                       'total_events', 'favorite_city', 'favorite_event_type',
                       'avg_order_value', 'total_tickets', 'tenure_days']
        if sort_by not in valid_sorts:
            sort_by = 'ltv_score'
        order = 'DESC' if order.upper() == 'DESC' else 'ASC'
        query += f" ORDER BY {sort_by} {order} LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]
    def get_customer_count(self, segment: str = None, search: str = None,
                           city: str = None, event_type: str = None) -> int:
        query = "SELECT COUNT(*) as cnt FROM customers WHERE 1=1"
        params = []
        if segment:
            query += " AND rfm_segment = ?"
            params.append(segment)
        if search:
            query += " AND email LIKE ?"
            params.append(f"%{search.lower()}%")
        if city:
            query += " AND favorite_city = ?"
            params.append(city)
        if event_type:
            query += " AND favorite_event_type = ?"
            params.append(event_type)
        row = self.conn.execute(query, params).fetchone()
        return row['cnt'] if row else 0
    def get_distinct_cities(self) -> List[str]:
        rows = self.conn.execute("""
            SELECT DISTINCT favorite_city FROM customers
            WHERE favorite_city IS NOT NULL AND favorite_city != ''
            ORDER BY favorite_city
        """).fetchall()
        return [r['favorite_city'] for r in rows]
    def get_distinct_event_types(self) -> List[str]:
        rows = self.conn.execute("""
            SELECT DISTINCT favorite_event_type FROM customers
            WHERE favorite_event_type IS NOT NULL AND favorite_event_type != ''
            ORDER BY favorite_event_type
        """).fetchall()
        return [r['favorite_event_type'] for r in rows]
    # === Event-Scoped Customer Profiles ===
    def upsert_event_profile(self, profile: dict):
        """Insert or update a customer_event_profiles row."""
        self.conn.execute("""
            INSERT INTO customer_event_profiles
                (email, event_type, city, orders_in_scope, tickets_in_scope, spent_in_scope,
                 events_in_scope, first_order_date, last_order_date, days_since_last,
                 avg_order_value, avg_tickets_per_order, avg_days_between_orders,
                 avg_days_before_event, timing_segment, rfm_r, rfm_f, rfm_m, rfm_segment,
                 ltv_score, is_superspreader, is_vip, churn_risk_level, days_until_churn,
                 gap_ratio, price_sensitivity, social_influence_score, cross_event_affinity,
                 buying_momentum, purchase_velocity, upgrade_likelihood, daypart_preference,
                 group_size_segment, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(email, event_type, city) DO UPDATE SET
                orders_in_scope=excluded.orders_in_scope,
                tickets_in_scope=excluded.tickets_in_scope,
                spent_in_scope=excluded.spent_in_scope,
                events_in_scope=excluded.events_in_scope,
                first_order_date=excluded.first_order_date,
                last_order_date=excluded.last_order_date,
                days_since_last=excluded.days_since_last,
                avg_order_value=excluded.avg_order_value,
                avg_tickets_per_order=excluded.avg_tickets_per_order,
                avg_days_between_orders=excluded.avg_days_between_orders,
                avg_days_before_event=excluded.avg_days_before_event,
                timing_segment=excluded.timing_segment,
                rfm_r=excluded.rfm_r, rfm_f=excluded.rfm_f, rfm_m=excluded.rfm_m,
                rfm_segment=excluded.rfm_segment,
                ltv_score=excluded.ltv_score,
                is_superspreader=excluded.is_superspreader,
                is_vip=excluded.is_vip,
                churn_risk_level=excluded.churn_risk_level,
                days_until_churn=excluded.days_until_churn,
                gap_ratio=excluded.gap_ratio,
                price_sensitivity=excluded.price_sensitivity,
                social_influence_score=excluded.social_influence_score,
                cross_event_affinity=excluded.cross_event_affinity,
                buying_momentum=excluded.buying_momentum,
                purchase_velocity=excluded.purchase_velocity,
                upgrade_likelihood=excluded.upgrade_likelihood,
                daypart_preference=excluded.daypart_preference,
                group_size_segment=excluded.group_size_segment,
                updated_at=excluded.updated_at
        """, (
            profile['email'], profile['event_type'], profile['city'],
            profile['orders_in_scope'], profile['tickets_in_scope'], profile['spent_in_scope'],
            profile['events_in_scope'], profile['first_order_date'], profile['last_order_date'],
            profile['days_since_last'], profile['avg_order_value'], profile['avg_tickets_per_order'],
            profile['avg_days_between_orders'], profile['avg_days_before_event'],
            profile['timing_segment'], profile['rfm_r'], profile['rfm_f'], profile['rfm_m'],
            profile['rfm_segment'], profile['ltv_score'],
            profile['is_superspreader'], profile['is_vip'],
            profile['churn_risk_level'], profile['days_until_churn'], profile['gap_ratio'],
            profile.get('price_sensitivity', 0), profile.get('social_influence_score', 0),
            profile.get('cross_event_affinity', 0), profile.get('buying_momentum'),
            profile.get('purchase_velocity', 0), profile.get('upgrade_likelihood', 0),
            profile.get('daypart_preference'), profile.get('group_size_segment'),
            datetime.now().isoformat()
        ))
        self._maybe_commit()

    def get_event_profiles(self, event_type: str, city: str,
                           segment: str = None, min_ltv: float = None,
                           superspreaders_only: bool = False,
                           vips_only: bool = False,
                           churn_levels: list = None,
                           momentum: str = None,
                           group_size: str = None,
                           min_social_influence: float = None,
                           timing_segment: str = None,
                           limit: int = 5000) -> List[dict]:
        """Query customer_event_profiles scoped to a specific event type + city.
        This is the primary CRM query — every audience comes through here."""
        query = """
            SELECT cep.*, c.total_orders as global_orders, c.total_spent as global_spent,
                   c.total_events as global_events, c.favorite_event_type, c.favorite_city,
                   c.event_types, c.cities, c.events_attended
            FROM customer_event_profiles cep
            JOIN customers c ON cep.email = c.email
            WHERE cep.event_type = ? AND cep.city = ?
        """
        params: list = [event_type, city]
        if segment:
            query += " AND cep.rfm_segment = ?"
            params.append(segment)
        if min_ltv is not None:
            query += " AND cep.ltv_score >= ?"
            params.append(min_ltv)
        if superspreaders_only:
            query += " AND cep.is_superspreader = 1"
        if vips_only:
            query += " AND cep.is_vip = 1"
        if churn_levels:
            ph = ','.join(['?' for _ in churn_levels])
            query += f" AND cep.churn_risk_level IN ({ph})"
            params.extend(churn_levels)
        if momentum:
            query += " AND cep.buying_momentum = ?"
            params.append(momentum)
        if group_size:
            query += " AND cep.group_size_segment = ?"
            params.append(group_size)
        if min_social_influence is not None:
            query += " AND cep.social_influence_score >= ?"
            params.append(min_social_influence)
        if timing_segment:
            query += " AND cep.timing_segment = ?"
            params.append(timing_segment)
        query += " ORDER BY cep.ltv_score DESC LIMIT ?"
        params.append(limit)
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]

    def get_event_profile_segment_counts(self, event_type: str, city: str) -> Dict[str, int]:
        """Segment counts scoped to a specific event type + city."""
        rows = self.conn.execute("""
            SELECT rfm_segment, COUNT(*) as cnt
            FROM customer_event_profiles
            WHERE event_type = ? AND city = ? AND rfm_segment IS NOT NULL
            GROUP BY rfm_segment
        """, (event_type, city)).fetchall()
        return {r['rfm_segment']: r['cnt'] for r in rows}

    def get_event_profile_stats(self, event_type: str, city: str) -> dict:
        """Summary stats for an event type + city audience."""
        row = self.conn.execute("""
            SELECT COUNT(*) as total_customers,
                   SUM(CASE WHEN is_superspreader = 1 THEN 1 ELSE 0 END) as superspreaders,
                   SUM(CASE WHEN is_vip = 1 THEN 1 ELSE 0 END) as vips,
                   SUM(CASE WHEN churn_risk_level IN ('critical', 'urgent') THEN 1 ELSE 0 END) as churn_risk,
                   AVG(ltv_score) as avg_ltv,
                   SUM(spent_in_scope) as total_spent,
                   AVG(avg_tickets_per_order) as avg_tickets,
                   AVG(price_sensitivity) as avg_price_sensitivity,
                   AVG(social_influence_score) as avg_social_influence,
                   AVG(purchase_velocity) as avg_purchase_velocity,
                   SUM(CASE WHEN buying_momentum = 'accelerating' THEN 1 ELSE 0 END) as accelerating_count,
                   SUM(CASE WHEN buying_momentum = 'decelerating' THEN 1 ELSE 0 END) as decelerating_count,
                   SUM(CASE WHEN buying_momentum = 'dormant' THEN 1 ELSE 0 END) as dormant_count
            FROM customer_event_profiles
            WHERE event_type = ? AND city = ?
        """, (event_type, city)).fetchone()
        return dict(row) if row else {}

    def get_segment_counts(self, event_type: str = None, city: str = None) -> Dict[str, int]:
        """Get segment counts, optionally scoped to an event type/city."""
        query = """
            SELECT rfm_segment, COUNT(*) as cnt
            FROM customers
            WHERE rfm_segment IS NOT NULL AND rfm_segment != ''
        """
        params: list = []
        if event_type and city:
            query += " AND (event_types LIKE ? OR cities LIKE ?)"
            params.extend([f'%"{event_type}"%', f'%"{city}"%'])
        elif event_type:
            query += " AND event_types LIKE ?"
            params.append(f'%"{event_type}"%')
        elif city:
            query += " AND cities LIKE ?"
            params.append(f'%"{city}"%')
        query += " GROUP BY rfm_segment"
        rows = self.conn.execute(query, params).fetchall()
        return {r['rfm_segment']: r['cnt'] for r in rows}
    def get_high_value_customers(self, event_type: str = None, city: str = None,
                                 min_ltv: float = 50, limit: int = 500) -> List[dict]:
        """Get high-value customers for targeting, optionally filtered by affinity."""
        query = "SELECT * FROM customers WHERE ltv_score >= ?"
        params = [min_ltv]
        if event_type:
            query += " AND event_types LIKE ?"
            params.append(f'%"{event_type}"%')
        if city:
            query += " AND cities LIKE ?"
            params.append(f'%"{city}"%')
        query += " ORDER BY ltv_score DESC LIMIT ?"
        params.append(limit)
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]
    def get_at_risk_customers(self, min_orders: int = 2, min_days_inactive: int = 180,
                               event_type: str = None, city: str = None) -> List[dict]:
        """Get customers who used to be active but haven't purchased recently.
        Optionally filter to customers relevant to a specific event type/city."""
        query = """
            SELECT * FROM customers
            WHERE total_orders >= ? AND days_since_last >= ?
        """
        params: list = [min_orders, min_days_inactive]
        if event_type and city:
            query += " AND (event_types LIKE ? OR cities LIKE ?)"
            params.extend([f'%"{event_type}"%', f'%"{city}"%'])
        elif event_type:
            query += " AND event_types LIKE ?"
            params.append(f'%"{event_type}"%')
        elif city:
            query += " AND cities LIKE ?"
            params.append(f'%"{city}"%')
        query += " ORDER BY total_spent DESC"
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]
    # === Intelligence Queries ===
    def get_cross_sell_candidates(self, event_type: str, city: str,
                                   exclude_event_ids: list = None,
                                   exclude_emails: set = None,
                                   limit: int = 2000) -> List[dict]:
        """Find customers who attended OTHER event types in same city — cross-sell targets.
        E.g., Beer Fest buyers who might like Cocktail Fest."""
        rows = self.conn.execute("""
            SELECT DISTINCT o.email, e.event_type, e.city, e.name as event_name
            FROM orders o
            JOIN events e ON o.event_id = e.event_id
            WHERE e.city = ? AND e.event_type != ? AND e.event_type IS NOT NULL
            ORDER BY o.order_timestamp DESC
        """, (city, event_type)).fetchall()
        # Group by email, track which event types they've attended
        email_types = defaultdict(set)
        for r in rows:
            email_types[r['email']].add(r['event_type'])
        # Get customer records in batch
        emails = [e for e in email_types if (not exclude_emails or e not in exclude_emails)][:limit * 2]
        if not emails:
            return []
        cust_map = {}
        batch_size = 500
        for i in range(0, len(emails), batch_size):
            batch = emails[i:i + batch_size]
            ph = ','.join(['?' for _ in batch])
            cust_rows = self.conn.execute(
                f"SELECT * FROM customers WHERE email IN ({ph})", batch
            ).fetchall()
            for c in cust_rows:
                cust_map[c['email']] = dict(c)
        results = []
        for email in emails:
            cust = cust_map.get(email)
            if cust:
                cust['attended_types'] = list(email_types[email])
                results.append(cust)
            if len(results) >= limit:
                break
        results.sort(key=lambda x: -(x.get('ltv_score', 0) or 0))
        return results

    def get_multi_ticket_buyers(self, min_avg_tickets: float = 1.5,
                                event_type: str = None, city: str = None) -> List[dict]:
        """Find super-spreaders who match a specific event's city/type.
        Filters at SQL level to avoid returning irrelevant global data."""
        query = """
            SELECT * FROM customers
            WHERE avg_tickets_per_order >= ? AND total_orders >= 2
        """
        params: list = [min_avg_tickets]
        if event_type and city:
            query += " AND (event_types LIKE ? OR cities LIKE ?)"
            params.extend([f'%"{event_type}"%', f'%"{city}"%'])
        elif event_type:
            query += " AND event_types LIKE ?"
            params.append(f'%"{event_type}"%')
        elif city:
            query += " AND cities LIKE ?"
            params.append(f'%"{city}"%')
        query += " ORDER BY avg_tickets_per_order DESC, total_spent DESC"
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]

    def get_promo_code_stats(self, event_id: str = None) -> List[dict]:
        """Get promo code usage stats — which codes drive sales and at what discount."""
        if event_id:
            rows = self.conn.execute("""
                SELECT promo_code, COUNT(*) as uses, SUM(ticket_count) as tickets,
                       SUM(gross_amount) as revenue, AVG(gross_amount) as avg_order,
                       COUNT(DISTINCT email) as unique_buyers
                FROM orders
                WHERE event_id = ? AND promo_code IS NOT NULL AND promo_code != ''
                GROUP BY promo_code
                ORDER BY uses DESC
            """, (event_id,)).fetchall()
        else:
            rows = self.conn.execute("""
                SELECT promo_code, COUNT(*) as uses, SUM(ticket_count) as tickets,
                       SUM(gross_amount) as revenue, AVG(gross_amount) as avg_order,
                       COUNT(DISTINCT email) as unique_buyers
                FROM orders
                WHERE promo_code IS NOT NULL AND promo_code != ''
                GROUP BY promo_code
                ORDER BY uses DESC
            """).fetchall()
        return [dict(r) for r in rows]

    def get_purchase_velocity(self, event_id: str) -> dict:
        """Analyze purchase timing patterns for an event's historical buyers."""
        event = self.get_event(event_id)
        if not event:
            return {}
        # Get orders for this event with timing data
        rows = self.conn.execute("""
            SELECT days_before_event, COUNT(*) as order_count, SUM(ticket_count) as tickets,
                   SUM(gross_amount) as revenue
            FROM orders
            WHERE event_id = ? AND days_before_event IS NOT NULL
            GROUP BY days_before_event
            ORDER BY days_before_event DESC
        """, (event_id,)).fetchall()
        return [dict(r) for r in rows]

    def get_churn_risk_customers(self, lookback_window: int = 90,
                                 event_type: str = None, city: str = None) -> List[dict]:
        """Find customers approaching their churn point based on purchase gap patterns.
        If avg_days_between_orders is 120 and they're at 100 days since last, they're at risk.
        Optionally filter to customers relevant to a specific event type/city."""
        query = """
            SELECT *,
                   CASE WHEN avg_days_between_orders > 0
                        THEN CAST(days_since_last AS REAL) / avg_days_between_orders
                        ELSE 0 END as gap_ratio
            FROM customers
            WHERE total_orders >= 2
              AND avg_days_between_orders > 0
              AND days_since_last >= (avg_days_between_orders * 0.7)
        """
        params: list = []
        if event_type and city:
            query += " AND (event_types LIKE ? OR cities LIKE ?)"
            params.extend([f'%"{event_type}"%', f'%"{city}"%'])
        elif event_type:
            query += " AND event_types LIKE ?"
            params.append(f'%"{event_type}"%')
        elif city:
            query += " AND cities LIKE ?"
            params.append(f'%"{city}"%')
        query += " ORDER BY gap_ratio DESC"
        rows = self.conn.execute(query, params).fetchall()
        results = []
        for r in rows:
            d = dict(r)
            gap_ratio = d.get('gap_ratio', 0) or 0
            avg_gap = d.get('avg_days_between_orders', 0) or 0
            days_since = d.get('days_since_last', 0) or 0
            # Predict days until churn (when gap_ratio reaches 2.0 = missed 2 cycles)
            churn_threshold = avg_gap * 2.0
            days_until_churn = max(0, int(churn_threshold - days_since))
            d['gap_ratio'] = round(gap_ratio, 2)
            d['days_until_churn'] = days_until_churn
            d['save_window'] = 'critical' if days_until_churn < 14 else 'urgent' if days_until_churn < 30 else 'watch' if days_until_churn < 60 else 'healthy'
            results.append(d)
        return results

    def get_vip_customers(self, min_events: int = 3, min_spent: float = 200,
                           limit: int = 100,
                           event_type: str = None, city: str = None) -> List[dict]:
        """Identify VIP customers — top spenders with high attendance.
        Optionally filter to customers relevant to a specific event type/city."""
        query = """
            SELECT * FROM customers
            WHERE total_events >= ? AND total_spent >= ?
        """
        params: list = [min_events, min_spent]
        if event_type and city:
            query += " AND (event_types LIKE ? OR cities LIKE ?)"
            params.extend([f'%"{event_type}"%', f'%"{city}"%'])
        elif event_type:
            query += " AND event_types LIKE ?"
            params.append(f'%"{event_type}"%')
        elif city:
            query += " AND cities LIKE ?"
            params.append(f'%"{city}"%')
        query += " ORDER BY total_spent DESC LIMIT ?"
        params.append(limit)
        rows = self.conn.execute(query, params).fetchall()
        return [dict(r) for r in rows]

    def get_event_ticket_types(self, event_id: str) -> List[dict]:
        """Break down ticket types for an event — GA vs VIP vs Early Bird etc."""
        rows = self.conn.execute("""
            SELECT ticket_type, COUNT(*) as orders, SUM(ticket_count) as tickets,
                   SUM(gross_amount) as revenue, AVG(gross_amount) as avg_price,
                   AVG(days_before_event) as avg_days_before
            FROM orders
            WHERE event_id = ? AND ticket_type IS NOT NULL AND ticket_type != ''
            GROUP BY ticket_type
            ORDER BY tickets DESC
        """, (event_id,)).fetchall()
        return [dict(r) for r in rows]

    def get_segment_ticket_preferences(self) -> dict:
        """Which RFM segments prefer which ticket tiers?"""
        rows = self.conn.execute("""
            SELECT c.rfm_segment, o.ticket_type, COUNT(*) as count,
                   AVG(o.gross_amount) as avg_price
            FROM orders o
            JOIN customers c ON lower(o.email) = c.email
            WHERE o.ticket_type IS NOT NULL AND o.ticket_type != ''
              AND c.rfm_segment IS NOT NULL AND c.rfm_segment != ''
            GROUP BY c.rfm_segment, o.ticket_type
            ORDER BY c.rfm_segment, count DESC
        """).fetchall()
        result = defaultdict(list)
        for r in rows:
            result[r['rfm_segment']].append({
                'ticket_type': r['ticket_type'],
                'count': r['count'],
                'avg_price': round(r['avg_price'], 2)
            })
        return dict(result)

    # === Targeting ===
    def get_event_buyers(self, event_id: str) -> set:
        """Get set of emails that have orders for a specific event."""
        rows = self.conn.execute(
            "SELECT DISTINCT lower(email) as email FROM orders WHERE event_id = ?",
            (event_id,)
        ).fetchall()
        return {r['email'] for r in rows}
    def get_pattern_event_ids(self, pattern: str, exclude_ids: list = None) -> List[str]:
        """Get all event IDs matching a pattern name (for finding past editions)."""
        rows = self.conn.execute("SELECT event_id, name FROM events").fetchall()
        matched = []
        for r in rows:
            candidate = _normalize_event_pattern(r['name'], include_season=False)
            if candidate == pattern or pattern in candidate or candidate in pattern:
                if not exclude_ids or r['event_id'] not in exclude_ids:
                    matched.append(r['event_id'])
        return matched
    def get_past_attendees_not_purchased(self, event_id: str, event_name: str,
                                          limit: int = 2000,
                                          current_buyer_emails: set = None,
                                          exclude_event_ids: list = None) -> List[dict]:
        """Find customers who attended past editions of this event but haven't bought this year's.

        Args:
            current_buyer_emails: Pre-computed set of buyer emails to exclude (for grouped events).
                                  If None, looks up buyers for event_id only.
            exclude_event_ids: All current-year event_ids to exclude from "past" events.
                               If None, only excludes event_id.
        """
        # Get current buyers — use provided set or look up single event
        current_buyers = current_buyer_emails if current_buyer_emails is not None else self.get_event_buyers(event_id)
        # Get pattern for this event (no season — match across all seasons)
        pattern = _normalize_event_pattern(event_name, include_season=False)
        # Find all past event IDs with same pattern
        ids_to_exclude = exclude_event_ids or [event_id]
        past_event_ids = self.get_pattern_event_ids(pattern, exclude_ids=ids_to_exclude)
        if not past_event_ids:
            return []
        # Get all past attendee emails
        placeholders = ','.join(['?' for _ in past_event_ids])
        rows = self.conn.execute(f"""
            SELECT DISTINCT lower(o.email) as email,
                   COUNT(DISTINCT o.event_id) as past_editions,
                   SUM(o.gross_amount) as past_spent,
                   MAX(o.order_timestamp) as last_purchase
            FROM orders o
            WHERE o.event_id IN ({placeholders})
            GROUP BY lower(o.email)
            ORDER BY past_spent DESC
        """, past_event_ids).fetchall()
        # Filter out current buyers
        eligible = [r for r in rows if r['email'] not in current_buyers]
        if not eligible:
            return []
        # Batch fetch customer records (fixes N+1 query)
        emails_to_fetch = [r['email'] for r in eligible[:limit * 2]]
        cust_map = {}
        batch_size = 500
        for i in range(0, len(emails_to_fetch), batch_size):
            batch = emails_to_fetch[i:i + batch_size]
            ph = ','.join(['?' for _ in batch])
            cust_rows = self.conn.execute(
                f"SELECT * FROM customers WHERE email IN ({ph})", batch
            ).fetchall()
            for c in cust_rows:
                cust_map[c['email']] = dict(c)
        results = []
        for r in eligible:
            cust = cust_map.get(r['email'])
            if cust:
                cust['past_editions'] = r['past_editions']
                cust['past_event_spent'] = r['past_spent']
                cust['last_event_purchase'] = r['last_purchase']
                results.append(cust)
            if len(results) >= limit:
                break
        return results
    def get_city_prospects(self, city: str, exclude_emails: set = None,
                           limit: int = 1000) -> List[dict]:
        """Get customers in a city who might be interested (bought other events there)."""
        rows = self.conn.execute("""
            SELECT * FROM customers
            WHERE favorite_city = ? AND ltv_score >= 20
            ORDER BY ltv_score DESC
            LIMIT ?
        """, (city, limit)).fetchall()
        results = []
        for r in rows:
            if exclude_emails and r['email'] in exclude_emails:
                continue
            results.append(dict(r))
        return results
    def get_type_prospects(self, event_type: str, city: str = '',
                           exclude_emails: set = None,
                           limit: int = 1000) -> List[dict]:
        """Get customers who like this event type AND are in the same city."""
        if city:
            # Primary: same city + same type (strongest signal)
            rows = self.conn.execute("""
                SELECT * FROM customers
                WHERE (favorite_event_type = ? OR event_types LIKE ?)
                  AND favorite_city = ?
                  AND ltv_score >= 20
                ORDER BY ltv_score DESC
                LIMIT ?
            """, (event_type, f'%"{event_type}"%', city, limit)).fetchall()
        else:
            rows = self.conn.execute("""
                SELECT * FROM customers
                WHERE (favorite_event_type = ? OR event_types LIKE ?)
                  AND ltv_score >= 20
                ORDER BY ltv_score DESC
                LIMIT ?
            """, (event_type, f'%"{event_type}"%', limit)).fetchall()
        results = []
        for r in rows:
            if exclude_emails and r['email'] in exclude_emails:
                continue
            results.append(dict(r))
        return results
    # === Snapshots ===
    def save_snapshot(self, event_id: str, snapshot_date: str, days_before: int,
                      tickets: int, revenue: float, tickets_today: int = 0,
                      revenue_today: float = 0, orders_today: int = 0,
                      sell_through: float = 0, spend: float = 0):
        with self.transaction() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO daily_snapshots
                (event_id, snapshot_date, days_before_event, tickets_cumulative,
                 revenue_cumulative, tickets_that_day, revenue_that_day,
                 orders_that_day, sell_through_pct, ad_spend_cumulative)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (event_id, snapshot_date, days_before, tickets, revenue,
                  tickets_today, revenue_today, orders_today, sell_through, spend))
    def get_snapshots(self, event_id: str) -> List[dict]:
        rows = self.conn.execute("""
            SELECT * FROM daily_snapshots
            WHERE event_id = ?
            ORDER BY days_before_event DESC
        """, (event_id,)).fetchall()
        return [dict(r) for r in rows]
    def get_snapshot_at_days(self, event_id: str, days_before: int) -> Optional[dict]:
        row = self.conn.execute("""
            SELECT * FROM daily_snapshots
            WHERE event_id = ? AND ABS(days_before_event - ?) <= 2
            ORDER BY ABS(days_before_event - ?) LIMIT 1
        """, (event_id, days_before, days_before)).fetchone()
        return dict(row) if row else None
    # === Pacing Curves ===
    def save_curve(self, pattern: str, event_type: str, source_events: List[str],
                   curve_data: dict, avg_final: float):
        with self.transaction() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO pacing_curves
                (pattern, event_type, source_events, curve_data,
                 avg_final_sell_through, sample_count, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                pattern, event_type, json.dumps(source_events),
                json.dumps(curve_data), avg_final, len(source_events),
                datetime.now().isoformat()
            ))
    def get_curve(self, pattern: str) -> Optional[dict]:
        row = self.conn.execute("SELECT * FROM pacing_curves WHERE pattern = ?", (pattern,)).fetchone()
        if not row:
            return None
        return {
            'pattern': row['pattern'],
            'event_type': row['event_type'],
            'source_events': json.loads(row['source_events']),
            'curve_data': {int(k): v for k, v in json.loads(row['curve_data']).items()},
            'avg_final_sell_through': row['avg_final_sell_through'],
            'sample_count': row['sample_count']
        }
    def get_all_curves(self) -> List[dict]:
        rows = self.conn.execute("SELECT pattern FROM pacing_curves").fetchall()
        return [self.get_curve(r['pattern']) for r in rows]
    # === Ad Spend ===
    def save_ad_spend(self, event_id: str, campaign_id: str, campaign_name: str,
                      spend_date: str, spend: Optional[float],
                      impressions: Optional[int] = None, clicks: Optional[int] = None):
        self.save_ad_spend_batch([
            (event_id, campaign_id, campaign_name, spend_date, spend, impressions, clicks)
        ])

    def save_ad_spend_batch(self, rows: list):
        """Merge observed metrics atomically; missing fields never erase facts.

        Keep the existing edition assignment key. Reattribution/deduplication is
        handled by the edition pipeline, not by a destructive schema migration.
        Zero and downward provider restatements are observed values and apply.
        """
        if not rows:
            return
        with self.transaction() as conn:
            conn.executemany("""
                INSERT INTO ad_spend
                (event_id, campaign_id, campaign_name, spend_date, spend, impressions, clicks)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id, spend_date, campaign_id) DO UPDATE SET
                    campaign_name = COALESCE(excluded.campaign_name, ad_spend.campaign_name),
                    spend = COALESCE(excluded.spend, ad_spend.spend),
                    impressions = COALESCE(excluded.impressions, ad_spend.impressions),
                    clicks = COALESCE(excluded.clicks, ad_spend.clicks)
            """, rows)

    def get_spend_status(self, event_id: str) -> str:
        """Determine the spend data status for an event.

        Returns one of:
            'current_has_spend'  - recent spend data exists with spend > 0
            'current_zero_spend' - recent data exists but spend is $0
            'stale'              - data exists but latest spend_date is old
            'no_records'         - no ad_spend rows for this event
            'unavailable'        - ad_spend table doesn't exist or query failed
        """
        try:
            row = self.conn.execute(
                "SELECT MAX(spend_date) as latest_date, "
                "       SUM(spend) as total_spend, "
                "       COUNT(*) as cnt, COUNT(spend) as observed "
                "FROM ad_spend WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            if not row or int(row["cnt"]) == 0:
                return "no_records"
            if int(row["observed"]) != int(row["cnt"]):
                return "unavailable"
            latest_date_str = row["latest_date"]
            if not latest_date_str:
                return "no_records"
            try:
                latest_date = date.fromisoformat(str(latest_date_str))
            except (ValueError, TypeError):
                return "stale"
            days_since = (date.today() - latest_date).days
            if days_since > 3:
                return "stale"
            total = float(row["total_spend"] or 0)
            return "current_has_spend" if total > 0 else "current_zero_spend"
        except Exception:
            return "unavailable"
    # === Festival-edition spend reads ===
    #
    # Spend is STORED once, on one canonical raw row per edition (see
    # canonical_edition_event). That is a storage detail and must not leak into
    # business interpretation: Meta advertises the festival, so every
    # constituent day and session of an edition shares one paid-media context.
    # These readers resolve an edition's spend from ANY of its rows, without
    # copying a single stored dollar.
    def edition_sibling_ids(self, event_id: str) -> List[str]:
        """Every raw event_id belonging to the same festival edition."""
        row = self.conn.execute(
            "SELECT name, event_date FROM events WHERE event_id = ?", (event_id,)
        ).fetchone()
        if not row:
            return [event_id]
        key = festival_edition_key(row['name'], row['event_date'])
        if key is None:
            return [event_id]
        siblings = []
        for r in self.conn.execute("SELECT event_id, name, event_date FROM events"):
            if festival_edition_key(r['name'], r['event_date']) == key:
                siblings.append(r['event_id'])
        return siblings or [event_id]

    def _sum_spend_over(self, event_ids: List[str]) -> float:
        if not event_ids:
            return 0.0
        marks = ','.join('?' * len(event_ids))
        row = self.conn.execute(
            f"SELECT COALESCE(SUM(spend), 0) AS total FROM ad_spend "
            f"WHERE event_id IN ({marks})", event_ids).fetchone()
        return float(row['total']) if row else 0.0

    def get_edition_spend(self, event_id: str) -> float:
        """Festival-edition spend, resolvable from any constituent row.

        Counted once: the edition's rows share a single stored spend stream, so
        summing across siblings returns that stream, not a multiple of it.
        """
        return self._sum_spend_over(self.edition_sibling_ids(event_id))

    def get_edition_tickets(self, event_id: str) -> int:
        """Tickets across the whole edition — the denominator festival CAC needs.

        Advertising is bought at festival level, so dividing festival spend by a
        single day's tickets would overstate CAC for that day.
        """
        ids = self.edition_sibling_ids(event_id)
        marks = ','.join('?' * len(ids))
        row = self.conn.execute(
            f"SELECT COALESCE(SUM(ticket_count), 0) AS t FROM orders "
            f"WHERE event_id IN ({marks})", ids).fetchone()
        return int(row['t']) if row else 0

    def get_edition_spend_status(self, event_id: str) -> str:
        """Edition spend is untrusted if any stored constituent is incomplete."""
        priority = {'current_has_spend': 5, 'current_zero_spend': 4,
                    'stale': 3, 'no_records': 2, 'unavailable': 1}
        best = 'no_records'
        for eid in self.edition_sibling_ids(event_id):
            status = self.get_spend_status(eid)
            if status == 'unavailable':
                return 'unavailable'
            if priority.get(status, 0) > priority.get(best, 0):
                best = status
        return best

    def get_edition_spend_at_days_out(self, event_id: str, days_before: int) -> float:
        """Cumulative edition spend at T-N, resolvable from any constituent row.

        Snapshots are per raw row and only the canonical row carries spend, so
        this takes the maximum across siblings rather than the sum: the others
        contribute 0 and summing would still be correct, but max is robust if a
        historical edition was synced before canonical-row storage existed.
        """
        best = 0.0
        for eid in self.edition_sibling_ids(event_id):
            best = max(best, self.get_event_spend_at_days_out(eid, days_before))
        return best

    def get_event_spend(self, event_id: str) -> float:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(spend), 0) as total FROM ad_spend WHERE event_id = ?",
            (event_id,)
        ).fetchone()
        return row['total'] if row else 0
    def get_event_spend_at_days_out(self, event_id: str, days_before: int) -> float:
        """Get cumulative ad spend at a specific days-out point from snapshots."""
        row = self.conn.execute("""
            SELECT ad_spend_cumulative FROM daily_snapshots
            WHERE event_id = ? AND ABS(days_before_event - ?) <= 2
            ORDER BY ABS(days_before_event - ?) LIMIT 1
        """, (event_id, days_before, days_before)).fetchone()
        return float(row['ad_spend_cumulative']) if row and row['ad_spend_cumulative'] else 0.0
    def get_event_daily_spend(self, event_id: str):
        """Get all daily spend records for an event."""
        rows = self.conn.execute("""
            SELECT spend_date, spend, campaign_name, impressions, clicks
            FROM ad_spend WHERE event_id = ?
            ORDER BY spend_date ASC
        """, (event_id,)).fetchall()
        return [dict(r) for r in rows]
    def get_meta_sync_status(self) -> dict:
        """Get summary of Meta ad spend data in the system."""
        row = self.conn.execute("""
            SELECT COUNT(DISTINCT event_id) as events,
                   COUNT(DISTINCT campaign_id) as campaigns,
                   COALESCE(SUM(spend), 0) as total_spend,
                   MIN(spend_date) as earliest,
                   MAX(spend_date) as latest
            FROM ad_spend
        """).fetchone()
        return dict(row) if row else {}

    def backfill_ad_spend_into_snapshots(self):
        """Backfill ad_spend_cumulative into daily_snapshots from the ad_spend table.

        For each event that has ad_spend records, computes the running cumulative
        spend by date and updates matching daily_snapshot rows.
        """
        event_ids = [r['event_id'] for r in self.conn.execute(
            "SELECT DISTINCT event_id FROM ad_spend"
        ).fetchall()]
        updated = 0
        for event_id in event_ids:
            # Get all daily spend for this event, ordered by date
            daily_spend = self.conn.execute("""
                SELECT spend_date, SUM(spend) as day_total
                FROM ad_spend WHERE event_id = ?
                GROUP BY spend_date ORDER BY spend_date
            """, (event_id,)).fetchall()
            if not daily_spend:
                continue
            # Build cumulative spend by date
            cumulative = 0.0
            spend_by_date = {}
            for row in daily_spend:
                cumulative += row['day_total']
                spend_by_date[row['spend_date']] = cumulative
            # Also fill forward: for snapshot dates after the last spend date,
            # the cumulative stays at the final total
            final_cumulative = cumulative
            # Get all snapshot dates for this event
            snapshots = self.conn.execute("""
                SELECT snapshot_date FROM daily_snapshots
                WHERE event_id = ? ORDER BY snapshot_date
            """, (event_id,)).fetchall()
            with self.transaction() as conn:
                running_spend = 0.0
                for snap in snapshots:
                    snap_date = snap['snapshot_date']
                    if snap_date in spend_by_date:
                        running_spend = spend_by_date[snap_date]
                    elif snap_date > max(spend_by_date.keys()) if spend_by_date else False:
                        running_spend = final_cumulative
                    # For dates before any spend, running_spend stays at 0 or last known
                    # We need to find the latest spend date <= snap_date
                    else:
                        # Find the most recent spend_date <= snap_date
                        best = 0.0
                        for sd, cum in spend_by_date.items():
                            if sd <= snap_date:
                                best = cum
                        running_spend = best
                    conn.execute("""
                        UPDATE daily_snapshots SET ad_spend_cumulative = ?
                        WHERE event_id = ? AND snapshot_date = ?
                    """, (round(running_spend, 2), event_id, snap_date))
                    updated += 1
        log.info(f"Backfilled ad_spend_cumulative into {updated} snapshot rows for {len(event_ids)} events")
# =============================================================================
# EVENTBRITE SYNC
# =============================================================================
class EventbriteSync:
    """Complete Eventbrite API integration."""
    BASE_URL = "https://www.eventbriteapi.com/v3"
    def __init__(self, api_key: str, db: Database):
        self.api_key = api_key
        self.db = db
        from provider_reads import ReadOnlySession
        self.session = ReadOnlySession()
        self.session.headers['Authorization'] = f'Bearer {api_key}'
        self._org_id = None
    def _get(self, endpoint: str, params: dict = None) -> dict:
        url = f"{self.BASE_URL}{endpoint}"
        response = self.session.get(url, params=params or {}, timeout=90)
        if response.status_code != 200:
            # Never log provider bodies: they may echo credentials or PII.
            raise RuntimeError(f"Eventbrite API error {response.status_code}")
        return response.json()
    def _paginate(self, endpoint: str, params: dict = None, require_complete: bool = False) -> List[dict]:
        params = dict(params or {})
        results = []
        seen = set()
        while True:
            response = self._get(endpoint, params)
            if require_complete and (not isinstance(response.get('orders'), list) or
                    not isinstance(response.get('pagination'), dict) or
                    not isinstance(response['pagination'].get('has_more_items'), bool)):
                raise RuntimeError('Eventbrite order pagination completeness is unverified')
            for key in ['events', 'orders', 'attendees', 'organizations']:
                if key in response:
                    results.extend(response[key])
                    break
            pagination = response.get('pagination', {})
            if pagination.get('has_more_items'):
                continuation = pagination.get('continuation')
                if not continuation or continuation in seen:
                    raise RuntimeError("Eventbrite pagination did not advance")
                seen.add(continuation)
                params['continuation'] = continuation
            else:
                break
        return results
    def get_org_id(self) -> str:
        if self._org_id:
            return self._org_id
        user = self._get('/users/me/')
        orgs = self._get(f"/users/{user['id']}/organizations/")
        if not orgs.get('organizations'):
            raise Exception("No organizations found")
        self._org_id = orgs['organizations'][0]['id']
        return self._org_id
    def sync_all(self, years_back: int = 2) -> dict:
        """Sync everything: events, orders, build snapshots and customers."""
        results = {'events': 0, 'orders': 0, 'customers': 0, 'curves': 0, 'errors': [], 'event_evidence': []}
        cutoff = datetime.now() - timedelta(days=years_back * 365)
        # Integrity probe. Stored ticket totals essentially never fall, so a
        # material drop across a sync means a write destroyed data rather than
        # recorded it. The incident this guards against was invisible precisely
        # because nothing ever compared before with after.
        tickets_before = self.db.event_ticket_totals()
        unknown_before = self.db.unknown_ticket_count_orders()
        # Get all events
        log.info("Fetching events from Eventbrite...")
        events = self._paginate(
            f'/organizations/{self.get_org_id()}/events/',
            {'status': 'live,started,ended,completed', 'order_by': 'start_desc',
             'expand': 'venue,ticket_availability'}
        )
        log.info(f"Found {len(events)} events")
        for event_data in events:
            try:
                event = self._parse_event(event_data)
                if not event:
                    continue
                event_date = datetime.fromisoformat(event['event_date'])
                if event_date < cutoff:
                    continue
                # Determine status
                if event_date.date() > date.today():
                    event['status'] = 'upcoming'
                elif event_date.date() == date.today():
                    event['status'] = 'live'
                else:
                    event['status'] = 'completed'
                self.db.upsert_event(event)
                results['events'] += 1
                # Get orders
                log.info(f"  Syncing: {event['name']}")
                receipt = {'event_id': str(event['event_id']), 'status': 'incomplete'}
                results['event_evidence'].append(receipt)
                from datetime import timezone as utc_timezone
                read_started = datetime.now(utc_timezone.utc).isoformat()
                parsed_ids = []
                fields_observed = True
                orders = self._paginate(f"/events/{event['event_id']}/orders/", {'expand': 'attendees'}, require_complete=True)
                # Fetch the complete provider page series before taking a write
                # lock. Reuse the existing transaction boundary so a large event
                # performs one durable commit, not one fsync for every order.
                # A failed parse/write restores the previous event order data.
                with self.db.deferred_commit():
                    for order_data in orders:
                        order = self._parse_order(order_data, event['event_id'], event_date)
                        if order:
                            self.db.insert_order(order)
                            parsed_ids.append(str(order['order_id']))
                            fields_observed = fields_observed and order.get('ticket_count') is not None and order.get('gross_amount') is not None
                results['orders'] += len(parsed_ids)
                # Build snapshots for completed events
                if event['status'] == 'completed':
                    # Read the MERGED row back. `event` is parse output, which
                    # deliberately carries None for anything this response did
                    # not observe; downstream consumers expect real values.
                    # Passing the parse dict straight through made an
                    # unobserved capacity blow up _build_snapshots.
                    stored = self.db.get_event(event['event_id']) or event
                    self._build_snapshots(event['event_id'], event_date.date(),
                                          stored.get('capacity') or 0)
                from sales_evidence import event_receipt
                receipt.update(event_receipt(self.db, event['event_id'], len(orders),
                    parsed_ids, tickets_before.get(event['event_id'], 0), read_started, fields_observed))
            except Exception as e:
                results['errors'].append(str(e))
                log.error(f"  Error: {e}")
        # ── Integrity check, before anything downstream trusts this data ──
        regressions = self.db.ticket_total_regressions(
            tickets_before, self.db.event_ticket_totals())
        unknown_after = self.db.unknown_ticket_count_orders()
        results['integrity'] = {
            'ticket_total_regressions': regressions,
            'events_with_ticket_loss': len(regressions),
            'tickets_lost': sum(r['lost'] for r in regressions),
            'orders_with_unknown_ticket_count': unknown_after,
            'unknown_ticket_count_delta': unknown_after - unknown_before,
        }
        if regressions:
            log.error(
                "INTEGRITY: %d event(s) LOST tickets during this sync (%d total). "
                "Stored counts should not fall — investigate before trusting the "
                "dashboard. Worst: %s",
                len(regressions), results['integrity']['tickets_lost'],
                ', '.join(f"{r['event_id']} {r['before']}->{r['after']}"
                          for r in regressions[:5]))
        if unknown_after > unknown_before:
            log.warning(
                "INTEGRITY: orders with an unobserved ticket count rose %d -> %d. "
                "The attendees expansion is returning empty; counts are honest but "
                "incomplete.", unknown_before, unknown_after)

        # Build customer profiles
        log.info("Building customer profiles...")
        results['customers'] = self._build_all_customers()
        # Build pacing curves
        log.info("Building pacing curves...")
        results['curves'] = self._build_curves()
        return results
    # Patterns that indicate non-event items (vendor fees, payment links, etc.)
    JUNK_PATTERNS = [
        'vendor fee', 'vendor payment', 'payment link', 'vendor registration',
        'vendor', 'sponsor fee', 'sponsorship payment', 'booth fee',
        'exhibitor fee', 'exhibitor registration', 'exhibitor payment', 'vendor app',
        'test event', 'do not use', 'draft event'
    ]
    @classmethod
    def _is_junk_event(cls, name: str) -> bool:
        """Filter out vendor fees, payment links, and other non-consumer events."""
        name_lower = name.lower().strip()
        for pattern in cls.JUNK_PATTERNS:
            if pattern in name_lower:
                return True
        return False
    def _parse_event(self, data: dict) -> Optional[dict]:
        event_id = data.get('id')
        if not event_id:
            return None
        name = data.get('name', {})
        if isinstance(name, dict):
            name = name.get('text', '')
        # Filter out junk events (vendor fees, payment links, etc.)
        if not name or self._is_junk_event(name):
            log.debug(f"Skipping junk event: {name}")
            return None
        start = data.get('start', {})
        event_date = start.get('local') or start.get('utc', '')
        if not event_date:
            return None
        # Parse date
        try:
            event_date = datetime.fromisoformat(event_date.replace('Z', '+00:00')).replace(tzinfo=None)
        except:
            return None
        # venue and ticket_availability are expansions. When they are absent
        # this response simply did not observe city or capacity — it is not
        # evidence that the event moved to nowhere with room for no one. None
        # lets upsert_event keep what is already stored.
        venue = data.get('venue') or {}
        address = venue.get('address') or {}
        city = address.get('city') or None
        capacity = data.get('capacity')
        if not capacity:
            capacity = (data.get('ticket_availability') or {}).get('total_capacity')
        return {
            'event_id': event_id,
            'name': name,
            'event_type': self._infer_type(name),
            'city': city,
            'event_date': event_date.isoformat(),
            'capacity': capacity or None,
            'platform': 'eventbrite'
        }
    # Eventbrite marks a withdrawn attendee rather than removing it, so the
    # attendees array still contains refunded and cancelled people. Counting
    # the raw length treats every refund as a ticket still sold, which
    # overstates tickets, revenue, sell-through and pacing, and understates
    # CAC. Nothing in this codebase looked at these flags.
    _DEAD_ATTENDEE_STATUSES = {'deleted', 'refunded', 'cancelled', 'canceled',
                               'not attending', 'abandoned'}

    @classmethod
    def _live_attendees(cls, attendees: List[dict]) -> List[dict]:
        """Attendees that represent a ticket actually held.

        Conservative by design: an attendee is dropped only when Eventbrite
        SAYS it is refunded, cancelled or deleted. A payload that omits these
        fields entirely (older records, or an expansion that returns a thin
        shape) keeps every attendee, so a missing flag can never silently
        delete tickets the way a missing expansion once silently created them.
        """
        live = []
        for a in attendees or []:
            if not isinstance(a, dict):
                continue
            if a.get('cancelled') or a.get('refunded'):
                continue
            status = str(a.get('status') or '').strip().lower()
            if status in cls._DEAD_ATTENDEE_STATUSES:
                continue
            live.append(a)
        return live

    def _parse_order(self, data: dict, event_id: str, event_date: datetime) -> Optional[dict]:
        order_id = data.get('id')
        created = data.get('created', '')
        if not order_id or not created:
            return None
        raw_email = data.get('email')
        email = raw_email.lower().strip() if isinstance(raw_email, str) else ''
        if not email:
            attendees = data.get('attendees') or []
            if attendees and isinstance(attendees[0], dict):
                profile = attendees[0].get('profile') or {}
                raw_email = profile.get('email') if isinstance(profile, dict) else None
                email = raw_email.lower().strip() if isinstance(raw_email, str) else ''
        if not email:
            return None
        try:
            order_date = datetime.fromisoformat(created.replace('Z', '+00:00')).replace(tzinfo=None)
            days_before = max(0, (event_date - order_date).days)
        except Exception:
            # An unusable timestamp used to become datetime.now(), which moved
            # the sale to today and bent the whole pacing curve. A row we cannot
            # place on the timeline is not written at all; whatever is already
            # stored for this order stays.
            log.warning(f"Order {order_id}: unparseable created date {created!r} — skipped")
            return None

        # Anything below comes from an OPTIONAL part of the payload. None means
        # "not observed in this response", never "zero" or "one". insert_order
        # preserves the stored value for those. Inventing a default here is what
        # silently rewrote real ticket counts to 1 and would have zeroed revenue
        # the same way if `costs` had been the field that blinked.
        costs = data.get('costs') or {}
        gross = (costs.get('gross') or {}).get('major_value')
        net = (costs.get('net') or {}).get('major_value')
        attendees = data.get('attendees') or []
        live = self._live_attendees(attendees)

        return {
            'order_id': order_id,
            'event_id': event_id,
            'email': email,
            'order_timestamp': order_date.isoformat(),
            'ticket_count': len(live) if attendees else None,
            'gross_amount': float(gross) if gross is not None else None,
            'net_amount': float(net) if net is not None else None,
            'ticket_type': (live or attendees)[0].get('ticket_class_name') if attendees else None,
            'promo_code': data.get('promo_code'),
            'days_before_event': days_before,
        }
    def _infer_type(self, name: str) -> str:
        name_lower = name.lower()
        for t in ['beer', 'wine', 'cocktail', 'whiskey', 'coffee', 'margarita', 'taco']:
            if t in name_lower:
                return t
        return 'other'
    def _build_snapshots(self, event_id: str, event_date: date, capacity: int):
        """Build daily snapshots from orders, including ad spend."""
        orders = self.db.get_orders_for_event(event_id)
        if not orders:
            return
        daily = defaultdict(list)
        for o in orders:
            try:
                d = datetime.fromisoformat(o['order_timestamp']).date()
                daily[d].append(o)
            except:
                pass
        if not daily:
            return
        # Pre-load ad spend by date for this event
        ad_spend_rows = self.db.conn.execute("""
            SELECT spend_date, SUM(spend) as day_total
            FROM ad_spend WHERE event_id = ?
            GROUP BY spend_date ORDER BY spend_date
        """, (event_id,)).fetchall()
        ad_spend_by_date = {r['spend_date']: r['day_total'] for r in ad_spend_rows}
        cumulative_tickets = 0
        cumulative_revenue = 0
        cumulative_spend = 0.0
        first_date = min(daily.keys())
        current = first_date
        while current <= event_date:
            days_before = (event_date - current).days
            day_orders = daily.get(current, [])
            tickets_today = sum(o['ticket_count'] for o in day_orders if o.get('ticket_count') is not None)
            revenue_today = sum((o.get('gross_amount') or 0) for o in day_orders)
            cumulative_tickets += tickets_today
            cumulative_revenue += revenue_today
            cumulative_spend += ad_spend_by_date.get(current.isoformat(), 0)
            sell_through = (cumulative_tickets / capacity * 100) if capacity > 0 else 0
            self.db.save_snapshot(
                event_id, current.isoformat(), days_before,
                cumulative_tickets, cumulative_revenue,
                tickets_today, revenue_today, len(day_orders), sell_through,
                spend=round(cumulative_spend, 2)
            )
            current += timedelta(days=1)
    def _build_all_customers(self) -> int:
        """Build customer profiles from all orders.

        Reads every customer's orders in a single grouped query rather than
        one query per address. The per-customer loop made this phase scale
        with customer count badly enough to exceed gunicorn's 120s worker
        timeout, so the worker was killed mid-build and the whole Eventbrite
        sync restarted — customers were never written at all.

        Profile output is unchanged: same orders per customer, same order,
        same quintiles.
        """
        emails = self.db.get_all_emails()
        count = 0
        # One query for every customer's orders, keyed the same way
        # get_orders_for_customer() keys its lookup.
        orders_by_email = self.db.get_orders_grouped_by_customer()
        # Get global stats for RFM scoring
        all_customers_data = []
        for email in emails:
            orders = orders_by_email.get((email or '').lower().strip(), [])
            if orders:
                total_spent = sum(o['gross_amount'] for o in orders if o.get('gross_amount') is not None)
                last_date = max(o['order_timestamp'] for o in orders)
                try:
                    days_since = (datetime.now() - datetime.fromisoformat(last_date)).days
                except:
                    days_since = 999
                all_customers_data.append({
                    'email': email,
                    'orders': orders,
                    'total_spent': total_spent,
                    'days_since': days_since,
                    'order_count': len(orders)
                })
        # Calculate RFM quintiles
        if all_customers_data:
            recency_values = sorted([c['days_since'] for c in all_customers_data])
            frequency_values = sorted([c['order_count'] for c in all_customers_data])
            monetary_values = sorted([c['total_spent'] for c in all_customers_data])
            def get_quintile(value, sorted_list, reverse=False):
                n = len(sorted_list)
                if n == 0:
                    return 3
                # bisect_left on a sorted list returns the index of the first
                # occurrence — the same answer list.index() gave, without the
                # linear scan. Called three times per customer against lists
                # as long as the customer base, the old form made this phase
                # quadratic; it dominated even the per-customer queries.
                idx = bisect.bisect_left(sorted_list, value)
                if idx == n or sorted_list[idx] != value:
                    idx = 0  # preserves the old `else 0` for absent values
                pct = idx / n
                if reverse:
                    pct = 1 - pct
                if pct >= 0.8:
                    return 5
                elif pct >= 0.6:
                    return 4
                elif pct >= 0.4:
                    return 3
                elif pct >= 0.2:
                    return 2
                return 1
        # One transaction for the whole phase. Per-row commits made this the
        # dominant cost of the rebuild, and a mid-phase failure used to leave
        # customers half old and half new; now it rolls back whole.
        with self.db.deferred_commit():
            for c_data in all_customers_data:
                customer = self._build_customer_profile(
                    c_data['email'], c_data['orders'],
                    get_quintile(c_data['days_since'], recency_values, reverse=True),
                    get_quintile(c_data['order_count'], frequency_values),
                    get_quintile(c_data['total_spent'], monetary_values)
                )
                if customer:
                    self.db.upsert_customer(customer)
                    count += 1
        # After building global profiles, build event-scoped profiles
        self._build_event_profiles()
        return count

    def _build_event_profiles(self):
        """Build per-(event_type, city) customer profiles from orders.
        This is the heart of the CRM — every segment label is scoped to a specific
        event type + city combination so retargeting never commingles data."""
        log.info("Building event-scoped customer profiles...")
        # Fetch all orders joined with event metadata in one query
        rows = self.db.conn.execute("""
            SELECT o.email, o.order_timestamp, o.ticket_count, o.gross_amount,
                   o.days_before_event, e.event_type, e.city, e.name as event_name,
                   e.event_id
            FROM orders o
            JOIN events e ON o.event_id = e.event_id
            WHERE e.event_type IS NOT NULL AND e.event_type != ''
              AND e.city IS NOT NULL AND e.city != ''
            ORDER BY o.email, e.event_type, e.city, o.order_timestamp
        """).fetchall()
        if not rows:
            log.info("No orders with event_type/city metadata — skipping event profiles")
            return
        # Group by (email, event_type, city)
        from itertools import groupby
        keyfunc = lambda r: (r['email'], r['event_type'], r['city'])
        groups = defaultdict(list)
        for r in rows:
            groups[(r['email'], r['event_type'], r['city'])].append(dict(r))
        # Per-scope RFM: collect stats for quintile calculation
        scope_stats = []  # (email, event_type, city, days_since, order_count, total_spent)
        for (email, etype, city), orders in groups.items():
            total_spent = sum(o['gross_amount'] or 0 for o in orders)
            last_date = max(o['order_timestamp'] for o in orders)
            try:
                days_since = (datetime.now() - datetime.fromisoformat(last_date)).days
            except:
                days_since = 999
            scope_stats.append({
                'key': (email, etype, city),
                'days_since': days_since,
                'order_count': len(orders),
                'total_spent': total_spent,
            })
        # Calculate per-scope RFM quintiles (across all customers in ALL scopes together)
        recency_vals = sorted([s['days_since'] for s in scope_stats])
        frequency_vals = sorted([s['order_count'] for s in scope_stats])
        monetary_vals = sorted([s['total_spent'] for s in scope_stats])
        def _quintile(value, sorted_list, reverse=False):
            n = len(sorted_list)
            if n == 0:
                return 3
            # Binary search for position
            lo, hi = 0, n - 1
            while lo <= hi:
                mid = (lo + hi) // 2
                if sorted_list[mid] < value:
                    lo = mid + 1
                elif sorted_list[mid] > value:
                    hi = mid - 1
                else:
                    lo = mid
                    break
            pct = lo / n
            if reverse:
                pct = 1 - pct
            if pct >= 0.8: return 5
            elif pct >= 0.6: return 4
            elif pct >= 0.4: return 3
            elif pct >= 0.2: return 2
            return 1
        # Cross-event affinity needs, per profile, the distinct event types a
        # customer bought in a city and the distinct event types that city
        # offers. Both were queried inside the loop below — two statements per
        # profile, and the first matched on LOWER(o.email), which no index can
        # serve, so every profile provoked a full scan of orders joined to
        # events. Precomputing both in one pass makes the loop pure Python.
        #
        # Deliberately unfiltered: unlike the query that builds `rows` above,
        # the originals did not exclude null or empty event_type, and a null
        # counts as a distinct type in the denominator. Lowercasing stays in
        # SQL so the key matches LOWER() exactly rather than approximately.
        types_by_customer_city = defaultdict(set)
        types_by_city = defaultdict(set)
        lower_email_of = {}
        for r in self.db.conn.execute("""
            SELECT o.email AS raw_email, LOWER(o.email) AS lower_email,
                   e.city AS city, e.event_type AS event_type
            FROM orders o
            JOIN events e ON o.event_id = e.event_id
        """).fetchall():
            lower_email_of[r['raw_email']] = r['lower_email']
            types_by_customer_city[(r['lower_email'], r['city'])].add(r['event_type'])
        for r in self.db.conn.execute(
            "SELECT city, event_type FROM events"
        ).fetchall():
            types_by_city[r['city']].add(r['event_type'])

        # Build quintile lookup
        quintile_map = {}
        for s in scope_stats:
            k = s['key']
            quintile_map[k] = {
                'rfm_r': _quintile(s['days_since'], recency_vals, reverse=True),
                'rfm_f': _quintile(s['order_count'], frequency_vals),
                'rfm_m': _quintile(s['total_spent'], monetary_vals),
            }
        # Build and upsert each profile
        count = 0
        # One transaction for the whole phase, matching the global phase above.
        # 64,997 individual commits made this the slowest part of the rebuild;
        # a mid-phase failure now discards the phase instead of leaving a mix
        # of old and new scoped profiles.
        with self.db.deferred_commit():
            for (email, etype, city), orders in groups.items():
                n_orders = len(orders)
                total_tickets = sum(o['ticket_count'] for o in orders if o.get('ticket_count') is not None)
                total_spent = sum(o['gross_amount'] or 0 for o in orders)
                event_ids = set(o['event_id'] for o in orders)
                timestamps = [o['order_timestamp'] for o in orders]
                first_date = min(timestamps)
                last_date = max(timestamps)
                try:
                    days_since = (datetime.now() - datetime.fromisoformat(last_date)).days
                except:
                    days_since = 0
                avg_order = total_spent / n_orders if n_orders > 0 else 0
                avg_tickets = total_tickets / n_orders if n_orders > 0 else 0
                # Days between orders (scoped)
                avg_gap = 0
                if n_orders > 1:
                    try:
                        sorted_dates = sorted([datetime.fromisoformat(t) for t in timestamps])
                        gaps = [(sorted_dates[i+1] - sorted_dates[i]).days for i in range(len(sorted_dates)-1)]
                        avg_gap = sum(gaps) / len(gaps) if gaps else 0
                    except:
                        avg_gap = 0
                # Avg days before event (scoped)
                dbefore = [o['days_before_event'] for o in orders if o['days_before_event'] is not None]
                avg_days_before = sum(dbefore) / len(dbefore) if dbefore else 0
                # Timing segment
                if avg_days_before >= 45: timing = 'super_early_bird'
                elif avg_days_before >= 28: timing = 'early_bird'
                elif avg_days_before >= 14: timing = 'planner'
                elif avg_days_before >= 7: timing = 'spontaneous'
                else: timing = 'last_minute'
                # Scoped RFM
                q = quintile_map.get((email, etype, city), {'rfm_r': 3, 'rfm_f': 3, 'rfm_m': 3})
                rfm_r, rfm_f, rfm_m = q['rfm_r'], q['rfm_f'], q['rfm_m']
                if rfm_r >= 4 and rfm_f >= 4 and rfm_m >= 4: segment = 'champion'
                elif rfm_r >= 3 and rfm_f >= 3: segment = 'loyal'
                elif rfm_r >= 3 and rfm_f <= 2: segment = 'potential'
                elif rfm_r <= 2 and rfm_f >= 3 and rfm_m >= 3: segment = 'at_risk'
                elif rfm_r <= 2 and rfm_f <= 2: segment = 'hibernating'
                else: segment = 'other'
                # Scoped LTV
                ltv_score = ((rfm_r * 15) + (rfm_f * 10) + (rfm_m * 15) + min(25, n_orders * 5)) / 2.25
                ltv_score = min(100, max(0, ltv_score))
                # Superspreader flag (avg 1.5+ tickets per order, 2+ orders in scope)
                is_superspreader = 1 if avg_tickets >= 1.5 and n_orders >= 2 else 0
                # VIP flag (3+ events in scope, $200+ spent in scope)
                is_vip = 1 if len(event_ids) >= 3 and total_spent >= 200 else 0
                # Churn risk (scoped)
                churn_risk_level = None
                days_until_churn = None
                gap_ratio = 0.0
                if n_orders >= 2 and avg_gap > 0 and days_since >= (avg_gap * 0.7):
                    gap_ratio = days_since / avg_gap
                    churn_threshold = avg_gap * 2.0
                    days_until_churn = max(0, int(churn_threshold - days_since))
                    if days_until_churn < 14: churn_risk_level = 'critical'
                    elif days_until_churn < 30: churn_risk_level = 'urgent'
                    elif days_until_churn < 60: churn_risk_level = 'watch'
                    else: churn_risk_level = 'healthy'

                # ---- BEHAVIORAL MICRO-SEGMENTS ----
                # 1. Price sensitivity: check for promo usage
                price_sensitivity = 0.0
                promo_orders = sum(1 for o in orders if o.get('promo_code'))
                if n_orders > 0:
                    price_sensitivity = min(1.0, promo_orders / n_orders)

                # 2. Social influence score: based on group size, frequency, and recency
                social_influence_score = min(100, (avg_tickets * n_orders * max(1, 5 - rfm_r)) * 2)

                # 3. Cross-event affinity: distinct event types in this city
                cross_event_affinity = 0.0
                if etype and city:
                    customer_events = types_by_customer_city.get(
                        (lower_email_of.get(email, email.lower()), city), ()
                    )
                    event_types_in_city = types_by_city.get(city, ())
                    if event_types_in_city:
                        cross_event_affinity = len(customer_events) / len(event_types_in_city)

                # 4. Buying momentum: compare order gaps
                buying_momentum = 'new'
                if n_orders >= 2 and avg_gap > 0:
                    try:
                        sorted_dates = sorted([datetime.fromisoformat(t) for t in timestamps])
                        if len(sorted_dates) >= 2:
                            last_gap = (sorted_dates[-1] - sorted_dates[-2]).days
                            if last_gap < avg_gap * 0.7:
                                buying_momentum = 'accelerating'
                            elif last_gap <= avg_gap * 1.3:
                                buying_momentum = 'stable'
                            elif last_gap > avg_gap * 1.3:
                                buying_momentum = 'decelerating'
                            elif days_since > avg_gap * 2:
                                buying_momentum = 'dormant'
                    except:
                        pass
                elif n_orders == 1:
                    buying_momentum = 'new'
                elif days_since > avg_gap * 2 if avg_gap > 0 else False:
                    buying_momentum = 'dormant'

                # 5. Purchase velocity: orders per year
                tenure_days = (datetime.now() - datetime.fromisoformat(first_date)).days if first_date else 1
                purchase_velocity = min(12, (n_orders / (tenure_days / 365)) if tenure_days > 0 else 0)

                # 6. Upgrade likelihood: based on last order vs average
                upgrade_likelihood = 0.0
                if n_orders > 0 and avg_order > 0:
                    last_order_amount = max(o['gross_amount'] or 0 for o in orders)
                    upgrade_likelihood = min(1.0, (last_order_amount / avg_order - 1) if avg_order > 0 else 0)

                # 7. Daypart preference: from event times (if available)
                daypart_preference = None
                # This requires event start time data; if not available, set to NULL

                # 8. Group size segment
                group_size_segment = 'solo'
                if avg_tickets < 1.5: group_size_segment = 'solo'
                elif avg_tickets < 2.5: group_size_segment = 'duo'
                elif avg_tickets < 5.5: group_size_segment = 'small_group'
                else: group_size_segment = 'large_group'

                self.db.upsert_event_profile({
                    'email': email, 'event_type': etype, 'city': city,
                    'orders_in_scope': n_orders, 'tickets_in_scope': total_tickets,
                    'spent_in_scope': total_spent, 'events_in_scope': len(event_ids),
                    'first_order_date': first_date, 'last_order_date': last_date,
                    'days_since_last': days_since, 'avg_order_value': round(avg_order, 2),
                    'avg_tickets_per_order': round(avg_tickets, 2),
                    'avg_days_between_orders': round(avg_gap, 1),
                    'avg_days_before_event': round(avg_days_before, 1),
                    'timing_segment': timing,
                    'rfm_r': rfm_r, 'rfm_f': rfm_f, 'rfm_m': rfm_m,
                    'rfm_segment': segment, 'ltv_score': round(ltv_score, 1),
                    'is_superspreader': is_superspreader, 'is_vip': is_vip,
                    'churn_risk_level': churn_risk_level,
                    'days_until_churn': days_until_churn,
                    'gap_ratio': round(gap_ratio, 2),
                    'price_sensitivity': round(price_sensitivity, 2),
                    'social_influence_score': round(social_influence_score, 1),
                    'cross_event_affinity': round(cross_event_affinity, 2),
                    'buying_momentum': buying_momentum,
                    'purchase_velocity': round(purchase_velocity, 2),
                    'upgrade_likelihood': round(upgrade_likelihood, 2),
                    'daypart_preference': daypart_preference,
                    'group_size_segment': group_size_segment,
                })
                count += 1
        log.info(f"Built {count} event-scoped customer profiles across {len(set((e,c) for (_, e, c) in groups.keys()))} scopes")

    def _build_customer_profile(self, email: str, orders: List[dict],
                                 rfm_r: int, rfm_f: int, rfm_m: int) -> Optional[Customer]:
        if not orders:
            return None
        total_orders = len(orders)
        total_tickets = sum(o['ticket_count'] for o in orders if o.get('ticket_count') is not None)
        total_spent = sum(o['gross_amount'] for o in orders if o.get('gross_amount') is not None)
        # Dates
        timestamps = [o['order_timestamp'] for o in orders if o.get('order_timestamp')]
        first_date = min(timestamps) if timestamps else ''
        last_date = max(timestamps) if timestamps else ''
        try:
            first_dt = datetime.fromisoformat(first_date)
            last_dt = datetime.fromisoformat(last_date)
            days_since = (datetime.now() - last_dt).days
            tenure = (datetime.now() - first_dt).days
        except:
            days_since = 0
            tenure = 0
        # Averages
        avg_order = total_spent / total_orders if total_orders > 0 else 0
        avg_tickets = total_tickets / total_orders if total_orders > 0 else 0
        # Days between orders
        if total_orders > 1:
            try:
                sorted_dates = sorted([datetime.fromisoformat(t) for t in timestamps])
                gaps = [(sorted_dates[i+1] - sorted_dates[i]).days for i in range(len(sorted_dates)-1)]
                avg_gap = sum(gaps) / len(gaps) if gaps else 0
            except:
                avg_gap = 0
        else:
            avg_gap = 0
        # Event preferences
        event_types = defaultdict(int)
        cities = defaultdict(int)
        events_attended = []
        days_before_list = []
        for o in orders:
            if o.get('event_type'):
                event_types[o['event_type']] += 1
            if o.get('city'):
                cities[o['city']] += 1
            if o.get('event_name') and o['event_name'] not in events_attended:
                events_attended.append(o['event_name'])
            if o.get('days_before_event') is not None:
                days_before_list.append(o['days_before_event'])
        favorite_type = max(event_types, key=event_types.get) if event_types else ''
        favorite_city = max(cities, key=cities.get) if cities else ''
        # Timing segment
        avg_days_before = sum(days_before_list) / len(days_before_list) if days_before_list else 0
        if avg_days_before >= 45:
            timing = 'super_early_bird'
        elif avg_days_before >= 28:
            timing = 'early_bird'
        elif avg_days_before >= 14:
            timing = 'planner'
        elif avg_days_before >= 7:
            timing = 'spontaneous'
        else:
            timing = 'last_minute'
        # RFM Segment
        if rfm_r >= 4 and rfm_f >= 4 and rfm_m >= 4:
            segment = 'champion'
        elif rfm_r >= 3 and rfm_f >= 3:
            segment = 'loyal'
        elif rfm_r >= 3 and rfm_f <= 2:
            segment = 'potential'
        elif rfm_r <= 2 and rfm_f >= 3 and rfm_m >= 3:
            segment = 'at_risk'
        elif rfm_r <= 2 and rfm_f <= 2:
            segment = 'hibernating'
        else:
            segment = 'other'
        # LTV Score (0-100)
        ltv_score = (
            (rfm_r * 15) +  # Max 75
            (rfm_f * 10) +  # Max 50
            (rfm_m * 15) +  # Max 75
            min(25, total_orders * 5)  # Bonus for order count
        ) / 2.25  # Normalize to ~100
        ltv_score = min(100, max(0, ltv_score))
        # Projected LTV (simple: avg order * expected future orders)
        expected_orders_per_year = 365 / avg_gap if avg_gap > 0 else 1
        ltv_projected = avg_order * expected_orders_per_year * 2  # 2-year projection
        return Customer(
            email=email,
            total_orders=total_orders,
            total_tickets=total_tickets,
            total_spent=total_spent,
            total_events_attended=len(events_attended),
            first_order_date=first_date,
            last_order_date=last_date,
            days_since_last_order=days_since,
            customer_tenure_days=tenure,
            avg_order_value=avg_order,
            avg_tickets_per_order=avg_tickets,
            avg_days_between_orders=avg_gap,
            avg_days_before_event=avg_days_before,
            favorite_event_type=favorite_type,
            favorite_city=favorite_city,
            event_types=dict(event_types),
            cities=dict(cities),
            events_attended=events_attended,
            timing_segment=timing,
            rfm_recency=rfm_r,
            rfm_frequency=rfm_f,
            rfm_monetary=rfm_m,
            rfm_segment=segment,
            ltv_score=ltv_score,
            ltv_projected=ltv_projected
        )
    def _build_curves(self) -> int:
        """Build pacing curves from completed events."""
        events = self.db.get_past_events()
        # Group by pattern
        patterns = defaultdict(list)
        for e in events:
            pattern = self._get_pattern(e['name'])
            patterns[pattern].append(e)
        curves_built = 0
        for pattern, pattern_events in patterns.items():
            if len(pattern_events) < 1:
                continue
            # Collect snapshots
            all_points = defaultdict(list)
            source_events = []
            final_sell_throughs = []
            for event in pattern_events:
                snapshots = self.db.get_snapshots(event['event_id'])
                if not snapshots:
                    continue
                source_events.append(event['name'])
                # Get final sell-through
                if event['capacity'] > 0:
                    final_tickets = self.db.get_event_tickets(event['event_id'])
                    final_sell_throughs.append(final_tickets / event['capacity'] * 100)
                for snap in snapshots:
                    days = snap['days_before_event']
                    st = snap['sell_through_pct']
                    all_points[days].append(st)
            if not all_points or not source_events:
                continue
            # Calculate curve
            curve_data = {}
            for days, values in all_points.items():
                values_sorted = sorted(values)
                n = len(values_sorted)
                curve_data[days] = {
                    'median': statistics.median(values_sorted),
                    'p25': values_sorted[max(0, n // 4 - 1)] if n >= 4 else values_sorted[0],
                    'p75': values_sorted[min(n - 1, 3 * n // 4)] if n >= 4 else values_sorted[-1],
                    'samples': n
                }
            avg_final = statistics.mean(final_sell_throughs) if final_sell_throughs else 0
            self.db.save_curve(
                pattern, pattern_events[0].get('event_type', 'other'),
                source_events, curve_data, avg_final
            )
            curves_built += 1
        return curves_built
    def _get_pattern(self, name: str) -> str:
        """Extract pattern from event name, resolving aliases."""
        p = _normalize_event_pattern(name, include_season=True)
        return PATTERN_ALIASES.get(p, p)
# =============================================================================
# META ADS SYNC
# =============================================================================
class MetaAdsSync:
    """Integrates with Meta Marketing API to pull ad spend data for events."""
    BASE_URL = "https://graph.facebook.com/v24.0"

    # Alias map: campaign abbreviation -> list of event name fragments it could match
    # This allows campaigns named "DBF" to match "District Beer Fest" events, etc.
    EVENT_ALIASES = {
        # Abbreviation -> event name patterns (lowercase)
        'dbf': ['district beer fest'],
        'dcock': ['dc cocktail', 'official dc cocktail'],
        'pcock': ['philly cocktail'],
        'dccf': ['dc coffee'],
        # 'dcf' means DALLAS coffee, not DC. It previously pointed at DC; no
        # live campaign uses the token, so this is latent cleanup rather than a
        # correction to spend already recorded.
        'dcf': ['dallas coffee'],
        'acf': ['austin coffee'],
        'pcf': ['philly coffee'],
        # 'scf' is Seattle only. It used to also claim San Francisco, which made
        # one token reach two different cities. San Francisco has 'sfcf'/'sf'.
        'scf': ['seattle coffee'],
        'sea': ['seattle coffee'],
        # 'seacf' is a live variant in the production ad account alongside
        # 'sea' and 'scf'. Without it those campaigns matched nothing and their
        # spend was dropped rather than misattributed.
        'seacf': ['seattle coffee'],
        'sfcf': ['san francisco coffee', 'sf coffee'],
        'sf': ['sf coffee', 'san francisco coffee'],
        'sdcf': ['san diego coffee'],
        'sd': ['san diego coffee'],
        # NYC runs whiskey, margarita, cocktail and beer events too, so only the
        # coffee-qualified tokens are aliased. A bare 'nyc' would be unsafe.
        'nyccf': ['nyc coffee', 'nyc craft coffee'],
        'nycf': ['nyc coffee', 'nyc craft coffee'],
        'dalcf': ['dallas coffee'],
        'dal': ['dallas coffee'],
        'dallas': ['dallas coffee'],
        'dcwf': ['dc wine fest'],
        'pwf': ['philly wine fest'],
        'dcmr': ['dc margarita rumble'],
        'nycmr': ['nyc margarita rumble'],
        'dcmm': ['dc margarita march'],
        'nycmm': ['nyc margarita march'],
        'pmm': ['philly margarita march'],
        'dcww': ['dc whiskey walk'],
        'pww': ['philly whiskey walk'],
        'nycww': ['nyc whiskey walk'],
        'pbf': ['philly beer fest'],
        'mermaid': ['mermaid city fest'],
        'bbb': ['bacon beer bourbon', 'bacon, beer, bourbon'],
        'dcwfs': ['dc wine fest spring'],
        'dcwff': ['dc wine fest fall'],
        'pwfs': ['philly wine fest spring'],
        'pwff': ['philly wine fest fall'],
    }

    def __init__(self, access_token: str, ad_account_id: str, db: Database):
        self.access_token = access_token
        self.ad_account_id = ad_account_id.replace('act_', '')
        self.db = db
        self.session = requests.Session()
        self.session.headers['Authorization'] = f'Bearer {access_token}'
    def _api_get(self, url: str, params: dict = None):
        """Bound retries and fail the sync rather than publish partial data.

        Graph pagination may include an access token in the URL. Remove it;
        authentication belongs only in the session header, never in logs.
        """
        import time
        parsed = urlsplit(url)
        if (parsed.scheme != 'https' or parsed.hostname != 'graph.facebook.com'
                or parsed.username or parsed.password or parsed.port not in (None, 443)):
            raise ValueError("Unexpected Meta pagination origin")
        query = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True)
                 if k.lower() != 'access_token']
        url = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query), ''))
        params = {k: v for k, v in (params or {}).items() if k.lower() != 'access_token'}
        for attempt in range(3):
            try:
                resp = self.session.get(url, params=params, timeout=30, allow_redirects=False)
                if resp.status_code == 429:
                    wait = int(resp.headers.get('Retry-After', 60 * (attempt + 1)))
                    log.warning(f"Meta API rate limited, waiting {wait}s")
                    if attempt < 2:
                        time.sleep(min(max(wait, 0), 120))
                    continue
                if 300 <= resp.status_code < 400:
                    raise RuntimeError("Meta API redirect rejected")
                resp.raise_for_status()
                data = resp.json()
                if not isinstance(data, dict) or 'error' in data:
                    raise RuntimeError("Invalid Meta API response")
                return data
            except Exception as e:
                log.error("Meta API attempt %s failed (%s)", attempt + 1, type(e).__name__)
                if attempt < 2:
                    time.sleep(2 ** attempt)
        raise RuntimeError("Meta API retry budget exhausted") from None

    @classmethod
    def _campaign_tokens(cls, text: str) -> str:
        """Expand only registered aliases with a complete year suffix.

        SFCF26 is a real campaign name. Arbitrary city words, numeric IDs,
        variant numbers and embedded substrings must not become new aliases.
        """
        words = cls._tokenize_name(text).split()
        expanded = []
        for word in words:
            match = re.fullmatch(r'([a-z]+)(20[2-3]\d|[2-3]\d)', word)
            if match and (match[1] in cls.EVENT_ALIASES or match[1] in {'spring', 'summer', 'fall', 'winter'}):
                expanded.extend((match[1], str(2000 + int(match[2]) % 100)))
            else:
                expanded.append(word)
        return ' '.join(expanded)

    @classmethod
    def _extract_year(cls, text: str) -> Optional[int]:
        """Return one unambiguous explicit or registered-alias year."""
        years = set(re.findall(r'\b(20[2-3]\d)\b', cls._campaign_tokens(text)))
        return int(next(iter(years))) if len(years) == 1 else None

    @staticmethod
    def _tokenize_name(text: str) -> str:
        """Lowercase `text` with punctuation reduced to a token boundary.

        Punctuation used to be DELETED rather than separated, which fused a
        delimiter's neighbours into a single token: "Instagram post:DCCF Less
        Labor..." normalised to "postdccf", so the 'dccf' alias was no longer a
        whole word and neither the abbreviation nor the reverse-alias strategy
        could see it. The identical campaign written "post: DCCF" matched
        normally, so attribution depended on whether a human typed a space --
        and the spend on the unspaced copies was silently dropped.

        Substituting a space keeps every alias reachable as a whole word.
        Collapsing the run matters too: deleting the ',' in "Bacon, Beer" left
        "bacon  beer" with a double space, which defeated the full-name
        substring test against the single-spaced cleaned event name. Both sides
        now normalise through here, so that class of mismatch cannot reappear.
        """
        return ' '.join(_PUNCT_RUN.sub(' ', text or '').split()).lower()

    def _clean_event_name(self, event_name: str) -> str:
        """Strip year, season, edition from event name and return lowercase cleaned version."""
        cleaned = re.sub(r'\b20\d{2}\b', '', event_name)
        for word in ['spring edition', 'fall edition', 'summer edition', 'winter edition',
                      'edition', 'spring', 'fall', 'summer', 'winter']:
            cleaned = re.sub(r'\b' + word + r'\b', '', cleaned, flags=re.IGNORECASE)
        return self._tokenize_name(cleaned)

    def _get_abbreviations(self, event_name: str) -> List[str]:
        """Get known abbreviations for this event from the alias map."""
        abbrevs = []
        event_lower = event_name.lower()
        for alias, patterns in self.EVENT_ALIASES.items():
            for pattern in patterns:
                if pattern in event_lower or event_lower in pattern:
                    abbrevs.append(alias)
                    break
        return abbrevs

    def _campaign_matches_event(self, campaign_name: str, event_name: str,
                               event_year: Optional[int] = None) -> Optional[str]:
        """Determine if a Meta campaign belongs to a specific event.

        Uses strict matching to avoid cross-event contamination:
        1. Full cleaned event name appears in campaign name
        2. ALL content words from event name appear in campaign name
        3. A known abbreviation appears as whole word in campaign name
        4. Reverse alias: campaign contains abbreviation that maps to this event

        Year safety rule: explicit years and known alias suffixes must
        match the event's year. Conflicting years are rejected. If the campaign has no year but the event does,
        name-matching proceeds but the caller decides edition preference.

        Returns the match reason string, or None if no match.
        """
        result = self._match_strategy(campaign_name, event_name, event_year=event_year)
        return result[1] if result else None

    def _match_strategy(self, campaign_name: str, event_name: str,
                        event_year: Optional[int] = None):
        """Same matching as _campaign_matches_event, but returns (strategy, reason).

        `strategy` is one of the _MATCH_RANK keys. _campaign_matches_event
        returns only the human-readable reason, and _MATCH_RANK was being looked
        up with that prose — so every match ranked 0 and strength ordering never
        applied. Keeping the reason for logs and returning the strategy
        separately makes the existing rank table work as intended.
        """
        cleaned = self._clean_event_name(event_name)
        if not cleaned:
            return None

        # --- Year gate ---
        cname_clean = self._campaign_tokens(campaign_name)
        years = set(re.findall(r'\b(20[2-3]\d)\b', cname_clean))
        if len(years) > 1:
            return None  # Conflicting year evidence needs review, never a guess.
        campaign_year = int(next(iter(years))) if years else None
        if campaign_year is not None and event_year is not None:
            if campaign_year != event_year:
                return None  # Hard reject: explicit year mismatch

        # Season is edition identity, not decoration. Expand seasonal aliases
        # before comparing so DCWFF and 'Fall' cannot match a spring edition.
        campaign_seasons = set(re.findall(r'\b(spring|summer|fall|winter)\b', cname_clean))
        for token in cname_clean.split():
            for alias_name in self.EVENT_ALIASES.get(token, []):
                campaign_seasons.update(re.findall(r'\b(spring|summer|fall|winter)\b', alias_name))
        event_seasons = set(re.findall(r'\b(spring|summer|fall|winter)\b', event_name.lower()))
        if len(campaign_seasons) > 1 or (campaign_seasons and event_seasons and campaign_seasons != event_seasons):
            return None

        match_reason = None
        strategy = None

        # Strategy 1: Full cleaned name is substring of campaign name
        if (' '+cleaned+' ') in (' '+cname_clean+' '):
            match_reason = f"full name '{cleaned}'"
            strategy = 'full_name'

        # Strategy 2: ALL content words present in campaign name
        if not match_reason:
            skip_words = {'the', 'of', 'and', 'in', 'at', 'for', 'a', 'an', 'festival', 'fest'}
            content_words = [w for w in cleaned.split() if w not in skip_words]
            if len(content_words) >= 2:
                cname_words_set = set(cname_clean.split())
                # Exact token or simple plural only. The loose form let a content
                # word match anywhere inside a campaign token, so "DC Coffee
                # Festival"'s ['dc', 'coffee'] matched an "SDCF ... coffee"
                # campaign ('dc' sits inside 's-dc-f') and San Diego spend was
                # attributed to DC. Prefix still absorbs the plurals and
                # possessives this was written for — austin/austins,
                # philly/phillys — without reaching into the middle of acronyms.
                # Short city tokens must be exact: DCF is Dallas, so a
                # prefix match on DC would steal Dallas coffee spend.
                if all(any(cword == cw or (len(cw) > 3 and cword == cw + "s")
                           for cword in cname_words_set)
                       for cw in content_words):
                    match_reason = f"all content words {content_words}"
                    strategy = 'content_words'

        # Strategy 3: Known abbreviation appears as whole word in campaign
        if not match_reason:
            abbrevs = self._get_abbreviations(event_name)
            cname_words = set(cname_clean.split())
            for abbr in abbrevs:
                if abbr in cname_words:
                    match_reason = f"abbreviation '{abbr}'"
                    strategy = 'abbreviation'
                    break

        # Strategy 4: Reverse alias — campaign word is an alias that maps to this event
        if not match_reason:
            event_lower = event_name.lower()
            cname_words = set(cname_clean.split())
            for word in cname_words:
                if word in self.EVENT_ALIASES:
                    for pattern in self.EVENT_ALIASES[word]:
                        if pattern in event_lower or event_lower in pattern:
                            match_reason = f"reverse alias '{word}'->'{pattern}'"
                            strategy = 'reverse_alias'
                            break
                if match_reason:
                    break

        return (strategy, match_reason) if match_reason else None

    def _find_campaigns(self, event_name: str, event_year: Optional[int] = None):
        """Find Meta campaigns matching an event name using strict matching.

        Args:
            event_name: The event name to match against.
            event_year: The event's year (from event_date). Campaigns with an
                        explicit year that differs are rejected.
        """
        cleaned = self._clean_event_name(event_name)
        if not cleaned:
            return []
        url = f"{self.BASE_URL}/act_{self.ad_account_id}/campaigns"
        params = {'fields': 'id,name,status,objective,created_time', 'limit': 200}
        matched = []
        seen_ids = set()
        visited_pages = set()
        while url:
            if url in visited_pages:
                raise RuntimeError('Meta pagination did not advance')
            visited_pages.add(url)
            data = self._api_get(url, params)
            if not isinstance(data, dict) or not isinstance(data.get('data'), list):
                raise RuntimeError('Incomplete Meta page response')
            for campaign in data.get('data', []):
                if campaign['id'] in seen_ids:
                    continue
                match_reason = self._campaign_matches_event(
                    campaign['name'], event_name, event_year=event_year)
                if match_reason:
                    matched.append({'id': campaign['id'], 'name': campaign['name'],
                                    'status': campaign.get('status'),
                                    'match_reason': match_reason})
                    seen_ids.add(campaign['id'])
                    log.info(f"  Matched campaign '{campaign['name']}' via {match_reason}")
            paging = data.get('paging', {})
            next_url = paging.get('next')
            if next_url:
                url = next_url
                params = {}
            else:
                break
        log.info(f"Found {len(matched)} Meta campaigns for '{event_name}' (year={event_year})")
        return matched

    def _fetch_all_campaigns(self):
        """Fetch all campaigns from the Meta account (single API pagination series).

        Returns a list of raw campaign dicts with id, name, status, objective.
        Used by sync_all_events() to avoid re-fetching per event.
        """
        url = f"{self.BASE_URL}/act_{self.ad_account_id}/campaigns"
        params = {'fields': 'id,name,status,objective,created_time', 'limit': 200}
        all_campaigns = []
        seen_ids = set()
        visited_pages = set()
        while url:
            if url in visited_pages:
                raise RuntimeError('Meta pagination did not advance')
            visited_pages.add(url)
            data = self._api_get(url, params)
            if not isinstance(data, dict) or not isinstance(data.get('data'), list):
                raise RuntimeError('Incomplete Meta page response')
            for campaign in data.get('data', []):
                if campaign['id'] not in seen_ids:
                    all_campaigns.append(campaign)
                    seen_ids.add(campaign['id'])
            paging = data.get('paging', {})
            next_url = paging.get('next')
            if next_url:
                url = next_url
                params = {}
            else:
                break
        log.info(f"Fetched {len(all_campaigns)} total campaigns from Meta account")
        return all_campaigns

    @staticmethod
    def _pick_closest_event(events, today):
        """Given multiple tied events, pick the one closest to today.

        Preference order:
          1. Upcoming events (event_date >= today), nearest first
          2. Past events, most recent first
        If two events share the exact same date, returns None (truly ambiguous).
        """
        upcoming = []
        past = []
        for e in events:
            try:
                ed = datetime.fromisoformat(e['event_date']).date()
            except Exception:
                continue
            if ed >= today:
                upcoming.append((e, ed))
            else:
                past.append((e, ed))
        # Prefer upcoming, nearest first
        if upcoming:
            upcoming.sort(key=lambda x: x[1])
            if len(upcoming) > 1 and upcoming[0][1] == upcoming[1][1]:
                return None  # Truly ambiguous — same date
            return upcoming[0][0]
        # Fall back to most recent past event
        if past:
            past.sort(key=lambda x: x[1], reverse=True)
            if len(past) > 1 and past[0][1] == past[1][1]:
                return None  # Truly ambiguous — same date
            return past[0][0]
        return None

    # Match-reason strength ranking for dedup conflict resolution
    _MATCH_RANK = {'full_name': 4, 'content_words': 3, 'abbreviation': 2, 'reverse_alias': 1}

    def dry_run_assignment(self, events_list, campaigns=None):
        """Report campaign -> festival-edition assignment WITHOUT touching anything.

        Read-only in both directions: campaign metadata is fetched with the same
        GET path the sync uses, no insights are requested, and nothing is
        written to ad_spend or daily_snapshots. This is the auditable
        before/after view of attribution.

        `campaigns` may be supplied to score an already-fetched list (used by
        tests and by offline replays of real production campaign metadata).
        """
        today = date.today()
        all_campaigns = campaigns if campaigns is not None else self._fetch_all_campaigns()
        rows = []
        counts = {'assigned': 0, 'ambiguous': 0, 'no_match': 0}
        editions = set()
        for campaign in all_campaigns:
            entry = {
                'account_id': self.ad_account_id,
                'campaign_id': campaign.get('id'),
                'campaign_name': campaign.get('name'),
                'status': campaign.get('status'),
                'parsed_year': self._extract_year(campaign.get('name') or ''),
            }
            assignment = self._assign_campaign_to_edition(campaign, events_list, today)
            if assignment is None:
                entry.update({'outcome': 'no_match', 'reason': 'no event matched'})
                counts['no_match'] += 1
            elif assignment.get('ambiguous'):
                entry.update({
                    'outcome': 'ambiguous',
                    'match_reason': assignment['match_reason'],
                    'tied_editions': assignment['tied_editions'],
                    'reason': 'multiple distinct festival editions tied',
                })
                counts['ambiguous'] += 1
            else:
                canonical = assignment['canonical_event']
                entry.update({
                    'outcome': 'assigned',
                    'match_reason': assignment['match_reason'],
                    'edition': assignment['edition'],
                    'raw_candidate_event_ids': assignment['edition_event_ids'],
                    'raw_candidate_count': len(assignment['edition_event_ids']),
                    'canonical_event_id': canonical['event_id'],
                    'canonical_event_name': canonical['name'],
                    'canonical_event_date': str(canonical['event_date'])[:10],
                    'edition_last_date': str(assignment['edition_last_date'])[:10],
                })
                counts['assigned'] += 1
                editions.add(assignment['edition'])
            rows.append(entry)
        return {
            'total_campaigns': len(all_campaigns),
            'counts': counts,
            'distinct_editions_assigned': len(editions),
            'campaigns': rows,
            'writes_performed': 0,
            'meta_mutations_performed': 0,
        }

    def _assign_campaign_to_edition(self, campaign, events_list, today):
        """Resolve one campaign to at most one FESTIVAL EDITION.

        Meta buys against a festival edition; Eventbrite stores that edition as
        one or more timed-entry session rows. Matching used to tie-break between
        those raw rows, which produced two failures against real campaigns:

          * several sibling rows share a date, _pick_closest_event() returns
            None on a same-date tie, and the campaign was skipped — no real
            active coffee campaign was being assigned at all; and
          * where one date happened to be uniquely nearest (DC Wine Fest's
            single 10-16 row against four on 10-17), the whole edition's spend
            silently landed on that one session while the rest showed $0.

        Collapsing candidates to editions first removes both: sibling sessions
        are one candidate, so they cannot tie with each other, and the edition —
        not an arbitrary session — is what wins.

        Returns None (no match), or a dict with either `ambiguous` set, or the
        chosen edition plus the canonical event row that will carry its spend.
        """
        # Undated legacy campaigns must not jump to the next edition when
        # today's date passes opening day. Resolve relative to first observed
        # delivery (or Meta creation for campaigns not yet observed), not today.
        anchor = today
        observed = self.db.conn.execute(
            "SELECT MIN(spend_date) AS first_day FROM ad_spend WHERE campaign_id = ?",
            (campaign.get('id'),)).fetchone()
        first_day = observed['first_day'] if observed else None
        anchor_text = first_day or campaign.get('created_time')
        if anchor_text:
            try:
                anchor = date.fromisoformat(str(anchor_text)[:10])
            except (TypeError, ValueError):
                pass

        # --- Match raw rows, keeping the strategy so rank ordering applies ---
        by_edition = {}
        for event in events_list:
            event_year = None
            try:
                event_year = datetime.fromisoformat(event['event_date']).date().year
            except Exception:
                pass

            matched = self._match_strategy(
                campaign['name'], event['name'], event_year=event_year)
            if not matched:
                continue
            strategy, reason = matched

            # Year gate already rejected explicit cross-year mismatches inside
            # _match_strategy; the edition key keeps the year for everything else.
            key = festival_edition_key(event['name'], event['event_date'])
            if key is None:
                continue

            slot = by_edition.setdefault(key, {'events': [], 'rank': -1, 'reason': None})
            slot['events'].append(event)
            rank = self._MATCH_RANK.get(strategy, 0)
            if rank > slot['rank']:
                slot['rank'] = rank
                slot['reason'] = reason

        if not by_edition:
            return None

        # --- Strongest match strategy wins; then tie-break BETWEEN editions ---
        best_rank = max(slot['rank'] for slot in by_edition.values())
        top = {k: v for k, v in by_edition.items() if v['rank'] == best_rank}

        if len(top) == 1:
            key, slot = next(iter(top.items()))
        else:
            # One representative per edition, so the date tie-break compares
            # editions rather than sibling sessions of the same edition.
            reps = {}
            for k, v in top.items():
                rep = canonical_edition_event(v['events'])
                reps[rep['event_id']] = k
            resolved = self._pick_closest_event(list(
                canonical_edition_event(v['events']) for v in top.values()), anchor)
            if resolved is None:
                return {
                    'ambiguous': True,
                    'match_reason': next(iter(top.values()))['reason'],
                    'tied_editions': [f"{p}:{y}" for (p, y) in sorted(top.keys())],
                }
            key = reps[resolved['event_id']]
            slot = top[key]

        canonical = canonical_edition_event(slot['events'])
        return {
            'ambiguous': False,
            'edition': f"{key[0]}:{key[1]}",
            'edition_event_ids': [e['event_id'] for e in slot['events']],
            'edition_last_date': max(str(e['event_date']) for e in slot['events']),
            'canonical_event': canonical,
            'match_reason': slot['reason'],
        }

    def _fetch_daily_insights(self, campaign_id: str, date_start: str, date_stop: str):
        """Fetch daily spend insights for a campaign."""
        url = f"{self.BASE_URL}/{campaign_id}/insights"
        params = {
            'fields': 'spend,impressions,clicks,date_start,date_stop',
            'time_increment': '1',
            'time_range': json.dumps({'since': date_start, 'until': date_stop}),
            'limit': 500
        }
        insights = []
        visited_pages = set()
        while url:
            if url in visited_pages:
                raise RuntimeError('Meta pagination did not advance')
            visited_pages.add(url)
            data = self._api_get(url, params)
            if not isinstance(data, dict) or not isinstance(data.get('data'), list):
                raise RuntimeError('Incomplete Meta page response')
            insights.extend(data.get('data', []))
            paging = data.get('paging', {})
            next_url = paging.get('next')
            if next_url:
                url = next_url
                params = {}
            else:
                break
        return insights
    def sync_event_spend(self, event_id: str, event_name: str, event_date_str: str,
                         campaigns_override=None):
        """Sync ad spend from Meta for a single event.

        All API data is fetched first, then written to the database in a
        single batch transaction.  This avoids holding the SQLite write lock
        across remote API calls, which was the root cause of "database is
        locked" errors in production.

        Args:
            campaigns_override: If provided (even if empty list), use these
                pre-assigned campaigns instead of calling _find_campaigns().
                This is how sync_all_events() enforces one-campaign-one-event.
        """
        try:
            event_date = datetime.fromisoformat(event_date_str).date()
            event_year = event_date.year
            today = date.today()
            date_start = (event_date - timedelta(days=300)).isoformat()
            date_stop = min(event_date, today).isoformat()
            if campaigns_override is not None:
                campaigns = campaigns_override
            else:
                campaigns = self._find_campaigns(event_name, event_year=event_year)
            if not campaigns:
                return {'event_id': event_id, 'total_spend': 0, 'campaigns_found': 0, 'days_of_data': 0}
            # Phase 1: Fetch all data from Meta API (no DB writes)
            batch_rows = []
            total_spend = 0.0
            total_days = 0
            for campaign in campaigns:
                insights = self._fetch_daily_insights(campaign['id'], date_start, date_stop)
                for day_data in insights:
                    spend = float(day_data['spend']) if day_data.get('spend') is not None else None
                    impressions = int(day_data['impressions']) if day_data.get('impressions') is not None else None
                    clicks = int(day_data['clicks']) if day_data.get('clicks') is not None else None
                    spend_date = day_data['date_start']
                    date.fromisoformat(spend_date)  # reject incomplete/invalid observations
                    batch_rows.append((
                        event_id, campaign['id'], campaign['name'],
                        spend_date, spend, impressions, clicks
                    ))
                    if spend is not None:
                        total_spend += spend
                total_days += len(insights)
            # Phase 2: Write all rows in a single transaction
            spend_before = self.db.get_event_spend(event_id)
            self.db.save_ad_spend_batch(batch_rows)
            # Report persisted facts after unknown-preserving merges.
            total_spend = self.db.get_event_spend(event_id)
            regression = None
            if spend_before > 0 and total_spend < spend_before * 0.95:
                regression = {'before': round(spend_before, 2),
                              'after': round(total_spend, 2),
                              'decrease': round(spend_before - total_spend, 2)}
                log.warning('INTEGRITY: Meta spend decreased for %s: %s; review provider restatement',
                            event_id, regression)
            log.info(f"Meta sync for {event_name}: ${total_spend:.2f} across {len(campaigns)} campaigns, {len(batch_rows)} rows")
            return {'event_id': event_id, 'total_spend': round(total_spend, 2),
                    'campaigns_found': len(campaigns), 'days_of_data': total_days,
                    'rows_written': len(batch_rows), 'spend_regression': regression}
        except Exception as e:
            log.error(f"Meta sync error for {event_id}: {e}")
            return {'event_id': event_id, 'total_spend': 0, 'campaigns_found': 0,
                    'days_of_data': 0, 'error': str(e)}
    def sync_all_events(self, events_list):
        """Sync Meta ad spend with one-campaign-one-event attribution.

        Architecture:
          1. Fetch ALL campaigns from Meta once (single API pagination series).
          2. For each campaign, match against all events and pick the single
             best event.  Year gate rejects cross-year mismatches.  Ties are
             broken by date proximity (upcoming > recent-past).  Truly
             ambiguous campaigns are skipped and reported.
          3. Sync each event with only its assigned campaigns.

        This prevents the same campaign's spend from being written under
        multiple event_ids — the root cause of cross-year double-counting.
        """
        import time as _time
        sync_start = _time.monotonic()
        today = date.today()

        # --- Phase 1: Fetch all campaigns from Meta ---
        all_campaigns = self._fetch_all_campaigns()

        # --- Phase 2: Assign each campaign to at most one event ---
        campaign_assignments = {}   # campaign_id -> {campaign, event, match_reason}
        ambiguous_campaigns = []    # campaigns that tied and could not be resolved

        for campaign in all_campaigns:
            assignment = self._assign_campaign_to_edition(campaign, events_list, today)
            if assignment is None:
                continue  # Campaign matched no event
            if assignment.get('ambiguous'):
                ambiguous_campaigns.append({
                    'campaign_id': campaign['id'],
                    'campaign_name': campaign['name'],
                    'tied_events': assignment['tied_editions'],
                    'match_reason': assignment['match_reason'],
                })
                log.warning(
                    f"AMBIGUOUS: Campaign '{campaign['name']}' matched "
                    f"{len(assignment['tied_editions'])} distinct festival editions "
                    f"equally ({assignment['match_reason']}): "
                    f"{assignment['tied_editions']} — skipping per fail-safe"
                )
                continue

            campaign_assignments[campaign['id']] = {
                'campaign': campaign,
                'event': assignment['canonical_event'],
                'match_reason': assignment['match_reason'],
                'edition': assignment['edition'],
                'edition_event_ids': assignment['edition_event_ids'],
                'edition_last_date': assignment['edition_last_date'],
            }
            log.info(
                f"  Assigned campaign '{campaign['name']}' -> edition "
                f"{assignment['edition']} "
                f"({len(assignment['edition_event_ids'])} session row(s), canonical "
                f"{assignment['canonical_event']['event_id']}) via {assignment['match_reason']}"
            )

        # --- Phase 3: Group assigned campaigns by CANONICAL event_id ---
        # One canonical row per edition carries that edition's spend, so a Meta
        # dollar is stored once even though the edition spans several rows.
        event_campaigns = {}  # canonical event_id -> [campaign dicts]
        edition_window_end = {}  # canonical event_id -> edition's last date
        for cid, assignment in campaign_assignments.items():
            eid = assignment['event']['event_id']
            if eid not in event_campaigns:
                event_campaigns[eid] = []
            # Insights must cover the whole edition, not just its first day.
            last = assignment.get('edition_last_date')
            if last and last > edition_window_end.get(eid, ''):
                edition_window_end[eid] = last
            event_campaigns[eid].append({
                'id': assignment['campaign']['id'],
                'name': assignment['campaign']['name'],
                'status': assignment['campaign'].get('status'),
                'match_reason': assignment['match_reason'],
            })

        # --- Phase 4: Sync each event with its deduplicated campaigns ---
        results = {
            'total_events': len(events_list), 'successful': 0, 'failed': 0,
            'total_spend': 0.0, 'total_rows': 0,
            'matched_events': 0, 'unmatched_events': 0,
            'total_campaigns_fetched': len(all_campaigns),
            'campaigns_assigned': len(campaign_assignments),
            'campaigns_ambiguous': len(ambiguous_campaigns),
            'editions_assigned': len({a['edition'] for a in campaign_assignments.values()}),
            'ambiguous_details': ambiguous_campaigns,
            'event_results': [],
            'spend_regressions': [],
        }

        for event in events_list:
            eid = event['event_id']
            assigned = event_campaigns.get(eid, [])
            result = self.sync_event_spend(
                eid, event['name'],
                edition_window_end.get(eid, event['event_date']),
                campaigns_override=assigned
            )
            results['event_results'].append(result)
            if result.get('spend_regression'):
                results['spend_regressions'].append({'event_id': eid, **result['spend_regression']})
            results['total_spend'] += result.get('total_spend', 0)
            results['total_rows'] += result.get('rows_written', 0)
            if result.get('error'):
                results['failed'] += 1
            else:
                results['successful'] += 1
                if result.get('campaigns_found', 0) > 0:
                    results['matched_events'] += 1
                else:
                    results['unmatched_events'] += 1

        elapsed = round(_time.monotonic() - sync_start, 1)
        results['duration_seconds'] = elapsed
        log.info(
            f"Meta sync complete: {results['successful']}/{results['total_events']} events, "
            f"${results['total_spend']:.2f} spend, {results['total_rows']} rows written, "
            f"{results['matched_events']} matched / {results['unmatched_events']} unmatched, "
            f"{results['failed']} failed, {elapsed}s elapsed, "
            f"{results['campaigns_assigned']}/{results['total_campaigns_fetched']} campaigns assigned, "
            f"{results['campaigns_ambiguous']} ambiguous"
        )
        # Post-sync verification: readback totals
        try:
            row = self.db.conn.execute(
                "SELECT COUNT(DISTINCT event_id) as events, COUNT(*) as rows, "
                "SUM(spend) as total FROM ad_spend"
            ).fetchone()
            if row:
                log.info(
                    f"Post-sync verification: {row['events']} events with spend data, "
                    f"{row['rows']} total rows, ${float(row['total'] or 0):.2f} total spend in DB"
                )
        except Exception as e:
            log.warning(f"Post-sync verification query failed: {e}")
        return results

    @staticmethod
    def reconcile_duplicate_attribution(db: 'Database', dry_run: bool = True) -> dict:
        """Find campaigns that have spend recorded under multiple event_ids.

        This detects historical double-counting that may have occurred before
        the year-gate and one-campaign-one-event dedup were added.

        Args:
            db: Database instance to query.
            dry_run: If True (default), only report duplicates. If False,
                     delete the losing rows (keep the most recent event_id).

        Returns:
            dict with 'duplicates' (list of dicts with campaign_id, campaign_name,
            event_ids, total_spend_each) and 'rows_deleted' (0 in dry_run mode).
        """
        rows = db.conn.execute("""
            SELECT campaign_id, campaign_name, event_id,
                   SUM(spend) as total_spend, COUNT(*) as row_count
            FROM ad_spend
            GROUP BY campaign_id, event_id
        """).fetchall()

        # Group by campaign_id
        by_campaign = {}
        for r in rows:
            cid = r['campaign_id']
            if cid not in by_campaign:
                by_campaign[cid] = []
            by_campaign[cid].append({
                'event_id': r['event_id'],
                'campaign_name': r['campaign_name'],
                'total_spend': float(r['total_spend'] or 0),
                'row_count': r['row_count'],
            })

        duplicates = []
        rows_deleted = 0
        for cid, entries in by_campaign.items():
            if len(entries) <= 1:
                continue
            dup = {
                'campaign_id': cid,
                'campaign_name': entries[0]['campaign_name'],
                'event_ids': [e['event_id'] for e in entries],
                'spend_per_event': {e['event_id']: e['total_spend'] for e in entries},
                'total_duplicate_spend': sum(e['total_spend'] for e in entries),
            }
            duplicates.append(dup)
            log.warning(
                f"DUPLICATE ATTRIBUTION: campaign '{dup['campaign_name']}' ({cid}) "
                f"has spend under {len(entries)} events: "
                f"{dup['spend_per_event']}"
            )
            if not dry_run:
                # Keep the entry with the highest spend, delete others
                entries.sort(key=lambda e: e['total_spend'], reverse=True)
                keeper = entries[0]['event_id']
                for entry in entries[1:]:
                    db.conn.execute(
                        "DELETE FROM ad_spend WHERE campaign_id = ? AND event_id = ?",
                        (cid, entry['event_id'])
                    )
                    rows_deleted += entry['row_count']
                    log.info(
                        f"  Deleted {entry['row_count']} rows for campaign {cid} "
                        f"under event {entry['event_id']} (kept {keeper})"
                    )
                db.conn.commit()

        result = {
            'duplicates_found': len(duplicates),
            'duplicates': duplicates,
            'rows_deleted': rows_deleted,
            'dry_run': dry_run,
        }
        if duplicates:
            log.warning(
                f"Reconciliation {'(DRY RUN) ' if dry_run else ''}: "
                f"{len(duplicates)} campaigns with duplicate attribution, "
                f"{rows_deleted} rows deleted"
            )
        else:
            log.info("Reconciliation: no duplicate campaign attribution found")
        return result

# =============================================================================
# DECISION ENGINE
# =============================================================================
class DecisionEngine:
    """Makes decisions based on historical pacing."""
    def __init__(self, db: Database):
        self.db = db
        self._curves = {}
        self._load_curves()
        self._all_events_cache = None
        self._pattern_cache = {}
    def _load_curves(self):
        curves = self.db.get_all_curves()
        for c in curves:
            if c:
                self._curves[c['pattern']] = c
    def _get_pattern(self, name: str) -> str:
        """Extract pattern from event name (cached), resolving aliases."""
        if name not in self._pattern_cache:
            p = _normalize_event_pattern(name, include_season=True)
            self._pattern_cache[name] = PATTERN_ALIASES.get(p, p)
        return self._pattern_cache[name]
    def _get_all_events(self) -> list:
        """Get all events (cached per portfolio run)."""
        if self._all_events_cache is None:
            self._all_events_cache = [e for e in self.db.get_events(upcoming_only=False)
                                      if not EventbriteSync._is_junk_event(e.get('name') or '')]
        return self._all_events_cache
    def _invalidate_cache(self):
        """Clear caches at start of portfolio analysis."""
        self._all_events_cache = None
        self._pattern_cache = {}
    def analyze_event(self, event_id: str, _target_counts=None) -> Optional[EventPacing]:
        """Ticket-count based analysis. Compares raw tickets sold at N days out
        against historical ticket counts at the same days-out for past editions."""
        event = self.db.get_event(event_id)
        if not event or EventbriteSync._is_junk_event(event.get('name') or ''):
            return None
        event_date = datetime.fromisoformat(event['event_date']).date()
        days_until = (event_date - date.today()).days
        tickets = self.db.get_event_tickets(event_id)
        revenue = self.db.get_event_revenue(event_id)
        # Paid media is bought per FESTIVAL EDITION, so spend resolves at that
        # scope from any constituent row — the canonical storage row may sit on
        # another day of the same festival.
        spend = self.db.get_edition_spend(event_id)
        spend_status = self.db.get_edition_spend_status(event_id)
        capacity = event.get('capacity', 0)
        sell_through = (tickets / capacity * 100) if capacity > 0 else 0
        # CAC is only meaningful when spend data is current and > 0. The
        # denominator is edition-wide tickets: festival spend over one day's
        # tickets would overstate that day's acquisition cost.
        edition_tickets = self.db.get_edition_tickets(event_id)
        cac = (spend / edition_tickets
               if edition_tickets > 0 and spend > 0
               and spend_status == 'current_has_spend' else 0)
        # --- Find all past editions of this event pattern ---
        pattern = self._get_pattern(event['name'])
        all_events = self._get_all_events()
        historical_comparisons = []
        hist_tickets_at_point = []
        comparison_events = []
        comparison_years = []
        for pe in all_events:
            if pe['event_id'] == event_id:
                continue
            if self._get_pattern(pe['name']) != pattern:
                continue
            pe_date = datetime.fromisoformat(pe['event_date']).date()
            if pe_date > date.today():
                continue
            pe_tickets = self.db.get_event_tickets(pe['event_id'])
            pe_revenue = self.db.get_event_revenue(pe['event_id'])
            pe_capacity = pe.get('capacity', 0)
            pe_spend_total = self.db.get_edition_spend(pe['event_id'])
            comparison_events.append(pe['name'])
            comparison_years.append(pe_date.year)
            snap = self.db.get_snapshot_at_days(pe['event_id'], days_until)
            snap_tickets = snap['tickets_cumulative'] if snap else None
            comp = {
                'event_name': pe['name'],
                'event_date': pe['event_date'],
                'year': pe_date.year,
                'final_tickets': pe_tickets,
                'final_revenue': pe_revenue,
                'capacity': pe_capacity,
                'final_sell_through': round(pe_tickets / pe_capacity * 100, 1) if pe_capacity > 0 else 0,
                'ad_spend_total': round(pe_spend_total, 2),
            }
            if snap_tickets is not None:
                # Edition-scoped: a Saturday comparison must still see the
                # festival's spend when the canonical row is the Sunday one.
                spend_at_point = self.db.get_edition_spend_at_days_out(
                    pe['event_id'], days_until)
                comp['at_days_out'] = {
                    'days': snap['days_before_event'],
                    'tickets': snap_tickets,
                    'revenue': snap['revenue_cumulative'],
                    'sell_through': snap['sell_through_pct'],
                    'ad_spend': round(float(spend_at_point), 2),
                }
                hist_tickets_at_point.append(snap_tickets)
            else:
                comp['at_days_out'] = None
            historical_comparisons.append(comp)
        historical_comparisons.sort(key=lambda x: x['year'])
        # --- Pace: current tickets vs median historical tickets at this point ---
        hist_median = 0
        hist_lo = 0
        hist_hi = 0
        pace = 0
        if hist_tickets_at_point:
            sorted_tix = sorted(hist_tickets_at_point)
            n = len(sorted_tix)
            hist_median = statistics.median(sorted_tix)
            hist_lo = sorted_tix[0]
            hist_hi = sorted_tix[-1]
            if hist_median > 0:
                pace = round(((tickets - hist_median) / hist_median) * 100, 1)
        # --- Projection from ticket ratios ---
        projected_final = tickets
        projected_range = (tickets, tickets)
        confidence = 0.5
        comps_with_data = [c for c in historical_comparisons
                           if c.get('at_days_out') and c['at_days_out']['tickets'] > 0
                           and c['final_tickets'] > 0]
        if comps_with_data and tickets > 0:
            projections = []
            for c in comps_with_data:
                ratio = c['final_tickets'] / c['at_days_out']['tickets']
                proj = int(tickets * ratio)
                projections.append(max(tickets, proj))
            projected_final = int(statistics.median(projections))
            projected_range = (min(projections), max(projections))
            confidence = 0.9 if len(projections) >= 3 else 0.75 if len(projections) >= 2 else 0.6
        # --- Decision ---
        decision, urgency, rationale, actions = self._decide(
            tickets, pace, cac, days_until, hist_median, comparison_events,
            spend_status=spend_status
        )
        # Targeting
        # These counts depend on affinity, not the timed-entry session.
        # Share them only within this portfolio read; never retain customer
        # eligibility/counts across refreshes or standalone event reads.
        target_counts = {} if _target_counts is None else _target_counts
        affinity = ('high_value', event.get('event_type'), event.get('city'))
        if affinity not in target_counts:
            target_counts[affinity] = len(self.db.get_high_value_customers(
                event_type=event.get('event_type'), city=event.get('city'),
                min_ltv=50, limit=1000))
        if 'at_risk' not in target_counts:
            target_counts['at_risk'] = len(self.db.get_at_risk_customers(
                min_orders=2, min_days_inactive=180))
        high_value = target_counts[affinity]
        at_risk = target_counts['at_risk']
        return EventPacing(
            event_id=event_id, event_name=event['name'],
            event_date=event['event_date'], days_until=days_until,
            tickets_sold=tickets, capacity=capacity,
            revenue=revenue, ad_spend=spend,
            sell_through=sell_through, cac=cac,
            historical_median_at_point=hist_median,
            historical_range=(hist_lo, hist_hi),
            pace_vs_historical=pace,
            comparison_events=comparison_events,
            comparison_years=comparison_years,
            projected_final=projected_final,
            projected_range=projected_range,
            confidence=confidence,
            decision=decision, urgency=urgency,
            rationale=rationale, actions=actions,
            high_value_targets=high_value,
            reactivation_targets=at_risk,
            historical_comparisons=historical_comparisons,
            spend_status=spend_status,
        )
    def _decide(self, tickets: int, pace: float, cac: float, days_until: int,
                hist_median: float, comparison_events: List[str],
                spend_status: str = "unknown") -> Tuple[Decision, int, str, List[str]]:
        """Make decision based on ticket-count pace vs historical median.

        pace = ((current_tickets - median_historical_tickets) / median_historical_tickets) * 100
        hist_median = median ticket count at this days-out point across past editions
        spend_status: one of 'current_has_spend', 'current_zero_spend', 'stale',
                      'no_records', 'unavailable', 'unknown'
        """
        target_cac = 12.00
        # CAC is only trustworthy when we have current spend data
        spend_known = spend_status == 'current_has_spend'
        cac_ok = spend_known and cac > 0 and cac <= target_cac * 1.5
        has_history = hist_median > 0 and len(comparison_events) > 0
        context = f" vs median {int(hist_median)} tickets at this point" if has_history else ""
        basis = f"Based on {len(comparison_events)} past editions" if comparison_events else "No historical data"

        # Build spend context string based on actual data status
        if spend_known and cac > 0:
            spend_context = f"CAC ${cac:.2f}"
        elif spend_status == 'current_zero_spend':
            spend_context = "No paid spend detected"
        elif spend_status in ('stale', 'no_records', 'unavailable', 'unknown'):
            spend_context = "CAC unavailable"
        else:
            spend_context = "Paid performance unavailable"

        # --- COAST: Clearly ahead ---
        if has_history and pace > 25:
            cut = min(40, pace / 2)
            return (
                Decision.COAST, 3,
                f"{tickets} tickets — {pace:.0f}% ahead of historical{context}. {basis}.",
                [
                    f"Reduce ad budget by {cut:.0f}%",
                    "Reallocate budget to struggling events",
                    "Focus on VIP upsells",
                    "Maintain organic only"
                ]
            )

        # --- PIVOT: Way behind ---
        if has_history and pace < -35:
            urgency = 9 if days_until < 30 else 7
            return (
                Decision.PIVOT, urgency,
                f"{tickets} tickets — {abs(pace):.0f}% behind historical{context}. {basis}.",
                [
                    "PAUSE underperforming ad campaigns",
                    "Audit and refresh all creative",
                    "Test flash sale / promo offer",
                    "Try completely different audience",
                    "Consider influencer partnership"
                ]
            )

        # --- PUSH: Behind but recoverable ---
        if has_history and pace < -15 and days_until > 7:
            urgency = 7 if days_until < 30 else 5
            bump = min(50, abs(pace))
            if cac_ok:
                push_rationale = f"{tickets} tickets — {abs(pace):.0f}% behind historical{context}. {spend_context}. {basis}."
            else:
                push_rationale = f"{tickets} tickets — {abs(pace):.0f}% behind historical{context}. {spend_context}. {basis}."
            return (
                Decision.PUSH, urgency,
                push_rationale,
                [
                    f"Increase ad budget by {bump:.0f}%" if spend_known else "Review paid media setup",
                    "Expand lookalike audiences" if spend_known else "Verify Meta ad account connection",
                    "Add urgency messaging",
                    "Email high-value past attendees",
                    "Increase retargeting frequency"
                ]
            )

        # --- No historical data: default to MAINTAIN ---
        if not has_history:
            return (
                Decision.MAINTAIN, 5 if days_until < 30 else 3,
                f"{tickets} tickets at {days_until}d out. {spend_context}. {basis} — monitor manually.",
                [
                    "Maintain current spend" if spend_known else "Review paid media setup",
                    "Continue daily monitoring",
                    "Prepare final push for last 2 weeks"
                ]
            )

        # --- MAINTAIN: On track (has history, pace between -15 and +25) ---
        return (
            Decision.MAINTAIN, 5 if days_until < 30 else 3,
            f"{tickets} tickets — tracking within historical norms{context}. {basis}.",
            [
                "Maintain current spend" if spend_known else "Review paid media setup",
                "Continue daily monitoring",
                "Prepare final push for last 2 weeks"
            ]
        )
    def _get_grouped_spend_status(self, event_ids: list) -> str:
        """Get the best spend status across constituent event IDs.

        If any constituent has 'current_has_spend', that wins.
        Otherwise: current_zero_spend > stale > no_records > unavailable.
        """
        if not event_ids:
            return "no_records"
        priority = {'current_has_spend': 5, 'current_zero_spend': 4,
                     'stale': 3, 'no_records': 2, 'unavailable': 1}
        best = 'unavailable'
        for eid in event_ids:
            status = self.db.get_edition_spend_status(eid)
            if priority.get(status, 0) > priority.get(best, 0):
                best = status
        return best

    def _detect_timed_entry_groups(self, analyses):
        """Detect timed-entry events (same name, within 3 days of each other)."""
        by_pattern = defaultdict(list)
        for a in analyses:
            by_pattern[self._get_pattern(a.event_name)].append(a)
        result = {}
        for pattern, group in by_pattern.items():
            if len(group) < 2:
                continue
            dates = [datetime.fromisoformat(a.event_date).date() for a in group]
            if 0 < (max(dates) - min(dates)).days <= 3:
                result[pattern] = group
        return result
    def _create_day_event(self, pattern, day_analyses, all_analyses_for_pattern):
        """Combine multiple time-slot EventPacing objects for same day into one."""
        import hashlib
        first_date = datetime.fromisoformat(day_analyses[0].event_date).date()
        day_name = first_date.strftime("%A")
        names = [a.event_name for a in all_analyses_for_pattern]
        base_name = names[0]
        if len(names) > 1:
            prefix = names[0]
            for n in names[1:]:
                while not n.startswith(prefix):
                    prefix = prefix[:-1]
            prefix = prefix.rstrip(" -:/")
            if len(prefix) > 10:
                base_name = prefix
        logical_name = f"{base_name} - {day_name}"
        eid = hashlib.md5(f"{logical_name}_{first_date}".encode()).hexdigest()
        total_tickets = sum(a.tickets_sold for a in day_analyses)
        total_revenue = sum(a.revenue for a in day_analyses)
        # Sum capacities across sessions (not max) - each timed slot is separate capacity
        total_capacity = sum(a.capacity for a in day_analyses) if day_analyses else 0
        max_capacity = total_capacity  # keep variable name for downstream compat
        # Every constituent belongs to the same festival edition and each
        # already reports that edition's spend, so summing would multiply one
        # stored stream by the number of sessions.
        total_spend = max((a.ad_spend for a in day_analyses), default=0.0)
        sell_through = (total_tickets / max_capacity * 100) if max_capacity > 0 else 0
        # Compute grouped spend status from constituent event IDs
        constituent_ids = [a.event_id for a in day_analyses]
        grouped_spend_status = self._get_grouped_spend_status(constituent_ids)
        # Shared edition spend requires the same edition-wide ticket denominator
        # as an individual session. One day's tickets would inflate acquisition cost.
        edition_tickets = self.db.get_edition_tickets(constituent_ids[0]) if constituent_ids else 0
        cac_val = (total_spend / edition_tickets) if edition_tickets > 0 and total_spend > 0 and grouped_spend_status == 'current_has_spend' else 0
        days_until = day_analyses[0].days_until
        best_urgency = max(a.urgency for a in day_analyses)
        best_decision = None
        best_rationale = ""
        best_actions = []
        for a in day_analyses:
            if a.urgency == best_urgency:
                best_decision = a.decision
                best_rationale = a.rationale
                best_actions = a.actions
                break
        # Figure out which "day ordinal" this grouped day is within the multi-day event
        # e.g., for a Sat/Sun event, Saturday=Day 1, Sunday=Day 2
        all_current_dates = sorted(set(
            datetime.fromisoformat(a.event_date).date() for a in all_analyses_for_pattern
        ))
        current_day_ordinal = all_current_dates.index(first_date) if first_date in all_current_dates else 0
        total_current_days = len(all_current_dates)

        historical_comparisons = []
        all_events = self._get_all_events()
        # Group ALL past events by (year) first, then by sorted date within that year
        past_by_year = defaultdict(list)
        for pe in all_events:
            if self._get_pattern(pe['name']) != pattern:
                continue
            pe_date = datetime.fromisoformat(pe['event_date']).date()
            is_current = any(pe['event_id'] == a.event_id for a in all_analyses_for_pattern)
            if is_current:
                continue
            past_by_year[pe_date.year].append(pe)
        # For each past year, sort dates and match by day ordinal position
        past_by_date = {}
        for year, year_events in past_by_year.items():
            year_dates = sorted(set(datetime.fromisoformat(e['event_date']).date() for e in year_events))
            # Match current day ordinal to past year's day ordinal
            if current_day_ordinal < len(year_dates):
                target_date = year_dates[current_day_ordinal]
                matching_events = [e for e in year_events
                                   if datetime.fromisoformat(e['event_date']).date() == target_date]
                if matching_events:
                    past_by_date[(year, target_date)] = matching_events
            elif len(year_dates) == 1 and total_current_days > 1 and current_day_ordinal == 0:
                # Past edition was single-day, current is multi-day: only compare with Day 1
                target_date = year_dates[0]
                past_by_date[(year, target_date)] = [e for e in year_events
                    if datetime.fromisoformat(e['event_date']).date() == target_date]

        for (year, pdate), events_on_date in past_by_date.items():
            pd_weekday = pdate.strftime("%A")
            date_tickets = 0
            date_revenue = 0
            date_capacity = 0
            date_spend = 0
            for pe in events_on_date:
                t = self.db.get_event_tickets(pe['event_id'])
                r = self.db.get_event_revenue(pe['event_id'])
                c = pe.get('capacity', 0)
                sp = self.db.get_edition_spend(pe['event_id'])
                date_tickets += t
                date_revenue += r
                date_capacity += c  # Sum capacities across sessions (not max)
                date_spend = max(date_spend, sp)  # one edition, not a sum
            date_sell = (date_tickets / date_capacity * 100) if date_capacity > 0 else 0
            snap_tickets = 0
            snap_revenue = 0
            snap_spend = 0
            snap_found = False
            for pe in events_on_date:
                s = self.db.get_snapshot_at_days(pe['event_id'], days_until)
                if s:
                    snap_tickets += s['tickets_cumulative']
                    snap_revenue += s['revenue_cumulative']
                    snap_spend = max(snap_spend, self.db.get_edition_spend_at_days_out(
                        pe['event_id'], days_until))
                    snap_found = True
            snap_sell = round(snap_tickets / date_capacity * 100, 1) if snap_found and date_capacity > 0 else 0
            comp = {
                'event_name': events_on_date[0]['name'],
                'event_date': str(pdate),
                'year': year,
                'day_of_week': pd_weekday,
                'final_tickets': date_tickets,
                'final_revenue': date_revenue,
                'capacity': date_capacity,
                'final_sell_through': round(date_sell, 1),
                'ad_spend_total': round(date_spend, 2),
            }
            if snap_found:
                comp['at_days_out'] = {'days': days_until, 'tickets': snap_tickets, 'revenue': snap_revenue, 'sell_through': snap_sell, 'ad_spend': round(float(snap_spend), 2)}
            else:
                comp['at_days_out'] = None
            historical_comparisons.append(comp)
        historical_comparisons.sort(key=lambda x: x['year'])
        # YOY Projection for grouped events
        grouped_proj_final = total_tickets
        grouped_proj_range = (total_tickets, max_capacity)
        grouped_confidence = 0.5
        comps_with_data = [c for c in historical_comparisons
                           if c.get('at_days_out') and c['at_days_out']['tickets'] > 0
                           and c['final_tickets'] > 0]
        if comps_with_data and total_tickets > 0:
            last_year = comps_with_data[-1]
            last_at_point = last_year['at_days_out']['tickets']
            last_final = last_year['final_tickets']
            grouped_proj_final = int(total_tickets / last_at_point * last_final)
            grouped_proj_final = max(total_tickets, grouped_proj_final)
            all_projections = []
            for c in comps_with_data:
                at_point = c['at_days_out']['tickets']
                proj = int(total_tickets / at_point * c['final_tickets'])
                all_projections.append(max(total_tickets, proj))
            grouped_proj_range = (min(all_projections), max(all_projections))
            grouped_confidence = 0.9 if len(comps_with_data) >= 3 else 0.75 if len(comps_with_data) >= 2 else 0.6
        # Calculate grouped historical median from ticket counts at this days-out point
        grouped_hist_median = 0
        grouped_hist_lo = 0
        grouped_hist_hi = 0
        comps_with_snap = [c for c in historical_comparisons if c.get('at_days_out')]
        if comps_with_snap:
            snap_tix = sorted([c['at_days_out']['tickets'] for c in comps_with_snap])
            n = len(snap_tix)
            grouped_hist_median = statistics.median(snap_tix)
            grouped_hist_lo = snap_tix[0]
            grouped_hist_hi = snap_tix[-1]
        # Calculate actual pace for grouped event based on ticket counts
        grouped_pace = 0
        if grouped_hist_median > 0:
            grouped_pace = round(((total_tickets - grouped_hist_median) / grouped_hist_median) * 100, 1)
        # Re-decide based on grouped data (don't inherit from individual slots)
        grouped_decision, grouped_urgency, grouped_rationale, grouped_actions = self._decide(
            total_tickets, grouped_pace,
            cac_val, days_until, grouped_hist_median,
            [c['event_name'] for c in historical_comparisons],
            spend_status=grouped_spend_status
        )
        return EventPacing(
            event_id=eid, event_name=logical_name,
            event_date=day_analyses[0].event_date, days_until=days_until,
            tickets_sold=total_tickets, capacity=max_capacity,
            revenue=total_revenue, ad_spend=total_spend,
            sell_through=round(sell_through, 1), cac=round(cac_val, 2),
            historical_median_at_point=grouped_hist_median,
            historical_range=(grouped_hist_lo, grouped_hist_hi),
            pace_vs_historical=round(grouped_pace, 1),
            comparison_events=[c['event_name'] for c in historical_comparisons],
            comparison_years=[c['year'] for c in historical_comparisons],
            projected_final=grouped_proj_final,
            projected_range=grouped_proj_range,
            confidence=grouped_confidence,
            decision=grouped_decision, urgency=grouped_urgency,
            rationale=grouped_rationale, actions=grouped_actions,
            high_value_targets=max(a.high_value_targets for a in day_analyses) if day_analyses else 0,
            reactivation_targets=max(a.reactivation_targets for a in day_analyses) if day_analyses else 0,
            historical_comparisons=historical_comparisons,
            constituent_event_ids=[a.event_id for a in day_analyses],
            spend_status=grouped_spend_status,
        )
    def analyze_portfolio(self) -> List[EventPacing]:
        """Analyze all upcoming events, grouping timed-entry events by day."""
        self._invalidate_cache()
        events = self.db.get_events(upcoming_only=True)
        analyses = []
        target_counts = {}
        for event in events:
            analysis = self.analyze_event(event['event_id'], _target_counts=target_counts)
            if analysis:
                analyses.append(analysis)
        timed_groups = self._detect_timed_entry_groups(analyses)
        if timed_groups:
            grouped_ids = set()
            for pattern, group in timed_groups.items():
                for a in group:
                    grouped_ids.add(a.event_id)
            ungrouped = [a for a in analyses if a.event_id not in grouped_ids]
            for pattern, group in timed_groups.items():
                if pattern in MULTI_DAY_COMBINE:
                    # Combine ALL days into ONE event instead of splitting by day
                    combined = self._create_day_event(pattern, group, group)
                    fixed_name = combined.event_name.rsplit(' - ', 1)[0] if ' - ' in combined.event_name else combined.event_name
                    combined.event_name = fixed_name
                    ungrouped.append(combined)
                else:
                    by_date = defaultdict(list)
                    for a in group:
                        d = datetime.fromisoformat(a.event_date).date()
                        by_date[d].append(a)
                    for date, day_group in by_date.items():
                        day_event = self._create_day_event(pattern, day_group, group)
                        ungrouped.append(day_event)
            analyses = ungrouped
        analyses.sort(key=lambda x: (-x.urgency, x.days_until))
        return analyses
# =============================================================================
# FLASK API
# =============================================================================
class ProfileRebuildBusy(RuntimeError):
    """A profile rebuild could not start; `reason` says which writer holds it."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class _ProfileRebuildControl:
    """Runs the two profile-build phases over already-persisted SQLite rows.

    TEMPORARY VALIDATION SURFACE. This exists to measure, against the real
    mounted volume, the profile-write batching introduced in PR #11 — without
    a 70-minute Eventbrite traversal and without the post-sync Meta behaviour
    restored in PR #10. It is deliberately narrow: one operation, no options,
    no scheduling. Decide whether it earns a permanent place before widening
    it into anything resembling a maintenance framework.

    It reuses EventbriteSync._build_all_customers() rather than reimplementing
    the phases, so what gets measured is exactly what production runs.
    EventbriteSync.__init__ only builds a requests.Session; it issues no call.
    Neither _build_all_customers nor _build_event_profiles reaches _get,
    _paginate or self.session — test_profile_rebuild_endpoint.py proves that
    structurally by walking the call graph, and behaviourally by making every
    outbound HTTP call raise during the run.

    Both phases are pure upserts keyed by email and (email, event_type, city);
    neither deletes. Re-running over unchanged orders is therefore idempotent.
    """

    def __init__(self, claim, release, db):
        self._claim = claim
        self._release = release
        self._db = db

    def run(self) -> dict:
        """Rebuild both profile tables. Raises ProfileRebuildBusy if blocked."""
        reason = self._claim()
        if reason:
            raise ProfileRebuildBusy(reason)
        try:
            import time as _time
            orders_before = self._db.conn.execute(
                "SELECT COUNT(*) FROM orders").fetchone()[0]
            events_before = self._db.conn.execute(
                "SELECT COUNT(*) FROM events").fetchone()[0]

            # api_key is only stored on the instance; nothing in this path
            # reads it. Passing '' keeps the credential out of the rebuild.
            sync = EventbriteSync('', self._db)

            # _build_all_customers() calls _build_event_profiles() as its last
            # step, so time the inner phase by wrapping it on this instance
            # only. Production code is untouched.
            phase2 = {}
            inner = sync._build_event_profiles

            def _timed_event_profiles():
                started = _time.perf_counter()
                try:
                    return inner()
                finally:
                    phase2['elapsed'] = _time.perf_counter() - started

            sync._build_event_profiles = _timed_event_profiles

            started = _time.perf_counter()
            customers_built = sync._build_all_customers()
            total = _time.perf_counter() - started

            event_profiles = self._db.conn.execute(
                "SELECT COUNT(*) FROM customer_event_profiles").fetchone()[0]
            event_elapsed = phase2.get('elapsed')
            return {
                'status': 'ok',
                'elapsed_seconds_total': round(total, 3),
                'elapsed_seconds_global_profiles': (
                    round(total - event_elapsed, 3) if event_elapsed is not None else None),
                'elapsed_seconds_event_profiles': (
                    round(event_elapsed, 3) if event_elapsed is not None else None),
                'customers_built': customers_built,
                'customer_event_profiles_built': event_profiles,
                'orders_source_count': orders_before,
                'events_source_count': events_before,
            }
        finally:
            self._release()


def create_app(db: Database, auto_sync: bool = False) -> Flask:
    """Create Flask app with all endpoints."""
    import threading
    app = Flask(__name__)

    # --- CORS: named origins only -------------------------------------------
    # This was CORS(app), i.e. Access-Control-Allow-Origin: *, on an API that
    # serves customer emails and purchase history. The dashboard now reaches the
    # backend through a server-side proxy on its own origin, so no browser needs
    # cross-origin access at all; these entries exist only so a direct browser
    # call from the known dashboards still works during the cutover.
    # Server-to-server callers (the Vercel proxy, Railway itself) do not send
    # Origin and are unaffected by this.
    allowed_origins = [
        o.strip() for o in os.environ.get('ALLOWED_ORIGINS', '').split(',') if o.strip()
    ] or [
        'https://craft-dominant.vercel.app',
    ]
    CORS(app, origins=allowed_origins, supports_credentials=False)

    # --- Authentication: deny by default ------------------------------------
    # Every /api/ route required a bearer token nowhere and served customer PII
    # to anyone. Rather than annotate ~47 route functions across three modules
    # and rely on nobody forgetting the decorator on the next one, this gate is
    # structural: a new endpoint is protected the moment it exists, and opening
    # one up is an explicit, reviewable edit to PUBLIC_PATHS.
    #
    # craft_v2 registers its own routes on this same app and applies
    # require_command_auth as well; both use command_auth_error, so the
    # duplicate check is harmless.
    PUBLIC_PATHS = {
        '/',                        # service banner
        '/api/health',              # Railway healthcheck, no data
        '/api/v2/health',           # liveness probe; deliberately redacts row
                                    # counts and key names, and
                                    # test_analytics_durability pins that
        '/api/webhook/mailchimp',   # Mailchimp posts here; it cannot send a bearer
    }

    @app.before_request
    def _require_server_auth():
        if request.method == 'OPTIONS':
            return None  # never block CORS preflight
        path = request.path.rstrip('/') or '/'
        if request.endpoint in ('mini_edition_sales','pbf_shadow','festival_comparison'):
            # Exact route verifies its own GET-only reader, never the command key.
            return None
        if path in PUBLIC_PATHS or not path.startswith('/api/'):
            return None
        denied = command_auth_error()
        if denied is not None:
            payload, status = denied
            return jsonify(payload), status
        return None

    engine = DecisionEngine(db)
    # Sync status tracking
    import festival_comparison as festival_report
    festival_report.install(app)
    from mini_sales import install, rollout_delay
    first_delay = rollout_delay('sales') if auto_sync else 0
    _sync_state = {'done': False, 'running': auto_sync and not first_delay, 'result': None, 'error': None}
    install(app, db, _sync_state, auto_sync)
    from winter_shadow import install as install_winter
    install_winter(app, db, _sync_state)
    # Any sync still marked running belongs to a process that no longer exists.
    # Surfacing that on boot is how an interrupted traversal stops being silent.
    try:
        db.mark_orphaned_sync_runs()
    except Exception as exc:
        log.warning(f"Could not reconcile previous sync runs: {exc}")
    _meta_sync_lock = threading.Lock()  # Serialize Meta sync writers
    _meta_sync_running = False  # Single-flight guard for Meta sync
    # Admission control shared by the Eventbrite full sync and the profile-only
    # rebuild. Both run the SAME two profile phases (sync_all() calls
    # _build_all_customers()), so they must not overlap — see
    # _ProfileRebuildControl.
    _profile_admission_lock = threading.Lock()
    _profile_rebuild_running = False
    _portfolio_cache = {'analyses': None, 'ts': 0}  # Cache portfolio analysis for 60s
    def _get_portfolio():
        """Get cached portfolio analysis (avoids re-analyzing on every targeting request)."""
        import time
        now = time.time()
        if _portfolio_cache['analyses'] is None or (now - _portfolio_cache['ts']) > 60:
            _portfolio_cache['analyses'] = engine.analyze_portfolio()
            _portfolio_cache['ts'] = now
        return _portfolio_cache['analyses']
    def _do_background_sync():
        """Run Eventbrite sync in background thread.

        The post-sync block below assigns _meta_sync_running, which makes the
        name local to this whole function unless it is declared nonlocal.
        Without the declaration, the *read* in `if _meta_sync_running:` raised
        UnboundLocalError and aborted everything after the Eventbrite phase —
        including the milestone export and alert checks. The /api/meta-sync
        endpoint always declared it; this function never did.

        The bug was invisible until the rebuild could finish: before the
        customer-profile N+1 was fixed, the worker was killed during profile
        building and execution never reached this block at all.
        """
        nonlocal _meta_sync_running
        _sync_state['running'] = True
        run_id = None
        try:
            api_key = os.environ.get('EVENTBRITE_API_KEY')
            if not api_key:
                _sync_state['error'] = 'EVENTBRITE_API_KEY not set'
                log.error("EVENTBRITE_API_KEY not set - cannot sync")
                return
            # Durable marker: survives the container, so an interrupted sync
            # cannot silently look like "nothing was running".
            try:
                run_id = db.start_sync_run('eventbrite')
            except Exception as exc:
                log.warning(f"Could not record sync run start: {exc}")
            log.info("Starting Eventbrite sync...")
            eb = EventbriteSync(api_key, db)
            result = eb.sync_all(years_back=4)
            _sync_state['result'] = result
            # Reload decision engine curves after sync
            engine._load_curves()
            log.info(f"Sync complete: {result.get('events', 0)} events, "
                     f"{result.get('orders', 0)} orders, "
                     f"{result.get('customers', 0)} customers, "
                     f"{result.get('curves', 0)} curves")
            # Also sync Meta ad spend if credentials are configured
            meta_token = os.environ.get('META_ACCESS_TOKEN')
            meta_accounts_str = os.environ.get('META_AD_ACCOUNT_ID', '')
            meta_accounts = [a.strip() for a in meta_accounts_str.split(',') if a.strip()]
            if meta_token and meta_accounts:
                if _meta_sync_running:
                    log.info("Skipping Meta sync — already running from another source")
                else:
                    with _meta_sync_lock:
                        _meta_sync_running = True
                        try:
                            log.info(f"Starting Meta ad spend sync for {len(meta_accounts)} account(s)...")
                            all_events = db.get_events(upcoming_only=False)
                            total_meta_spend = 0
                            for acct_id in meta_accounts:
                                log.info(f"  Syncing Meta account: {acct_id}")
                                meta = MetaAdsSync(meta_token, acct_id, db)
                                meta_result = meta.sync_all_events(all_events)
                                total_meta_spend += meta_result.get('total_spend', 0)
                                log.info(f"  Account {acct_id}: {meta_result.get('successful', 0)} events, "
                                         f"${meta_result.get('total_spend', 0):.2f} spend")
                            log.info(f"Meta sync complete: ${total_meta_spend:.2f} total across {len(meta_accounts)} account(s)")
                            # Backfill ad spend into daily snapshots so historical comparisons work
                            db.backfill_ad_spend_into_snapshots()
                        except Exception as me:
                            log.error(f"Meta sync error: {me}")
                        finally:
                            _meta_sync_running = False
            # Check for milestones and generate auto-exports
            _check_milestones_and_export()
            # Check and send alerts
            _check_and_send_alerts()
        except Exception as e:
            _sync_state['error'] = str(e)
            log.error(f"Sync error: {e}")
            if run_id is not None:
                try:
                    db.finish_sync_run(run_id, 'failed', str(e)[:500])
                    run_id = None
                except Exception:
                    pass
        finally:
            if run_id is not None:
                try:
                    result = _sync_state.get('result') or {}
                    integrity = dict(result.get('integrity') or {})
                    # A traversal may catch per-event failures and still return.
                    # Such a run is not complete sales evidence for measurement.
                    integrity['event_errors'] = len(result.get('errors') or [])
                    integrity['incomplete_events'] = sum(r.get('status') != 'complete' for r in result.get('event_evidence', []))
                    warnings = (integrity['event_errors'] or integrity['incomplete_events'] or
                                integrity.get('events_with_ticket_loss') or
                                integrity.get('orders_with_unknown_ticket_count'))
                    status = 'completed_with_integrity_warnings' if warnings else 'completed'
                    db.finish_sync_run(run_id, status, json.dumps(integrity)[:500] or None)
                    from sales_evidence import save_evidence
                    save_evidence(result, db.last_sync_run('eventbrite') or {})
                except Exception as exc:
                    log.warning(f"Could not record sync run finish: {exc}")
            _sync_state['done'] = True
            _sync_state['running'] = False
            if auto_sync and os.getenv('RAILWAY_SERVICE_ID')=='bf1e18b8-ebeb-4528-acba-1bf51cec2b49':
                festival_report.refresh(db,_sync_state)
    # ── Admission control: full sync vs profile-only rebuild ──────────────
    #
    # sync_all() calls _build_all_customers(), which calls
    # _build_event_profiles(). The profile-only rebuild endpoint runs those
    # exact same two phases. The connection write guard added in PR #11 makes
    # an overlap *safe* — neither can corrupt the other or commit the other's
    # transaction — but it does not make it *correct*:
    #
    #   * A full sync writes `orders` incrementally during traversal and only
    #     builds profiles at the end. A rebuild starting mid-traversal derives
    #     profiles from a partially-populated orders table.
    #   * The rebuild exists to measure the profile phases. A run that spends
    #     most of its time blocked on the sync's write lock, over a moving
    #     dataset, measures nothing.
    #
    # So the two refuse each other rather than queueing. Exclusion has to be
    # mutual: a one-directional check races, because both sides would test a
    # flag the other had not yet set.
    def _claim_profile_rebuild():
        """Reserve the profile phases, or return why that isn't possible."""
        nonlocal _profile_rebuild_running
        with _profile_admission_lock:
            if _sync_state['running']:
                return 'eventbrite_sync_running'
            if _profile_rebuild_running:
                return 'profile_rebuild_running'
            _profile_rebuild_running = True
            return None

    def _release_profile_rebuild():
        nonlocal _profile_rebuild_running
        with _profile_admission_lock:
            _profile_rebuild_running = False

    def _claim_full_sync():
        """Reserve a full Eventbrite sync, or return why that isn't possible.

        Marks _sync_state['running'] here rather than waiting for the worker
        thread to do it. _do_background_sync() still sets it on entry, so this
        changes no semantics — it only closes the window in which a rebuild
        could look at the flag and see False for an already-admitted sync.
        """
        with _profile_admission_lock:
            if _sync_state['running']:
                return 'already_running'
            if _profile_rebuild_running:
                return 'profile_rebuild_running'
            _sync_state['done'] = False
            _sync_state['result'] = None
            _sync_state['error'] = None
            _sync_state['running'] = True
            return None

    app.profile_rebuild_control = _ProfileRebuildControl(
        claim=_claim_profile_rebuild,
        release=_release_profile_rebuild,
        db=db,
    )

    def _schedule_recurring_sync():
        """Recurring sync every 6 hours (or custom interval from env)."""
        import time
        SYNC_INTERVAL = int(os.environ.get('SYNC_INTERVAL_HOURS', 6)) * 3600
        delay = first_delay or SYNC_INTERVAL
        while True:
            time.sleep(delay)
            delay = SYNC_INTERVAL
            # Same admission gate as /api/sync, so a scheduled sync cannot
            # start on top of an in-flight profile rebuild.
            if _claim_full_sync() is None:
                log.info(f"Scheduled sync triggered (every {SYNC_INTERVAL//3600}h)")
                threading.Thread(target=_do_background_sync, daemon=True).start()

    def _check_milestones_and_export():
        """Check upcoming events for milestone markers and auto-generate exports."""
        try:
            events = db.get_events(upcoming_only=True)
            for event in events:
                try:
                    days_until = (datetime.fromisoformat(event['event_date']).date() - date.today()).days
                    milestones = {60: '60_days', 45: '45_days', 30: '30_days', 14: '14_days', 7: '7_days'}
                    export_types = {
                        60: 'super_early_bird_nudge',
                        45: 'early_bird_push',
                        30: 'past_attendee_campaign',
                        14: 'planner_conversion',
                        7: 'last_minute_blast'
                    }
                    for day_threshold, milestone_name in milestones.items():
                        if abs(days_until - day_threshold) <= 1:  # Within 1 day of milestone
                            et = event.get('event_type', '')
                            ec = event.get('city', '')
                            if et and ec:
                                export_type = export_types.get(day_threshold, f'milestone_{day_threshold}')
                                # Check if this milestone+export combo already exists
                                existing = db.conn.execute("""
                                    SELECT id FROM auto_exports
                                    WHERE event_id = ? AND milestone = ? AND export_type = ?
                                """, (event['event_id'], milestone_name, export_type)).fetchone()
                                if not existing:
                                    # Generate audience based on milestone
                                    audience = []
                                    if day_threshold == 60:
                                        audience = db.get_event_profiles(et, ec, timing_segment='super_early_bird')
                                    elif day_threshold == 45:
                                        audience = db.get_event_profiles(et, ec, timing_segment='early_bird')
                                        acc = db.get_event_profiles(et, ec, momentum='accelerating')
                                        audience = audience + acc
                                    elif day_threshold == 30:
                                        past_attendees = db.get_past_attendees_not_purchased(
                                            event['event_id'], event['name'], limit=5000,
                                            current_buyer_emails=set(db.get_event_purchasers(event['event_id']))
                                        )
                                        audience = past_attendees
                                    elif day_threshold == 14:
                                        audience = db.get_event_profiles(et, ec, timing_segment='planner')
                                        dec = db.get_event_profiles(et, ec, momentum='decelerating')
                                        audience = audience + dec
                                    elif day_threshold == 7:
                                        audience = db.get_event_profiles(et, ec, timing_segment='last_minute')
                                    # Store export record
                                    # Profiles are dictionaries; deduplicate recipient identities,
                                    # retaining stable order even when segment memberships overlap.
                                    audience_emails = list(dict.fromkeys(
                                        email.strip().lower() for a in audience
                                        if isinstance((email := a.get('email')), str) and email.strip()
                                    ))
                                    db.conn.execute("""
                                        INSERT INTO auto_exports
                                        (event_id, milestone, export_type, audience_count, audience_emails, created_at)
                                        VALUES (?, ?, ?, ?, ?, ?)
                                    """, (event['event_id'], milestone_name, export_type, len(audience_emails),
                                          json.dumps(audience_emails), datetime.now().isoformat()))
                                    db.conn.commit()
                                    log.info(f"Auto-export created: {event['name']} {milestone_name} ({len(audience_emails)} audience)")
                except Exception as e:
                    log.warning(f"Error processing event {event.get('event_id')}: {e}")
        except Exception as e:
            log.error(f"Milestone export check error: {e}")

    def _send_alert_email(alert_type: str, message: str, event_id: str = None):
        """Send alert email via SMTP."""
        try:
            smtp_host = os.environ.get('SMTP_HOST')
            smtp_port = int(os.environ.get('SMTP_PORT', 587))
            smtp_user = os.environ.get('SMTP_USER')
            smtp_pass = os.environ.get('SMTP_PASS')
            alert_to = os.environ.get('ALERT_EMAIL_TO')
            if not (smtp_host and smtp_user and smtp_pass and alert_to):
                log.warning("SMTP credentials not configured for alerts")
                return
            import smtplib
            from email.mime.text import MIMEText
            subject = f"[Craft Alert] {alert_type}"
            msg = MIMEText(message)
            msg['Subject'] = subject
            msg['From'] = smtp_user
            msg['To'] = alert_to
            with smtplib.SMTP(smtp_host, smtp_port) as server:
                server.starttls()
                server.login(smtp_user, smtp_pass)
                server.sendmail(smtp_user, alert_to.split(','), msg.as_string())
            # Log the alert
            db.conn.execute("""
                INSERT INTO alert_log (alert_type, event_id, message, sent_at, sent_to)
                VALUES (?, ?, ?, ?, ?)
            """, (alert_type, event_id, message, datetime.now().isoformat(), alert_to))
            db.conn.commit()
            log.info(f"Alert sent: {alert_type} to {alert_to}")
        except Exception as e:
            log.error(f"Alert email error: {e}")

    def _check_and_send_alerts():
        """Check for critical conditions and send alerts."""
        try:
            # Alert 1: Critical churn risks
            events = db.get_events(upcoming_only=True)
            for event in events:
                et = event.get('event_type', '')
                ec = event.get('city', '')
                if et and ec:
                    critical_churn = db.get_event_profiles(et, ec, churn_levels=['critical'])
                    if len(critical_churn) > 20:
                        msg = f"{len(critical_churn)} critical churn risks for {event['name']} — immediate action needed"
                        _send_alert_email('CRITICAL_CHURN', msg, event['event_id'])
            # Alert 2: New milestone exports
            recent_exports = db.conn.execute("""
                SELECT * FROM auto_exports WHERE sent_notified = 0 AND created_at > datetime('now', '-1 hour')
            """).fetchall()
            for export in recent_exports:
                msg = f"New export created: {export['event_id']} {export['milestone']} ({export['audience_count']} audience)"
                _send_alert_email('NEW_EXPORT', msg, export['event_id'])
                db.conn.execute("UPDATE auto_exports SET sent_notified = 1 WHERE id = ?", (export['id'],))
                db.conn.commit()
        except Exception as e:
            log.error(f"Alert check error: {e}")

    # Auto-sync on app creation (for gunicorn deployment)
    if auto_sync:
        if not first_delay:
            threading.Thread(target=_do_background_sync, daemon=True).start()
        else:
            log.info("Preserving existing Eventbrite timer on reader rollout")
            festival_report.refresh(db,_sync_state)
        threading.Thread(target=_schedule_recurring_sync, daemon=True, name='sync-scheduler').start()

    def _serialize_pacing(obj):
        """Convert EventPacing dataclass to JSON-safe dict."""
        d = asdict(obj)
        # Convert Decision enum to its string value
        if 'decision' in d:
            d['decision'] = obj.decision.value
        return d
    @app.route('/')
    def home():
        return jsonify({
            'name': 'Craft Dominant API',
            'endpoints': ['/api/dashboard', '/api/events', '/api/customers', '/api/curves',
                          '/api/sync-status'],
            'status': 'running',
            'sync_done': _sync_state['done'],
            'sync_running': _sync_state['running']
        })
    @app.route('/api/health')
    def health():
        return jsonify({
            'status': 'ok',
            'time': datetime.now().isoformat(),
            'sync_done': _sync_state['done'],
            'sync_running': _sync_state['running']
        })
    @app.route('/api/sync-status')
    def sync_status():
        """Check sync progress.

        `running`/`done` describe THIS process. `last_run` and `interrupted`
        come from the database, so a sync killed by a restart is still visible
        afterwards instead of vanishing with the in-memory flag.
        """
        # Capture process flags before durable reads: completion can occur during a query.
        process_state = dict(_sync_state)
        try:
            last_run = db.last_sync_run('eventbrite')
            interrupted = db.interrupted_sync_runs()
        except Exception:
            last_run, interrupted = None, []
        return jsonify({
            'done': process_state['done'],
            'running': process_state['running'],
            'result': process_state['result'],
            'last_run': last_run,
            'interrupted_runs': interrupted,
            'error': process_state['error']
        })
    # POST is the real verb: this triggers a full Eventbrite traversal.
    # GET is retained so existing callers and probes keep working, but the
    # dashboard proxy only forwards POST.
    @app.route('/api/sync', methods=['GET', 'POST'])
    def sync_endpoint():
        """Trigger Eventbrite sync (runs in background)."""
        api_key = os.environ.get('EVENTBRITE_API_KEY')
        if not api_key:
            return jsonify({'error': 'EVENTBRITE_API_KEY not set'}), 500
        # Admission gate, shared with the profile-only rebuild: a full sync
        # rebuilds the same profile tables, so the two must not overlap.
        # Checked before the key check would have been equally valid; keeping
        # the key check first preserves the existing 500-over-409 ordering.
        blocked = _claim_full_sync()
        if blocked == 'profile_rebuild_running':
            return jsonify({
                'status': 'profile_rebuild_running',
                'message': 'A profile rebuild is in progress; it rebuilds the same '
                           'customer tables this sync would. Retry when it finishes.',
            }), 409
        if blocked:
            return jsonify({'status': 'already_running', 'message': 'Sync is already in progress'})
        threading.Thread(target=_do_background_sync, daemon=True).start()
        return jsonify({'status': 'started', 'message': 'Sync started in background. Poll /api/sync-status for progress.'})
    @app.route('/api/meta-sync')
    def meta_sync_endpoint():
        """Trigger Meta ad spend sync for all events.

        Authenticated: this burns Meta API quota and writes analytics rows, so
        it must not be reachable by anyone who knows the URL.

        Single-flight: rejects if a Meta sync is already running from any
        source (background or manual).  Uses _meta_sync_lock to serialize
        writes so overlapping threads can't corrupt the SQLite WAL.
        """
        denied = command_auth_error()
        if denied is not None:
            payload, status = denied
            return jsonify(payload), status
        nonlocal _meta_sync_running
        if _meta_sync_running:
            return jsonify({'status': 'already_running', 'message': 'Meta sync is already in progress'}), 409
        meta_token = os.environ.get('META_ACCESS_TOKEN')
        meta_accounts_str = os.environ.get('META_AD_ACCOUNT_ID', '')
        meta_accounts = [a.strip() for a in meta_accounts_str.split(',') if a.strip()]
        if not meta_token or not meta_accounts:
            return jsonify({
                'error': 'META_ACCESS_TOKEN and META_AD_ACCOUNT_ID not configured',
                'setup': 'Set these environment variables in Railway to enable Meta ad spend tracking'
            }), 400
        def _do_meta_sync():
            nonlocal _meta_sync_running
            with _meta_sync_lock:
                _meta_sync_running = True
                try:
                    all_events = db.get_events(upcoming_only=False)
                    for acct_id in meta_accounts:
                        log.info(f"Manual Meta sync for account: {acct_id}")
                        meta = MetaAdsSync(meta_token, acct_id, db)
                        result = meta.sync_all_events(all_events)
                        log.info(f"Manual Meta sync complete for {acct_id}: {result}")
                    # Backfill ad spend into daily snapshots
                    db.backfill_ad_spend_into_snapshots()
                except Exception as e:
                    log.error(f"Manual Meta sync error: {e}")
                finally:
                    _meta_sync_running = False
        threading.Thread(target=_do_meta_sync, daemon=True).start()
        return jsonify({'status': 'started', 'message': f'Meta ad spend sync started for {len(meta_accounts)} account(s)'})
    @app.route('/api/meta-status')
    def meta_status():
        """Check Meta ad spend data status."""
        status = db.get_meta_sync_status()
        meta_configured = bool(os.environ.get('META_ACCESS_TOKEN') and os.environ.get('META_AD_ACCOUNT_ID'))
        return jsonify({
            'configured': meta_configured,
            'data': status
        })
    @app.route('/api/meta-debug')
    def meta_debug():
        """Diagnostic: test Meta API connection and campaign matching for one event."""
        meta_token = os.environ.get('META_ACCESS_TOKEN')
        meta_accounts_str = os.environ.get('META_AD_ACCOUNT_ID', '')
        meta_accounts = [a.strip() for a in meta_accounts_str.split(',') if a.strip()]
        if not meta_token or not meta_accounts:
            return jsonify({'error': 'META_ACCESS_TOKEN or META_AD_ACCOUNT_ID not set',
                            'token_set': bool(meta_token),
                            'accounts': meta_accounts})
        # Test the API with first account
        acct = meta_accounts[0]
        results = {'token_set': True,
                    'accounts': meta_accounts, 'tests': []}
        try:
            meta = MetaAdsSync(meta_token, acct, db)
            # Test 1: Can we reach the API at all?
            test_url = f"{meta.BASE_URL}/act_{meta.ad_account_id}"
            params = {'fields': 'name,account_status', 'access_token': meta_token}
            resp = meta.session.get(test_url, params=params, timeout=15)
            results['tests'].append({
                'test': 'API connection',
                'status_code': resp.status_code,
                'response': resp.json() if resp.status_code == 200 else resp.text[:500],
            })
            # Test 2: Can we list campaigns?
            camp_url = f"{meta.BASE_URL}/act_{meta.ad_account_id}/campaigns"
            camp_params = {'fields': 'id,name,status', 'limit': 5, 'access_token': meta_token}
            camp_resp = meta.session.get(camp_url, params=camp_params, timeout=15)
            camp_data = camp_resp.json() if camp_resp.status_code == 200 else {'error': camp_resp.text[:500]}
            results['tests'].append({
                'test': 'List campaigns',
                'status_code': camp_resp.status_code,
                'campaign_count': len(camp_data.get('data', [])) if isinstance(camp_data, dict) else 0,
                'sample_campaigns': [{'name': c.get('name'), 'status': c.get('status')} for c in (camp_data.get('data', []) if isinstance(camp_data, dict) else [])[:5]],
                'error': camp_data.get('error') if isinstance(camp_data, dict) and 'error' in camp_data else None,
            })
            # Test 3: Try matching a known event
            upcoming = db.get_events(upcoming_only=True)
            if upcoming:
                test_event = upcoming[0]
                abbreviations = meta._get_abbreviations(test_event['name'])
                cleaned = meta._clean_event_name(test_event['name'])
                campaigns_found = meta._find_campaigns(test_event['name'])
                results['tests'].append({
                    'test': f'Campaign match for "{test_event["name"]}"',
                    'cleaned_name': cleaned,
                    'abbreviations': abbreviations,
                    'campaigns_matched': len(campaigns_found),
                    'matched_names': [c['name'] for c in campaigns_found[:5]],
                })
        except Exception as e:
            results['tests'].append({'test': 'Exception', 'error': str(e)})
        return jsonify(results)

    @app.route('/api/sync-schedule')
    def sync_schedule():
        """Show scheduled sync configuration and next sync time."""
        sync_interval = int(os.environ.get('SYNC_INTERVAL_HOURS', 6))
        return jsonify({
            'sync_interval_hours': sync_interval,
            'auto_sync_enabled': auto_sync,
            'next_sync_estimated': f'In ~{sync_interval} hours from last sync',
            'message': f'Automatic sync runs every {sync_interval} hours when auto_sync is enabled'
        })

    @app.route('/api/auto-exports')
    def list_auto_exports():
        """List all auto-generated exports from milestone triggers."""
        exports = db.conn.execute("""
            SELECT ae.*, e.name as event_name FROM auto_exports ae
            LEFT JOIN events e ON ae.event_id = e.event_id
            ORDER BY ae.created_at DESC
            LIMIT 100
        """).fetchall()
        result = []
        for exp in exports:
            result.append({
                'id': exp['id'],
                'event_id': exp['event_id'],
                'event_name': exp['event_name'],
                'milestone': exp['milestone'],
                'export_type': exp['export_type'],
                'audience_count': exp['audience_count'],
                'created_at': exp['created_at'],
                'download_url': f'/api/auto-exports/{exp["id"]}/download'
            })
        return jsonify({
            'total': len(result),
            'exports': result
        })

    @app.route('/api/auto-exports/<int:export_id>/download')
    def download_auto_export(export_id: int):
        """Download a specific auto-export as CSV."""
        export = db.conn.execute("""
            SELECT * FROM auto_exports WHERE id = ?
        """, (export_id,)).fetchone()
        if not export:
            return jsonify({'error': 'Export not found'}), 404
        # Reconstruct audience from stored emails
        audience_emails = json.loads(export['audience_emails'] or '[]')
        output = io.StringIO()
        fields = ['email', 'favorite_city', 'favorite_event_type', 'rfm_segment',
                  'total_orders', 'total_events', 'total_spent', 'ltv_score']
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction='ignore')
        writer.writeheader()
        for email in audience_emails[:1000]:  # Limit to 1000 rows per file
            customer = db.get_customer(email)
            if customer:
                writer.writerow({
                    'email': customer.email,
                    'favorite_city': customer.favorite_city,
                    'favorite_event_type': customer.favorite_event_type,
                    'rfm_segment': customer.rfm_segment,
                    'total_orders': customer.total_orders,
                    'total_events': customer.total_events_attended,
                    'total_spent': round(customer.total_spent, 2),
                    'ltv_score': round(customer.ltv_score, 1),
                })
        output.seek(0)
        return output.getvalue(), 200, {
            'Content-Disposition': f'attachment; filename="auto_export_{export_id}_{export["milestone"]}.csv"',
            'Content-Type': 'text/csv'
        }

    @app.route('/api/alerts')
    def list_alerts():
        """List recent alerts."""
        alerts = db.conn.execute("""
            SELECT * FROM alert_log
            ORDER BY sent_at DESC
            LIMIT 50
        """).fetchall()
        return jsonify({
            'total': len(alerts),
            'alerts': [dict(a) for a in alerts]
        })

        # === Dashboard ===
    @app.route('/api/dashboard')
    def dashboard():
        """Complete dashboard data."""
        import time
        analyses = engine.analyze_portfolio()
        # Populate cache so targeting/export endpoints don't re-analyze
        _portfolio_cache['analyses'] = analyses
        _portfolio_cache['ts'] = time.time()
        # Portfolio totals
        total_tickets = sum(a.tickets_sold for a in analyses)
        total_capacity = sum(a.capacity for a in analyses)
        total_revenue = sum(a.revenue for a in analyses)
        total_spend = portfolio_spend_total(db, analyses)
        # Decision counts
        decisions = {}
        for a in analyses:
            d = a.decision.value
            decisions[d] = decisions.get(d, 0) + 1
        # Customer stats
        segments = db.get_segment_counts()
        total_customers = db.get_customer_count()
        unknown_orders = db.conn.execute(
            "SELECT COUNT(*) - COUNT(gross_amount) AS unknown_amounts, "
            "COUNT(*) - COUNT(ticket_count) AS unknown_ticket_counts FROM orders"
        ).fetchone()
        return jsonify({
            'festival_comparisons': festival_report.snapshot(),
            'data_quality': dict(unknown_orders),
            'portfolio': {
                'total_tickets': total_tickets,
                'total_capacity': total_capacity,
                'total_revenue': total_revenue,
                'total_spend': total_spend,
                'portfolio_cac': total_spend / total_tickets if total_tickets > 0 and total_spend > 0 and any(getattr(a, 'spend_status', 'unknown') == 'current_has_spend' for a in analyses) else 0,
                'event_count': len(analyses)
            },
            'decisions': decisions,
            'events': [_serialize_pacing(a) for a in analyses],
            'customers': {
                'total': total_customers,
                'segments': segments
            },
            'updated_at': datetime.now().isoformat(),
            'sync': {
                'done': _sync_state['done'],
                'running': _sync_state['running'],
                'error': _sync_state['error']
            }
        })
    @app.route('/api/events')
    def events():
        """List all events."""
        upcoming = request.args.get('upcoming', 'true').lower() == 'true'
        events = db.get_events(upcoming_only=upcoming)
        return jsonify(events)
    @app.route('/api/events/<event_id>')
    def event_detail(event_id: str):
        """Single event analysis."""
        analysis = engine.analyze_event(event_id)
        if not analysis:
            return jsonify({'error': 'Event not found'}), 404
        return jsonify(_serialize_pacing(analysis))
    # === CRM ===
    @app.route('/api/customers')
    def customers():
        """List customers with filters, search, sorting."""
        segment = request.args.get('segment')
        min_ltv = request.args.get('min_ltv', type=float)
        limit = request.args.get('limit', 100, type=int)
        offset = request.args.get('offset', 0, type=int)
        sort_by = request.args.get('sort', 'ltv_score')
        order = request.args.get('order', 'DESC')
        search = request.args.get('search')
        city = request.args.get('city')
        event_type = request.args.get('event_type')
        customers = db.get_customers(segment, min_ltv, limit, offset, sort_by, order,
                                     search, city, event_type)
        total = db.get_customer_count(segment, search, city, event_type)
        return jsonify({
            'customers': customers,
            'total': total,
            'limit': limit,
            'offset': offset
        })
    @app.route('/api/customers/<email>')
    def customer_detail(email: str):
        """Single customer detail with order history."""
        customer = db.get_customer(email)
        if not customer:
            return jsonify({'error': 'Customer not found'}), 404
        orders = db.get_orders_for_customer(email)
        return jsonify({
            'customer': asdict(customer),
            'orders': orders
        })
    @app.route('/api/customers/segments')
    def customer_segments():
        """Segment breakdown."""
        return jsonify(db.get_segment_counts())
    @app.route('/api/customers/cities')
    def customer_cities():
        """Distinct cities from customer data."""
        return jsonify(db.get_distinct_cities())
    @app.route('/api/customers/event-types')
    def customer_event_types():
        """Distinct event types from customer data."""
        return jsonify(db.get_distinct_event_types())
    @app.route('/api/customers/high-value')
    def high_value_customers():
        """High value customers for targeting — scoped to event context when event_id provided."""
        event_id = request.args.get('event_id')
        event_type = request.args.get('event_type')
        city = request.args.get('city')
        # If event_id provided, resolve city/type from event
        if event_id and (not event_type or not city):
            event = db.get_event(event_id)
            if event:
                event_type = event_type or event.get('event_type')
                city = city or event.get('city')
        min_ltv = request.args.get('min_ltv', 50, type=float)
        limit = request.args.get('limit', 500, type=int)
        customers = db.get_high_value_customers(event_type, city, min_ltv, limit)
        return jsonify({'customers': customers, 'count': len(customers)})
    @app.route('/api/customers/at-risk')
    def at_risk_customers():
        """At-risk customers for reactivation — scoped to event context when event_id provided."""
        event_id = request.args.get('event_id')
        event_type = request.args.get('event_type')
        city = request.args.get('city')
        # If event_id provided, resolve city/type from event
        if event_id and (not event_type or not city):
            event = db.get_event(event_id)
            if event:
                event_type = event_type or event.get('event_type')
                city = city or event.get('city')
        min_orders = request.args.get('min_orders', 2, type=int)
        min_inactive = request.args.get('min_inactive', 180, type=int)
        customers = db.get_at_risk_customers(min_orders, min_inactive,
                                              event_type=event_type, city=city)
        total_value = sum(c['total_spent'] for c in customers)
        return jsonify({
            'customers': customers,
            'count': len(customers),
            'total_historical_value': total_value
        })
    # === Targeting ===
    @app.route('/api/targeting/<event_id>')
    def targeting(event_id: str):
        """Get targeting audiences with revenue gap, repeat rate, timing intelligence.

        Handles both real DB event_ids and synthetic grouped event_ids from timed-entry grouping.
        Combines buyers from ALL sessions of a timed-entry festival for accurate exclusion.
        """
        event = None
        real_event_ids = [event_id]  # IDs for ticket/revenue counting (same day)
        all_sibling_ids = [event_id]  # ALL session IDs for buyer exclusion
        base_event_name = ''  # Un-grouped name for pattern matching
        events_list = db.get_events(upcoming_only=False)
        # --- Step 1: Resolve event_id (real DB event or synthetic grouped event) ---
        for e in events_list:
            if e['event_id'] == event_id:
                event = e
                base_event_name = e['name']
                break
        if event:
            # Real event found — check for timed-entry siblings (same pattern, within 3 days)
            event_pattern = engine._get_pattern(event['name'])
            event_date = datetime.fromisoformat(event['event_date']).date()
            for e in events_list:
                if e['event_id'] == event_id:
                    continue
                if engine._get_pattern(e['name']) != event_pattern:
                    continue
                e_date = datetime.fromisoformat(e['event_date']).date()
                if abs((e_date - event_date).days) <= 3:
                    all_sibling_ids.append(e['event_id'])
                    if e_date == event_date:
                        real_event_ids.append(e['event_id'])
        else:
            # Not in DB — likely a synthetic grouped event from timed-entry grouping
            for a in _get_portfolio():
                if a.event_id == event_id:
                    real_event_ids = list(a.constituent_event_ids) if a.constituent_event_ids else [event_id]
                    all_sibling_ids = list(real_event_ids)
                    # Get city/type from first real constituent event
                    city = ''
                    event_type = ''
                    for e in events_list:
                        if e['event_id'] in real_event_ids:
                            city = e.get('city', '')
                            event_type = e.get('event_type', '')
                            base_event_name = e['name']  # Real name for pattern matching
                            break
                    event = {
                        'event_id': event_id,
                        'name': a.event_name,
                        'event_date': a.event_date,
                        'capacity': a.capacity,
                        'city': city,
                        'event_type': event_type,
                    }
                    break
        if not event:
            return jsonify({'error': 'Event not found'}), 404
        # --- Step 2: Combine buyers from ALL sessions for accurate exclusion ---
        current_buyers = set()
        for eid in all_sibling_ids:
            current_buyers.update(db.get_event_buyers(eid))
        # Tickets/revenue from same-day sessions only
        current_tickets = sum(db.get_event_tickets(eid) for eid in real_event_ids)
        current_revenue = sum(db.get_event_revenue(eid) for eid in real_event_ids)
        capacity = event.get('capacity', 500)
        avg_ticket_price = current_revenue / current_tickets if current_tickets > 0 else 0
        # Use base_event_name (real name) for pattern matching, not synthetic grouped name
        pattern_name = base_event_name or event['name']
        # ---- REVENUE GAP ANALYSIS ----
        pattern = engine._get_pattern(pattern_name)
        past_event_ids = db.get_pattern_event_ids(pattern, exclude_ids=list(set(all_sibling_ids)))
        # For past editions, group by (year, date) to handle past timed-entry events too
        events_by_id = {e['event_id']: e for e in events_list}
        past_by_year_date = defaultdict(list)
        for pid in past_event_ids:
            pe = events_by_id.get(pid)
            if pe:
                pe_date = datetime.fromisoformat(pe['event_date']).date()
                past_by_year_date[(pe_date.year, pe_date)].append(pe)
        # Aggregate past editions by (year, date) — combine timed-entry slots
        last_year_data = None
        last_year_buyers = set()
        all_past_buyers = set()
        for (yr, dt), pe_group in past_by_year_date.items():
            grp_tickets = sum(db.get_event_tickets(p['event_id']) for p in pe_group)
            grp_revenue = sum(db.get_event_revenue(p['event_id']) for p in pe_group)
            grp_buyers = set()
            for p in pe_group:
                grp_buyers.update(db.get_event_buyers(p['event_id']))
            all_past_buyers.update(grp_buyers)
            grp_capacity = max(p.get('capacity', 0) for p in pe_group)
            if last_year_data is None or yr > last_year_data.get('year', 0):
                last_year_data = {
                    'year': yr,
                    'event_name': pe_group[0]['name'],
                    'tickets': grp_tickets,
                    'revenue': grp_revenue,
                    'buyers': grp_buyers,
                    'capacity': grp_capacity,
                }
                last_year_buyers = grp_buyers
        # Repeat buyer rate
        repeat_buyers = current_buyers & all_past_buyers
        repeat_rate = len(repeat_buyers) / len(all_past_buyers) * 100 if all_past_buyers else 0
        # Revenue gap
        revenue_gap = {}
        if last_year_data:
            tickets_gap = max(0, last_year_data['tickets'] - current_tickets)
            revenue_needed = max(0, last_year_data['revenue'] - current_revenue)
            ly_avg_price = last_year_data['revenue'] / last_year_data['tickets'] if last_year_data['tickets'] > 0 else avg_ticket_price
            revenue_gap = {
                'last_year': last_year_data['year'],
                'last_year_tickets': last_year_data['tickets'],
                'last_year_revenue': round(last_year_data['revenue'], 2),
                'last_year_capacity': last_year_data['capacity'],
                'tickets_gap': tickets_gap,
                'revenue_gap': round(revenue_needed, 2),
                'avg_ticket_price': round(avg_ticket_price or ly_avg_price, 2),
                'pct_of_last_year': round(current_tickets / last_year_data['tickets'] * 100, 1) if last_year_data['tickets'] > 0 else 0,
            }
        # ---- AUDIENCE BUILDING ----
        # 1. Past attendees who haven't purchased (sorted by priority)
        #    Pass combined buyer set and all sibling IDs so grouped events are handled correctly
        past_attendees = db.get_past_attendees_not_purchased(
            event_id, pattern_name, limit=5000,
            current_buyer_emails=current_buyers,
            exclude_event_ids=list(set(all_sibling_ids))
        )
        # Priority score each customer: champions first, then by timing urgency
        days_until = (datetime.fromisoformat(event['event_date']).date() - date.today()).days
        priority_weights = {'champion': 100, 'loyal': 80, 'potential': 60, 'at_risk': 40, 'hibernating': 20, 'other': 30}
        for c in past_attendees:
            seg_score = priority_weights.get(c.get('rfm_segment', 'other'), 30)
            ltv = c.get('ltv_score', 0) or 0
            # Timing urgency: early_birds who haven't bought yet are overdue
            timing = c.get('timing_segment', '')
            timing_urgency = 0
            if timing == 'super_early_bird' and days_until < 60: timing_urgency = 30
            elif timing == 'early_bird' and days_until < 45: timing_urgency = 25
            elif timing == 'planner' and days_until < 30: timing_urgency = 15
            elif timing == 'last_minute' and days_until < 14: timing_urgency = 10
            past_editions = c.get('past_editions', 1) or 1
            c['priority_score'] = seg_score + ltv * 0.3 + timing_urgency + (past_editions * 10)
        past_attendees.sort(key=lambda x: x.get('priority_score', 0), reverse=True)
        past_value = sum(c.get('total_spent', 0) for c in past_attendees)
        # Timing breakdown for past attendees
        timing_breakdown = {}
        for c in past_attendees:
            ts = c.get('timing_segment', 'unknown') or 'unknown'
            if ts not in timing_breakdown:
                timing_breakdown[ts] = {'count': 0, 'overdue': False}
            timing_breakdown[ts]['count'] += 1
        # Mark which timing segments are overdue
        if days_until < 60: timing_breakdown.get('super_early_bird', {}).update({'overdue': True})
        if days_until < 45: timing_breakdown.get('early_bird', {}).update({'overdue': True})
        if days_until < 30: timing_breakdown.get('planner', {}).update({'overdue': True})
        # Segment breakdown for past attendees
        segment_breakdown = {}
        for c in past_attendees:
            seg = c.get('rfm_segment', 'other') or 'other'
            segment_breakdown[seg] = segment_breakdown.get(seg, 0) + 1
        # 2. City prospects
        city_prospects = []
        if event.get('city'):
            all_past_emails = {c['email'] for c in past_attendees}
            all_past_emails.update(current_buyers)
            city_prospects = db.get_city_prospects(
                event['city'], exclude_emails=all_past_emails, limit=1000
            )
        city_value = sum(c.get('total_spent', 0) for c in city_prospects)
        # 3. Event type fans
        type_prospects = []
        if event.get('event_type'):
            all_exclude = {c['email'] for c in past_attendees}
            all_exclude.update(current_buyers)
            all_exclude.update({c['email'] for c in city_prospects})
            type_prospects = db.get_type_prospects(
                event['event_type'], city=event.get('city', ''), exclude_emails=all_exclude, limit=1000
            )
        type_value = sum(c.get('total_spent', 0) for c in type_prospects)
        # 4. At-risk with affinity — use event_profiles for scoped churn data
        #    Only people who actually attended THIS event type in THIS city
        all_already_listed = {c['email'] for c in past_attendees}
        all_already_listed.update({c['email'] for c in city_prospects})
        all_already_listed.update({c['email'] for c in type_prospects})
        all_already_listed.update(current_buyers)
        at_risk_for_event = []
        _et = event.get('event_type', '')
        _ec = event.get('city', '')
        if _et and _ec:
            at_risk_profiles = db.get_event_profiles(
                _et, _ec, churn_levels=['critical', 'urgent', 'watch']
            )
            for c in at_risk_profiles:
                if c['email'] not in all_already_listed:
                    at_risk_for_event.append(c)
        at_risk_for_event.sort(key=lambda x: -(x.get('spent_in_scope', 0) or 0))
        at_risk_value = sum(c.get('spent_in_scope', 0) for c in at_risk_for_event)
        # ---- QUICK WIN CALCULATION ----
        # Estimate: if we email top-priority past attendees, how many tickets at historical rebuy rate?
        historical_rebuy_rate = repeat_rate / 100 if repeat_rate > 0 else 0.10  # default 10%
        champion_count = segment_breakdown.get('champion', 0) + segment_breakdown.get('loyal', 0)
        quick_win_emails = champion_count if champion_count > 0 else len(past_attendees)
        quick_win_tickets = int(quick_win_emails * min(historical_rebuy_rate * 1.5, 0.25))  # champions convert 1.5x avg
        quick_win_revenue = round(quick_win_tickets * (avg_ticket_price or 45), 2)
        # ---- TIMING RECOMMENDATIONS ----
        timing_recs = []
        if days_until > 45:
            overdue_early = timing_breakdown.get('super_early_bird', {}).get('count', 0)
            if overdue_early > 0:
                timing_recs.append({
                    'urgency': 'now',
                    'action': f'Email {overdue_early} super-early-bird past attendees — they usually buy 60+ days out',
                    'count': overdue_early,
                    'timing_segments': ['super_early_bird'],
                })
        if days_until > 14 and days_until <= 45:
            overdue_count = sum(
                timing_breakdown.get(ts, {}).get('count', 0)
                for ts in ['super_early_bird', 'early_bird']
            )
            if overdue_count > 0:
                timing_recs.append({
                    'urgency': 'now',
                    'action': f'Email {overdue_count} early birds NOW — they are overdue to buy',
                    'count': overdue_count,
                    'timing_segments': ['super_early_bird', 'early_bird'],
                })
            planner_count = timing_breakdown.get('planner', {}).get('count', 0)
            if planner_count > 0:
                timing_recs.append({
                    'urgency': 'soon',
                    'action': f'{planner_count} planners typically buy 14-28 days out — email this week',
                    'count': planner_count,
                    'timing_segments': ['planner'],
                })
        if days_until <= 14:
            all_overdue = len(past_attendees)
            timing_recs.append({
                'urgency': 'critical',
                'action': f'FINAL PUSH: Email all {all_overdue} past attendees with urgency/scarcity messaging',
                'count': all_overdue,
                'timing_segments': ['all'],
            })
            last_min = timing_breakdown.get('last_minute', {}).get('count', 0) + timing_breakdown.get('spontaneous', {}).get('count', 0)
            if last_min > 0:
                timing_recs.append({
                    'urgency': 'now',
                    'action': f'{last_min} last-minute buyers are entering their buying window',
                    'count': last_min,
                    'timing_segments': ['last_minute', 'spontaneous'],
                })
        return jsonify({
            'event': event,
            # export_token removed: this response used to carry EXPORT_API_KEY,
            # the very credential the export routes validate. CSV downloads now
            # go through the dashboard's server-side proxy, so the browser needs
            # no credential of its own.
            'current_buyers': len(current_buyers),
            'current_tickets': current_tickets,
            'current_revenue': round(current_revenue, 2),
            'capacity': capacity,
            'days_until': days_until,
            'avg_ticket_price': round(avg_ticket_price, 2),
            'revenue_gap': revenue_gap,
            'repeat_buyers': {
                'count': len(repeat_buyers),
                'total_past_buyers': len(all_past_buyers),
                'rate': round(repeat_rate, 1),
                'last_year_buyers': len(last_year_buyers),
                'rebought_from_last_year': len(current_buyers & last_year_buyers),
                'last_year_rebuy_rate': round(
                    len(current_buyers & last_year_buyers) / len(last_year_buyers) * 100, 1
                ) if last_year_buyers else 0,
            },
            'quick_win': {
                'audience': 'Champion & Loyal past attendees',
                'emails_to_send': quick_win_emails,
                'expected_tickets': quick_win_tickets,
                'expected_revenue': quick_win_revenue,
                'conversion_rate_used': round(min(historical_rebuy_rate * 1.5, 0.25) * 100, 1),
            },
            'timing_recommendations': timing_recs,
            'audiences': {
                'past_attendees': {
                    'label': 'Past Attendees Not Purchased',
                    'description': f'Attended previous editions but no ticket this year — sorted by conversion likelihood',
                    'count': len(past_attendees),
                    'historical_value': round(past_value, 2),
                    'customers': past_attendees[:100],
                    'total_available': len(past_attendees),
                    'segment_breakdown': segment_breakdown,
                    'timing_breakdown': timing_breakdown,
                },
                'city_prospects': {
                    'label': f'{event.get("city", "Local")} Event Fans',
                    'description': f'High-value customers who attend events in {event.get("city", "this city")} but never attended this one',
                    'count': len(city_prospects),
                    'historical_value': round(city_value, 2),
                    'customers': city_prospects[:100],
                    'total_available': len(city_prospects),
                },
                'type_fans': {
                    'label': f'{(event.get("event_type") or "Similar").title()} Lovers',
                    'description': f'Customers who love {event.get("event_type", "this type of")} events but have not attended this one',
                    'count': len(type_prospects),
                    'historical_value': round(type_value, 2),
                    'customers': type_prospects[:100],
                    'total_available': len(type_prospects),
                },
                'at_risk': {
                    'label': 'Win-Back Targets',
                    'description': 'Previously active customers going cold — re-engage before they churn',
                    'count': len(at_risk_for_event),
                    'historical_value': round(at_risk_value, 2),
                    'customers': at_risk_for_event[:100],
                    'total_available': len(at_risk_for_event),
                }
            }
        })
    # === Intelligence Engine ===
    @app.route('/api/intelligence/campaign-history', methods=['GET'])
    def campaign_history_intelligence():
        # Covered by the shared deny-by-default COMMAND_API_KEY gate above.
        from campaign_history_report import load_report
        report = load_report()
        response = jsonify(report if report is not None else {'error': 'campaign_evidence_unavailable'})
        response.headers['Cache-Control'] = 'private, no-store, max-age=0'
        return response, 200 if report is not None else 503

    @app.route('/api/intelligence/campaign-evidence', methods=['GET'])
    def live_campaign_evidence():
        # Existing authenticated boundary; no recipient data or credentials.
        from campaign_feedback import load_evidence, feedback_status
        data = load_evidence()
        response = jsonify(dict(data, feedback=feedback_status()))
        response.headers['Cache-Control'] = 'private, no-store, max-age=0'
        return response, 200 if data.get('records') else 503

    @app.route('/api/intelligence/<event_id>')
    def intelligence(event_id: str):
        """Advanced intelligence for an event: cross-sell, velocity, promo codes,
        super-spreaders, churn prediction, VIP, ticket tiers, cannibalization, competitor radar."""
        # --- Resolve event (same logic as targeting) ---
        event = None
        all_sibling_ids = [event_id]
        base_event_name = ''
        events_list = db.get_events(upcoming_only=False)
        for e in events_list:
            if e['event_id'] == event_id:
                event = e
                base_event_name = e['name']
                break
        if event:
            event_pattern = engine._get_pattern(event['name'])
            event_date = datetime.fromisoformat(event['event_date']).date()
            for e in events_list:
                if e['event_id'] == event_id:
                    continue
                if engine._get_pattern(e['name']) != event_pattern:
                    continue
                e_date = datetime.fromisoformat(e['event_date']).date()
                if abs((e_date - event_date).days) <= 3:
                    all_sibling_ids.append(e['event_id'])
        else:
            for a in _get_portfolio():
                if a.event_id == event_id:
                    all_sibling_ids = list(a.constituent_event_ids) if a.constituent_event_ids else [event_id]
                    for e in events_list:
                        if e['event_id'] in all_sibling_ids:
                            base_event_name = e['name']
                            event = {
                                'event_id': event_id, 'name': a.event_name,
                                'event_date': a.event_date, 'capacity': a.capacity,
                                'city': e.get('city', ''), 'event_type': e.get('event_type', ''),
                            }
                            break
                    break
        if not event:
            return jsonify({'error': 'Event not found'}), 404

        current_buyers = set()
        for eid in all_sibling_ids:
            current_buyers.update(db.get_event_buyers(eid))
        pattern_name = base_event_name or event['name']
        days_until = (datetime.fromisoformat(event['event_date']).date() - date.today()).days
        current_tickets = sum(db.get_event_tickets(eid) for eid in all_sibling_ids)
        current_revenue = sum(db.get_event_revenue(eid) for eid in all_sibling_ids)
        capacity = event.get('capacity', 500)
        avg_ticket_price = current_revenue / current_tickets if current_tickets > 0 else 0

        # ---- 1. CROSS-SELL ENGINE ----
        cross_sell = []
        if event.get('city') and event.get('event_type'):
            cross_sell = db.get_cross_sell_candidates(
                event['event_type'], event['city'],
                exclude_event_ids=all_sibling_ids,
                exclude_emails=current_buyers,
                limit=500
            )
        cross_sell_by_type = defaultdict(int)
        for c in cross_sell:
            for t in c.get('attended_types', []):
                cross_sell_by_type[t] += 1

        # ---- 2. SELL-THROUGH VELOCITY & GAP-CLOSING PLAN ----
        pattern = engine._get_pattern(pattern_name)
        past_event_ids = db.get_pattern_event_ids(pattern, exclude_ids=list(set(all_sibling_ids)))
        # Calculate sell velocity (tickets per day over last 7 days)
        recent_velocity = 0
        for eid in all_sibling_ids:
            snaps = db.get_snapshots(eid)
            if len(snaps) >= 2:
                # Snapshots are ordered by days_before DESC, so first entries are most recent
                recent = [s for s in snaps if s['days_before_event'] <= days_until + 7]
                if len(recent) >= 2:
                    tickets_diff = recent[0]['tickets_cumulative'] - recent[-1]['tickets_cumulative']
                    days_diff = max(1, len(recent))
                    recent_velocity += tickets_diff / days_diff
        tickets_gap = max(0, capacity - current_tickets)
        days_to_sell = int(tickets_gap / recent_velocity) if recent_velocity > 0 else 999
        # Build gap-closing action plan
        past_attendees = db.get_past_attendees_not_purchased(
            event_id, pattern_name, limit=5000,
            current_buyer_emails=current_buyers,
            exclude_event_ids=list(set(all_sibling_ids))
        )
        gap_plan = []
        remaining_gap = tickets_gap
        if remaining_gap > 0 and past_attendees:
            # Segment past attendees by likelihood
            champions = [c for c in past_attendees if c.get('rfm_segment') in ('champion', 'loyal')]
            est_from_champions = int(len(champions) * 0.20)  # 20% conversion for champions
            gap_plan.append({
                'action': f'Email {len(champions)} champion/loyal past attendees',
                'audience': 'past_champions',
                'audience_size': len(champions),
                'expected_tickets': est_from_champions,
                'conversion_rate': '20%',
                'priority': 1,
            })
            remaining_gap -= est_from_champions

        if remaining_gap > 0 and cross_sell:
            est_from_cross = int(len(cross_sell) * 0.05)  # 5% conversion for cross-sell
            gap_plan.append({
                'action': f'Cross-sell to {len(cross_sell)} fans of other event types in {event.get("city", "city")}',
                'audience': 'cross_sell',
                'audience_size': len(cross_sell),
                'expected_tickets': est_from_cross,
                'conversion_rate': '5%',
                'priority': 2,
            })
            remaining_gap -= est_from_cross

        if remaining_gap > 0:
            other_past = [c for c in past_attendees if c.get('rfm_segment') not in ('champion', 'loyal')]
            est_from_others = int(len(other_past) * 0.08)
            gap_plan.append({
                'action': f'Email {len(other_past)} remaining past attendees with urgency',
                'audience': 'past_other',
                'audience_size': len(other_past),
                'expected_tickets': est_from_others,
                'conversion_rate': '8%',
                'priority': 3,
            })
            remaining_gap -= est_from_others

        velocity_alert = {
            'current_velocity': round(recent_velocity, 1),
            'velocity_unit': 'tickets/day',
            'tickets_remaining': tickets_gap,
            'days_at_current_pace': days_to_sell if days_to_sell < 999 else None,
            'will_sell_out': days_to_sell <= days_until if days_to_sell < 999 else False,
            'projected_unsold': max(0, tickets_gap - int(recent_velocity * days_until)) if recent_velocity > 0 else tickets_gap,
            'gap_closing_plan': gap_plan,
            'total_recoverable': sum(p['expected_tickets'] for p in gap_plan),
        }

        # ---- 3. PURCHASE VELOCITY TRIGGERS ----
        # For past editions: how quickly do multi-event buyers purchase after attending?
        post_event_velocity = []
        if past_event_ids:
            ph = ','.join(['?' for _ in past_event_ids])
            rows = db.conn.execute(f"""
                SELECT o1.email,
                       o1.order_timestamp as first_purchase,
                       o2.order_timestamp as next_purchase,
                       o2.event_id as next_event_id,
                       e2.name as next_event_name,
                       CAST(julianday(o2.order_timestamp) - julianday(o1.order_timestamp) AS INTEGER) as days_gap
                FROM orders o1
                JOIN orders o2 ON o1.email = o2.email AND o2.order_timestamp > o1.order_timestamp
                JOIN events e2 ON o2.event_id = e2.event_id
                WHERE o1.event_id IN ({ph})
                  AND o2.event_id NOT IN ({ph})
                ORDER BY days_gap ASC
                LIMIT 5000
            """, past_event_ids + past_event_ids).fetchall()
            # Bucket by timing
            buckets = {'0-7': 0, '8-14': 0, '15-30': 0, '31-60': 0, '61-90': 0, '90+': 0}
            gaps = []
            for r in rows:
                g = r['days_gap'] or 0
                gaps.append(g)
                if g <= 7: buckets['0-7'] += 1
                elif g <= 14: buckets['8-14'] += 1
                elif g <= 30: buckets['15-30'] += 1
                elif g <= 60: buckets['31-60'] += 1
                elif g <= 90: buckets['61-90'] += 1
                else: buckets['90+'] += 1
            optimal_window = None
            if gaps:
                # Median gap = optimal follow-up timing
                gaps.sort()
                optimal_window = gaps[len(gaps) // 2]
            post_event_velocity = {
                'buckets': buckets,
                'total_repeat_purchases': len(rows),
                'optimal_followup_days': optimal_window,
                'recommendation': f'Send follow-up email {optimal_window} days after event for maximum conversion' if optimal_window else 'Not enough data for timing recommendation',
            }

        # ---- 4. PROMO CODE INTELLIGENCE ----
        # Compare promo vs non-promo buyers by segment
        all_event_ids = list(set(all_sibling_ids + past_event_ids[:10]))  # Current + recent past
        promo_stats = []
        for eid in all_event_ids[:5]:  # Limit to 5 events for performance
            stats = db.get_promo_code_stats(eid)
            evt = db.get_event(eid)
            if stats and evt:
                total_revenue = db.get_event_revenue(eid)
                total_orders_count = len(db.get_orders_for_event(eid))
                promo_revenue = sum(s['revenue'] for s in stats)
                promo_orders = sum(s['uses'] for s in stats)
                promo_stats.append({
                    'event_name': evt['name'],
                    'event_id': eid,
                    'total_orders': total_orders_count,
                    'promo_orders': promo_orders,
                    'promo_pct': round(promo_orders / total_orders_count * 100, 1) if total_orders_count > 0 else 0,
                    'promo_revenue': round(promo_revenue, 2),
                    'full_price_revenue': round(total_revenue - promo_revenue, 2),
                    'top_codes': stats[:5],
                })
        # Segment-level promo sensitivity
        promo_by_segment = {}
        rows = db.conn.execute("""
            SELECT c.rfm_segment,
                   COUNT(CASE WHEN o.promo_code IS NOT NULL AND o.promo_code != '' THEN 1 END) as promo_orders,
                   COUNT(*) as total_orders,
                   AVG(CASE WHEN o.promo_code IS NOT NULL AND o.promo_code != '' THEN o.gross_amount END) as avg_promo_price,
                   AVG(CASE WHEN o.promo_code IS NULL OR o.promo_code = '' THEN o.gross_amount END) as avg_full_price
            FROM orders o
            JOIN customers c ON lower(o.email) = c.email
            WHERE c.rfm_segment IS NOT NULL AND c.rfm_segment != ''
            GROUP BY c.rfm_segment
        """).fetchall()
        for r in rows:
            seg = r['rfm_segment']
            total = r['total_orders'] or 1
            promo_by_segment[seg] = {
                'promo_rate': round((r['promo_orders'] or 0) / total * 100, 1),
                'avg_promo_price': round(r['avg_promo_price'] or 0, 2),
                'avg_full_price': round(r['avg_full_price'] or 0, 2),
                'recommendation': 'Skip discounts — they buy at full price' if (r['promo_orders'] or 0) / total < 0.15 else 'Price sensitive — promos drive conversions'
            }

        # ---- 5. SUPER-SPREADERS (+1 GOLD MINE) ----
        # Query from event_profiles — scoped to this event's type+city, no commingling
        _et = event.get('event_type', '')
        _ec = event.get('city', '')
        relevant_spreaders = []
        total_plus_ones = 0
        if _et and _ec:
            spreader_profiles = db.get_event_profiles(_et, _ec, superspreaders_only=True)
            for s in spreader_profiles:
                est_plus_ones = round((s.get('avg_tickets_per_order', 1) - 1) * s.get('orders_in_scope', 1), 0)
                s['estimated_plus_ones'] = int(est_plus_ones)
                total_plus_ones += int(est_plus_ones)
                relevant_spreaders.append(s)
            relevant_spreaders.sort(key=lambda x: -(x.get('avg_tickets_per_order', 0)))
        spreader_intel = {
            'total_spreaders': len(relevant_spreaders),
            'total_estimated_plus_ones': total_plus_ones,
            'top_spreaders': relevant_spreaders[:20],
            'recommendation': f'{len(relevant_spreaders)} super-spreaders brought an est. {total_plus_ones} friends. Offer referral incentives to these buyers.' if relevant_spreaders else 'Not enough multi-ticket buyer data yet.',
            'downloadable': len(relevant_spreaders),
        }

        # ---- 6. TICKET TIER OPTIMIZATION ----
        tier_data = {}
        for eid in all_sibling_ids:
            tiers = db.get_event_ticket_types(eid)
            for t in tiers:
                name = t['ticket_type']
                if name not in tier_data:
                    tier_data[name] = {'orders': 0, 'tickets': 0, 'revenue': 0, 'avg_price': 0, 'avg_days_before': 0, 'count': 0}
                tier_data[name]['orders'] += t['orders']
                tier_data[name]['tickets'] += t['tickets']
                tier_data[name]['revenue'] += t['revenue']
                tier_data[name]['avg_price'] = (tier_data[name]['avg_price'] * tier_data[name]['count'] + t['avg_price']) / (tier_data[name]['count'] + 1)
                tier_data[name]['avg_days_before'] = (tier_data[name]['avg_days_before'] * tier_data[name]['count'] + (t['avg_days_before'] or 0)) / (tier_data[name]['count'] + 1)
                tier_data[name]['count'] += 1
        segment_prefs = db.get_segment_ticket_preferences()
        tier_recommendations = []
        for seg, prefs in segment_prefs.items():
            if prefs:
                top_tier = prefs[0]
                tier_recommendations.append({
                    'segment': seg,
                    'preferred_tier': top_tier['ticket_type'],
                    'avg_price': top_tier['avg_price'],
                    'purchase_count': top_tier['count'],
                })

        # ---- 7. CHURN PREDICTION WITH SAVE WINDOWS ----
        # Query from event_profiles — scoped churn risk per event type+city
        churn_by_window = {'critical': [], 'urgent': [], 'watch': []}
        event_churn = []
        if _et and _ec:
            event_churn = db.get_event_profiles(_et, _ec, churn_levels=['critical', 'urgent', 'watch'])
            for c in event_churn:
                window = c.get('churn_risk_level', 'watch')
                if window in churn_by_window:
                    churn_by_window[window].append(c)
        churn_intel = {
            'total_at_risk': len(event_churn),
            'critical': len(churn_by_window['critical']),
            'urgent': len(churn_by_window['urgent']),
            'watch': len(churn_by_window['watch']),
            'critical_customers': churn_by_window['critical'][:20],
            'urgent_customers': churn_by_window['urgent'][:20],
            'total_value_at_risk': round(sum(c.get('spent_in_scope', 0) for c in event_churn), 2),
            'recommendation': f'Email {len(churn_by_window["critical"])} critical-window customers THIS WEEK or lose them. {len(churn_by_window["urgent"])} more in the next 30 days.' if churn_by_window['critical'] else f'{len(churn_by_window["urgent"])} customers in urgent save window.',
        }

        # ---- 8. VIP IDENTIFICATION ----
        # Query from event_profiles — scoped VIPs per event type+city
        relevant_vips = []
        if _et and _ec:
            relevant_vips = db.get_event_profiles(_et, _ec, vips_only=True)
            for v in relevant_vips:
                v['already_bought'] = v['email'] in current_buyers
        vip_not_bought = [v for v in relevant_vips if not v.get('already_bought')]
        vip_intel = {
            'total_vips': len(relevant_vips),
            'vips_not_bought': len(vip_not_bought),
            'vip_total_value': round(sum(v.get('spent_in_scope', 0) for v in relevant_vips), 2),
            'top_vips': relevant_vips[:20],
            'unbought_vips': vip_not_bought[:20],
            'recommendation': f'{len(vip_not_bought)} VIPs haven\'t bought yet — white-glove outreach, personal invite.' if vip_not_bought else 'All relevant VIPs have purchased!',
        }

        # ---- 9. COMPETITOR RADAR ----
        # Check for OTHER upcoming events in same city within +/- 2 weeks
        competitors = []
        if event.get('city') and event.get('event_date'):
            event_date = datetime.fromisoformat(event['event_date']).date()
            for e in events_list:
                if e['event_id'] in all_sibling_ids:
                    continue
                if e.get('city') != event.get('city'):
                    continue
                e_date = datetime.fromisoformat(e['event_date']).date()
                day_diff = (e_date - event_date).days
                if abs(day_diff) <= 14 and e_date >= date.today():
                    competitors.append({
                        'event_name': e['name'],
                        'event_date': e['event_date'],
                        'event_type': e.get('event_type', ''),
                        'days_apart': day_diff,
                        'same_weekend': abs(day_diff) <= 2,
                    })
        competitor_intel = {
            'competing_events': competitors,
            'count': len(competitors),
            'same_weekend': sum(1 for c in competitors if c.get('same_weekend')),
            'recommendation': f'WARNING: {len(competitors)} competing events in {event.get("city")} within 2 weeks. Differentiate messaging.' if competitors else 'No competing events detected in your calendar.',
        }

        # ---- 10. CANNIBALIZATION DETECTOR ----
        # Check if YOUR OWN events are too close together in same city
        cannibalization = []
        upcoming = db.get_events(upcoming_only=True)
        if event.get('city') and event.get('event_date'):
            event_date = datetime.fromisoformat(event['event_date']).date()
            for e in upcoming:
                if e['event_id'] in all_sibling_ids:
                    continue
                if e.get('city') != event.get('city'):
                    continue
                e_date = datetime.fromisoformat(e['event_date']).date()
                day_diff = (e_date - event_date).days
                if 0 < abs(day_diff) <= 21:  # Within 3 weeks
                    # Check buyer overlap
                    other_buyers = db.get_event_buyers(e['event_id'])
                    overlap = current_buyers & other_buyers
                    cannibalization.append({
                        'event_name': e['name'],
                        'event_date': e['event_date'],
                        'event_type': e.get('event_type', ''),
                        'days_apart': day_diff,
                        'buyer_overlap': len(overlap),
                        'overlap_pct': round(len(overlap) / len(current_buyers) * 100, 1) if current_buyers else 0,
                    })
        cannibal_intel = {
            'risk_events': cannibalization,
            'count': len(cannibalization),
            'recommendation': f'CAUTION: {len(cannibalization)} of your own events are within 3 weeks in {event.get("city")}. Check for audience cannibalization.' if cannibalization else 'No self-cannibalization risk detected.',
        }

        # ---- 11. REVENUE PROJECTOR ----
        # Use historical sell-through curves to project final revenue
        analyses = _get_portfolio()
        this_analysis = None
        for a in analyses:
            if a.event_id == event_id:
                this_analysis = a
                break
        revenue_projection = {
            'current_tickets': current_tickets,
            'current_revenue': round(current_revenue, 2),
            'capacity': capacity,
            'sell_through_pct': round(current_tickets / capacity * 100, 1) if capacity > 0 else 0,
            'projected_final_tickets': this_analysis.projected_final if this_analysis else current_tickets,
            'projected_range': list(this_analysis.projected_range) if this_analysis else [current_tickets, capacity],
            'projected_revenue': round((this_analysis.projected_final if this_analysis else current_tickets) * avg_ticket_price, 2),
            'projected_revenue_range': [
                round(this_analysis.projected_range[0] * avg_ticket_price, 2) if this_analysis else round(current_revenue, 2),
                round(this_analysis.projected_range[1] * avg_ticket_price, 2) if this_analysis else round(capacity * avg_ticket_price, 2),
            ],
            'confidence': this_analysis.confidence if this_analysis else 0.5,
            'avg_ticket_price': round(avg_ticket_price, 2),
        }

        # ---- 12. BEHAVIORAL INSIGHTS (Micro-segments) ----
        behavioral_intel = {}
        if _et and _ec:
            stats = db.get_event_profile_stats(_et, _ec)
            accelerating = db.get_event_profiles(_et, _ec, momentum='accelerating')
            dormant = db.get_event_profiles(_et, _ec, momentum='dormant')
            # Group size distribution
            solo = len(db.get_event_profiles(_et, _ec, group_size='solo'))
            duo = len(db.get_event_profiles(_et, _ec, group_size='duo'))
            small_group = len(db.get_event_profiles(_et, _ec, group_size='small_group'))
            large_group = len(db.get_event_profiles(_et, _ec, group_size='large_group'))
            behavioral_intel = {
                'accelerating_buyers': len(accelerating),
                'dormant_buyers': len(dormant),
                'avg_price_sensitivity': round(stats.get('avg_price_sensitivity', 0), 2),
                'avg_social_influence': round(stats.get('avg_social_influence', 0), 1),
                'group_size_distribution': {
                    'solo': solo,
                    'duo': duo,
                    'small_group': small_group,
                    'large_group': large_group,
                },
                'momentum_distribution': {
                    'accelerating': stats.get('accelerating_count', 0),
                    'decelerating': stats.get('decelerating_count', 0),
                    'dormant': stats.get('dormant_count', 0),
                },
                'recommendation': f'{len(accelerating)} buyers are accelerating — prioritize them for early bird offers. {len(dormant)} are dormant — send win-back campaigns.' if (len(accelerating) + len(dormant)) > 0 else 'Need more buying behavior data.',
                'downloadable': len(accelerating) + len(dormant),
            }

        return jsonify({
            'event': event,
            'days_until': days_until,
            'cross_sell': {
                'candidates': len(cross_sell),
                'by_source_type': dict(cross_sell_by_type),
                'top_candidates': [{
                    'email': c['email'],
                    'attended_types': c.get('attended_types', []),
                    'ltv_score': c.get('ltv_score', 0),
                    'total_spent': c.get('total_spent', 0),
                } for c in cross_sell[:20]],
                'recommendation': f'{len(cross_sell)} fans of other events in {event.get("city", "city")} who haven\'t tried {event.get("event_type", "this type")} — prime cross-sell targets.' if cross_sell else 'No cross-sell candidates found.',
            },
            'velocity': velocity_alert,
            'purchase_timing': post_event_velocity,
            'promo_intelligence': {
                'by_event': promo_stats,
                'by_segment': promo_by_segment,
            },
            'super_spreaders': spreader_intel,
            'ticket_tiers': {
                'current_event': tier_data,
                'segment_preferences': tier_recommendations,
            },
            'churn_prediction': churn_intel,
            'vips': vip_intel,
            'competitors': competitor_intel,
            'cannibalization': cannibal_intel,
            'revenue_projection': revenue_projection,
            'behavioral_insights': behavioral_intel,
            # export_token removed -- see /api/targeting.
        })

    # === Export: Cross-sell and VIP audiences ===
    @app.route('/api/export/intelligence-csv')
    def export_intelligence_csv():
        """Export intelligence audiences (cross-sell, super-spreaders, VIPs, churn) as CSV."""
        event_id = request.args.get('event_id')
        audience = request.args.get('audience')  # cross_sell, super_spreaders, vips, churn_critical, churn_urgent
        if not event_id or not audience:
            return jsonify({'error': 'event_id and audience required'}), 400
        # Resolve event
        event = None
        all_sibling_ids = [event_id]
        events_list = db.get_events(upcoming_only=False)
        for e in events_list:
            if e['event_id'] == event_id:
                event = e
                break
        if not event:
            for a in _get_portfolio():
                if a.event_id == event_id:
                    all_sibling_ids = list(a.constituent_event_ids) if a.constituent_event_ids else [event_id]
                    for e in events_list:
                        if e['event_id'] in all_sibling_ids:
                            event = e
                            break
                    break
        if not event:
            return jsonify({'error': 'Event not found'}), 404
        from crm_audience import build_crm_audience
        try:
            plan = build_crm_audience(
                db, event['event_id'], audience,
                purpose=request.args.get('purpose', 'ticket_sales'))
        except ValueError as exc:
            return jsonify({'error': str(exc)}), 400
        # Fresh CRM candidates, not proof of provider subscription eligibility.
        customers_list = plan['records']
        # Build CSV
        output = io.StringIO()
        fields = ['email', 'favorite_city', 'favorite_event_type', 'rfm_segment',
                  'total_orders', 'total_events', 'total_spent', 'ltv_score',
                  'days_since_last', 'avg_tickets_per_order',
                  'buying_momentum', 'price_sensitivity', 'social_influence_score',
                  'group_size_segment', 'purchase_velocity', 'cross_event_affinity']
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction='ignore')
        writer.writeheader()
        for c in customers_list:
            writer.writerow(c)
        from flask import Response
        csv_data = output.getvalue()
        safe_name = re.sub(r'[^a-zA-Z0-9]', '_', event.get('name', 'event'))
        filename = f"{safe_name}_{audience}.csv"
        return Response(
            csv_data, mimetype='text/csv',
            headers={'Content-Disposition': f'attachment; filename={filename}',
                     'X-CRM-Quarantined-Records': str(plan['quarantined_invalid_email_records']),
                     'X-CRM-Candidate-Records': str(len(plan['records'])),
                     'Cache-Control': 'private, no-store, max-age=0'})

    @app.route('/api/export/csv')
    def export_csv():
        """Export a targeting audience as CSV.

        Authorisation is the app-wide bearer gate in create_app. The previous
        ?key= scheme authenticated against a secret this API published in its
        own responses, which is not authentication.
        """
        event_id = request.args.get('event_id')
        audience = request.args.get('audience')  # past_attendees, city_prospects, type_fans, at_risk
        if not event_id or not audience:
            return jsonify({'error': 'event_id and audience required'}), 400
        # --- Resolve event_id (same logic as targeting endpoint) ---
        event = None
        all_sibling_ids = [event_id]
        base_event_name = ''
        events_list = db.get_events(upcoming_only=False)
        for e in events_list:
            if e['event_id'] == event_id:
                event = e
                base_event_name = e['name']
                break
        if event:
            # Real event — find timed-entry siblings
            event_pattern = engine._get_pattern(event['name'])
            event_date = datetime.fromisoformat(event['event_date']).date()
            for e in events_list:
                if e['event_id'] == event_id:
                    continue
                if engine._get_pattern(e['name']) != event_pattern:
                    continue
                e_date = datetime.fromisoformat(e['event_date']).date()
                if abs((e_date - event_date).days) <= 3:
                    all_sibling_ids.append(e['event_id'])
        else:
            # Synthetic grouped event — resolve via cached portfolio analysis
            for a in _get_portfolio():
                if a.event_id == event_id:
                    all_sibling_ids = list(a.constituent_event_ids) if a.constituent_event_ids else [event_id]
                    for e in events_list:
                        if e['event_id'] in all_sibling_ids:
                            base_event_name = e['name']
                            event = {
                                'event_id': event_id, 'name': a.event_name,
                                'event_date': a.event_date, 'capacity': a.capacity,
                                'city': e.get('city', ''), 'event_type': e.get('event_type', ''),
                            }
                            break
                    if not event:
                        event = {'event_id': event_id, 'name': a.event_name,
                                 'event_date': a.event_date, 'capacity': a.capacity,
                                 'city': '', 'event_type': ''}
                    break
        if not event:
            return jsonify({'error': 'Event not found'}), 404
        # Combine buyers from ALL siblings
        current_buyers = set()
        for eid in all_sibling_ids:
            current_buyers.update(db.get_event_buyers(eid))
        pattern_name = base_event_name or event['name']
        # --- Build audience list ---
        timing_filter = request.args.get('timing', '')  # comma-separated timing segments or 'all'
        customers_list = []
        if audience == 'timing':
            # Timing-filtered past attendees (for "DO NOW" / "THIS WEEK" downloads)
            all_past = db.get_past_attendees_not_purchased(
                event_id, pattern_name, limit=10000,
                current_buyer_emails=current_buyers,
                exclude_event_ids=list(set(all_sibling_ids)))
            if timing_filter == 'all':
                customers_list = all_past
            elif timing_filter:
                segments = [s.strip() for s in timing_filter.split(',')]
                customers_list = [c for c in all_past if c.get('timing_segment', '') in segments]
        elif audience == 'past_attendees':
            customers_list = db.get_past_attendees_not_purchased(
                event_id, pattern_name, limit=10000,
                current_buyer_emails=current_buyers,
                exclude_event_ids=list(set(all_sibling_ids)))
        elif audience == 'city_prospects':
            past = db.get_past_attendees_not_purchased(
                event_id, pattern_name, limit=10000,
                current_buyer_emails=current_buyers,
                exclude_event_ids=list(set(all_sibling_ids)))
            exclude = {c['email'] for c in past}
            exclude.update(current_buyers)
            customers_list = db.get_city_prospects(event.get('city', ''), exclude_emails=exclude, limit=10000)
        elif audience == 'type_fans':
            past = db.get_past_attendees_not_purchased(
                event_id, pattern_name, limit=10000,
                current_buyer_emails=current_buyers,
                exclude_event_ids=list(set(all_sibling_ids)))
            exclude = {c['email'] for c in past}
            exclude.update(current_buyers)
            city_p = db.get_city_prospects(event.get('city', ''), exclude_emails=exclude, limit=10000)
            exclude.update({c['email'] for c in city_p})
            customers_list = db.get_type_prospects(event.get('event_type', ''), city=event.get('city', ''), exclude_emails=exclude, limit=10000)
        elif audience == 'at_risk':
            at_risk = db.get_at_risk_customers(min_orders=2, min_days_inactive=180)
            for c in at_risk:
                if c['email'] in current_buyers:
                    continue
                ecities = c.get('cities', '{}')
                etypes = c.get('event_types', '{}')
                if not (_json_key_match(ecities, event.get('city')) and _json_key_match(etypes, event.get('event_type'))):
                    continue
                customers_list.append(c)
        elif audience == 'all':
            past = db.get_past_attendees_not_purchased(
                event_id, pattern_name, limit=10000,
                current_buyer_emails=current_buyers,
                exclude_event_ids=list(set(all_sibling_ids)))
            seen = {c['email'] for c in past}
            seen.update(current_buyers)
            customers_list.extend(past)
            if event.get('city'):
                city_p = db.get_city_prospects(event['city'], exclude_emails=seen, limit=10000)
                customers_list.extend(city_p)
                seen.update({c['email'] for c in city_p})
            if event.get('event_type'):
                type_p = db.get_type_prospects(event['event_type'], city=event.get('city', ''), exclude_emails=seen, limit=10000)
                customers_list.extend(type_p)
                seen.update({c['email'] for c in type_p})
            at_risk = db.get_at_risk_customers(min_orders=2, min_days_inactive=180)
            for c in at_risk:
                if c['email'] not in seen:
                    ecities = c.get('cities', '{}')
                    etypes = c.get('event_types', '{}')
                    if _json_key_match(ecities, event.get('city')) and _json_key_match(etypes, event.get('event_type')):
                        customers_list.append(c)
        # Build CSV
        output = io.StringIO()
        fields = ['email', 'favorite_city', 'favorite_event_type', 'rfm_segment',
                  'total_orders', 'total_events', 'total_spent', 'ltv_score',
                  'days_since_last', 'last_order_date']
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction='ignore')
        writer.writeheader()
        for c in customers_list:
            writer.writerow(c)
        from flask import Response
        csv_data = output.getvalue()
        safe_name = re.sub(r'[^a-zA-Z0-9]', '_', event['name'])
        filename = f"{safe_name}_{audience}.csv"
        return Response(
            csv_data,
            mimetype='text/csv',
            headers={'Content-Disposition': f'attachment; filename={filename}'}
        )
    # === Overlap Analysis ===
    # In-memory cache so CSV export can reference same data
    _overlap_cache = {}

    def _build_overlap_data():
        """Core overlap computation — shared between /api/overlap and CSV export."""
        all_events = db.conn.execute("""
            SELECT e.event_id, e.name, e.event_type, e.city, e.event_date,
                   COUNT(DISTINCT o.email) as attendee_count
            FROM events e
            JOIN orders o ON e.event_id = o.event_id
            GROUP BY e.event_id
            HAVING attendee_count > 0
            ORDER BY e.city, e.event_date DESC
        """).fetchall()
        all_events = [dict(r) for r in all_events]

        # Normalize: group timed-entry slots into one event per pattern+date
        grouped = defaultdict(lambda: {'event_ids': [], 'name': '', 'event_type': '', 'city': '', 'event_date': ''})
        for ev in all_events:
            pattern = _normalize_event_pattern(ev['name'], include_season=True)
            ev_date = ev['event_date'][:10]
            key = f"{pattern}_{ev_date}"
            g = grouped[key]
            g['event_ids'].append(ev['event_id'])
            if not g['name'] or len(ev['name']) < len(g['name']):
                g['name'] = re.sub(r'\s*[-–]\s*\d{1,2}(:\d{2})?\s*(am|pm|AM|PM).*$', '', ev['name']).strip()
            g['event_type'] = ev['event_type'] or g['event_type']
            g['city'] = ev['city'] or g['city']
            g['event_date'] = ev_date

        # Further group by pattern+year (merge multi-day into one edition)
        editions = defaultdict(lambda: {'event_ids': [], 'name': '', 'event_type': '', 'city': '', 'year': ''})
        for key, g in grouped.items():
            pattern = key.rsplit('_', 1)[0]
            year = g['event_date'][:4]
            edition_key = f"{pattern}_{year}"
            ed = editions[edition_key]
            ed['event_ids'].extend(g['event_ids'])
            if not ed['name'] or len(g['name']) < len(ed['name']):
                ed['name'] = g['name']
            ed['event_type'] = g['event_type'] or ed['event_type']
            ed['city'] = g['city'] or ed['city']
            ed['year'] = year

        # Build email sets for each edition
        edition_list = []
        for ekey, ed in editions.items():
            placeholders = ','.join(['?'] * len(ed['event_ids']))
            rows = db.conn.execute(
                f"SELECT DISTINCT email FROM orders WHERE event_id IN ({placeholders})",
                ed['event_ids']
            ).fetchall()
            emails = set(r['email'] for r in rows)
            if len(emails) < 5:
                continue
            edition_list.append({
                'key': ekey,
                'name': ed['name'],
                'event_type': ed['event_type'],
                'city': ed['city'],
                'year': ed['year'],
                'attendee_count': len(emails),
                'emails': emails,
                'event_ids': ed['event_ids']
            })

        # Also build "all-time" editions: merge all years per event pattern per city
        alltime = defaultdict(lambda: {'emails': set(), 'name': '', 'event_type': '', 'city': '', 'years': set(), 'event_ids': []})
        for ed in edition_list:
            pattern = _normalize_event_pattern(ed['name'], include_season=True)
            key = f"{ed['city']}_{pattern}"
            at = alltime[key]
            at['emails'] |= ed['emails']
            at['years'].add(ed['year'])
            at['event_ids'].extend(ed['event_ids'])
            if not at['name'] or len(ed['name']) < len(at['name']):
                at['name'] = ed['name']
            at['event_type'] = ed['event_type'] or at['event_type']
            at['city'] = ed['city'] or at['city']

        alltime_list = []
        for key, at in alltime.items():
            alltime_list.append({
                'key': key,
                'name': at['name'],
                'event_type': at['event_type'],
                'city': at['city'],
                'years': sorted(at['years']),
                'attendee_count': len(at['emails']),
                'emails': at['emails'],
                'event_ids': at['event_ids']
            })

        # Group by city
        by_city = defaultdict(list)
        for at in alltime_list:
            by_city[at['city'] or 'Unknown'].append(at)

        # Calculate pairwise: overlap, gap A→B, gap B→A, retention year-over-year
        city_data = {}
        all_pairs = []
        pair_index = {}  # for CSV export lookups

        for city, city_events in sorted(by_city.items()):
            city_events.sort(key=lambda e: e['attendee_count'], reverse=True)
            pairs = []
            n = len(city_events)
            for i in range(n):
                for j in range(i + 1, n):
                    a = city_events[i]
                    b = city_events[j]
                    overlap_emails = a['emails'] & b['emails']
                    only_a_emails = a['emails'] - b['emails']
                    only_b_emails = b['emails'] - a['emails']
                    overlap_count = len(overlap_emails)
                    only_a = len(only_a_emails)
                    only_b = len(only_b_emails)

                    if overlap_count == 0 and only_a == 0 and only_b == 0:
                        continue

                    pct_of_a = round(overlap_count / a['attendee_count'] * 100, 1) if a['attendee_count'] > 0 else 0
                    pct_of_b = round(overlap_count / b['attendee_count'] * 100, 1) if b['attendee_count'] > 0 else 0
                    same_event = _normalize_event_pattern(a['name'], include_season=True) == _normalize_event_pattern(b['name'], include_season=True)

                    pair_id = f"{city}_{i}_{j}"
                    pair = {
                        'pair_id': pair_id,
                        'event_a': a['name'],
                        'event_a_type': a['event_type'],
                        'event_a_count': a['attendee_count'],
                        'event_a_years': ', '.join(a['years']),
                        'event_b': b['name'],
                        'event_b_type': b['event_type'],
                        'event_b_count': b['attendee_count'],
                        'event_b_years': ', '.join(b['years']),
                        'overlap_count': overlap_count,
                        'only_a_count': only_a,
                        'only_b_count': only_b,
                        'pct_of_a': pct_of_a,
                        'pct_of_b': pct_of_b,
                        'city': city,
                        'same_event': same_event,
                    }
                    # Generate actionable recommendation
                    if same_event:
                        pair['action'] = f"Retention: {pct_of_a}% came back. Target the {only_a} who didn't return."
                        pair['action_type'] = 'retention'
                    elif only_a > only_b:
                        pair['action'] = f"{only_a:,} people went to {a['name']} but NEVER {b['name']}. Push {b['name']} to this list."
                        pair['action_type'] = 'cross_sell_b'
                    else:
                        pair['action'] = f"{only_b:,} people went to {b['name']} but NEVER {a['name']}. Push {a['name']} to this list."
                        pair['action_type'] = 'cross_sell_a'

                    pairs.append(pair)
                    all_pairs.append(pair)
                    # Store email sets for CSV export
                    pair_index[pair_id] = {
                        'overlap': overlap_emails,
                        'only_a': only_a_emails,
                        'only_b': only_b_emails,
                        'event_a': a['name'],
                        'event_b': b['name']
                    }

            pairs.sort(key=lambda p: p['overlap_count'], reverse=True)
            city_data[city] = pairs

        all_pairs.sort(key=lambda p: p['overlap_count'], reverse=True)
        cross_type_pairs = [p for p in all_pairs if not p['same_event']]

        # Year-over-year retention for same events
        retention = []
        # Group edition_list by pattern+city for retention calc
        ret_groups = defaultdict(list)
        for ed in edition_list:
            pattern = _normalize_event_pattern(ed['name'], include_season=True)
            ret_groups[(ed['city'], pattern)].append(ed)
        for (city, pattern), eds in ret_groups.items():
            # Need at least 2 editions with DIFFERENT years
            unique_years = set(e['year'] for e in eds)
            if len(unique_years) < 2:
                continue
            # Merge editions that share the same year (multi-day events)
            by_year = defaultdict(lambda: {'emails': set(), 'name': '', 'year': '', 'event_ids': []})
            for e in eds:
                yr = by_year[e['year']]
                yr['emails'] |= e['emails']
                yr['year'] = e['year']
                yr['event_ids'].extend(e.get('event_ids', []))
                if not yr['name'] or len(e['name']) < len(yr['name']):
                    yr['name'] = e['name']
            years_sorted = sorted(by_year.values(), key=lambda y: y['year'])
            for k in range(len(years_sorted) - 1):
                prev = years_sorted[k]
                curr = years_sorted[k + 1]
                prev_count = len(prev['emails'])
                curr_count = len(curr['emails'])
                if prev_count < 5 or curr_count < 5:
                    continue
                retained = prev['emails'] & curr['emails']
                churned = prev['emails'] - curr['emails']
                new_attendees = curr['emails'] - prev['emails']
                retention.append({
                    'event': curr['name'],
                    'city': city,
                    'prev_year': prev['year'],
                    'curr_year': curr['year'],
                    'prev_count': prev_count,
                    'curr_count': curr_count,
                    'retained': len(retained),
                    'churned': len(churned),
                    'new_attendees': len(new_attendees),
                    'retention_pct': round(len(retained) / prev_count * 100, 1) if prev_count > 0 else 0,
                    'growth_pct': round((curr_count - prev_count) / prev_count * 100, 1) if prev_count > 0 else 0
                })
        retention.sort(key=lambda r: r['churned'], reverse=True)

        # Build heatmap matrix per city (all-time unique events)
        city_matrices = {}
        for city, city_events in by_city.items():
            if len(city_events) < 2:
                continue
            city_events_sorted = sorted(city_events, key=lambda e: e['attendee_count'], reverse=True)
            labels = [e['name'] for e in city_events_sorted]
            matrix = []
            gap_matrix = []  # shows the "target this many" number
            for i, a in enumerate(city_events_sorted):
                row = []
                gap_row = []
                for j, b in enumerate(city_events_sorted):
                    if i == j:
                        row.append(a['attendee_count'])
                        gap_row.append(0)
                    else:
                        overlap = len(a['emails'] & b['emails'])
                        gap = len(a['emails'] - b['emails'])
                        row.append(overlap)
                        gap_row.append(gap)
                matrix.append(row)
                gap_matrix.append(gap_row)
            city_matrices[city] = {
                'labels': labels,
                'matrix': matrix,
                'gap_matrix': gap_matrix,
                'counts': [e['attendee_count'] for e in city_events_sorted],
                'types': [e['event_type'] for e in city_events_sorted]
            }

        # Store in cache for CSV export
        _overlap_cache['pair_index'] = pair_index
        _overlap_cache['city_matrices'] = city_matrices
        _overlap_cache['by_city'] = by_city

        return {
            'cities': sorted(by_city.keys()),
            'pairs_by_city': city_data,
            'top_pairs': all_pairs[:50],
            'top_cross_type': cross_type_pairs[:30],
            'matrices': city_matrices,
            'retention': retention,
            'summary': {
                'total_events': len(alltime_list),
                'total_pairs': len(all_pairs),
                'cross_type_pairs': len(cross_type_pairs),
                'retention_pairs': len(retention),
                'cities_analyzed': len(by_city),
                'highest_overlap': all_pairs[0] if all_pairs else None,
                'highest_cross_type': cross_type_pairs[0] if cross_type_pairs else None,
                'best_retention': retention[0] if retention else None,
                'total_cross_sell_opportunities': sum(p['only_a_count'] + p['only_b_count'] for p in cross_type_pairs)
            }
        }

    @app.route('/api/overlap')
    def overlap_analysis():
        """Attendee overlap, gap audiences, retention, and cross-sell opportunities."""
        try:
            data = _build_overlap_data()
            return jsonify(data)
        except Exception as e:
            log.error(f"Overlap analysis error: {e}")
            import traceback; traceback.print_exc()
            return jsonify({'error': str(e)}), 500

    @app.route('/api/overlap-debug')
    def overlap_debug():
        """Debug: show edition grouping and retention pattern matching."""
        try:
            all_events = db.conn.execute("""
                SELECT e.event_id, e.name, e.event_type, e.city, e.event_date,
                       COUNT(DISTINCT o.email) as attendee_count
                FROM events e
                JOIN orders o ON e.event_id = o.event_id
                GROUP BY e.event_id
                HAVING attendee_count > 0
                ORDER BY e.city, e.name
            """).fetchall()
            all_events = [dict(r) for r in all_events]

            # Show pattern mapping for every event
            pattern_map = []
            for ev in all_events:
                pattern = _normalize_event_pattern(ev['name'], include_season=True)
                pattern_no_season = _normalize_event_pattern(ev['name'], include_season=False)
                year = ev['event_date'][:4]
                pattern_map.append({
                    'name': ev['name'],
                    'city': ev['city'],
                    'year': year,
                    'pattern_with_season': pattern,
                    'pattern_no_season': pattern_no_season,
                    'attendees': ev['attendee_count']
                })

            # Group by city+pattern to show which events would match for retention
            from collections import defaultdict
            ret_groups = defaultdict(list)
            for pm in pattern_map:
                key = f"{pm['city']}|{pm['pattern_with_season']}"
                ret_groups[key].append({'name': pm['name'], 'year': pm['year'], 'attendees': pm['attendees']})

            # Show groups with only 1 year (these are the ones MISSING from retention)
            single_year = {k: v for k, v in ret_groups.items() if len(set(e['year'] for e in v)) == 1}
            multi_year = {k: v for k, v in ret_groups.items() if len(set(e['year'] for e in v)) > 1}

            return jsonify({
                'total_events': len(all_events),
                'total_patterns': len(ret_groups),
                'multi_year_patterns': len(multi_year),
                'single_year_patterns': len(single_year),
                'multi_year': {k: v for k, v in sorted(multi_year.items())},
                'single_year_sample': dict(list(sorted(single_year.items()))[:30]),
                'pattern_map_sample': pattern_map[:50]
            })
        except Exception as e:
            import traceback; traceback.print_exc()
            return jsonify({'error': str(e)}), 500

    @app.route('/api/export/overlap-csv')
    def export_overlap_csv():
        """Download email lists for overlap gap audiences."""
        pair_id = request.args.get('pair_id', '')
        audience = request.args.get('audience', '')  # overlap, only_a, only_b
        city = request.args.get('city', '')
        row_idx = request.args.get('row', '')
        col_idx = request.args.get('col', '')

        if not _overlap_cache.get('pair_index'):
            _build_overlap_data()

        try:
            emails = set()
            filename = 'overlap_audience.csv'

            # Matrix cell export: row event attendees who HAVEN'T been to col event
            if city and row_idx and col_idx:
                row_i = int(row_idx)
                col_j = int(col_idx)
                by_city = _overlap_cache.get('by_city', {})
                city_events = by_city.get(city, [])
                city_events_sorted = sorted(city_events, key=lambda e: e['attendee_count'], reverse=True)
                if row_i < len(city_events_sorted) and col_j < len(city_events_sorted):
                    a = city_events_sorted[row_i]
                    b = city_events_sorted[col_j]
                    if row_i == col_j:
                        emails = a['emails']
                        filename = f"{a['name']}_all_attendees.csv"
                    else:
                        emails = a['emails'] - b['emails']
                        filename = f"{a['name']}_NOT_{b['name']}.csv"

            # Pair-based export
            elif pair_id and audience:
                pair_data = _overlap_cache.get('pair_index', {}).get(pair_id)
                if pair_data:
                    emails = pair_data.get(audience, set())
                    if audience == 'only_a':
                        filename = f"{pair_data['event_a']}_NOT_{pair_data['event_b']}.csv"
                    elif audience == 'only_b':
                        filename = f"{pair_data['event_b']}_NOT_{pair_data['event_a']}.csv"
                    else:
                        filename = f"{pair_data['event_a']}_AND_{pair_data['event_b']}.csv"

            if not emails:
                return jsonify({'error': 'No emails found for this audience'}), 404

            # Build CSV with customer data
            output = io.StringIO()
            writer = csv.writer(output)
            writer.writerow(['email', 'total_orders', 'total_spent', 'total_events', 'favorite_event_type', 'favorite_city', 'last_order_date'])
            for email in sorted(emails):
                cust = db.conn.execute(
                    "SELECT email, total_orders, total_spent, total_events, favorite_event_type, favorite_city, last_order_date FROM customers WHERE email = ?",
                    (email,)
                ).fetchone()
                if cust:
                    writer.writerow([cust['email'], cust['total_orders'], f"{cust['total_spent']:.2f}",
                                     cust['total_events'], cust['favorite_event_type'], cust['favorite_city'],
                                     cust['last_order_date']])
                else:
                    writer.writerow([email, '', '', '', '', '', ''])

            csv_data = output.getvalue()
            filename = re.sub(r'[^a-zA-Z0-9_\-.]', '_', filename)
            from flask import Response
            return Response(csv_data, mimetype='text/csv',
                            headers={'Content-Disposition': f'attachment; filename={filename}'})
        except Exception as e:
            log.error(f"Overlap CSV export error: {e}")
            return jsonify({'error': str(e)}), 500

    # === Pacing Debug ===
    @app.route('/api/pace-debug')
    def pace_debug():
        """Debug pace vs median calculation for all events."""
        analyses = engine.analyze_portfolio()
        debug = []
        for a in analyses:
            days_until = a.days_until
            sell_through = a.sell_through
            # Reproduce the expected trajectory calc from _decide
            if days_until <= 0:
                expected_sell = 95
            elif days_until >= 90:
                expected_sell = 20
            else:
                expected_sell = max(15, 95 - (days_until * 0.85))
            abs_ahead = sell_through - expected_sell
            entry = {
                'event': a.event_name,
                'pattern': engine._get_pattern(a.event_name),
                'date': a.event_date[:10],
                'days_until': days_until,
                'tickets': a.tickets_sold,
                'capacity': a.capacity,
                'sell_through': round(sell_through, 2),
                'expected_sell_through': round(expected_sell, 2),
                'abs_ahead_of_trajectory': round(abs_ahead, 2),
                'hist_median': round(a.historical_median_at_point, 2),
                'hist_range': [round(a.historical_range[0], 2), round(a.historical_range[1], 2)],
                'pace_vs_hist': round(a.pace_vs_historical, 2),
                'decision': a.decision.value,
                'urgency': a.urgency,
                'rationale': a.rationale,
                'comparison_count': len(a.comparison_events) if a.comparison_events else 0,
                'comparison_years': a.comparison_years[:5] if a.comparison_years else [],
                'projected_final': a.projected_final,
                'projected_range': list(a.projected_range),
                'confidence': a.confidence,
                'constituent_ids': getattr(a, 'constituent_event_ids', None),
                'cac': round(a.cac, 2),
                'ad_spend': round(a.ad_spend, 2),
                'historical_comparisons': [
                    {
                        'year': h['year'],
                        'at_days_out': h.get('at_days_out'),
                        'final_sell_through': h.get('final_sell_through'),
                        'capacity': h.get('capacity'),
                    } for h in (a.historical_comparisons or [])
                ],
            }
            debug.append(entry)
        return jsonify(debug)

    # === Pacing ===
    @app.route('/api/curves')
    def pacing_curves():
        """List all pacing curves."""
        curves = db.get_all_curves()
        return jsonify([c for c in curves if c])
    @app.route('/api/curves/<pattern>')
    def curve_detail(pattern: str):
        """Single curve detail."""
        curve = db.get_curve(pattern)
        if not curve:
            return jsonify({'error': 'Curve not found'}), 404
        return jsonify(curve)

    app.extensions["craft_maintenance"] = []

    # ─── AI CAMPAIGN ENGINE ───────────────────────────────────────────
    # Plugs in: phase detection → Claude generation → Mailchimp execution
    try:
        from craft_engine import CraftCampaignEngine, register_engine_routes, start_campaign_scheduler
        campaign_engine = CraftCampaignEngine(db, engine)
        register_engine_routes(app, campaign_engine)
        # Start background scheduler if API keys are configured
        if os.environ.get('ANTHROPIC_API_KEY'):
            start_campaign_scheduler(campaign_engine, interval_hours=6,
                                     maintenance=lambda: __import__("maintenance_tasks").run_maintenance(app.extensions["craft_maintenance"]),
                                     periodic=lambda: __import__("provider_drafts").periodic_provider_drafts())
            log.info("Campaign engine: loaded + scheduler started")
        else:
            log.info("Campaign engine: loaded (no ANTHROPIC_API_KEY — manual mode only)")
    except ImportError:
        log.warning("craft_engine.py not found — campaign engine disabled")
    except Exception as e:
        log.error(f"Campaign engine failed to load: {e}", exc_info=True)

    return app
# =============================================================================
# MAIN
# =============================================================================
class CraftDominant:
    """Main interface - everything unified."""
    def __init__(self, db_path: str = "craft_unified.db"):
        self.db = Database(db_path)
        self.engine = DecisionEngine(self.db)
        self._eventbrite = None
    def sync(self, api_key: str, years_back: int = 2) -> dict:
        """Sync everything from Eventbrite."""
        if not requests:
            return {'error': 'requests library not installed'}
        eb = EventbriteSync(api_key, self.db)
        return eb.sync_all(years_back)
    def sync_meta(self, access_token: str, ad_account_id: str) -> dict:
        """Sync ad spend from Meta Marketing API."""
        if not requests:
            return {'error': 'requests library not installed'}
        meta = MetaAdsSync(access_token, ad_account_id, self.db)
        all_events = self.db.get_events(upcoming_only=False)
        return meta.sync_all_events(all_events)
    def analyze(self, event_id: str = None) -> Any:
        """Analyze one event or portfolio."""
        if event_id:
            return self.engine.analyze_event(event_id)
        return self.engine.analyze_portfolio()
    def get_customer(self, email: str) -> Optional[Customer]:
        return self.db.get_customer(email)
    def get_high_value_customers(self, **kwargs) -> List[dict]:
        return self.db.get_high_value_customers(**kwargs)
    def get_at_risk_customers(self, **kwargs) -> List[dict]:
        return self.db.get_at_risk_customers(**kwargs)
    def serve(self, host: str = '0.0.0.0', port: int = 5000):
        """Start API server."""
        if not HAS_FLASK:
            print("Flask not installed. Run: pip install flask flask-cors")
            return
        app = create_app(self.db)
        print(f"\nCraft Dominant API running on http://{host}:{port}")
        print(f"   Dashboard: http://{host}:{port}/api/dashboard")
        print(f"   Customers: http://{host}:{port}/api/customers")
        print(f"   Events:    http://{host}:{port}/api/events\n")
        app.run(host=host, port=port)
    def print_report(self):
        """Print full portfolio report."""
        analyses = self.engine.analyze_portfolio()
        print("=" * 70)
        print("CRAFT DOMINANT - PORTFOLIO INTELLIGENCE")
        print(f"{datetime.now().strftime('%A, %B %d, %Y')}")
        print("=" * 70)
        # Summary
        total_tickets = sum(a.tickets_sold for a in analyses)
        total_revenue = sum(a.revenue for a in analyses)
        total_spend = portfolio_spend_total(self.db, analyses)
        print(f"\nPORTFOLIO")
        print(f"   Events: {len(analyses)}")
        print(f"   Tickets: {total_tickets:,}")
        print(f"   Revenue: ${total_revenue:,.2f}")
        print(f"   Spend: ${total_spend:,.2f}")
        print(f"   CAC: ${total_spend/total_tickets:.2f}" if total_tickets > 0 else "")
        # Decisions
        decisions = {}
        for a in analyses:
            d = a.decision.value
            decisions[d] = decisions.get(d, 0) + 1
        print(f"\nDECISIONS")
        for d, count in decisions.items():
            print(f"   {d.upper()}: {count}")
        # Events
        print(f"\nEVENTS")
        print("-" * 70)
        for a in analyses:
            print(f"\n[{a.decision.value.upper()}] {a.event_name}")
            print(f"   {a.event_date[:10]} ({a.days_until}d) | {a.tickets_sold:,}/{a.capacity:,} ({a.sell_through:.1f}%)")
            if a.historical_median_at_point > 0:
                print(f"   Historical: {a.historical_median_at_point:.1f}% | Pace: {a.pace_vs_historical:+.0f}%")
                print(f"   Projected: {a.projected_final:,} [{a.projected_range[0]:,}-{a.projected_range[1]:,}]")
            print(f"   Spend: ${a.ad_spend:,.2f} | CAC: ${a.cac:.2f}")
            print(f"   {a.high_value_targets} high-value targets | {a.reactivation_targets} reactivation")
            print(f"   -> {a.rationale}")
        # Customer summary
        segments = self.db.get_segment_counts()
        total_customers = self.db.get_customer_count()
        print(f"\nCUSTOMERS")
        print("-" * 70)
        print(f"   Total: {total_customers:,}")
        for seg, count in sorted(segments.items(), key=lambda x: -x[1]):
            print(f"   {seg}: {count:,}")
        at_risk = self.db.get_at_risk_customers()
        if at_risk:
            at_risk_value = sum(c['total_spent'] for c in at_risk)
            print(f"\n   AT RISK: {len(at_risk)} customers (${at_risk_value:,.2f} historical)")
        print("\n" + "=" * 70)
def auto_sync_enabled() -> bool:
    """Whether application startup should kick off a background Eventbrite sync.

    Single source of truth, shared by every construction path, so the two
    entry points cannot disagree about whether a sync runs.

    Semantics (unchanged from the previous craft_v2 behaviour):

        unset  -> enabled   keeping data fresh is the safe default for a
                            read-only analytics rebuild; silently stopping
                            ingestion is its own hazard
        "1"    -> enabled
        "0"    -> disabled
        other  -> disabled  anything unrecognised falls back to NOT syncing
                            rather than guessing

    Note this is the opposite default to V2_ENABLE_EXTERNAL_SEND, and
    deliberately so: an unattended sync is recoverable, an unattended send
    is not.
    """
    return os.environ.get('CRAFT_AUTO_SYNC', '1') == '1'


def create_app_with_db(auto_sync: Optional[bool] = None):
    """Factory for gunicorn deployment.

    Pass auto_sync explicitly to override; otherwise the CRAFT_AUTO_SYNC
    policy decides. Constructing the app is what may start a sync — importing
    this module must never do so (see the note at the bottom of this file).
    """
    if auto_sync is None:
        auto_sync = auto_sync_enabled()
    db = Database(os.environ.get('DB_PATH', 'craft_unified.db'))
    return create_app(db, auto_sync=auto_sync)
def main():
    if len(sys.argv) < 2:
        print("""
CRAFT DOMINANT - Unified Intelligence System
Commands:
    sync <api_key>       Sync all data from Eventbrite (events, orders, customers)
    sync <key> --years N Sync N years of history (default: 2)
    report               Print portfolio analysis report
    serve                Start API server for dashboard
    customer <email>     Show customer detail
First time:
    python craft_unified.py sync YOUR_EVENTBRITE_API_KEY --years 2
Then:
    python craft_unified.py report
    python craft_unified.py serve
        """)
        return
    cmd = sys.argv[1].lower()
    craft = CraftDominant()
    if cmd == 'sync':
        if len(sys.argv) < 3:
            print("Usage: sync <eventbrite_api_key> [--years N]")
            return
        api_key = sys.argv[2]
        years = 2
        if '--years' in sys.argv:
            try:
                years = int(sys.argv[sys.argv.index('--years') + 1])
            except:
                pass
        print(f"\nSyncing {years} years of data from Eventbrite...\n")
        result = craft.sync(api_key, years)
        print(f"\nEvents: {result.get('events', 0)}")
        print(f"Orders: {result.get('orders', 0)}")
        print(f"Customers: {result.get('customers', 0)}")
        print(f"Pacing curves: {result.get('curves', 0)}")
        if result.get('errors'):
            print(f"\nErrors: {len(result['errors'])}")
    elif cmd == 'report':
        craft.print_report()
    elif cmd == 'serve':
        craft.serve()
    elif cmd == 'customer':
        if len(sys.argv) < 3:
            print("Usage: customer <email>")
            return
        email = sys.argv[2]
        customer = craft.get_customer(email)
        if not customer:
            print(f"Customer not found: {email}")
            return
        print(f"\n{customer.email}")
        print(f"   Orders: {customer.total_orders} | Tickets: {customer.total_tickets}")
        print(f"   Total spent: ${customer.total_spent:,.2f}")
        print(f"   LTV Score: {customer.ltv_score:.1f}/100")
        print(f"   Segment: {customer.rfm_segment}")
        print(f"   Timing: {customer.timing_segment}")
        print(f"   Favorite type: {customer.favorite_event_type}")
        print(f"   Favorite city: {customer.favorite_city}")
        print(f"   Events: {', '.join(customer.events_attended[:5])}")
        if len(customer.events_attended) > 5:
            print(f"          + {len(customer.events_attended) - 5} more")
    else:
        print(f"Unknown command: {cmd}")
# =============================================================================
# NO MODULE-LEVEL APP — IMPORTING THIS MODULE MUST HAVE NO SIDE EFFECTS
# =============================================================================
# This module previously ended with:
#
#     if os.environ.get('TESTING') != '1':
#         app = create_app_with_db(auto_sync=True)
#
# which meant that merely importing craft_unified constructed a Flask app,
# opened a second SQLite connection, and started a full background Eventbrite
# sync. craft_v2 imports this module for Database/DecisionEngine/create_app,
# so production booted TWO apps and ran TWO concurrent syncs against the same
# database file — every event was fetched twice, doubling Eventbrite API
# traffic and putting two writers on one SQLite file.
#
# The TESTING escape hatch hid this from the test suite but not from
# production. Nothing imports `craft_unified.app`, and Railway's start command
# overrides the Procfile with `gunicorn craft_v2:app`, so the module-level app
# was never actually served — it was pure side effect.
#
# Deploying craft_unified directly still works via gunicorn's factory syntax:
#
#     gunicorn "craft_unified:create_app_with_db()"
#
# Construction — not import — is what decides whether a sync runs.
if __name__ == "__main__":
    main()

