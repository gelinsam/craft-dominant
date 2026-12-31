"""Mini-only read model. No command authority, individual orders or mutation paths."""
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import hmac
import math
import os
from pathlib import Path
import sqlite3

from flask import jsonify, request

PATH = '/api/shadow/edition-sales'
EVENTS = ('1988916162783', '1988008417693', '1989875650637', '2003386378588')
READER_SHA256 = '2492fb7c17f8c653621643550a5f2f140e4b899a763943dc537783d58b6116ed'


def authorized():
    auth = request.headers.get('Authorization', '')
    if request.method != 'GET' or request.query_string or not auth.startswith('Bearer '):
        return False
    token = auth[7:]
    return len(token) == 64 and hmac.compare_digest(
        hashlib.sha256(token.encode()).hexdigest(), READER_SHA256)


def install(app, db, state, auto_sync):
    @app.get(PATH, endpoint='mini_edition_sales')
    def edition_sales():
        if not authorized():
            return jsonify(error='unauthorized'), 401
        try:
            value = read(db, state, auto_sync)
        except Exception:
            return jsonify(error='snapshot unavailable'), 503
        response = jsonify(value)
        response.headers['Cache-Control'] = 'private, no-store'
        return response


def read(db, state, auto_sync):
    from craft_unified import Database, festival_edition_key
    from sales_evidence import evidence_path, read_json, verified_edition_at
    # Dedicated SQLite read transaction. Never call the schema-writing initializer.
    uri = Path(db.path).resolve().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA query_only=ON')
        conn.execute('BEGIN')
        view = Database.__new__(Database)
        view.conn = conn
        run = view.last_sync_run('eventbrite')
        history = [dict(row) for row in conn.execute(
            "SELECT id, started_at, finished_at, status FROM sync_runs "
            "WHERE kind='eventbrite' ORDER BY started_at DESC LIMIT 5")]
        result = dict(schema=1, auto_sync=bool(auto_sync),
                      interval_hours=int(os.environ.get('SYNC_INTERVAL_HOURS', 6)),
                      history=history, editions={}, holds={}, running=bool(state['running']))
        if not run or result['running'] or view.interrupted_sync_runs():
            return result
        result['run'] = {k: run[k] for k in ('id','kind','status','started_at','finished_at')}
        proof = read_json(evidence_path()) or {}
        if (run['status'] not in ('completed','completed_with_integrity_warnings')
                or proof.get('run_id') != run['id'] or proof.get('finished_at') != run['finished_at']):
            result['blocked'] = 'missing or unmatched receipt'
            return result
        receipts = {str(r['event_id']): r for r in proof['events']}
        if len(receipts) != len(proof['events']):
            raise ValueError('duplicate receipt')
        rows = []
        used = set()
        for public_id in EVENTS:
            # The Dallas public multi-date listing is not a sellable session.
            # Its March 13 Eventbrite child canonicalizes to that public listing.
            eid = '1988916722457' if public_id == '1988916162783' else public_id
            if not view.get_event(eid):
                result['holds'][public_id] = 'unmapped'
                continue
            ids = sorted(str(x) for x in view.edition_sibling_ids(eid))
            if public_id != eid:
                event = view.get_event(eid)
                if (len(ids) != 6 or public_id in ids or
                        festival_edition_key(event['name'], event['event_date']) != ('dallas_coffee_fest', 2027)):
                    result['holds'][public_id] = 'session identity or count mismatch'
                    continue
            if not verified_edition_at(view, eid, run):
                result['holds'][public_id] = 'missing, stale or incomplete session'
                continue
            if not ids or eid not in ids or used.intersection(ids) or len(set(ids)) != len(ids):
                raise ValueError('edition conflict')
            gross = 0
            valid = True
            for sid in ids:
                item = receipts[sid]
                count, unknown, amount = conn.execute(
                    'SELECT COUNT(*), COUNT(*)-COUNT(ticket_count+gross_amount), '
                    'COALESCE(SUM(gross_amount),0) FROM orders WHERE event_id=?',(sid,)).fetchone()
                if not (count == item['source_orders'] == item['parsed_orders'] == item['stored_orders']
                        and unknown == item['unknown_orders'] == 0 and item['fields_observed'] is True
                        and item['ticket_decrease'] is False and math.isfinite(amount) and amount >= 0):
                    valid = False
                gross += amount
            if not valid:
                result['holds'][public_id] = 'counts or fields disagree'
                continue
            used.update(ids)
            result['editions'][public_id] = dict(anchor=eid,siblings=ids,tickets=view.get_edition_tickets(eid),
                                            gross=round(gross,2))
            for sid in ids:
                rows.append({k:receipts[sid][k] for k in ('event_id','status','read_started_at',
                    'source_orders','parsed_orders','stored_orders','unknown_orders',
                    'fields_observed','ticket_decrease')})
        if state['running']:
            raise ValueError('refresh started')
        result['evidence'] = dict(run_id=run['id'],finished_at=run['finished_at'],events=rows)
        return result

def rollout_delay(job):
    """Preserve the already running production timers on this rollout only.
    Bound to the observed service and first due time. No persistent schedule change.
    """
    if os.getenv('RAILWAY_SERVICE_ID') != 'bf1e18b8-ebeb-4528-acba-1bf51cec2b49':
        return 0
    now = datetime.now(timezone.utc)
    due = datetime.fromisoformat({'sales':'2027-01-01T01:19:15+00:00',
                                  'campaign':'2027-01-01T03:48:26+00:00'}[job])
    return max(0, (due-now).total_seconds()) if now >= datetime.fromisoformat('2026-12-31T22:42:00+00:00') else 0
