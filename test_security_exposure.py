"""Security regression tests for the public-API exposure closure.

What these defend, in the order the exposure mattered:

1. Every /api/ route on this app served customer emails, purchase history and
   segmentation to anyone on the internet. Auth is now deny-by-default in
   create_app, so a newly added route is protected the moment it exists; the
   tests below assert both the default and the small public allowlist.

2. /api/targeting and /api/intelligence returned EXPORT_API_KEY -- the exact
   credential the export routes validated. A secret returned to unauthenticated
   clients is not authentication. No response may carry one now.

3. CORS was Access-Control-Allow-Origin: * on all of it.

4. POST /api/campaigns/<cid>/send reached real Mailchimp through a deprecated
   lossy send, bypassing suppression, buyer exclusion, durable claims, provider
   outcome classification and reconciliation -- and V2_ENABLE_EXTERNAL_SEND did
   not cover it. That route and its implementation are gone; V2 is the only
   path to customer email.
"""

import os
import re
import unittest

os.environ.setdefault("TESTING", "1")
os.environ.setdefault("DB_PATH", ":memory:")
os.environ.setdefault("CRAFT_AUTO_SYNC", "0")

import craft_unified as cu  # noqa: E402

KEY = "test-command-key-do-not-use-in-production"

# Routes that expose customer identity, purchase history or segmentation.
PII_ROUTES = [
    "/api/customers",
    "/api/customers/someone@example.com",
    "/api/customers/segments",
    "/api/customers/high-value",
    "/api/customers/at-risk",
    "/api/targeting/EVT1",
    "/api/intelligence/EVT1",
    "/api/overlap",
    "/api/export/csv?event_id=EVT1&audience=all",
    "/api/export/intelligence-csv?event_id=EVT1&audience=vips",
    "/api/export/overlap-csv?pair_id=p1&audience=overlap",
]

PUBLIC_ROUTES = ["/api/health"]


def _client():
    db = cu.Database(":memory:")
    app = cu.create_app(db, auto_sync=False)
    app.config["TESTING"] = True
    return app.test_client()


class _AuthEnv(unittest.TestCase):
    def setUp(self):
        self._prev = os.environ.get("COMMAND_API_KEY")
        os.environ["COMMAND_API_KEY"] = KEY
        self.client = _client()

    def tearDown(self):
        if self._prev is None:
            os.environ.pop("COMMAND_API_KEY", None)
        else:
            os.environ["COMMAND_API_KEY"] = self._prev


class TestCustomerDataRequiresAuth(_AuthEnv):
    def test_unauthenticated_pii_is_rejected(self):
        for route in PII_ROUTES:
            with self.subTest(route=route):
                self.assertEqual(self.client.get(route).status_code, 401)

    def test_invalid_bearer_is_rejected(self):
        for route in PII_ROUTES:
            with self.subTest(route=route):
                resp = self.client.get(route, headers={"Authorization": "Bearer wrong-key"})
                self.assertEqual(resp.status_code, 401)

    def test_malformed_authorization_header_is_rejected(self):
        for header in ("", "Basic abc", "Bearer", "bearer " + KEY, KEY):
            with self.subTest(header=header):
                resp = self.client.get("/api/customers", headers={"Authorization": header})
                self.assertEqual(resp.status_code, 401)

    def test_valid_server_auth_is_accepted(self):
        """Authorised callers get through the gate -- not 401."""
        for route in PII_ROUTES:
            with self.subTest(route=route):
                resp = self.client.get(route, headers={"Authorization": f"Bearer {KEY}"})
                self.assertNotEqual(resp.status_code, 401)

    def test_health_stays_public(self):
        """Railway's healthcheck cannot send a bearer token."""
        for route in PUBLIC_ROUTES:
            with self.subTest(route=route):
                self.assertNotEqual(self.client.get(route).status_code, 401)

    def test_unknown_api_route_is_denied_not_leaked(self):
        """Deny-by-default: a route nobody remembered to protect is still protected."""
        self.assertEqual(self.client.get("/api/some-future-endpoint").status_code, 401)

    def test_missing_command_key_fails_closed(self):
        """With no key configured the API refuses rather than serving openly."""
        os.environ.pop("COMMAND_API_KEY", None)
        client = _client()
        self.assertEqual(client.get("/api/customers").status_code, 503)


class TestNoSecretsInResponses(_AuthEnv):
    """A secret in a response body is a secret you have published."""

    SECRET_SHAPED = re.compile(
        r"EAA[A-Za-z0-9]{20,}"          # Meta access token
        r"|sk-ant-[A-Za-z0-9_-]{20,}"   # Anthropic key
        r"|[0-9a-f]{32}-us\d{1,2}"      # Mailchimp key
        r"|\"export_token\""            # the specific regression
    )

    def test_no_response_contains_a_secret_shaped_value(self):
        for route in PII_ROUTES + PUBLIC_ROUTES:
            with self.subTest(route=route):
                resp = self.client.get(route, headers={"Authorization": f"Bearer {KEY}"})
                body = resp.get_data(as_text=True)
                self.assertIsNone(self.SECRET_SHAPED.search(body),
                                  f"{route} returned a secret-shaped value")

    def test_export_token_is_gone_from_source(self):
        with open(_here("craft_unified.py")) as fh:
            source = fh.read()
        emitters = [ln for ln in source.splitlines()
                    if "'export_token'" in ln and not ln.strip().startswith("#")]
        self.assertEqual(emitters, [], f"export_token still emitted: {emitters}")

    def test_meta_debug_does_not_preview_the_token(self):
        with open(_here("craft_unified.py")) as fh:
            self.assertNotIn("token_preview", fh.read())


class TestCorsIsNotWildcard(_AuthEnv):
    def test_no_wildcard_origin_header_on_protected_routes(self):
        for route in PII_ROUTES:
            with self.subTest(route=route):
                resp = self.client.get(route, headers={"Authorization": f"Bearer {KEY}",
                                                       "Origin": "https://evil.example"})
                self.assertNotEqual(resp.headers.get("Access-Control-Allow-Origin"), "*")

    def test_source_has_no_hardcoded_wildcard(self):
        with open(_here("craft_unified.py")) as fh:
            source = fh.read()
        self.assertNotIn("'Access-Control-Allow-Origin': '*'", source)

    def test_cors_is_configured_with_explicit_origins(self):
        with open(_here("craft_unified.py")) as fh:
            source = fh.read()
        self.assertNotIn("\n    CORS(app)\n", source, "bare CORS(app) allows every origin")
        self.assertIn("allowed_origins", source)


class TestLegacySendPathIsGone(_AuthEnv):
    """V2 must be the only route to a customer's inbox."""

    def test_legacy_send_route_does_not_exist(self):
        resp = self.client.post("/api/campaigns/abc/send",
                                headers={"Authorization": f"Bearer {KEY}"})
        self.assertIn(resp.status_code, (404, 405))

    def test_no_url_rule_can_reach_a_legacy_send(self):
        db = cu.Database(":memory:")
        app = cu.create_app(db, auto_sync=False)
        rules = [str(r) for r in app.url_map.iter_rules()]
        offenders = [r for r in rules if r.endswith("/send")]
        self.assertEqual(offenders, [], f"a send route is still registered: {offenders}")

    def test_lossy_provider_send_is_deleted(self):
        with open(_here("craft_engine.py")) as fh:
            source = fh.read()
        self.assertNotIn("def send_campaign(self, mc_campaign_id: str) -> bool:", source)
        self.assertNotIn("def send_campaign(self, campaign_id: str", source)

    def test_strict_provider_send_survives_for_v2(self):
        with open(_here("craft_engine.py")) as fh:
            source = fh.read()
        self.assertIn("def send_campaign_strict(", source)
        self.assertIn("def create_campaign_strict(", source)

    def test_v2_execution_adapter_still_owns_the_send(self):
        with open(_here("execution_adapter.py")) as fh:
            self.assertIn("send_campaign_strict(", fh.read())

    def test_dry_run_survives_and_writes_nothing_external(self):
        with open(_here("craft_engine.py")) as fh:
            source = fh.read()
        self.assertIn("def validate_campaign(", source)
        start = source.index("def validate_campaign(")
        body = source[start:source.index("\n    # ", start)]
        for forbidden in ("ensure_members", "create_campaign", "send_campaign_strict"):
            with self.subTest(forbidden=forbidden):
                self.assertNotIn(forbidden, body)


class TestExternalSendStaysDisabled(unittest.TestCase):
    def setUp(self):
        self._prev = os.environ.get("V2_ENABLE_EXTERNAL_SEND")

    def tearDown(self):
        if self._prev is None:
            os.environ.pop("V2_ENABLE_EXTERNAL_SEND", None)
        else:
            os.environ["V2_ENABLE_EXTERNAL_SEND"] = self._prev

    def test_unset_means_disabled(self):
        os.environ.pop("V2_ENABLE_EXTERNAL_SEND", None)
        from craft_v2 import external_send_enabled
        self.assertFalse(external_send_enabled())

    def test_zero_means_disabled(self):
        os.environ["V2_ENABLE_EXTERNAL_SEND"] = "0"
        from craft_v2 import external_send_enabled
        self.assertFalse(external_send_enabled())

    def test_execution_adapter_still_checks_the_flag(self):
        with open(_here("execution_adapter.py")) as fh:
            self.assertIn("V2_ENABLE_EXTERNAL_SEND", fh.read())


class TestBrowserBundleCarriesNoServerKey(unittest.TestCase):
    """COMMAND_API_KEY must stay server-side; NEXT_PUBLIC_ would ship it."""

    def _client_sources(self):
        root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pages")
        for dirpath, _, names in os.walk(root):
            # pages/api/** runs server-side; everything else reaches the browser.
            if os.sep + "api" in dirpath.replace(root, ""):
                continue
            for name in names:
                if name.endswith(".js"):
                    yield os.path.join(dirpath, name)

    def test_no_client_file_references_a_server_secret(self):
        for path in self._client_sources():
            with open(path) as fh:
                source = fh.read()
            for secret in ("COMMAND_API_KEY", "EXPORT_API_KEY", "MAILCHIMP_API_KEY",
                           "META_ACCESS_TOKEN", "ANTHROPIC_API_KEY"):
                with self.subTest(path=os.path.basename(path), secret=secret):
                    self.assertNotIn(secret, source)

    def test_no_secret_is_exposed_via_next_public(self):
        root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pages")
        for dirpath, _, names in os.walk(root):
            for name in names:
                if not name.endswith(".js"):
                    continue
                with open(os.path.join(dirpath, name)) as fh:
                    for line in fh:
                        if "NEXT_PUBLIC_" in line:
                            with self.subTest(file=name, line=line.strip()[:60]):
                                self.assertNotRegex(line, r"NEXT_PUBLIC_\w*(KEY|TOKEN|SECRET)")

    def test_browser_does_not_call_the_backend_directly(self):
        """Direct calls are what forced every endpoint to stay unauthenticated."""
        for path in self._client_sources():
            with open(path) as fh:
                source = fh.read()
            with self.subTest(path=os.path.basename(path)):
                self.assertNotIn("${API_BASE}/api/", source)


def _here(name):
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), name)


if __name__ == "__main__":
    unittest.main()

# Include the new protected report boundary in the existing CI security suite.
from test_campaign_history_report import CampaignHistoryReportTests  # noqa: E402,F401

# Keep read-only action/feedback regression checks in both existing CI jobs.
from test_campaign_feedback import CampaignFeedbackTests, CampaignFeedbackBoundaryTests
from test_action_plan import ActionPlanTests
from test_action_plan import ActionPlanBoundaryTests
from test_scheduled_maintenance import ScheduledMaintenanceTests, MaintenanceIsolationTests

# Run maintained model-boundary checks in the existing SQLite/Postgres jobs.
from test_model_client import TestModelBoundary, TestStructuredSDK

from test_campaign_generation import CampaignEditionGenerationTests

from test_ready_posts import ReadyPostTests, ReadyPostBoundaryTests


from test_tracking_readiness import TrackingReadinessTests

from test_sales_evidence import SalesEvidenceTests, SalesSyncReceiptIntegrationTests

from test_provider_drafts import ProviderDraftTests


class TestMiniSales(_AuthEnv):
    def test_reader_is_scoped_and_read_only(self):
        from unittest.mock import patch
        import hashlib
        import mini_sales as m
        token = 'a' * 64
        h = {'Authorization':'Bearer ' + token}
        self.assertEqual(self.client.get(m.PATH).status_code,401)
        self.assertEqual(self.client.get(m.PATH, headers={'Authorization':'Bearer '+KEY}).status_code,401)
        with patch.object(m,'READER_SHA256',hashlib.sha256(token.encode()).hexdigest()), patch.object(m,'read',return_value={'schema':1}):
            response=self.client.get(m.PATH,headers=h)
            self.assertEqual(response.status_code,200)
            self.assertIn('no-store',response.headers['Cache-Control'])
            self.assertEqual(self.client.get(m.PATH+'?extra=1',headers=h).status_code,401)
            self.assertEqual(self.client.get('/api/customers',headers=h).status_code,401)
            self.assertEqual(self.client.post('/api/sync',headers=h).status_code,401)
            self.assertNotEqual(self.client.post(m.PATH,headers=h).status_code,200)

    def test_snapshot_reads_closed_fixture(self):
        import tempfile, sqlite3, json
        from datetime import datetime,timezone
        from pathlib import Path
        from unittest.mock import patch
        from types import SimpleNamespace
        import mini_sales as m
        import sales_evidence as ev
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'fixture.db'
            db=sqlite3.connect(p)
            db.row_factory=sqlite3.Row
            db.executescript("""create table events(event_id,name,event_date);
                create table orders(event_id,ticket_count,gross_amount);
                create table sync_runs(id,kind,started_at,finished_at,status);""")
            now=datetime.now(timezone.utc).isoformat()
            db.execute("insert into sync_runs values(1,'eventbrite',?,?,'completed')",(now,now))
            db.execute("insert into events values(?, 'DC Cocktail Festival', '2027-03-13')",(m.EVENTS[1],))
            db.execute("insert into orders values(?,2,80)",(m.EVENTS[1],))
            db.commit()
            row=ev.event_receipt(SimpleNamespace(conn=db),m.EVENTS[1],1,['fake'],0,now)
            db.close()
            (Path(td)/'sales-sync-evidence.json').write_text(json.dumps(dict(run_id=1,finished_at=now,events=[row])))
            with patch.dict(os.environ,{'DB_PATH':str(p)}):
                value=m.read(SimpleNamespace(path=str(p)),{'running':False},True)
                self.assertEqual(value['editions'][m.EVENTS[1]]['tickets'],2)
                self.assertEqual(value['editions'][m.EVENTS[1]]['gross'],80)
                self.assertFalse(m.read(SimpleNamespace(path=str(p)),{'running':True},True)['editions'])

class TestWinterAudit(_AuthEnv):
    def test_fixed_scope(self):
        from unittest.mock import patch
        import winter_shadow as w
        url='/api/shadow/pbf/2026/stored'
        self.assertEqual(self.client.get(url).status_code,401)
        token='z'*64
        h={'Authorization':'Bearer '+token}
        with patch.object(w,'READER',w.hashlib.sha256(token.encode()).hexdigest()), patch.object(w,'stored',return_value={'day':'2026-02-28'}):
            self.assertEqual(self.client.get(url,headers=h).status_code,200)
            self.assertEqual(self.client.get(url+'?x=y',headers=h).status_code,401)
            self.assertEqual(self.client.get(url.replace('2026','2028'),headers=h).status_code,404)
            self.assertEqual(self.client.get('/api/customers',headers=h).status_code,401)
            self.assertNotEqual(self.client.post(url,headers=h).status_code,200)
        self.assertEqual(str(w.window(w.date(2026,2,28),'pace')[1]),'2026-01-06')
        self.assertEqual(str(w.localday('2026-01-07T04:59:59')),'2026-01-06')
        self.assertTrue(w.eligible('PBF_Winter'))
        self.assertFalse(w.eligible('Dallas Coffee'))

    def test_winter_grain(self):
        import winter_shadow as w
        self.assertEqual(w.classify('Beerathon Philly engagement','2025',{}),'other-or-review')
        self.assertEqual(w.classify('MULTI-EVENT | Philly Beer Feb20 2027 | RSVP','2027',{}),'dated')
        self.assertEqual(w.classify('OTHER | Fall','2027',{'edition':'2026'}),'other-or-review')
        self.assertEqual(w.classify('Other','2027',{'edition':'2027'}),'linked')
        self.assertEqual(w.classify('Generic','2026',{}),'review')

class TestRecurringFestivals(_AuthEnv):
    def test_restricted_view(self):
        from unittest.mock import patch
        import festival_comparison as f
        import hashlib
        url='/api/shadow/festivals'
        self.assertEqual(self.client.get(url).status_code,401)
        h={'Authorization':'Bearer '+'a'*64}
        with patch.object(f,'HASH',hashlib.sha256(b'a'*64).hexdigest()):
            self.assertEqual(self.client.get(url,headers=h).status_code,200)
            self.assertEqual(self.client.get(url+'?x',headers=h).status_code,401)
            self.assertEqual(self.client.get('/api/customers',headers=h).status_code,401)
            self.assertNotEqual(self.client.post(url,headers=h).status_code,200)

    def test_split_spend(self):
        import festival_comparison as f
        d=f.date.fromisoformat
        p=('philly_beer',2027)
        a=('austin_coffee',2027)
        groups={p:dict(name='Philly Beer Fest Winter',day=d('2027-02-20'),last=d('2027-02-20'),ids=['1987693037382']),
                a:dict(name='Austin Coffee Festival',day=d('2027-04-25'),last=d('2027-04-26'),ids=['111','222'])}
        facts={'bad':dict(labels=['Beerathon Philly engagement','','']),
               'child':dict(labels=['MULTI-EVENT | Dec 2026','Philly Beer Feb20 2027','RSVP']),
               'creative':dict(labels=['Instagram post','',''],cue='Philly Beer Fest Winter'),
               'session':dict(labels=['unknown','',''],links=['222']),
               'ambiguous':dict(labels=['MULTI-EVENT','unknown','unknown'])}
        spend,held=f.attribution(None,groups,facts,[('2026-12-29',aid,100) for aid in facts])
        self.assertEqual(spend[p,d('2026-12-29')],200)
        self.assertEqual(spend[a,d('2026-12-29')],100)
        self.assertEqual(held,2)
        self.assertEqual(str(groups[p]['day']-f.timedelta(days=53)),'2026-12-29')
        self.assertIsNone(f.local_zone('Unknown'))
        self.assertEqual(str(f.local_zone('Dallas Coffee Festival')),'America/Chicago')

    def test_window_integrity(self):
        import festival_comparison as f
        from unittest.mock import patch
        day=f.date(2026,12,30)
        r=dict(ad_id='456',date_start=str(day),date_stop=str(day),spend='1.23')
        with patch.object(f,'get',return_value={'data':[r,r]}):
            self.assertRaises(ValueError,f.month,'1',day,day)
        with patch.object(f,'get',side_effect=[dict(data=[r],paging=dict(next='yes',cursors=dict(after='2'))),dict(data=[])]):
            self.assertEqual(f.month('1',day,day)[1][0][-1],123)
        g={('spring',2026):dict(day=day),('fall',2027):dict(day=day+f.DAY)}
        self.assertEqual(list(f.comparable(g,day)),[(('fall',2027),None)])

    def test_long_lead_window(self):
        import festival_comparison as f
        k=('sf_coffee',2027)
        prior=('sf_coffee',2026)
        groups={k:dict(day=f.date(2027,11,6)),prior:dict(last=f.date(2026,11,9))}
        self.assertEqual(f.opening(groups,k),f.date(2026,11,10))
        self.assertLess(f.opening(groups,k),f.date(2026,12,30))
        self.assertGreater(f.opening(groups,k),groups[prior]['last'])

    def test_opening_day_includes_all_sessions_but_excludes_later_activity(self):
        import sqlite3, tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import patch
        import festival_comparison as f

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'two-days.db'
            con = sqlite3.connect(path)
            con.executescript("""
                CREATE TABLE events(event_id,name,event_date,city);
                CREATE TABLE orders(event_id,order_timestamp,ticket_count,gross_amount);
                CREATE TABLE sync_runs(id,kind,started_at,finished_at,status);
                INSERT INTO sync_runs VALUES(1,'eventbrite','2026-03-02T14:00:00','2026-03-02T15:00:00','completed');
                INSERT INTO events VALUES('prev','Dallas Coffee Festival','2025-03-01','Dallas'),
                    ('sat','Dallas Coffee Festival','2026-02-28','Dallas'),
                    ('sun','Dallas Coffee Festival','2026-03-01','Dallas');
                INSERT INTO orders VALUES('sat','2026-02-28T15:00:00Z',6,60),
                    ('sun','2026-02-28T15:30:00Z',4,40),
                    ('sun','2026-03-01T15:00:00Z',4,40);
            """)
            con.commit()
            con.close()
            facts = {'ad': dict(labels=['Dallas Coffee Festival','',''],links=['sun'])}
            spend = [('2026-02-28','ad',7000),('2026-03-01','ad',3000)]
            with patch.object(f,'verified_edition_at',return_value=True):
                for asof in [f.date(2026,2,28),f.date(2026,3,1)]:
                    report = f.build(SimpleNamespace(path=str(path)),asof,facts,spend,f.date(2024,1,1))
                    row, = report['rows']
                    point = row['current']
                    self.assertEqual((row['days'],point['through'],point['sessions']),(0,'2026-02-28',2))
                    self.assertEqual((point['tickets'],point['gross'],point['spend'],point['blended']),
                                     (10,100,70,7))
