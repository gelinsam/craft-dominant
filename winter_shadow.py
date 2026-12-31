"""Fixed Winter PBF audit. No database mutations, arbitrary queries or account selection."""
import hashlib
import hmac
import json
import os
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
import requests
from flask import request, jsonify

READER = 'f5ff293443490664db97297934bcb322e722082e9c50591b2d2377834e002867'
IDS = {'2025':'869527489127','2026':'1362189508489','2027':'1987693037382'}
ET = ZoneInfo('America/New_York')
BASE = 'https://graph.facebook.com/v24.0'
MATCH = re.compile(r'\bpbf\b|philly.{0,45}beer|philadelphia.{0,45}beer|beer.{0,45}(?:philly|philadelphia)|\bphl.{0,20}beer|beer.{0,20}phl\b',re.I)
def check(ok):
    if not ok:
        raise ValueError('incomplete')
def cents(x):
    d = Decimal(str(x))*100
    check(d.is_finite() and d >= 0 and abs(d-round(d)) < Decimal('0.00001'))
    return int(round(d))
def key(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:16]
def eligible(text):
    return bool(MATCH.search(text.replace('_',' ')) or any(x in text for x in IDS.values()))
def localday(ts):
    dt = datetime.fromisoformat(ts.replace('Z','+00:00'))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(ET).date()
def window(day,part):
    through = day-timedelta(days=53)
    if part=='pace':
        return day-timedelta(days=300),through
    return through+timedelta(days=1),min(day,date(2026,12,30))

def stored(db,year):
    from craft_unified import Database,festival_edition_key
    from sales_evidence import verified_edition_at
    eid = IDS[year]
    with closing(sqlite3.connect(Path(db.path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as c:
        c.row_factory=sqlite3.Row
        c.execute('PRAGMA query_only=ON')
        c.execute('BEGIN')
        view=Database.__new__(Database)
        view.conn=c
        event=view.get_event(eid)
        check(event and festival_edition_key(event['name'],event['event_date'])==('philly_beer_fest_winter_winter',int(year)))
        check(list(view.edition_sibling_ids(eid))==[eid])
        day=date.fromisoformat(event['event_date'][:10])
        run=view.last_sync_run('eventbrite')
        check(run and not view.interrupted_sync_runs())
        sales={}
        if verified_edition_at(view,eid,run):
            orders=[(localday(ts),n,cents(g)) for ts,n,g in c.execute(
                'select order_timestamp,ticket_count,gross_amount from orders where event_id=?',(eid,))]
            for days in (53,0):
                cutoff=day-timedelta(days=days)
                if cutoff>=localday(run['started_at']):
                    continue
                items=[(n,g) for dt,n,g in orders if dt<=cutoff]
                sales[str(cutoff)]=[sum(n for n,g in items),sum(g for n,g in items),len(items)]
        rows={}
        for cid,dt,amount in c.execute('select campaign_id,spend_date,spend from ad_spend where event_id=?',(eid,)):
            r=rows.setdefault(key(cid),[0,0])
            r[int(date.fromisoformat(dt)>day-timedelta(days=53))]+=cents(amount)
        return dict(day=str(day),run=run['id'],status=run['status'],sales=sales,stored=rows)


def classify(label,year,proof):
    """Credit at ad grain only. Never spread parent spend across editions."""
    label=label.lower().replace('_',' ')
    if proof.get('edition')==year:
        return 'linked'
    if proof.get('edition') or 'beerathon' in label or 'fall 24' in label:
        return 'other-or-review'
    if 'multi-event' in label:
        # Only the child ad or ad set can qualify.
        label=' | '.join(label.rsplit(' | ',2)[-2:])
    if 'philly beer' in label and year in label:
        return 'dated'
    if 'philly beer' in label and 'winter' in label:
        return 'winter'
    return 'review'

def evidence(items,get,year,stored_ids):
    # Limit creative lookup to plausible campaign matches and unnamed boosts.
    # No ad copy, creative urls, actor IDs or provider identifiers leave this function.
    candidates=[]
    for r in items:
        label=' | '.join(r.get(k) or '' for k in ('campaign_name','adset_name','ad_name'))
        if (key(r['campaign_id']) in stored_ids or eligible(label)
                or re.search(r'(?i)instagram post|^post:|armory|beer fest|winter beer|philly.s favorite beer',label)):
            candidates.append(r['ad_id'])
    check(len(candidates)<=450)
    facts={}
    for i in range(0,len(candidates),45):
        batch=candidates[i:i+45]
        result=get('/ads',dict(fields='id,creative{id,actor_id,object_story_spec,object_url,link_url,body,title,effective_object_story_id}',
                    filtering=json.dumps([dict(field='ad.id',operator='IN',value=batch)]),limit=100))
        if not result or result.get('paging',{}).get('next'):
            continue
        for ad in result.get('data',[]):
            check(ad['id'] in batch)
            c=ad.get('creative') or {}
            content=json.dumps(c,ensure_ascii=False).lower()
            actor=c.get('actor_id') or (c.get('object_story_spec') or {}).get('page_id') or (c.get('effective_object_story_id') or '').partition('_')[0]
            facts[ad['id']]=dict(actor=key(actor) if actor else None,
                edition=next((yr for yr,eid in IDS.items() if eid in content),None),
                beerathon='beerathon' in content,
                winter=bool(re.search(r'winter|february|feb[. ]|march 1',content)),
                fall=bool(re.search(r'fall 2024|september 28|sept 28',content)),
                pbf=bool(re.search(r'phillybeerfest|philly beer fest|philadelphia beer fest|philly-beer-fest',content)))
    actors={facts[r['ad_id']]['actor'] for r in items if r['ad_id'] in facts and
            eligible(r.get('campaign_name','')) and 'beerathon' not in r.get('campaign_name','').lower()}
    actors.discard(None)
    actors.add('e1b91e49d8b52c31')  # PBF page fingerprint from dated Winter ads
    rows=[]
    for r in items:
        cid=key(r['campaign_id'])
        label=' | '.join(r.get(k) or '' for k in ('campaign_name','adset_name','ad_name'))
        f=facts.get(r['ad_id'],{})
        if cid not in stored_ids and not eligible(label) and not f.get('pbf') and not f.get('edition') and f.get('actor') not in actors:
            continue
        status=classify(label,year,f)
        scrub=re.sub(r'https?://\S+|\S+@\S+|\d{9,}','…',label)
        rows.append([cid,key(r['ad_id']),cents(r['spend']),scrub[:100],f,status])
    return dict(rows=rows,requested=len(candidates),matched=len(facts))

def report(index,year,part,data):
    ids=[s.strip().removeprefix('act_') for s in os.environ['META_AD_ACCOUNT_ID'].split(',') if s.strip()]
    check(len(ids)==len(set(ids))==2 and all(i.isdigit() for i in ids))
    account=ids[index]
    start,end=window(date.fromisoformat(data['day']),part)
    if part=='early':
        start,end=window(date.fromisoformat(data['day']),'pace')
        if year=='2025':
            start=date(2024,9,29)  # first day after PBF Fall
    if part=='sheet':
        start,end=date(2026,4,26),date(2026,12,8)
    if part=='proof':
        start,end=window(date.fromisoformat(data['day']),'pace')[0],end
    check(start<=end and end<=date(2026,12,30))
    def get(suffix,params):
        r=requests.get(BASE+'/act_'+account+suffix,headers={'Authorization':'Bearer '+os.environ['META_ACCESS_TOKEN']},
                       params=params,timeout=(4,20),allow_redirects=False)
        if r.status_code!=200:
            return None
        return r.json()
    identity=get('',{'fields':'account_id,currency,timezone_name'})
    check(identity and identity['account_id']==account and identity['currency']=='USD')
    params=dict(fields='campaign_id,campaign_name,adset_name,ad_name,ad_id,spend',level='ad',
                time_range=json.dumps({'since':str(start),'until':str(end)}),limit=500)
    items=[]
    seen=set()
    rows=[]
    for page in range(12):
        result=get('/insights',params)
        check(result and isinstance(result.get('data'),list))
        for r in result['data']:
            cid=key(r['campaign_id'])
            aid=key(r['ad_id'])
            check(aid not in seen)
            seen.add(aid)
            items.append(r)
            label=' | '.join(r.get(k) or '' for k in ('campaign_name','adset_name','ad_name'))
            if cid not in data['stored'] and not eligible(label):
                continue
            scrub=re.sub(r'https?://\S+|\S+@\S+|\d{9,}','…',label)
            rows.append([cid,aid,cents(r['spend']),scrub[:210]])
        paging=result.get('paging',{})
        if not paging.get('next'):
            if part in ('proof','early','late'):
                return evidence(items,get,year,data['stored'])
            return dict(account=index,timezone=identity['timezone_name'],start=str(start),end=str(end),rows=rows,checked=len(seen))
        after=paging['cursors']['after']
        check(after and params.get('after')!=after)
        params['after']=after
    raise ValueError('pagination')

def install(app,db,state):
    @app.get('/api/shadow/pbf/<year>/<part>',endpoint='pbf_shadow')
    def pbf(year,part):
        auth=request.headers.get('Authorization','')
        if (request.method!='GET' or request.query_string or not auth.startswith('Bearer ') or
                not hmac.compare_digest(hashlib.sha256(auth[7:].encode()).hexdigest(),READER)):
            return jsonify(error='unauthorized'),401
        if year not in IDS or part not in ('stored','pace0','pace1','end0','end1','proof0','proof1','early0','early1','late0','late1','sheet0','sheet1') or (part.startswith('sheet') and year!='2027'):
            return jsonify(error='scope'),404
        if state['running']:
            return jsonify(error='sync'),503
        try:
            data=stored(db,year)
            if part!='stored':
                data=report(int(part[-1]),year,part[:-1],data)
            check(not state['running'])
        except Exception as e:
            return jsonify(error=type(e).__name__),503
        response=jsonify(data)
        response.headers['Cache-Control']='private, no-store'
        return response
