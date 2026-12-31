"""Read-only festival comparisons. No campaign, tracker or order mutation path."""
import calendar
from collections import defaultdict
from contextlib import closing
from datetime import date,datetime,timedelta,timezone
from functools import lru_cache
import hashlib,hmac,json,logging,os,re,sqlite3,threading,time
from pathlib import Path
from zoneinfo import ZoneInfo
import requests
from flask import request,jsonify
from campaign_feedback import atomic_json,read_json
from sales_evidence import evidence_path,verified_edition_at
from winter_shadow import cents,key,check,BASE

HASH='f1251a80734c620c7dbf5cd0fdb16054cf48d167df019f353ece31e39112eeea'
LOCK=threading.Lock()
LOG=logging.getLogger(__name__)
DAY=timedelta(days=1)
PAC=ZoneInfo('America/Los_Angeles')
def root():
    return evidence_path().parent/'festival-read-v1'

def get(account,suffix,params):
    for retry in range(3):
        try:
            r=requests.get(BASE+'/act_'+account+suffix,params=params,timeout=(5,35),
                headers={'Authorization':'Bearer '+os.environ['META_ACCESS_TOKEN']},allow_redirects=False)
            if r.status_code==200:
                return r.json()
            if r.status_code not in (429,500,502,503,504):
                raise RuntimeError('provider refused '+str(r.status_code))
        except (requests.Timeout,requests.ConnectionError):
            pass
        time.sleep(2**retry)
    raise RuntimeError('provider retry')

def months(begin,until):
    while begin<=until:
        last=min(until,begin.replace(day=calendar.monthrange(begin.year,begin.month)[1]))
        yield begin,last
        begin=last+DAY

def month(account,first,last):
    # Ad/day is unique in a single account with no breakdowns.
    params=dict(fields='campaign_name,adset_name,ad_name,ad_id,spend,date_start,date_stop',
        level='ad',limit=500,time_increment=1,time_range=json.dumps(dict(since=str(first),until=str(last))))
    seen=set()
    labels={}
    amounts=[]
    cursors=set()
    for _ in range(60):
        page=get(account,'/insights',params)
        check(isinstance(page.get('data'),list))
        for r in page['data']:
            aid=r['ad_id']
            day=r['date_start']
            check(aid.isdigit() and first<=date.fromisoformat(day)<=last and r['date_stop']==day)
            check((aid,day) not in seen)
            seen.add((aid,day))
            n=cents(r['spend'])
            if n:
                labels[aid]=[r.get(k) or '' for k in ('campaign_name','adset_name','ad_name')]
                amounts.append([day,key(aid),n])
        paging=page.get('paging',{})
        if not paging.get('next'):break
        after=paging['cursors']['after']
        check(after and after not in cursors)
        cursors.add(after)
        params['after']=after
    else:raise RuntimeError('page limit')
    return labels,amounts

def clean(t):
    return re.sub(r'https?://\S+|\S+@\S+|\d{9,}',' ',t)[:220]

def creatives(account,ids):
    result={}
    for i in range(0,len(ids),45):
        batch=ids[i:i+45]
        data=get(account,'/ads',dict(fields='id,creative{actor_id,object_story_spec,object_url,link_url,body,title,effective_object_story_id}',
            filtering=json.dumps([dict(field='ad.id',operator='IN',value=batch)]),limit=100))
        check(isinstance(data.get('data'),list) and not data.get('paging',{}).get('next'))
        for ad in data['data']:
            check(ad['id'] in batch)
            c=ad.get('creative') or {}
            content=json.dumps(c,ensure_ascii=False)
            actor=c.get('actor_id') or (c.get('object_story_spec') or {}).get('page_id') or (c.get('effective_object_story_id') or '').partition('_')[0]
            # Retain destination candidates and public event cues, never the creative payload.
            result[key(ad['id'])]=dict(actor=key(actor) if actor else None,
                links=sorted(set(re.findall(r'(?<!\d)\d{10,15}(?!\d)',content))),
                cue=clean((c.get('title') or '')+' '+(c.get('body') or '')))
    return result

def observations(until):
    accounts=[v.strip().removeprefix('act_') for v in os.environ['META_AD_ACCOUNT_ID'].split(',') if v.strip()]
    check(len(accounts)==len(set(accounts))==2 and all(v.isdigit() for v in accounts))
    facts={}
    rows=[]
    begin=(until-timedelta(days=1095)).replace(day=1)
    for account in accounts:
        identity=get(account,'',dict(fields='account_id,currency,timezone_name'))
        check(identity.get('account_id')==account and identity.get('currency')=='USD' and identity.get('timezone_name')=='America/Los_Angeles')
        folder=root()/key(account)
        folder.mkdir(mode=0o700,parents=True,exist_ok=True)
        info=read_json(folder/'evidence.json') or {}
        fresh={}
        pending=[]
        before=len(rows)
        for first,last in months(begin,until):
            path=folder/(str(first)+'.json')
            item=read_json(path)
            if (not item or item['end']!=str(last) or
                    (last>=until-timedelta(days=35) and item['asof']!=str(until))):
                names,amounts=month(account,first,last)
                fresh.update(names)
                item=dict(end=str(last),asof=str(until),amounts=amounts,
                          labels={key(a):list(map(clean,l)) for a,l in names.items()})
                pending.append((path,item))
            for aid,labels in item['labels'].items():
                facts[aid]=dict(labels=labels)
            rows.extend(item['amounts'])
        check(len(rows)>before)
        needed=[a for a in fresh if key(a) not in info]
        info.update(creatives(account,needed))
        atomic_json(folder/'evidence.json',info)
        for path,item in pending:atomic_json(path,item)
        for aid in info:
            if aid in facts:facts[aid].update(info[aid])
    check(len({(d,a) for d,a,n in rows})==len(rows))
    return facts,rows,begin

def local_zone(name):
    text=name.lower()
    if re.search(r'\b(sf|la|sd|san francisco|san diego|los angeles|seattle|portland|las vegas|oakland)\b',text):
        return PAC
    if re.search(r'\b(austin|dallas|chicago|houston|nashville|new orleans|san antonio)\b',text):
        return ZoneInfo('America/Chicago')
    if 'denver' in text:return ZoneInfo('America/Denver')
    if 'phoenix' in text:return ZoneInfo('America/Phoenix')
    if re.search(r'\b(philly|philadelphia|dc|district|washington|nyc|brooklyn|new york|boston|baltimore|atlanta|miami|tampa|charlotte|orlando|pittsburgh|richmond|jersey city)\b',text):
        return ZoneInfo('America/New_York')
    return None

def catalog(view):
    from craft_unified import festival_edition_key
    groups={}
    for eid,name,day,city in view.conn.execute('select event_id,name,event_date,city from events order by event_date,event_id'):
        if re.search(r'\b(exhibitor|vendor|sponsor|payment|deposit|parking|waitlist|application|test event)\b',name,re.I):continue
        k=festival_edition_key(name,day)
        if not k:continue
        d=date.fromisoformat(day[:10])
        g=groups.setdefault(k,dict(name=name,day=d,last=d,city=city or '',ids=[]))
        g['ids'].append(str(eid))
        g['last']=max(g['last'],d)
    return groups

def opening(groups,k):
    # A long campaign may open before T-300. Never reuse a preceding edition's dates.
    prior=groups.get((k[0],k[1]-1))
    day=groups[k]['day']
    start=day-timedelta(days=365)
    return max(start,prior['last']+DAY) if prior else start

def attribution(view,groups,facts,rows):
    from craft_unified import MetaAdsSync
    sync=MetaAdsSync.__new__(MetaAdsSync)
    sync.db=view
    links={eid:k for k,g in groups.items() for eid in g['ids']}
    active={k:g for k,g in groups.items() if len(g['ids']) and not re.search(r'beerathon',g['name'],re.I)}
    starts={k:opening(groups,k) for k in active}
    @lru_cache(None)
    def match(t):
        if not t.strip():return ()
        out=[]
        for k,g in active.items():
            m=sync._match_strategy(t,g['name'],k[1])
            if m:out.append((sync._MATCH_RANK[m[0]],k))
        return tuple(out)
    actors=defaultdict(set)
    signals={}
    for aid,f in facts.items():
        campaign,adset,ad=f['labels']
        direct={links[n] for n in f.get('links',[]) if n in links}
        if len(direct)==1 and f.get('actor'):actors[f['actor']].add(next(iter(direct))[0])
        shared=re.search(r'multi[ _-]?event|bill by ad set|multiple events',campaign,re.I)
        child=' '.join((adset,ad))
        title=child if shared else campaign
        cue=f.get('cue','')
        if re.search(r'\bbeerathon\b',title+' '+child,re.I):
            signals[aid]=(set(),(),None)
            continue
        # A child can identify its own festival. Never allocate a shared parent wholesale.
        hits=match(title) or match(child) or match(cue)
        signals[aid]=(direct,hits,f.get('actor'))
    costs=defaultdict(int)
    held=0
    @lru_cache(None)
    def assign(aid,dt):
        direct,hits,actor=signals[aid]
        def valid(k):
            return k in active and starts[k]<=dt<=active[k]['last']
        if direct:
            return next(iter(direct)) if len(direct)==1 and valid(next(iter(direct))) else None
        choices=[(rank,k) for rank,k in hits if valid(k)]
        if not choices:return None
        best=max(rank for rank,k in choices)
        winners=[k for rank,k in choices if rank==best]
        if len(winners)!=1:return None
        winner=winners[0]
        if actor and len(actors[actor])==1 and winner[0] not in actors[actor]:return None
        return winner
    for day,aid,n in rows:
        dt=date.fromisoformat(day)
        k=assign(aid,dt)
        if k:costs[k,dt]+=n
        else:held+=1
    return costs,held

def comparable(groups,asof):
    for k,g in sorted(groups.items(),key=lambda p:p[1]['day']):
        prev=(k[0],k[1]-1)
        if g['day']>asof:
            yield k,prev if prev in groups else None
        elif prev in groups and g['day']>=asof-timedelta(days=365):
            yield k,prev

def build(db,asof,facts,rows,begin):
    from craft_unified import Database
    uri=Path(db.path).resolve().as_uri()+'?mode=ro'
    with closing(sqlite3.connect(uri,uri=True,timeout=5)) as c:
        c.row_factory=sqlite3.Row
        c.execute('pragma query_only=on')
        c.execute('begin')
        view=Database.__new__(Database)
        view.conn=c
        run=view.last_sync_run('eventbrite')
        check(run and not view.interrupted_sync_runs() and run['status'] in ('completed','completed_with_integrity_warnings'))
        start=datetime.fromisoformat(run['started_at'].replace('Z','+00:00'))
        if not start.tzinfo:start=start.replace(tzinfo=timezone.utc)
        check(start.astimezone(PAC).date()>asof)
        groups=catalog(view)
        costs,held=attribution(view,groups,facts,rows)
        def side(k,days):
            g=groups[k]
            cut=g['day']-timedelta(days=days)
            tz=local_zone(g['city']+' '+g['name'])
            out=dict(day=str(g['day']),through=str(cut),sessions=len(g['ids']),tickets=None,gross=None,spend=None,notes=[])
            if g['last']-g['day']>timedelta(days=10) or k[1]!=g['day'].year:
                out['notes'].append('edition dates need review')
                return out
            if opening(groups,k)<begin or cut<opening(groups,k):
                out['notes'].append('outside Meta history window')
            else:
                total=sum(n for (edition,d),n in costs.items() if edition==k and d<=cut)
                if total:out['spend']=total/100
                else:out['notes'].append('no identified spend')
            out['spend_from']=str(opening(groups,k))
            if not tz:out['notes'].append('unknown sales time zone')
            elif not verified_edition_at(view,g['ids'][0],run):
                out['notes'].append('incomplete sales receipt')
            else:
                t=gross=0
                for eid in g['ids']:
                    for ts,n,amount in c.execute('select order_timestamp,ticket_count,gross_amount from orders where event_id=?',(eid,)):
                        try:
                            dt=datetime.fromisoformat(ts.replace('Z','+00:00'))
                            if not dt.tzinfo:dt=dt.replace(tzinfo=timezone.utc)
                            if dt.astimezone(tz).date()<=cut:
                                check(type(n) is int and n>=0)
                                t+=n
                                gross+=cents(amount)
                        except (TypeError,ValueError,AttributeError,ArithmeticError):
                            out['notes'].append('invalid order fields')
                            return out
                out.update(tickets=t,gross=gross/100,zone=str(tz))
                if t and out['spend']:out['blended']=round(out['spend']/t,2)
            return out
        result=[]
        for k,prev in comparable(groups,asof):
            g=groups[k]
            days=max(0,(g['day']-asof).days)
            current=side(k,days)
            prior=side(prev,days) if prev else None
            result.append(dict(name=g['name'],series=k[0],year=k[1],days=days,current=current,prior=prior))
        return dict(asof=str(asof),run=run['id'],state='ready',rows=result,
                    unassigned_ad_days=held,checked_ad_days=len(rows),
                    missing_creatives=sum('actor' not in f for f in facts.values()))

def snapshot():
    data=read_json(root()/'annual-v2.json')
    if not data:return dict(state='pending',rows=[])
    if data.get('asof')!=str(datetime.now(PAC).date()-DAY):
        return dict(state='stale',rows=[])
    return data

def refresh(db,state):
    if not LOCK.acquire(False):return
    def collect():
        stage='provider'
        try:
            asof=datetime.now(PAC).date()-DAY
            if snapshot()['state']=='ready':return
            facts,rows,begin=observations(asof)
            stage='comparison'
            check(not state['running'])
            value=build(db,asof,facts,rows,begin)
            check(not state['running'])
            atomic_json(root()/'annual-v2.json',value)
            LOG.info('Festival comparison ready: %d rows, %d ad days',len(value['rows']),len(rows))
        except Exception as exc:
            LOG.warning('Festival comparison held: %s %s',stage,type(exc).__name__)
            root().mkdir(parents=True,exist_ok=True)
            atomic_json(root()/'annual-v2.json',dict(asof=str(datetime.now(PAC).date()-DAY),state='held',stage=stage,rows=[]))
        finally:LOCK.release()
    threading.Thread(target=collect,daemon=True,name='festival-comparison').start()

def install(app):
    @app.get('/api/shadow/festivals',endpoint='festival_comparison')
    def read():
        auth=request.headers.get('Authorization','')
        if (request.method!='GET' or request.query_string or not auth.startswith('Bearer ') or
            not hmac.compare_digest(hashlib.sha256(auth[7:].encode()).hexdigest(),HASH)):
            return jsonify(error='unauthorized'),401
        result=jsonify(snapshot())
        result.headers['Cache-Control']='private, no-store'
        return result
