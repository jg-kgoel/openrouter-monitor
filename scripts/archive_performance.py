"""Daily UTC means of archived OpenRouter endpoint-window statistics.
Source: https://github.com/dthinkr/openrouter-uptime (raw archive, not CSV).
No OpenRouter API calls. Do not conflate window percentiles with daily quantiles.
"""
import argparse, gzip, json, math, re, urllib.request
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import fmean
from concurrent.futures import ThreadPoolExecutor

SOURCE = 'https://github.com/dthinkr/openrouter-uptime'
API = 'https://api.github.com/repos/dthinkr/openrouter-uptime/contents/raw/'
RAW = 'https://raw.githubusercontent.com/dthinkr/openrouter-uptime/main/raw/'
PCTS = ('p50', 'p75', 'p90', 'p99')
UTC = timezone.utc

def fetch(url):
    req = urllib.request.Request(url, headers={'User-Agent':'openrouter-monitor-archive/1.0'})
    with urllib.request.urlopen(req, timeout=60) as response:
        return response.read()

def parse_timestamp(x):
    ts = datetime.fromisoformat(x.replace('Z', '+00:00'))
    if ts.tzinfo is None: raise ValueError('Missing timezone')
    return ts.astimezone(UTC)

def number(v, upper=None):
    if isinstance(v, bool): return None
    try: n = float(v)
    except (TypeError, ValueError): return None
    return n if math.isfinite(n) and n >= 0 and (upper is None or n <= upper) else None

def summarize(day, snapshots, basket):
    by_time = {}
    for s in snapshots:
        t = parse_timestamp(s['generated'])
        if t.date() != day: continue
        if not isinstance(s.get('endpoints'), dict): raise ValueError('Invalid archive schema')
        if t in by_time and by_time[t] != s: raise ValueError('Conflicting duplicate poll')
        by_time[t] = s
    grouped = defaultdict(list)
    ambiguous = 0
    for t, s in sorted(by_time.items()):
        for mid in basket:
            raw = s['endpoints'].get(mid) or {}
            eps = (raw.get('data') or {}).get('endpoints') or []
            # Never join distinct endpoints merely because they share a provider name.
            tags = Counter((e.get('tag') or e.get('name')) for e in eps)
            for e in eps:
                tag = e.get('tag') or e.get('name')
                if not tag or tags[tag] != 1 or not e.get('provider_name'):
                    ambiguous += 1; continue
                # Model_id is the permaslug when exposed. Do not silently join a
                # model alias to different underlying versions over time.
                version = e.get('model_id') or mid
                key = (mid, version, e['provider_name'], tag, e.get('quantization'), e.get('context_length'))
                grouped[key].append((t,e))
    models = defaultdict(lambda: {'rows':[]})
    for key, readings in grouped.items():
        mid, version, provider, tag, quant, context = key
        row = dict(provider=provider, tag=tag, name=tag, quantization=quant, context_length=context,
                   model_version=version, observed_polls=len(readings), latency={}, throughput={}, counts={})
        for dest, src in [('latency','latency_last_30m'),('throughput','throughput_last_30m')]:
            for p in PCTS:
                vals = [number((e.get(src) or {}).get(p)) for t,e in readings]
                vals = [v for v in vals if v is not None]
                row[dest][p] = fmean(vals) if vals else None
                row['counts'][dest+'_'+p] = len(vals)
        up = [(t,number(e.get('uptime_last_5m'),100)) for t,e in readings]
        up = [(t,v) for t,v in up if v is not None]
        row['uptime_5m_mean'] = fmean(v for t,v in up) if up else None
        row['counts']['uptime_5m'] = len(up)
        # Union of observed 5-minute intervals, clipped to target UTC day.
        start = datetime.combine(day,datetime.min.time(),UTC)
        intervals = sorted((max(start,t-timedelta(minutes=5)),t) for t,v in up)
        end = start; seconds = 0
        for a,b in intervals:
            seconds += max(0,(b-max(a,end)).total_seconds()); end=max(end,b)
        row['observed_uptime_minutes'] = seconds/60
        models[mid]['rows'].append(row)
    return {'date':str(day),'polls':len(by_time),'ambiguous_readings_excluded':ambiguous,
            'endpoints':dict(models)}

def load_day(day):
    items=json.loads(fetch(API+str(day)+'?ref=main'))
    if not isinstance(items,list): raise ValueError('Archive directory unavailable')
    names=sorted({i['name'] for i in items if i.get('type')=='file' and re.fullmatch(r'\d{6}\.json\.gz',i.get('name',''))})
    if not names or len(names)>288: raise ValueError('Unexpected archive file count')
    def get(name):
        return json.loads(gzip.decompress(fetch(RAW+str(day)+'/'+name)))
    with ThreadPoolExecutor(max_workers=4) as pool:
        snaps=list(pool.map(get,names)) # any failed fetch: leave prior day intact
    return snaps

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date',type=date.fromisoformat,default=datetime.now(UTC).date()-timedelta(days=1))
    p.add_argument('--days',type=int,default=1,help='Consecutive dates ending on --date (max 7 per run)')
    p.add_argument('--infra',type=Path,default=Path('data/infrastructure.json'))
    p.add_argument('--output',type=Path,default=Path('data/performance_daily.json'))
    a=p.parse_args()
    if not 1<=a.days<=7 or a.date>=datetime.now(UTC).date(): p.error('Require 1–7 completed UTC days')
    basket={x['id'] for x in json.loads(a.infra.read_text())['basket']}
    if not basket: raise SystemExit('No benchmark models yet')
    store=json.loads(a.output.read_text()) if a.output.exists() else {'days':{}}
    failed=[]
    for offset in reversed(range(a.days)):
        d=a.date-timedelta(days=offset)
        try:
            result=summarize(d,load_day(d),basket)
            if not result['polls'] or not result['endpoints']: raise ValueError('No matching endpoint data')
            prev=store['days'].get(str(d))
            if prev and result['polls']<prev['polls']: raise ValueError('Fewer polls than archived previously')
            # Merge only same-day rows; never delete past days or endpoints because
            # a later archive retrieval/basket has narrower coverage.
            if prev:
                for m, entry in prev['endpoints'].items():
                    new=result['endpoints'].setdefault(m,{'rows':[]})['rows']
                    def identity(e): return tuple(e.get(k) for k in ('provider','tag','quantization','context_length','model_version'))
                    keys={identity(e) for e in new}
                    new.extend(e for e in entry['rows'] if identity(e) not in keys)
            store['days'][str(d)]=result
            print(f'{d}: {result["polls"]} polls, {sum(len(x["rows"]) for x in result["endpoints"].values())} endpoint series')
        except Exception as e:
            failed.append(f'{d}: {type(e).__name__}: {e}'); print('WARNING:',failed[-1])
    if len(failed)==a.days: raise SystemExit('No dates updated; historical file unchanged')
    store['meta']={'source':SOURCE,'updated_at':datetime.now(UTC).isoformat(), 'failed_dates':failed,
                   'latency_unit':'native OpenRouter API value; no conversion applied',
                   'method':'Equal-weight means of non-null rolling-window percentiles at archived poll timestamps in UTC date; not daily request quantiles. Uptime mean of 5m readings; observed minutes are union of windows clipped to UTC date. No imputation. Source cadence best-effort, nominal 15 min.'}
    a.output.parent.mkdir(parents=True,exist_ok=True)
    tmp=a.output.with_suffix('.tmp'); tmp.write_text(json.dumps(store,separators=(',',':'),allow_nan=False)+'\n'); tmp.replace(a.output)

if __name__=='__main__': main()
