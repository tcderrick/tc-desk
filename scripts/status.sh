#!/usr/bin/env bash
# Prints the TC Desk server's health: its own status note and recent errors.
P=tc-desk
T=$(gcloud auth print-access-token)
echo "== Server status note"
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/settings/srvstatus" | python3 -c "
import json,sys
d=json.load(sys.stdin).get('fields',{})
for k,v in d.items():
  if k in ('clientId','box','sa','scopes'): continue
  print('  ',k,'=',list(v.values())[0])"
echo "== Recent server errors (last 2 hours)"
gcloud logging read 'resource.type="cloud_run_revision" AND severity>=WARNING' --project $P --freshness=3h --limit 40 --format='value(timestamp,resource.labels.service_name,textPayload,jsonPayload.message)' 2>&1 | cut -c1-300
echo "== linkSend runs (last 3 hours)"
gcloud logging read 'resource.type="cloud_run_revision" AND resource.labels.service_name="linksend"' --project $P --freshness=3h --limit 30 --format='value(timestamp,severity,textPayload,httpRequest.status)' 2>&1 | cut -c1-300
echo "== linkreq docs waiting"
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/linkreq?pageSize=5" | head -c 600; echo
echo "--- chat files to Google Drive (nightly) ---"
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/srv/chatdrive" | python3 -c "
import json,sys,datetime
d=json.load(sys.stdin).get('fields',{})
def v(k):
    x=d.get(k,{}); return x.get('integerValue') or x.get('stringValue') or x.get('doubleValue') or x.get('booleanValue') or ''
def t(k):
    try: return datetime.datetime.utcfromtimestamp(int(float(v(k)))/1000).strftime('%Y-%m-%d %H:%M UTC')
    except Exception: return 'never'
print('last run:',t('lastAt'),'| moved:',v('lastMoved'),'| failed:',v('lastFailed'),'| last day done:',v('lastDay'),'| error:',(v('lastErr') or 'none')[:200],'| folder set:',bool(v('folderId')),'| moves files sent before:',t('from'),'|| email attachments: moved',v('fmMoved') or 0,'failed',v('fmFailed') or 0,'through',t('fmFrom'),'error',(v('fmErr') or 'none')[:120])
" || true
echo "--- outbox timing: how long recent emails waited (newest first) ---"
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/outbox?pageSize=300" | python3 -c "
import json,sys,datetime
J=json.load(sys.stdin); rows=[]
def val(x):
    for k in ('integerValue','doubleValue','stringValue','booleanValue'):
        if k in x: return x[k]
    return None
for d in J.get('documents',[]):
    f=d.get('fields',{}); o={k:val(v) for k,v in f.items()}
    for k,v in list(o.items()):
        if isinstance(v,str) and v[:1]=='{' and '\"st\"' in v:
            try: o.update(json.loads(v))
            except Exception: pass
    try: at=float(o.get('at') or 0)
    except Exception: at=0
    if not at: continue
    ct=datetime.datetime.fromisoformat(d['createTime'].replace('Z','+00:00')).timestamp()*1000
    ut=datetime.datetime.fromisoformat(d['updateTime'].replace('Z','+00:00')).timestamp()*1000
    rows.append((at,o,ct,ut))
rows.sort(key=lambda r:-r[0])
print('docs',len(J.get('documents',[])),'with times',len(rows),'| sample keys',sorted(list((rows[0][1] if rows else {}).keys()))[:30])
def n(x):
    try: return float(x)
    except Exception: return 0
for at,o,ct,ut in rows[:30]:
    by=str(o.get('by') or '?'); who=(by[:1]+'*'*max(0,len(by.split('@')[0])-1))
    sAt=n(o.get('sAt')); sent=n(o.get('sentAt')); sendAt=n(o.get('sendAt'))
    t=datetime.datetime.utcfromtimestamp(at/1000).strftime('%m-%d %H:%M:%S')
    print(t,'by',who.ljust(9),'st',str(o.get('st')).ljust(7),'direct' if o.get('direct') else 'sched ','| client clock minus server at creation: %+6.0fs'%((at-ct)/1000),'| sendAt-at %5.0fs'%((sendAt-at)/1000 if sendAt else 0),'| picked up after %6.0fs'%((sAt-ct)/1000) if sAt else '| not picked up','| sent after %6.0fs'%((sent-ct)/1000) if sent else '', '| atts',len(o.get('att') or []) if isinstance(o.get('att'),list) else '?','| JACKSON' if 'jackson' in json.dumps(o).lower() else '','| side',str(o.get('side') or o.get('kind') or ''),'| err',str(o.get('err') or o.get('error') or '')[:90])
" 2>&1 | cut -c1-420 || true
echo "--- packet files: saved for the team or still on one computer ---"
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/transactions?pageSize=300" | python3 -c "
import json,sys
J=json.load(sys.stdin)
def walk(v):
    if 'stringValue' in v: return v['stringValue']
    if 'integerValue' in v: return int(v['integerValue'])
    if 'doubleValue' in v: return v['doubleValue']
    if 'booleanValue' in v: return v['booleanValue']
    if 'mapValue' in v: return {k:walk(x) for k,x in v['mapValue'].get('fields',{}).items()}
    if 'arrayValue' in v: return [walk(x) for x in v['arrayValue'].get('values',[])]
    return None
n=0
for d in J.get('documents',[]):
    o={k:walk(v) for k,v in d.get('fields',{}).items()}
    for k,v in list(o.items()):
        if isinstance(v,str) and v[:1]=='{' and '\"pkt\"' in v:
            try: o.update(json.loads(v))
            except Exception: pass
    p=o.get('pkt')
    if not isinstance(p,dict) or not p.get('docs'): continue
    D=p['docs']; n+=1
    sh=sum(1 for x in D if x.get('sh')); er=sum(1 for x in D if x.get('shErr')); big=sum(1 for x in D if (x.get('size') or 0)>45*1048576)
    by={}
    for x in D:
        b=str(x.get('by') or '?')[:2]; by[b]=by.get(b,0)+1
    ad=str((o.get('f') or {}).get('address') or '?')[:4]
    print('deal',ad+'..','docs',len(D),'| saved for team',sh,'| failed to save',er,'| too large',big,'| waiting on the uploader',len(D)-sh-er,'| added by',by,'| edited',sum(1 for x in D if x.get('edited')))
print('deals with a packet',n,'of',len(J.get('documents',[])))
" 2>&1 | cut -c1-240 || true
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/pktq?pageSize=300" | python3 -c "
import json,sys
J=json.load(sys.stdin);print('team file index entries',len(J.get('documents',[])),J.get('error',{}).get('message',''))" 2>&1 || true
echo "--- document reminders waiting (sdq) ---"
curl -s -H "Authorization: Bearer $T" "https://firestore.googleapis.com/v1/projects/$P/databases/(default)/documents/sdq?pageSize=300" | python3 -c "
import json,sys,datetime
J=json.load(sys.stdin)
def val(x):
    for k in ('integerValue','doubleValue','stringValue','booleanValue'):
        if k in x: return x[k]
    return None
R=[]
for d in J.get('documents',[]):
    o={k:val(v) for k,v in d.get('fields',{}).items()}
    for k,v in list(o.items()):
        if isinstance(v,str) and v[:1]=='{':
            try: o.update(json.loads(v))
            except Exception: pass
    R.append((d['updateTime'],o))
R.sort(key=lambda r:r[0],reverse=True)
def tm(x):
    try: return datetime.datetime.fromtimestamp(float(x)/1000,datetime.timezone.utc).strftime('%m-%d %H:%M:%S')
    except Exception: return '-'
for ut,o in R[:14]:
    print('updated',ut[5:19],'| deal',str(o.get('addr') or '?')[:5]+'..','| side',o.get('side'),'| pending',o.get('pending'),'| items',len(o.get('items') or []),'| force',o.get('force'),'| asked at',tm(o.get('at')),'| last send day',o.get('last'),'| last sent at',tm(o.get('lastAt')),'| to count',len([x for x in str(o.get('to') or '').split(',') if x.strip()]),'| err',str(o.get('err') or '')[:120])
" 2>&1 | cut -c1-330 || true
echo "--- server log lines about document reminders, last 8 hours ---"
SINCE=$(date -u -d '8 hours ago' +%Y-%m-%dT%H:%M:%SZ)
curl -s -X POST -H "Authorization: Bearer $T" -H "Content-Type: application/json" "https://logging.googleapis.com/v2/entries:list" -d "{\"resourceNames\":[\"projects/$P\"],\"filter\":\"timestamp>=\\\"$SINCE\\\" AND (textPayload:\\\"sent docs\\\" OR textPayload:\\\"sd log\\\" OR (severity>=ERROR AND resource.labels.service_name=\\\"tick\\\"))\",\"orderBy\":\"timestamp desc\",\"pageSize\":25}" | python3 -c "
import json,sys,re
J=json.load(sys.stdin)
if 'error' in J: print('log read refused:',J['error'].get('message','')[:200])
E=J.get('entries',[]);print('lines',len(E))
for e in E[:25]:
    t=e.get('textPayload') or json.dumps(e.get('jsonPayload') or e.get('protoPayload') or {})[:300]
    t=re.sub(r'[\w.+-]+@[\w.-]+','[email]',t)
    print(e.get('timestamp','')[5:19],e.get('severity',''),(e.get('resource',{}).get('labels',{}).get('service_name') or ''),'|',t[:260].replace('\n',' '))
" 2>&1 | cut -c1-340 || true
