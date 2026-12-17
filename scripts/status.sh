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
for at,o,ct,ut in rows[:45]:
    by=str(o.get('by') or '?'); who=(by[:1]+'*'*max(0,len(by.split('@')[0])-1))
    sAt=n(o.get('sAt')); sent=n(o.get('sentAt')); sendAt=n(o.get('sendAt'))
    t=datetime.datetime.utcfromtimestamp(at/1000).strftime('%m-%d %H:%M:%S')
    print(t,'by',who.ljust(9),'st',str(o.get('st')).ljust(7),'direct' if o.get('direct') else 'sched ','| client clock minus server at creation: %+6.0fs'%((at-ct)/1000),'| sendAt-at %5.0fs'%((sendAt-at)/1000 if sendAt else 0),'| picked up after %6.0fs'%((sAt-ct)/1000) if sAt else '| not picked up','| sent after %6.0fs'%((sent-ct)/1000) if sent else '', '| atts',len(o.get('att') or []) if isinstance(o.get('att'),list) else '?')
" 2>&1 | cut -c1-260 || true
