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
