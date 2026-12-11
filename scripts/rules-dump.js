// Debug dump: health of every email system (no message bodies, addresses masked).
const admin = require('../functions/node_modules/firebase-admin');
const { execSync } = require('child_process');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const mask = s => String(s == null ? '' : s).replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}/g, m => m.slice(0, 2) + '…@' + m.split('@')[1].slice(0, 3) + '…');
const ago = t => t ? Math.round((Date.now() - t) / 36e5 * 10) / 10 + 'h' : '-';
const short = (v, n = 160) => mask(typeof v === 'string' ? v : JSON.stringify(v)).slice(0, n);
(async () => {
  console.log('NOW', new Date().toISOString());
  for (const id of ['srvstatus', 'sending', 'digest', 'eod', 'backup', 'bizhours', 'fmdone', 'mailkeep', 'cdsent']) { const s = await db.doc('settings/' + id).get(); const v = s.exists ? dec(s.data()) : null; if (v && id === 'sending') { ['key', 'secret', 'token'].forEach(k => delete v[k]); } console.log('SET', id, short(v, id === 'srvstatus' ? 900 : 420)); }
  const srv = await db.collection('srv').get(); srv.docs.forEach(d => { const v = d.data(); const o = {}; Object.keys(v).forEach(k => { const x = v[k]; o[k] = x && typeof x === 'object' ? (Array.isArray(x) ? '[' + x.length + ']' : '{' + Object.keys(x).length + '}') : x; }); console.log('SRV', d.id, short(o, 420)); });
  // outbox
  const ob = (await db.collection('outbox').get()).docs.map(d => Object.assign(dec(d.data()), { _id: d.id }));
  const by = {}; ob.forEach(o => { by[o.st || '?'] = (by[o.st || '?'] || 0) + 1; }); console.log('OUTBOX total', ob.length, JSON.stringify(by));
  ob.filter(o => o.st !== 'sent').sort((a, b) => (a.at || a.createdAt || 0) - (b.at || b.createdAt || 0)).slice(0, 25).forEach(o => console.log('  OB', o.st, 'age=' + ago(o.updatedAt || o.createdAt || o.at), 'due=' + (o.due || o.sendAt || o.when || ''), 'err=' + short(o.err || o.error || '', 140), 'tries=' + (o.tries || o.n || ''), 'keys=' + Object.keys(o).filter(k => !['body', 'html', 'atts', 'to', 'cc', 'bcc', 'subject'].includes(k)).join(',').slice(0, 160)));
  const sent = ob.filter(o => o.st === 'sent'); console.log('OUTBOX sent oldest', ago(Math.min(...sent.map(o => o.sentAt || o.updatedAt || Date.now()))), 'newest', ago(Math.max(0, ...sent.map(o => o.sentAt || o.updatedAt || 0))));
  // document reminders
  const sdq = (await db.collection('sdq').get()).docs.map(d => Object.assign(d.data(), { _id: d.id }));
  console.log('SDQ total', sdq.length, 'pending', sdq.filter(x => x.pending > 0).length, 'auto', sdq.filter(x => x.auto).length, 'withErr', sdq.filter(x => x.err || x.lastErr).length);
  sdq.filter(x => x.pending > 0 || x.err || x.lastErr).slice(0, 25).forEach(x => console.log('  SDQ', x._id.slice(-8), 'pending=' + x.pending, 'auto=' + x.auto, 'hold=' + (x.hold || ''), 'last=' + ago(x.lastAt), 'next=' + (x.next || x.nextDay || ''), 'err=' + short(x.err || x.lastErr || '', 120), 'to=' + (String(x.to || '').split(',').filter(Boolean).length), 'keys=' + Object.keys(x).join(',').slice(0, 150)));
  // file email
  const fm = (await db.collection('fmail').get()).docs.map(d => Object.assign(dec(d.data()), { _id: d.id }));
  const d7 = Date.now() - 7 * 864e5; const r = fm.filter(x => (x.date || 0) > d7);
  console.log('FMAIL total', fm.length, 'last7d', r.length, 'noTx', r.filter(x => !x.tx).length, 'del', r.filter(x => x.del).length, 'done', r.filter(x => x.done).length, 'noMsgid', r.filter(x => !x.msgid).length, 'noThread', r.filter(x => !x.thread).length, 'newest', ago(Math.max(0, ...fm.map(x => x.date || 0))));
  const how = {}; r.forEach(x => { const k = String(x.how || x.via || x.src || '?'); how[k] = (how[k] || 0) + 1; }); console.log('FMAIL how', JSON.stringify(how));
  const sz = fm.map(x => JSON.stringify(x).length).sort((a, b) => b - a); console.log('FMAIL doc sizes top', sz.slice(0, 5).join(','), 'median', sz[Math.floor(sz.length / 2)]);
  for (const c of ['mailrule', 'mailfile', 'mailact', 'mailpost', 'mailsnooze', 'mailsched', 'drvget', 'calsync', 'areq', 'areqans', 'linkreq', 'otpchk', 'pushtest', 'fmdraft']) { try { const n = (await db.collection(c).count().get()).data().count; let extra = ''; if (n && n < 4000 && ['mailfile', 'mailact', 'mailpost', 'mailsnooze', 'mailsched', 'drvget', 'calsync'].includes(c)) { const L = (await db.collection(c).limit(400).get()).docs.map(d => d.data()); const st = {}; L.forEach(x => { const k = String(x.st || x.status || (x.done ? 'done' : x.err ? 'err' : 'open')); st[k] = (st[k] || 0) + 1; }); const old = L.map(x => x.at || x.createdAt || 0).filter(Boolean).sort((a, b) => a - b)[0]; extra = JSON.stringify(st) + ' oldest=' + ago(old) + ' errs=' + L.filter(x => x.err).slice(0, 3).map(x => short(x.err, 90)).join(' | '); } console.log('COL', c, n, extra); } catch (e) { console.log('COL', c, 'ERR', e.message.slice(0, 80)); } }
  // server errors, last 72 hours, grouped
  try {
    const raw = execSync(`gcloud logging read 'severity>=WARNING AND (resource.type="cloud_run_revision" OR resource.type="cloud_function")' --project tc-desk --freshness=72h --limit=1500 --format=json`, { maxBuffer: 256e6, stdio: ['ignore', 'pipe', 'pipe'] }).toString();
    const L = JSON.parse(raw); const g = {};
    L.forEach(e => { const fn = (e.resource && e.resource.labels && (e.resource.labels.service_name || e.resource.labels.function_name)) || '?'; let m = e.textPayload || (e.jsonPayload && (e.jsonPayload.message || JSON.stringify(e.jsonPayload))) || (e.protoPayload && e.protoPayload.status && e.protoPayload.status.message) || ''; m = mask(String(m)).replace(/[A-Za-z0-9_-]{16,}/g, '#').replace(/\d{3,}/g, 'N').slice(0, 150); const k = e.severity + ' ' + fn + ' :: ' + m; (g[k] = g[k] || { n: 0, last: '' }).n++; if (e.timestamp > g[k].last) g[k].last = e.timestamp; });
    console.log('LOGS entries', L.length, 'groups', Object.keys(g).length);
    Object.entries(g).sort((a, b) => b[1].n - a[1].n).slice(0, 60).forEach(([k, v]) => console.log('  LOG', v.n, v.last.slice(5, 16), k));
  } catch (e) { console.log('LOGS ERR', mask(String(e.stderr || e.message)).slice(0, 400)); }
  console.log('done');
})().catch(e => { console.error(mask(String(e.stack || e)).slice(0, 600)); process.exit(1); });
