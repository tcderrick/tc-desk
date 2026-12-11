// Debug dump: is the server's mailbox check healthy today (status fields and today's warnings, addresses masked).
const admin = require('../functions/node_modules/firebase-admin');
const cp = require('child_process');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const mask = s => String(s || '').replace(/[\w.+-]+@[\w.-]+/g, '[addr]');
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '';
(async () => {
  const s = dec((await db.doc('settings/srvstatus').get()).data() || {});
  console.log('STATUS', JSON.stringify({ ok: s.ok, sendOk: s.sendOk, mailOk: s.mailOk, mailErr: mask(s.mailErr), err: mask(s.err), outErr: mask(s.outErr), sdErr: mask(s.sdErr), cdErr: mask(s.cdErr), dgErr: mask(s.dgErr), at: pt(s.at) }));
  try {
    const out = cp.execSync(`gcloud logging read 'severity>=WARNING AND timestamp>="2026-12-11T15:00:00Z"' --project tc-desk --limit 400 --format json`, { maxBuffer: 64 * 1024 * 1024 }).toString();
    const L = JSON.parse(out); const by = {};
    L.forEach(e => { const fn = (e.resource && e.resource.labels && (e.resource.labels.service_name || e.resource.labels.function_name)) || '?'; const msg = mask(e.textPayload || (e.jsonPayload && (e.jsonPayload.message || JSON.stringify(e.jsonPayload))) || '').replace(/\s+/g, ' ').slice(0, 150); const k = fn + ' | ' + msg.replace(/[0-9a-f]{12,}/g, '#').replace(/\d+/g, 'N'); (by[k] = by[k] || { n: 0, first: e.timestamp, last: e.timestamp, ex: msg }); by[k].n++; if (e.timestamp < by[k].first) by[k].first = e.timestamp; if (e.timestamp > by[k].last) by[k].last = e.timestamp; });
    console.log('WARNINGS since 7 AM, kinds', Object.keys(by).length, 'total', L.length);
    Object.entries(by).sort((a, b) => b[1].n - a[1].n).slice(0, 30).forEach(([k, v]) => console.log(v.n, '|', pt(v.first), '→', pt(v.last), '|', k.split(' | ')[0], '|', v.ex));
  } catch (e) { console.log('LOGERR', String(e.message).slice(0, 300)); }
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
