// Debug dump: what kinds of email actions were requested today and how many finished (counts only).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const hh = t => new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', hour: 'numeric', hour12: true }) + ':' + String(Math.floor(new Date(t).getMinutes() / 10) * 10).padStart(2, '0');
(async () => {
  const sn = await db.collection('mailact').get(); const T0 = Date.parse('2026-12-11T15:00:00Z');
  const L = sn.docs.map(d => Object.assign({}, dec(d.data()), { _c: d.createTime.toMillis() })).filter(r => r._c >= T0);
  console.log('MAILACT total', sn.size, 'today', L.length, 'sample keys', L[0] ? Object.keys(L[0]).join(',') : '');
  const by = {}; L.forEach(r => { const who = String(r.login || '').split('@')[0].slice(0, 3); const kind = [r.k, r.act, r.a, r.kind, r.op].filter(Boolean).join('/') || '?'; const st = r.done ? 'done' : r.err ? 'err' : 'PENDING'; const k = hh(r._c) + ' | ' + who + ' | ' + kind + ' | ' + st + ' | add' + ((r.add || []).length) + ' rm' + ((r.rm || []).length) + (r.src ? ' | ' + r.src : ''); by[k] = (by[k] || 0) + 1; });
  Object.entries(by).sort((a, b) => b[1] - a[1]).slice(0, 45).forEach(([k, n]) => console.log(n, '|', k));
  const errs = {}; L.filter(r => r.err).forEach(r => { const e = String(r.err).replace(/[\w.+-]+@[\w.-]+/g, '[addr]').slice(0, 90); errs[e] = (errs[e] || 0) + 1; }); Object.entries(errs).forEach(([e, n]) => console.log('  err', n, e));
  const pend = L.filter(r => !r.done && !r.err); console.log('PENDING today', pend.length);
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
