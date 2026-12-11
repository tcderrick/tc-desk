// Debug dump: what kinds of email actions were requested today and how many finished (counts only).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const hh = t => new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', hour: 'numeric', hour12: true }) + ':' + String(Math.floor(new Date(t).getMinutes() / 10) * 10).padStart(2, '0');
(async () => {
  for (const col of ['mailact', 'mailfile']) {
    const sn = await db.collection(col).where('at', '>=', Date.parse('2026-12-11T15:00:00Z')).get();
    const L = sn.docs.map(d => dec(d.data())); console.log(col.toUpperCase(), 'today', L.length, 'sample keys', L[0] ? Object.keys(L[0]).join(',') : '');
    const by = {}; L.forEach(r => { const who = String(r.login || '').split('@')[0].slice(0, 3); const kind = r.k || r.act || r.a || r.kind || (r.auto ? 'auto' : '?'); const st = r.done ? 'done' : r.err ? 'err' : 'PENDING'; const k = hh(r.at) + ' | ' + who + ' | ' + kind + ' | ' + st + (r.src ? ' | ' + r.src : '') + (r.why ? ' | ' + r.why : ''); by[k] = (by[k] || 0) + 1; });
    Object.entries(by).sort().forEach(([k, n]) => console.log(n, '|', k));
    const errs = {}; L.filter(r => r.err).forEach(r => { const e = String(r.err).replace(/[\w.+-]+@[\w.-]+/g, '[addr]').slice(0, 90); errs[e] = (errs[e] || 0) + 1; }); Object.entries(errs).forEach(([e, n]) => console.log('  err', n, e));
  }
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
