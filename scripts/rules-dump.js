// Debug dump: which closed deals still send document reminders; outbox emails scheduled far ahead.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
(async () => {
  const txOf = async id => { for (const c of ['transactions', 'archive']) { const s = await db.doc(c + '/' + id).get(); if (s.exists) return Object.assign(dec(s.data()), { _c: c }); } return null; };
  const sn = await db.collection('sdq').where('pending', '>', 0).get();
  for (const d of sn.docs) { const x = dec(d.data()); if (!x.auto) continue; const t = await txOf(x.txId); const f = (t && t.f) || {}; if (!t || !/^(Open|Clear To Close|Incomplete|First Look|Active)$/.test(f.status || '') || t.vault) console.log('REMINDERS ON NOT-OPEN DEAL:', JSON.stringify(String(f.address || '?')), 'status=' + f.status, t && t.vault ? 'archived' : '', 'side=' + x.side, 'open docs=' + x.pending, 'last sent=' + (x.last || '-'), 'docs=' + JSON.stringify((x.items || []).map(i => String(i.name || '').slice(0, 40)))); }
  const ob = (await db.collection('outbox').get()).docs.map(d => dec(d.data())).filter(o => o.st !== 'sent');
  const far = ob.filter(o => (o.sendAt || 0) > Date.now() + 30 * 864e5).sort((a, b) => a.sendAt - b.sendAt);
  console.log('OUTBOX queued', ob.length, 'more than 30 days out', far.length);
  for (const o of far) { const t = o.txId ? await txOf(o.txId) : null; const f = (t && t.f) || {}; console.log('  FAR', new Date(o.sendAt).toISOString().slice(0, 10), JSON.stringify(String(o.addr || f.address || '?').slice(0, 40)), 'deal status=' + (f.status || '?') + (t && t.vault ? '/archived' : ''), 'email=' + JSON.stringify(String(o.name || '').slice(0, 50))); }
  const cm = await db.collection('calmap').get(); let ev = 0; cm.docs.forEach(d => { ev += Object.keys((d.data() || {}).ids || {}).length; }); console.log('CALMAP docs', cm.size, 'events', ev);
  console.log('done');
})().catch(e => { console.error(String(e.stack || e).slice(0, 400)); process.exit(1); });
