// Debug dump: which deals have files saved with "To Documents", and whether the saved entries point at real attachments.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '';
(async () => {
  const txs = (await db.collection('transactions').get()).docs.map(d => Object.assign({}, dec(d.data()), { id: d.id }));
  const K = txs.filter(t => Array.isArray(t.recvKeep) && t.recvKeep.length); console.log('deals with saved files', K.length);
  for (const t of K) { console.log(' ', String((t.f || {}).address || '').slice(0, 30), '| updated', pt(t.updatedAt), 'by', t.lastBy || '');
    for (const x of t.recvKeep) { const s = await db.doc('fmail/' + x.r).get(); const r = s.exists ? dec(s.data()) : null; console.log('    att', x.i, r ? ('on record ' + pt(r.date) + ' tx match ' + (r.tx === t.id) + ' del ' + !!r.del + ' atts ' + (r.atts || []).length + ' name ' + String(((r.atts || [])[x.i] || {}).name || '?').slice(0, 30) + ' size ' + (((r.atts || [])[x.i] || {}).size || 0) + ' login ' + String(r.login || '').slice(0, 3)) : 'RECORD MISSING'); } }
  const h = txs.find(t => /620 hichborn/i.test(String((t.f || {}).address || ''))); if (h) console.log('620 Hichborn: recvKeep', JSON.stringify((h.recvKeep || []).map(x => x.i)), 'updated', pt(h.updatedAt), 'by', h.lastBy || '');
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
