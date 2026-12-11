// Debug dump: the fields Analytics counts from, for every deal (open and archived).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
(async () => {
  for (const c of ['transactions', 'archive']) {
    const sn = await db.collection(c).get();
    for (const d of sn.docs) { const t = dec(d.data()) || {}; const f = t.f || {};
      const coe = (t.cont || []).filter(x => x && x.k === 'coe');
      console.log('TX ' + JSON.stringify({ c, id: d.id, kind: t.kind || 'transaction', vault: !!t.vault, createdAt: t.createdAt || 0, f: { status: f.status || '', acceptance: f.acceptance || '', list_date: f.list_date || '', closed_on: f.closed_on || '', canceled_on: f.canceled_on || '', address: String(f.address || '').slice(0, 40), side: f.side || '', expiration: f.expiration || '' }, cont: coe })); }
  }
  const st = await db.doc('settings/statuses').get(); console.log('STATUSES ' + JSON.stringify(st.exists ? dec(st.data()) : null));
  console.log('DONE');
})().catch(e => { console.log('ERR', e.message); process.exit(0); });
