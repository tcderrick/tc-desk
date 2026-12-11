// Debug dump: the critical date rows on one deal (labels and codes only), to see why Close of Escrow shows twice.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
(async () => {
  const snap = await db.collection('transactions').get();
  for (const d of snap.docs) {
    const t = dec(d.data()); if (!/arleda/i.test(String((t.f || {}).address || ''))) continue;
    console.log('DEAL', (t.f || {}).address, 'kind', t.kind || '', 'status', (t.f || {}).status, 'acc', (t.f || {}).acceptance, 'coe field', (t.f || {}).coe || (t.f || {}).close_date || '');
    (t.cont || []).forEach((c, i) => console.log(i, JSON.stringify({ id: String(c.id).slice(0, 6), k: c.k, label: c.label, from: c.from, days: c.days, date: c.date, biz: c.biz, ctg: c.ctg, removed: c.removed, waived: c.waived, na: c.na, at: c.at, src: c.src, ai: c.ai, tpl: c.tpl })));
  }
  const ct = await db.doc('settings/contTpl').get(); const C = ct.exists ? dec(ct.data()) : {};
  const rows = (C.by && C.by.transaction) || C.rows || C.list || [];
  console.log('TEMPLATE rows', rows.length); rows.forEach((r, i) => console.log(i, JSON.stringify({ k: r.k, label: r.label, from: r.from, days: r.days, ctg: r.ctg })));
  console.log('contTpl keys', Object.keys(C), C.by ? Object.keys(C.by) : '');
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
