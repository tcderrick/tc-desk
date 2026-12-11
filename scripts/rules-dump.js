// Debug dump: every deal at Kelloch and the emails filed to it.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const who = s => String(s || '').toLowerCase().split('@')[0].slice(0, 6);
(async () => {
  const H = [];
  for (const c of ['transactions', 'archive']) (await db.collection(c).get()).docs.forEach(d => { const t = dec(d.data()); if (!t) return; if (/kelloch/i.test(JSON.stringify((t.f || {}).address || ''))) H.push(Object.assign(t, { _id: d.id, _c: c })); });
  const fm = (await db.collection('fmail').get()).docs.map(d => Object.assign(dec(d.data()), { _id: d.id }));
  for (const t of H) { const f = t.f || {};
    console.log('DEAL', t._id, t._c, 'kind=' + t.kind, JSON.stringify(String(f.address || '').split(',')[0]), 'status=' + f.status, 'vault=' + !!t.vault, 'created=' + new Date(t.createdAt || 0).toISOString().slice(0, 16), 'createdBy=' + who(t.createdBy), 'src=' + JSON.stringify(t.src || t.source || f.source || ''), 'tx_id=' + (f.tx_id || ''), 'labels=' + JSON.stringify(Object.fromEntries(Object.entries(f.gmail_labels || {}).map(([k, v]) => [who(k), v]))));
    fm.filter(m => m.tx === t._id || m.txId === t._id).slice(-6).forEach(m => console.log('   FM', String(m.subject || m.subj || '').slice(0, 60), new Date(m.at || m.ts || 0).toISOString().slice(0, 16), 'by=' + JSON.stringify(m.how || m.by || m.auto || '')));
  }
  console.log('done', H.length);
})().catch(e => { console.error(e); process.exit(1); });
