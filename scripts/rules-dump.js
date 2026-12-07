// Debug dump: how big each synced list is (docs and bytes), and which fields take the room in File email records.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
(async () => {
  for (const c of ['transactions', 'archive', 'fmail', 'chat', 'outbox', 'contacts', 'mailnote', 'mailfu', 'tomb']) {
    const s = await db.collection(c).get(); let bytes = 0; const fld = {};
    s.docs.forEach(d => { const o = d.data(); const j = JSON.stringify(o); bytes += j.length; if (c === 'fmail') { const v = o.__json ? JSON.parse(o.__json) : o; Object.keys(v).forEach(k => { fld[k] = (fld[k] || 0) + (JSON.stringify(v[k] === undefined ? null : v[k]) || '').length; }); } });
    console.log(c, 'docs', s.size, 'MB', (bytes / 1e6).toFixed(2));
    if (c === 'fmail') console.log('  fmail fields (MB):', Object.entries(fld).sort((a, b) => b[1] - a[1]).slice(0, 12).map(([k, v]) => k + ' ' + (v / 1e6).toFixed(2)).join(', '));
  }
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
