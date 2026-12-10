// Debug dump: listings opened recently and where emails about them were filed.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const who = s => String(s || '').toLowerCase().split('@')[0].slice(0, 6);
(async () => {
  const all = {}; const L = [];
  for (const c of ['transactions', 'archive']) (await db.collection(c).get()).docs.forEach(d => { const t = dec(d.data()); if (!t) return; t._id = d.id; t._c = c; all[d.id] = t; if (t.kind === 'listing' && (t.createdAt || 0) > Date.now() - 3 * 864e5) L.push(t); });
  const fm = (await db.collection('fmail').get()).docs.map(d => Object.assign(dec(d.data()), { _id: d.id }));
  const rules = (await db.collection('mailrule').get()).docs.map(d => d.data());
  for (const t of L) {
    const f = t.f || {}; const street = String(f.address || '').split(',')[0].trim(); const num = (street.match(/^\d+/) || [''])[0]; const word = (street.replace(/^\d+\s*/, '').split(/\s+/)[0] || '').toLowerCase();
    console.log('LISTING', t._id, t._c, JSON.stringify(street), 'status=' + f.status, 'created=' + new Date(t.createdAt || 0).toISOString().slice(0, 16), 'createdBy=' + (t.createdBy || ''), 'fmcode=' + JSON.stringify(f.fm_code || f.fmCode || t.fm || ''), 'labels=' + JSON.stringify(Object.fromEntries(Object.entries(f.gmail_labels || {}).map(([k, v]) => [who(k), v]))));
    const same = Object.values(all).filter(x => x !== t && String((x.f || {}).address || '').split(',')[0].trim().toLowerCase() === street.toLowerCase());
    same.forEach(x => console.log('   same address:', x._id, x._c, x.kind, (x.f || {}).status, 'listingId=' + (x.listingId || '')));
    const mine = fm.filter(x => x.tx === t._id);
    console.log('   filed to it:', mine.length, mine.slice(0, 8).map(x => `${new Date(x.date || x.at || 0).toISOString().slice(5, 16)} ${String(x.subject || '').slice(0, 60)}`).join(' || '));
    const about = fm.filter(x => x.tx !== t._id && num && word && String(x.subject || '').toLowerCase().includes(num) && String(x.subject || '').toLowerCase().includes(word) && (x.date || x.at || 0) > Date.now() - 4 * 864e5);
    console.log('   about it but filed elsewhere:', about.length, about.slice(0, 10).map(x => `${new Date(x.date || x.at || 0).toISOString().slice(5, 16)} -> ${(all[x.tx] || {}).kind || '?'} ${String(((all[x.tx] || {}).f || {}).address || x.tx).split(',')[0]} | ${String(x.subject || '').slice(0, 60)} | by=${x.filedBy || x.by || ''} how=${x.how || x.src || ''}`).join(' || '));
    const rl = rules.filter(r => r.tx === t._id); console.log('   auto-file rules:', rl.length, rl.slice(0, 5).map(r => `${who(r.login)} ${r.q || r.query || ''}`).join(' | '));
  }
  // which fields File email records carry, to compare listing vs transaction handling
  console.log('fmail keys sample:', Object.keys(fm[0] || {}).join(','));
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
