// One-off: add one team task (requested by the owner) to the shared Team tasks list.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
(async () => {
  const ref = db.doc('settings/teamtasks'); const snap = await ref.get(); const raw = snap.exists ? snap.data() : null; const cur = raw ? dec(raw) : { id: 'teamtasks', list: [] };
  const other = (await db.doc('settings/sdsecs').get()).data() || {}; const json = raw ? typeof raw.__json === 'string' : typeof other.__json === 'string';
  const list = Array.isArray(cur.list) ? cur.list : [];
  const text = 'Review the C.A.R. forms release/update for Dec 14 (email from Gene Hill, Quick Summary 12-2026 v3.pdf, in Team chat). Then update the listing and transaction checklists, and update the footer with the new change date (month and year).';
  if (list.some(x => x.text === text)) { console.log('already there'); return; }
  list.push({ id: 'tt' + Date.now().toString(36), text, who: '*', due: '2026-12-14', done: false, by: 'Derrick', at: Date.now() });
  const doc = Object.assign({}, cur, { id: 'teamtasks', list });
  await ref.set(json ? { __json: JSON.stringify(doc) } : doc);
  console.log('team tasks now', list.length, 'stored as', json ? 'json' : 'plain');
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
