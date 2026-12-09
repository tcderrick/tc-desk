// Debug dump: File email records on one deal (Solitude), to see why the badge counts them.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const who = s => String(s || '').toLowerCase().split('@')[0].slice(0, 6);
(async () => {
  const ids = [];
  for (const c of ['transactions', 'archive']) { (await db.collection(c).get()).docs.forEach(d => { const t = dec(d.data()); if (/solitude/i.test((t.f || {}).address || '')) { ids.push(t.id || d.id); console.log('DEAL', c, d.id, t.id, (t.f.address || '').split(',')[0]); } }); }
  const s = await db.collection('fmail').get();
  s.docs.forEach(d => { const x = dec(d.data()); if (!ids.includes(x.tx)) return;
    const seen = Object.fromEntries(Object.entries(x.seen || {}).map(([k, v]) => [who(k), v]));
    const nseen = Object.fromEntries(Object.entries(x.nseen || {}).map(([k, v]) => [who(k), v]));
    const notes = (x.notes || []).map(m => ({ by: m.by, men: m.men, at: m.at && new Date(m.at).toISOString().slice(0, 16) }));
    console.log(JSON.stringify({ id: d.id, thread: x.thread, subj: String(x.subject || '').slice(0, 60), from: who(String(x.from || '').replace(/.*</, '')), date: x.date && new Date(x.date).toISOString().slice(0, 16), who: x.who, done: x.done, del: x.del, snz: x.snz, snzBack: x.snzBack, seen, nseen, notes }));
  });
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
