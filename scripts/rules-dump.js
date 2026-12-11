// Debug dump: how one conversation was filed (records per deal), to check for duplicates.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const mask = s => String(s || '').replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}/g, m => m[0] + '***');
(async () => {
  const sn = await db.collection('fmail').get(); const L = sn.docs.map(d => Object.assign(dec(d.data()), { id: d.id })).filter(x => /kelloch/i.test(String(x.subject || '')));
  const txs = {}; const txOf = async id => { if (id in txs) return txs[id]; for (const c of ['transactions', 'archive']) { const s = await db.doc(c + '/' + id).get(); if (s.exists) { const t = dec(s.data()); return txs[id] = `${(t.f || {}).address}|${(t.f || {}).status}|${c}|${t.kind || 'transaction'}`; } } return txs[id] = 'MISSING'; };
  console.log('KELLOCH fmail records', L.length);
  L.sort((a, b) => (a.date || 0) - (b.date || 0));
  for (const x of L) console.log(' ', new Date(x.date || 0).toISOString().slice(0, 16), 'thread=' + String(x.thread || '').slice(-6), 'msg=' + String(x.msg || x.gid || x.id).slice(-8), 'login=' + mask(x.login), 'del=' + !!x.del, 'done=' + !!x.done, 'tx=' + await txOf(x.tx), JSON.stringify(String(x.subject || '').slice(0, 50)), 'from=' + mask(x.from).slice(0, 20));
  const mf = (await db.collection('mailfile').get()).docs.map(d => dec(d.data())).filter(x => /kelloch/i.test(String(x.subject || '')));
  console.log('mailfile requests (last 7 days)', mf.length); for (const x of mf) console.log(' ', new Date(x.at || 0).toISOString().slice(0, 16), 'thread=' + String(x.thread || '').slice(-6), 'auto=' + !!x.auto, 'done=' + !!x.done, 'n=' + x.n, 'err=' + (x.err || ''), 'tx=' + await txOf(x.tx), 'label=' + x.label);
  const ru = (await db.collection('mailrules').get().catch(() => ({ docs: [] }))).docs.map(d => dec(d.data())); const ths = new Set(L.map(x => x.thread));
  for (const r of ru) if (ths.has(r.thread)) console.log('RULE thread=' + String(r.thread).slice(-6), 'tx=' + await txOf(r.tx));
  console.log('DONE');
})().catch(e => { console.log('ERR', e.message); process.exit(0); });
