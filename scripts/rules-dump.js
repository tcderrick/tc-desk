// Debug dump: who marked one filed conversation done and when (times and first names only), to see why it had to be marked done more than once.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '';
const nm = v => String(v || '').replace(/<[^>]*>/g, '').replace(/\S+@\S+/g, '[addr]').trim().slice(0, 24);
(async () => {
  const txs = (await db.collection('transactions').get()).docs.map(d => Object.assign({}, dec(d.data()), { id: d.id })).filter(t => /1547 solitude/i.test(String((t.f || {}).address || '')));
  for (const t of txs) {
    const snap = await db.collection('fmail').where('tx', '==', t.id).get();
    const L = snap.docs.map(d => dec(d.data())).filter(x => !x.del && /waiting on signatures/i.test(String(x.subject || ''))).sort((a, b) => (a.date || 0) - (b.date || 0));
    console.log('DEAL', t.id.slice(0, 6), 'records', L.length);
    L.forEach(x => console.log(pt(x.date), '| from', nm(x.from), '| thread', String(x.thread || '').slice(-6), '| filed', pt(x.at), '| done', x.done ? (x.done.by + ' ' + pt(x.done.at)) : 'NO', '| who', x.who || '', '| seen', Object.keys(x.seen || {}).length, '| sent', !!x.sent, x.out ? 'out' : '', x.auto ? 'auto' : ''));
    L.forEach(x => (x.notes || []).filter(n => n.sys).forEach(n => console.log('  log', pt(n.at), n.by, n.text, 'on record', pt(x.date))));
  }
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
