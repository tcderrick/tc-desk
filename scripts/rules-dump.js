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
    L.filter(x => x.date > Date.parse('2026-12-11T08:00:00Z')).forEach(x => console.log(pt(x.date), '| id', String(x.id).slice(0, 4) + '…' + String(x.id).slice(-6), 'len', String(x.id).length, '| msgid', x.msgid ? 'h' + require('crypto').createHash('md5').update(String(x.msgid).trim()).digest('hex').slice(0, 8) : 'NONE', '| thread', String(x.thread || '').slice(-6), '| filed', pt(x.at), '| keys', Object.keys(x).filter(k => !['html', 'text', 'snippet', 'from', 'to', 'cc', 'subject', 'notes', 'atts'].includes(k)).join(','), '| box', nm(x.box || x.mbox || x.by || x.src || ''), '| via', x.via || x.how || ''));
    const mf = await db.collection('mailfile').where('tx', '==', t.id).get().catch(() => null);
    if (mf) mf.docs.map(d => dec(d.data())).sort((a, b) => (a.at || 0) - (b.at || 0)).slice(-8).forEach(m => console.log('  mailfile', pt(m.at), 'keys', Object.keys(m).join(','), 'by', nm(m.by || m.box || ''), 'n', m.n, 'st', m.st || '', 'thread', String(m.thread || m.th || '').slice(-6)));
  }
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
