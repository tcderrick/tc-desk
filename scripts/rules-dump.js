// Debug dump: File email done settings, and the File email records of one deal's conversation.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const mask = v => String(v || '').replace(/[\w.+-]+@[\w-]+\.[\w.]+/g, m => m.split('@')[0].slice(0, 3) + '@…');
(async () => {
  const cfg = dec((await db.doc('settings/sending').get()).data() || {}) || {};
  const pick = {}; Object.keys(cfg).filter(k => /^fmDone|fileBase|mailkeep/i.test(k)).forEach(k => pick[k] = mask(JSON.stringify(cfg[k])));
  console.log('SENDING', JSON.stringify(pick));
  console.log('MAILKEEP', mask(JSON.stringify(dec((await db.doc('settings/mailkeep').get()).data() || {}))));
  const st = dec((await db.doc('settings/srvstatus').get()).data() || {}) || {}; console.log('ARCHERR', mask(st.archErr || ''));
  const since = Date.now() - 3 * 3600e3; const all = (await db.collection('fmail').where('_u', '>', admin.firestore.Timestamp.fromMillis(since)).get()).docs.map(d => Object.assign({ id: d.id }, dec(d.data())));
  all.filter(r => r.done && r.done.at > since).forEach(r => console.log('DONE', r.id, '| subj', mask(r.subject).slice(0, 70), '| login', mask(r.login), '| thread', r.thread || '', '| msgid', !!r.msgid, '| by', r.done.by, new Date(r.done.at).toISOString(), '| who', r.who || ''));
  const txs = (await db.collection('transactions').get()).docs.map(d => [d.id, dec(d.data())]).filter(([, t]) => /1547 Solitude/i.test((t.f || {}).address || ''));
  for (const [id] of txs) {
    const fm = (await db.collection('fmail').where('tx', '==', id).get()).docs.map(d => Object.assign({ id: d.id }, dec(d.data())));
    fm.filter(r => /still needed/i.test(r.subject || '')).forEach(r => console.log('FM', r.id, '| login', mask(r.login), '| thread', !!r.thread, '| msgid', !!r.msgid, '| done', JSON.stringify(r.done ? { by: r.done.by, at: new Date(r.done.at).toISOString() } : null), '| who', r.who || '', '| via', r.via || '', '| from', mask(r.from), '| date', r.date ? new Date(r.date).toISOString() : ''));
  }
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
