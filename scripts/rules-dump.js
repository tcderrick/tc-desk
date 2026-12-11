// Debug dump: outbox records for one subject, to see why an email went out more than once.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const mask = s => String(s || '').replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}/g, m => m[0] + '***');
const T = v => v ? new Date(typeof v === 'number' ? v : Date.parse(v)).toISOString().slice(0, 19) : '';
(async () => {
  const sn = await db.collection('outbox').get(); const L = sn.docs.map(d => Object.assign(dec(d.data()), { _id: d.id })).filter(x => /concord|listing expiration/i.test(String(x.subject || '') + ' ' + String(x.addr || '')));
  console.log('OUTBOX matching', L.length);
  L.sort((a, b) => (a.sendAt || 0) - (b.sendAt || 0));
  for (const x of L) console.log(' ', JSON.stringify({ id: x._id.slice(-10), st: x.st, subject: String(x.subject || '').slice(0, 45), addr: x.addr, name: x.name, sendAt: T(x.sendAt), sentAt: T(x.sentAt), created: T(x.createdAt || x.at), updated: T(x.updatedAt), tries: x.tries, err: x.err, by: x.by, tx: String(x.txId || '').slice(-6), src: x.src || x.item || x.taskId || x.cdId || x.key || '', gid: String(x.gid || x.msgId || '').slice(-8), lock: x.lock || x.sending || '', to: mask(x.to), keys: Object.keys(x).filter(k => !['html', 'body', 'text', 'files', 'atts'].includes(k)).join(',') }));
  const tx = (await db.collection('transactions').get()).docs.map(d => Object.assign(dec(d.data()), { _id: d.id })).filter(t => /5113 concord/i.test(String((t.f || {}).address || '')));
  for (const t of tx) { console.log('DEAL', t._id.slice(-6), t.kind, (t.f || {}).status, 'expiration=' + (t.f || {}).expiration, 'emails=' + (t.emails || []).length);
    (t.emails || []).forEach(e => console.log('   email', JSON.stringify({ id: String(e.id).slice(-6), name: e.name, sch: T(e.sendAt || e.sched), sent: T(e.sentAt), st: e.st || e.status, ob: String(e.obId || e.ob || '').slice(-10), drv: e.drv, days: e.days, auto: e.auto, keys: Object.keys(e).filter(k => !['body', 'subject', 'to', 'cc', 'bcc'].includes(k)).join(',') })));
    (t.checklist || []).filter(i => /expir/i.test(i.text || '')).forEach(i => console.log('   task', JSON.stringify({ text: i.text, due: i.due, done: i.done, em: i.em || i.email || i.tpl || '', rep: i.rep }))); }
  const lg = (await db.collection('eodlog').orderBy('at', 'desc').limit(400).get().catch(() => ({ docs: [] }))).docs.map(d => dec(d.data())).filter(x => /concord/i.test(JSON.stringify(x)));
  console.log('eodlog concord', lg.length); lg.slice(0, 12).forEach(x => console.log('   ', T(x.at), x.k, String(x.t || '').slice(0, 70), x.by));
  console.log('DONE');
})().catch(e => { console.log('ERR', e.message); process.exit(0); });
