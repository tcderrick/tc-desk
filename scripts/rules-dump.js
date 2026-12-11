// Debug dump: why a reply sent from Gmail is not on one deal's File email (times, first names and flags only).
const admin = require('../functions/node_modules/firebase-admin');
const cp = require('child_process');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '';
const nm = v => String(v || '').replace(/<[^>]*>/g, '').replace(/\S+@\S+/g, '[addr]').replace(/"/g, '').trim().slice(0, 18);
const mask = s => String(s || '').replace(/[\w.+-]+@[\w.-]+/g, '[addr]');
(async () => {
  const txs = (await db.collection('transactions').get()).docs.map(d => Object.assign({}, dec(d.data()), { id: d.id })).filter(t => /620 hichborn/i.test(String((t.f || {}).address || '')));
  for (const t of txs) {
    const L = (await db.collection('fmail').where('tx', '==', t.id).get()).docs.map(d => Object.assign({}, dec(d.data()), { id: d.id })).filter(x => (x.date || 0) > Date.now() - 2 * 864e5).sort((a, b) => (a.date || 0) - (b.date || 0));
    console.log('DEAL', t.id.slice(0, 6), 'filed in the last 2 days', L.length);
    L.forEach(x => console.log(' ', pt(x.date), '| from', nm(x.from) || '(team)', '| subj', String(x.subject || '').slice(0, 30), '| thread', String(x.thread || '').slice(-6), '| filed', pt(x.at), '| via', x.via || '-', '| login', String(x.login || '').split('@')[0].slice(0, 3), '| id?', !!x.msgid, x.del ? '| DEL ' + (x.delWhy || '') : '', x.done ? '| done' : ''));
    const threads = [...new Set(L.map(x => x.thread).filter(Boolean))];
    const mf = (await db.collection('mailfile').where('tx', '==', t.id).get()).docs.map(d => dec(d.data())).filter(m => (m.at || 0) > Date.now() - 2 * 864e5).sort((a, b) => (a.at || 0) - (b.at || 0));
    mf.forEach(m => console.log('  mailfile', pt(m.at), 'by', m.by || '', 'auto', !!m.auto, 'n', m.n, 'done', !!m.done, m.err ? 'ERR ' + mask(m.err).slice(0, 80) : '', 'thread', String(m.thread || '').slice(-6)));
    const mr = (await db.collection('mailrule').get()).docs.map(d => Object.assign({}, dec(d.data()), { id: d.id })).filter(r => r.tx === t.id);
    console.log('  mailrules for this deal', mr.length); mr.slice(-8).forEach(r => console.log('   rule login', String(r.login || '').split('@')[0].slice(0, 3), 'thread', String(r.thread || '').slice(-6), 'at', pt(r.at), 'keys', Object.keys(r).join(',')));
  }
  try {
    const out = cp.execSync(`gcloud logging read 'timestamp>="2026-12-11T22:00:00Z" AND (textPayload:"twin" OR textPayload:"mail file" OR textPayload:"mailpush" OR severity>=ERROR)' --project tc-desk --limit 60 --format json`, { maxBuffer: 64 * 1024 * 1024 }).toString();
    const E = JSON.parse(out); console.log('LOG lines', E.length);
    E.slice(0, 25).forEach(e => console.log(' ', pt(e.timestamp), (e.resource.labels.service_name || ''), '|', mask(e.textPayload || JSON.stringify(e.jsonPayload || '')).replace(/\s+/g, ' ').slice(0, 170)));
  } catch (e) { console.log('LOGERR', String(e.message).slice(0, 200)); }
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
