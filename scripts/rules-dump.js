// Prints TC Desk's auto-file email rules (mailrule): who, which deal, label, when made, last filed.
// Logins are shown by team name only.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const day = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '-';
(async () => {
  const names = {}; (await db.collection('logins').get()).docs.forEach(d => { names[d.id.toLowerCase()] = (d.data() || {}).name || ''; });
  (await db.collection('members').get()).docs.forEach(d => { const m = dec(d.data()) || {}; const e = String(m.email || '').toLowerCase(); if (e && m.name) names[e] = names[e] || m.name; });
  const who = e => names[String(e || '').toLowerCase()] || ('(' + String(e || '').split('@')[0].slice(0, 2) + '…)');
  const tx = {};
  for (const c of ['transactions', 'archive']) (await db.collection(c).get()).docs.forEach(d => { const t = dec(d.data()) || {}; tx[d.id] = { a: String((t.f || {}).address || '').split(',')[0], st: (t.f || {}).status || '', arch: c === 'archive' }; });
  const rules = (await db.collection('mailrule').get()).docs.map(d => Object.assign({ id: d.id }, dec(d.data())));
  rules.sort((a, b) => (b.last || b.at || 0) - (a.last || a.at || 0));
  console.log('RULES ' + rules.length);
  for (const r of rules) {
    const t = tx[r.tx] || {};
    console.log([who(r.login), t.a || ('deal ' + r.tx), (t.st || '') + (t.arch ? ' (archived)' : ''), r.label || '', 'made ' + day(r.at), 'last filed ' + day(r.last), 'seen ' + (Array.isArray(r.seen) ? r.seen.length : 0), String(r.subject || r.subj || '').slice(0, 90)].join(' | '));
  }
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
