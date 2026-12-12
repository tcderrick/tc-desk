// Debug dump: are the teammates' mailboxes set up to notify the server when mail arrives (expiry dates and errors only).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '';
(async () => {
  const w = (await db.doc('srv/watchp').get()).data() || {};
  console.log('WATCH set at', pt(w.at)); Object.keys(w.exp || {}).forEach(k => console.log('  ', k.split('@')[0].slice(0, 3), 'expires', pt(w.exp[k]))); Object.keys(w.err || {}).forEach(k => console.log('  ERR', k.split('@')[0].slice(0, 3), String(w.err[k]).replace(/[\w.+-]+@[\w.-]+/g, '[addr]')));
  const sn = await db.collection('srv').get(); sn.docs.filter(d => /^rp_/.test(d.id)).forEach(d => { const x = d.data(); console.log('  cursor', d.id.slice(3, 6), 'at', pt(x.at), 'has id', !!x.hid, 'filed', x.filed || 0); });
  const s = (await db.doc('settings/srvstatus').get()).data() || {}; console.log('STATUS ok', s.ok, 'mailOk', s.mailOk, 'mailErr', String(s.mailErr || '').slice(0, 80), 'at', pt(s.at));
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
