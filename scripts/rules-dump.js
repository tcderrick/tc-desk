// Debug dump: where "Archives/..." property labels came from (deal label maps, auto-filing rules, TC Desk's label lookups).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const who = s => String(s || '').toLowerCase().split('@')[0].slice(0, 6) || '?';
const mask = o => JSON.stringify(o).replace(/"([^"@]+)@[^"]+"/g, (m, a) => '"' + a.slice(0, 6) + '"');
const PAST = /(^|[\/\s._-])(archive[sd]?|old|closed|done|past|dead|cancel+ed|expired|sold)([\/\s._-]|$)/i;
(async () => {
  console.log('== deals with a finished-folder label in their label map');
  for (const c of ['transactions', 'archive']) {
    const s = await db.collection(c).get();
    s.docs.forEach(d => { const t = dec(d.data()); const f = (t && t.f) || {};
      const m = f.gmail_labels || {}; const legacy = f.gmail_label || f.gmailLabel || '';
      const hit = Object.values(m).some(v => PAST.test(String(v).split('/').slice(0, -1).join('/'))) || PAST.test(String(legacy));
      const tele = /telegraph/i.test(f.address || '');
      if (hit || tele) console.log(c, (f.address || '').split(',')[0], t.kind || '', f.status || '', 'labels=' + mask(m), 'legacy=' + JSON.stringify(legacy));
    });
  }
  console.log('== auto-filing rules with a finished-folder label');
  (await db.collection('mailrule').get()).docs.forEach(d => { const r = d.data(); if (PAST.test(String(r.label || '').split('/').slice(0, -1).join('/'))) console.log(who(r.login), 'label=' + r.label, 'at=' + new Date(r.at || 0).toISOString().slice(0, 10), 'by=' + who(r.by)); });
  console.log('== TC Desk label lookups/creations (srv/gmlabel) in finished folders');
  const st = (await db.doc('srv/gmlabel').get()).data() || {};
  Object.keys(st.names || {}).forEach(k => { const i = k.indexOf('|'); const box = k.slice(0, i), nm = k.slice(i + 1); if (PAST.test(nm.split('/').slice(0, -1).join('/')) || /telegraph/i.test(nm)) console.log('mailbox=' + who(box), 'label=' + nm); });
  console.log('== mail prefs (parent folders)');
  const mp = ((await db.doc('settings/mailprefs').get()).data()) || {}; const v = dec(mp);
  Object.entries(v.value || v).forEach(([k, o]) => { if (o && typeof o === 'object') console.log(who(k), mask(o)); });
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
