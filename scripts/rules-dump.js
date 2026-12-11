// Debug dump: one deal's label records and each person's label folder settings, to see why a label landed in an old folder.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const who = s => String(s || '').split('@')[0].slice(0, 6);
const T = v => v ? new Date(typeof v === 'number' ? v : Date.parse(v)).toISOString().slice(0, 16) : '';
(async () => {
  const mp = await db.doc('settings/mailprefs').get(); const P = mp.exists ? dec(mp.data()) : {};
  Object.entries(P).forEach(([k, v]) => console.log('PREFS', who(k), JSON.stringify(v).slice(0, 600)));
  const ids = [];
  for (const c of ['transactions', 'archive']) { const sn = await db.collection(c).get();
    for (const d of sn.docs) { const t = dec(d.data()) || {}; const f = t.f || {}; if (!/4902 park/i.test(String(f.address || ''))) continue; ids.push(d.id);
      console.log('DEAL', c, d.id.slice(-6), t.kind || 'transaction', 'status=' + f.status, 'vault=' + !!t.vault, 'addr=' + f.address, 'accept=' + f.acceptance, 'canceled_on=' + (f.canceled_on || ''), 'stage_at=' + T(f.stage_at), 'created=' + T(t.createdAt), 'labels=' + JSON.stringify(Object.fromEntries(Object.entries(f.gmail_labels || {}).map(([k, v]) => [who(k), v])))); } }
  const fm = (await db.collection('fmail').get()).docs.map(d => dec(d.data())).filter(x => ids.includes(x.tx) || /4902 park/i.test(String(x.subject || '')));
  console.log('FMAIL for 4902 Park', fm.length); fm.sort((a, b) => (a.date || 0) - (b.date || 0)).slice(-12).forEach(x => console.log('  ', T(x.date), who(x.login), 'tx=' + String(x.tx).slice(-6), 'done=' + !!x.done, JSON.stringify(String(x.subject || '').slice(0, 50)), 'label=' + (x.label || x.lbl || '')));
  const mf = (await db.collection('mailfile').get()).docs.map(d => dec(d.data())).filter(x => ids.includes(x.tx) || /4902 park/i.test(String(x.subject || '') + String(x.label || '')));
  console.log('MAILFILE', mf.length); mf.forEach(x => console.log('  ', T(x.at), who(x.login), 'auto=' + !!x.auto, 'done=' + !!x.done, 'err=' + (x.err || ''), 'label=' + x.label, 'keys=' + Object.keys(x).join(',')));
  const ma = (await db.collection('mailact').get()).docs.map(d => dec(d.data())).filter(x => /4902|zzOLD|CANCEL/i.test(JSON.stringify(x)));
  console.log('MAILACT', ma.length); ma.slice(-15).forEach(x => console.log('  ', T(x.at), who(x.login), JSON.stringify(x).replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}/g, '[email]').slice(0, 400)));
  // every label name saved for this person on any deal, to see which folders she really uses
  const cnt = {}; for (const c of ['transactions', 'archive']) (await db.collection(c).get()).docs.forEach(d => { const t = dec(d.data()) || {}; const f = t.f || {}; Object.entries(f.gmail_labels || {}).forEach(([k, v]) => { if (!/^sheila/i.test(k)) return; const par = String(v).includes('/') ? String(v).slice(0, String(v).lastIndexOf('/')) : '(top)'; const key = par + ' | ' + (f.status || ''); cnt[key] = (cnt[key] || 0) + 1; }); });
  console.log('SHEILA folders by status ' + JSON.stringify(cnt));
  console.log('DONE');
})().catch(e => { console.log('ERR', e.message); process.exit(0); });
