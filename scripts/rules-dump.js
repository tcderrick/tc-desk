// Debug dump: email/checklist/note templates and each deal's Gmail label, to look for formatting problems and labels in the wrong folder.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const mask = s => String(s || '').replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}/g, m => m[0] + '***@' + m.split('@')[1].split('.')[0].slice(0, 2) + '***');
(async () => {
  for (const col of ['emailTemplates', 'checklistTemplates', 'noteTemplates']) { const sn = await db.collection(col).get();
    for (const d of sn.docs) { const t = dec(d.data()) || {}; console.log('TPL ' + JSON.stringify({ col, id: d.id, name: t.name, folder: t.folder, rep: t.rep, to: mask(t.to), cc: mask(t.cc), bcc: mask(t.bcc), subject: t.subject, body: mask(t.body), items: t.items, cd: t.cd, atts: (t.atts || []).length })); } }
  for (const id of ['mailprefs', 'statuses', 'sending', 'kinds']) { const s = await db.doc('settings/' + id).get(); let v = s.exists ? dec(s.data()) : null; if (id === 'sending' && v) v = { fmDoneProp: v.fmDoneProp, lblParent: v.lblParent, lparent: v.lparent, cparent: v.cparent, xparent: v.xparent, fileBase: mask(v.fileBase) }; console.log('SET ' + id + ' ' + mask(JSON.stringify(v))); }
  console.log('DONE');
})().catch(e => { console.log('ERR', e.message); process.exit(0); });
