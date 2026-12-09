// Debug dump: DocuSign envelopes that were also added to "Waiting on the other side" (reminders to the other side).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const norm = s => String(s || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
(async () => {
  let n = 0;
  console.log('cols', (await db.listCollections()).map(x => x.id).join(','));
  for (const c of ['transactions', 'archive']) {
    const s = await db.collection(c).get();
    s.docs.forEach(d => {
      const t = dec(d.data()); if (!t || t.del) return;
      const ds = (t.dsign || []).filter(x => x.st === 'sent');
      const oth = (t.sdocs || []).filter(x => x.side === 'oth');
      if (/arleda/i.test((t.f && t.f.address) || '')) console.log('ARLEDA', c, d.id, JSON.stringify({ ds: (t.dsign || []).map(x => [x.name, x.st, x.sentOn]), oth: oth.map(x => [x.name, x.sent, x.done]) }));
      oth.forEach(o => {
        const m = ds.find(x => norm(x.name) === norm(o.name));
        if (!m) return; n++;
        console.log([c, t.id, (t.f && t.f.address || '').split(',')[0], t.kind || '', (t.f && t.f.status) || '', 'doc=' + o.name, 'id=' + o.id, 'added=' + (o.sent || ''), 'dsSent=' + (m.sentOn || ''), 'done=' + !!o.done, 'reminded=' + ((o.rem || o.reminded || o.nrem || 0) ? JSON.stringify(o.rem || o.reminded || o.nrem) : '0'), 'keys=' + Object.keys(o).join('/')].join(' | '));
      });
    });
  }
  console.log('total', n);
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
