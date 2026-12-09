// Debug dump: one deal's critical dates and date-based tasks (Glenside).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
(async () => {
  for (const c of ['transactions', 'archive']) {
    const s = await db.collection(c).get();
    s.docs.forEach(d => { const t = dec(d.data()); const f = (t && t.f) || {};
      if (!/glenside/i.test(f.address || '')) return;
      console.log('DEAL', c, d.id, (f.address || '').split(',')[0], t.kind, f.status, 'acc=' + f.acceptance, 'day0=' + (f.day0_on ? f.day0 : ''), 'roll=' + f.roll, 'keys=' + Object.keys(d.data()).join('/'));
      (t.cont || []).forEach(x => console.log('  CONT', JSON.stringify(Object.fromEntries(Object.entries(x).filter(([k]) => !/^(note|hist)$/.test(k))))));
      (t.checklist || []).filter(i => !i.done).forEach(i => console.log('  TASK', JSON.stringify({ id: i.id, text: i.text, drv: i.drv, days: i.days, due: i.due, ms: i.ms, par: i.par, pub: i.pub })));
    });
  }
  process.exit(0);
})().catch(e => { console.error('ERR', e.message); process.exit(1); });
