// Debug dump: document reminder queues that are waiting (no names or addresses).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
(async () => {
  console.log('NOW', new Date().toISOString());
  const sn = await db.collection('sdq').where('pending', '>', 0).get();
  for (const d of sn.docs) { const x = dec(d.data()); let st = '?'; try { const t = await db.doc('transactions/' + x.txId).get(); const a = t.exists ? null : await db.doc('archive/' + x.txId).get(); const tx = t.exists ? dec(t.data()) : (a && a.exists ? dec(a.data()) : null); st = tx ? ((tx.f || {}).status + (tx.vault ? '/archived' : '') + (t.exists ? '' : '/in-archive') + ' hold=' + JSON.stringify(tx.sdHold || '')) : 'DEAL MISSING'; } catch (e) {}
    console.log('SDQ', d.id.slice(-8), 'deal=' + st, 'pending=' + x.pending, 'auto=' + x.auto, 'days=' + JSON.stringify(x.days), 'hour=' + x.hour, 'delay=' + x.delay, 'every=' + x.every, 'pause=' + (x.pause || ''), 'chg=' + (x.chg ? new Date(x.chg).toISOString().slice(0, 16) : ''), 'last=' + (x.last || ''), 'force=' + x.force, 'to=' + String(x.to || '').split(',').filter(Boolean).length, 'err=' + String(x.err || '').slice(0, 80), 'items=' + JSON.stringify((x.items || []).map(i => (i.sent || '-') + (i.files && i.files.length ? '+' + i.files.length + 'f' : ''))));
  }
  const all = await db.collection('sdq').get(); let stale = 0, miss = 0; for (const d of all.docs) { const x = dec(d.data()); if (!x.auto) continue; if (x.pending > 0) continue; stale++; } console.log('SDQ auto with nothing pending', stale, 'of', all.size);
  console.log('done');
})().catch(e => { console.error(String(e.stack || e).slice(0, 400)); process.exit(1); });
