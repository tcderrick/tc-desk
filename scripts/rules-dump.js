// Debug dump: (1) critical date rows on 2559 Park, (2) dry run: filed emails that are on the same deal twice (counts per deal, nothing changed).
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const addrOf = v => String(v || '').toLowerCase().replace(/.*</, '').replace(/>.*/, '').trim();
const nrm = v => String(v || '').replace(/&#39;|&quot;|&amp;|&lt;|&gt;/g, '').replace(/[^a-z0-9]/gi, '').toLowerCase().slice(0, 60);
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : '';
(async () => {
  const names = {};
  for (const col of ['transactions', 'archive']) (await db.collection(col).get()).docs.forEach(d => { const t = dec(d.data()); names[d.id] = (t.f || {}).address || d.id;
    if (col === 'transactions' && /2559 park/i.test(String((t.f || {}).address || ''))) { console.log('DEAL', (t.f || {}).address, 'status', (t.f || {}).status, 'acc', (t.f || {}).acceptance); (t.cont || []).forEach((c, i) => console.log(' ', i, JSON.stringify({ k: c.k, label: c.label, from: c.from, days: c.days, date: c.date, xreq: c.xreq, fu: c.fu, removed: c.removed, waived: c.waived, na: c.na, sent: c.sent }))); } });
  const all = (await db.collection('fmail').get()).docs.map(d => Object.assign({}, dec(d.data()), { id: d.id })).filter(x => !x.del && x.tx);
  console.log('FILED EMAILS', all.length);
  const g = {}; all.forEach(x => { const k = x.tx + '|' + addrOf(x.from) + '|' + String(x.subject || '').trim() + '|' + nrm(x.snippet); (g[k] = g[k] || []).push(x); });
  const byDeal = {}; let groups = 0, extra = 0, open = 0;
  Object.values(g).forEach(L => { if (L.length < 2) return; L.sort((a, b) => (a.date || 0) - (b.date || 0)); const C = []; L.forEach(x => { const c = C.find(c => Math.abs((c[0].date || 0) - (x.date || 0)) < 3 * 60e3); if (c) c.push(x); else C.push([x]); });
    C.filter(c => c.length > 1).forEach(c => { groups++; extra += c.length - 1; if (c.some(x => !x.done)) open++; const n = names[c[0].tx] || c[0].tx; (byDeal[n] = byDeal[n] || { n: 0, last: 0, open: 0 }); byDeal[n].n += c.length - 1; byDeal[n].last = Math.max(byDeal[n].last, ...c.map(x => x.at || 0)); if (c.some(x => !x.done)) byDeal[n].open++; }); });
  console.log('DUPLICATE GROUPS', groups, 'extra copies', extra, 'groups with a copy not done', open);
  Object.entries(byDeal).sort((a, b) => b[1].last - a[1].last).slice(0, 40).forEach(([n, v]) => console.log(' ', v.n, 'extra |', String(n).slice(0, 40), '| last filed', pt(v.last), '| not done', v.open));
  const noId = all.filter(x => !x.msgid).length; console.log('records without an email ID', noId, 'of', all.length, '; filed in the last 7 days without one:', all.filter(x => !x.msgid && (x.at || 0) > Date.now() - 7 * 864e5).length);
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
