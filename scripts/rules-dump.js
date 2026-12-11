// One-off: on 1547 Solitude, hide the second copy of each email that was filed twice (kept, flagged del so it can be brought back),
// and give the kept copy its email ID. Then a dry run for every other deal: how sure are the remaining duplicates.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
const db = admin.firestore();
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const addrOf = v => String(v || '').toLowerCase().replace(/.*</, '').replace(/>.*/, '').trim();
const nrm = v => String(v || '').replace(/&#39;|&quot;|&amp;|&lt;|&gt;/g, '').replace(/[^a-z0-9]/gi, '').toLowerCase().slice(0, 60);
(async () => {
  const names = {};
  for (const col of ['transactions', 'archive']) (await db.collection(col).get()).docs.forEach(d => { names[d.id] = ((dec(d.data()).f) || {}).address || d.id; });
  const docs = (await db.collection('fmail').get()).docs; const raw = {}; docs.forEach(d => raw[d.id] = d);
  const all = docs.map(d => Object.assign({}, dec(d.data()), { id: d.id })).filter(x => !x.del && x.tx);
  const g = {}; all.forEach(x => { const k = x.tx + '|' + addrOf(x.from) + '|' + String(x.subject || '').trim() + '|' + nrm(x.snippet); (g[k] = g[k] || []).push(x); });
  const clusters = [];
  Object.values(g).forEach(L => { if (L.length < 2) return; L.sort((a, b) => (a.date || 0) - (b.date || 0)); const C = []; L.forEach(x => { const c = C.find(c => Math.abs((c[0].date || 0) - (x.date || 0)) < 3 * 60e3); if (c) c.push(x); else C.push([x]); }); C.filter(c => c.length > 1).forEach(c => clusters.push(c)); });
  let fixed = 0, sure = 0, diff = 0; const rest = {};
  for (const c of clusters) {
    const ids = [...new Set(c.map(x => String(x.msgid || '').trim()).filter(Boolean))];
    const nm = names[c[0].tx] || c[0].tx;
    if (ids.length > 1) { diff += c.length - 1; continue; } // different email IDs: two real emails that look alike, leave them
    if (!/1547 solitude/i.test(nm)) { sure += c.length - 1; rest[nm] = (rest[nm] || 0) + c.length - 1; continue; }
    c.sort((a, b) => (a.at || 0) - (b.at || 0)); const keep = c[0];
    for (const x of c.slice(1)) {
      const merged = Object.assign({}, keep); ['msgid', 'refs', 'replyTo'].forEach(k => { if (!merged[k] && x[k]) merged[k] = x[k]; });
      const kr = raw[keep.id], xr = raw[x.id]; const kd = Object.assign({}, merged); delete kd.id; const xd = Object.assign({}, x, { del: true, delWhy: 'copy of ' + keep.id, delAt: Date.now() }); delete xd.id;
      await kr.ref.set(typeof kr.data().__json === 'string' ? { __json: JSON.stringify(kd) } : kd);
      await xr.ref.set(typeof xr.data().__json === 'string' ? { __json: JSON.stringify(xd) } : xd);
      fixed++; Object.assign(keep, merged);
    }
  }
  console.log('1547 Solitude: copies hidden', fixed);
  console.log('Other deals: exact copies (same or missing email ID)', sure, '| look-alikes with different email IDs (left alone)', diff);
  Object.entries(rest).sort((a, b) => b[1] - a[1]).forEach(([n, v]) => console.log(' ', v, '|', String(n).slice(0, 40)));
})().catch(e => { console.log('ERR', e.message); }).then(() => process.exit(0));
