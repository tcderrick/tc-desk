// Debug dump: the label folders in one teammate's Gmail (names and counts only), to see where a cancelled deal's label should go.
const fs = require('fs'), path = require('path'), Module = require('module');
(async () => {
  const file = path.join(__dirname, '../functions/index.js');
  const m = new Module(file, module); m.filename = file; m.paths = Module._nodeModulePaths(path.dirname(file));
  m._compile(fs.readFileSync(file, 'utf8') + '\nmodule.exports.__gmail = gmail; module.exports.__db = db; module.exports.__dec = dec;', file);
  const { __gmail: gmail, __db: db, __dec: dec } = m.exports;
  const mem = (await db.collection('members').get()).docs.map(d => dec(d.data()));
  for (const first of ['sheila']) {
    const box = (mem.find(x => new RegExp('^' + first, 'i').test(String(x.email || ''))) || {}).email; if (!box) { console.log('no mailbox for', first); continue; }
    const L = ((await gmail(box, 'labels')).labels || []).filter(l => l.type === 'user').map(l => l.name);
    console.log(first.toUpperCase(), 'labels', L.length);
    const par = {}; L.forEach(n => { const i = n.lastIndexOf('/'); const p = i > 0 ? n.slice(0, i) : '(top level)'; par[p] = (par[p] || 0) + 1; });
    Object.entries(par).sort((a, b) => b[1] - a[1]).forEach(([p, n]) => console.log('   folder', JSON.stringify(p), n));
    console.log('   top-level labels that hold others or look like folders:', JSON.stringify(L.filter(n => !n.includes('/')).filter(n => par[n] || /old|cancel|archiv|listing|transaction|closed/i.test(n))));
    console.log('   4902:', JSON.stringify(L.filter(n => /4902/.test(n))));
  }
  console.log('DONE'); process.exit(0);
})().catch(e => { console.log('ERR', String(e.message).slice(0, 500)); process.exit(0); });
