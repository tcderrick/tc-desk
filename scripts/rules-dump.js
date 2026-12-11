// Debug dump: server log lines around one morning's scheduled send, to see what sent an email more than once.
const { execSync } = require('child_process');
const mask = s => String(s || '').replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}/g, m => m[0] + '***');
try {
  const f = 'timestamp>="2026-12-11T16:58:00Z" AND timestamp<="2026-12-11T17:24:00Z" AND (resource.labels.service_name="outsend" OR resource.labels.service_name="tick")';
  const out = execSync(`gcloud logging read '${f}' --project tc-desk --limit 400 --format="value(timestamp,resource.labels.service_name,severity,httpRequest.status,textPayload,jsonPayload.message)" --order asc`, { encoding: 'utf8', maxBuffer: 20e6 });
  const L = out.split('\n').filter(Boolean); console.log('LOG lines', L.length);
  const cnt = {}; L.forEach(l => { const p = l.split('\t'); const k = p[0].slice(11, 16) + ' ' + p[1]; cnt[k] = (cnt[k] || 0) + 1; });
  console.log('PER MINUTE ' + JSON.stringify(cnt));
  L.filter(l => { const p = l.split('\t'); return (p[4] || p[5] || '').trim() || /ERROR|WARNING/.test(p[2]); }).slice(0, 120).forEach(l => console.log('  ' + mask(l).slice(0, 300)));
} catch (e) { console.log('ERR', String(e.message).slice(0, 600)); }
console.log('DONE');
