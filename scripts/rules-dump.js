// Debug dump: server warnings in the last 90 minutes (counts by kind, addresses masked).
const cp = require('child_process');
const mask = s => String(s || '').replace(/[\w.+-]+@[\w.-]+/g, '[addr]');
const pt = t => t ? new Date(t).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', hour: 'numeric', minute: '2-digit' }) : '';
try {
  const since = new Date(Date.now() - 90 * 60e3).toISOString();
  const L = JSON.parse(cp.execSync(`gcloud logging read 'severity>=WARNING AND timestamp>="${since}"' --project tc-desk --limit 600 --format json`, { maxBuffer: 64 * 1024 * 1024 }).toString()); const by = {};
  L.forEach(e => { const fn = (e.resource && e.resource.labels && (e.resource.labels.service_name || e.resource.labels.function_name)) || '?'; const msg = mask(e.textPayload || (e.jsonPayload && (e.jsonPayload.message || JSON.stringify(e.jsonPayload))) || '').replace(/\s+/g, ' ').slice(0, 130); const k = fn + ' | ' + msg.replace(/[0-9a-f]{12,}/g, '#').replace(/\d+/g, 'N'); (by[k] = by[k] || { n: 0, first: e.timestamp, last: e.timestamp, ex: msg }); by[k].n++; if (e.timestamp < by[k].first) by[k].first = e.timestamp; if (e.timestamp > by[k].last) by[k].last = e.timestamp; });
  console.log('WARNINGS last 90 min', L.length);
  Object.entries(by).sort((a, b) => b[1].n - a[1].n).slice(0, 20).forEach(([k, v]) => console.log(v.n, '|', pt(v.first), '→', pt(v.last), '|', k.split(' | ')[0], '|', v.ex));
} catch (e) { console.log('LOGERR', String(e.message).slice(0, 300)); }
