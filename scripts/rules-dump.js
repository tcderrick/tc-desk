// Debug dump (read-only): why Cloud Functions can't copy deploy uploads. Shows service-agent roles and recent IAM / storage changes.
const { execSync } = require('child_process');
const run = c => { try { return execSync(c, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }); } catch (e) { return 'ERR ' + (e.stderr || e.message).slice(0, 800); } };
const mask = s => String(s).replace(/user:[^@\s"]+@[^\s",]+/g, 'user:<person>');
const pol = run('gcloud projects get-iam-policy tc-desk --format=json');
try {
  const p = JSON.parse(pol);
  p.bindings.forEach(b => { const m = b.members.filter(x => /gcf-admin-robot|serverless-robot|cloudbuild|compute@|gcp-sa-|appspot|github-deploy|firebase/.test(x)); if (m.length) console.log(b.role, '=>', m.join(', ')); });
} catch (e) { console.log('policy', mask(pol).slice(0, 600)); }
console.log('== uploads bucket IAM');
console.log(mask(run('gcloud storage buckets get-iam-policy gs://gcf-v2-uploads-836507322815.us-west2.cloudfunctions.appspot.com --format=json')).slice(0, 2500));
console.log('== IAM / bucket changes, last 3 days');
console.log(mask(run(`gcloud logging read 'protoPayload.methodName=("SetIamPolicy" OR "storage.setIamPermissions" OR "storage.buckets.update") AND timestamp>="2026-12-07T00:00:00Z"' --project tc-desk --limit 30 --format="value(timestamp,protoPayload.methodName,protoPayload.resourceName,protoPayload.authenticationInfo.principalEmail)"`)).slice(0, 4000));
console.log('== org policy constraints');
console.log(run('gcloud resource-manager org-policies list --project tc-desk --format="value(constraint)"').slice(0, 1500));
