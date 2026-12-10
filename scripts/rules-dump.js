// Debug dump (read-only): the Cloud Functions upload bucket's settings, to see why deploy uploads vanish.
const admin = require('../functions/node_modules/firebase-admin');
admin.initializeApp({ projectId: 'tc-desk' });
(async () => {
  for (const name of ['gcf-v2-uploads-836507322815.us-west2.cloudfunctions.appspot.com', 'gcf-v2-sources-836507322815-us-west2']) {
    try {
      const b = admin.storage().bucket(name);
      const [m] = await b.getMetadata();
      console.log(name, JSON.stringify({ location: m.location, created: m.timeCreated, updated: m.updated, lifecycle: m.lifecycle, softDelete: m.softDeletePolicy, retention: m.retentionPolicy, versioning: m.versioning, labels: m.labels }));
      const [files] = await b.getFiles({ maxResults: 5 });
      console.log(' files:', files.map(f => f.name + ' ' + (f.metadata.timeCreated || '')).join(' | '));
    } catch (e) { console.log(name, 'ERR', e.code, e.message); }
  }
  process.exit(0);
})();
