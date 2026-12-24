// TC Desk server: sends team email from the TC mailbox, sends scheduled email on time,
// files mail sent to each deal's file address, and pushes notifications.
const { onDocumentWritten, onDocumentCreated } = require('firebase-functions/v2/firestore');
const { onSchedule } = require('firebase-functions/v2/scheduler');
const { onMessagePublished } = require('firebase-functions/v2/pubsub');
const { onRequest } = require('firebase-functions/v2/https');
const { setGlobalOptions } = require('firebase-functions/v2');
const admin = require('firebase-admin');

admin.initializeApp();
const db = admin.firestore();
const PROJECT = process.env.GCLOUD_PROJECT || 'tc-desk';
const SA = `tc-desk-mail@${PROJECT}.iam.gserviceaccount.com`;
const TOPIC = 'gmail-in';
const APP_URL = 'https://app.derrick.club';
const SCOPES = ['https://www.googleapis.com/auth/gmail.send', 'https://www.googleapis.com/auth/gmail.readonly'];
const ADMINS = String(process.env.ADMINS || '').split(',').map(s => s.trim().toLowerCase()).filter(Boolean);

setGlobalOptions({ region: 'us-west2', serviceAccount: SA, maxInstances: 3, cpu: 'gcf_gen1' });
// Gmail, Calendar and Drive sometimes answer 429 or 503 when several things happen at once. Wait a moment and try again (up to 3 times).
const _fetch0 = globalThis.fetch;
globalThis.fetch = async (u, o) => {
  const g = /googleapis\.com/.test(String(u)); const reusable = !o || o.body == null || typeof o.body === 'string' || Buffer.isBuffer(o.body);
  for (let i = 0; ; i++) {
    const r = await _fetch0(u, o);
    if (!g || !reusable || i >= 3 || (r.status !== 429 && r.status !== 503)) return r;
    await new Promise(z => setTimeout(z, 700 * Math.pow(2, i) + Math.floor(Math.random() * 400)));
  }
} // cpu sized to memory (a 256MB job gets a slice of a CPU, not a whole one): same speed for these small jobs, a fraction of the cost;

/* ---------- helpers ---------- */
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;
const hasNested = (v, inArr) => {
  if (Array.isArray(v)) { if (inArr) return true; return v.some(x => hasNested(x, true)); }
  if (v && typeof v === 'object') return Object.values(v).some(x => hasNested(x, false));
  return false;
};
const enc = d => hasNested(d, false) ? { __json: JSON.stringify(d) } : d;
const clean = o => JSON.parse(JSON.stringify(o));
const addrOf = v => String(v || '').toLowerCase().replace(/.*</, '').replace(/>.*/, '').trim();
const splitList = v => String(v || '').split(/[,;\n]/).map(x => x.trim()).filter(Boolean);
const _setC = {};
async function setting(id) { const c = _setC[id]; if (c && Date.now() - c.at < 60e3) return c.v; const s = await db.doc('settings/' + id).get(); const v = s.exists ? dec(s.data()) : {}; _setC[id] = { v, at: Date.now() }; return v; }
const mailboxOf = cfg => addrOf(cfg.fileBase) || ADMINS[0] || '';
const _teamC = {};
/* ---------- quick sync: devices fetch only what changed since their last visit ----------
   Docs in these lists carry _u (server time of the last write). A delete leaves tomb/<list>__<id>. */
const SYNC_COLS = new Set(['transactions', 'archive', 'fmail', 'chat', 'outbox', 'contacts', 'mailnote', 'mailfu']);
(() => {
  const { FieldValue } = require('firebase-admin/firestore');
  const DR = admin.firestore.DocumentReference.prototype; const _set = DR.set, _upd = DR.update, _del = DR.delete;
  const on = ref => ref && ref.parent && SYNC_COLS.has(ref.parent.id);
  DR.set = function (data, opt) { if (on(this) && data && typeof data === 'object') data = Object.assign({}, data, { _u: FieldValue.serverTimestamp() }); return _set.call(this, data, opt); };
  DR.update = function (data, ...rest) { if (on(this) && data && typeof data === 'object' && !rest.length) data = Object.assign({}, data, { _u: FieldValue.serverTimestamp() }); return _upd.call(this, data, ...rest); };
  DR.delete = function (...a) {
    const ref = this; const r = _del.apply(this, a);
    if (on(ref)) r.then(() => { const base = ref.parent.parent ? ref.parent.parent.path + '/' : ''; return _set.call(db.doc(base + 'tomb/' + ref.parent.id + '__' + ref.id), { p: ref.parent.path, id: ref.id, _u: FieldValue.serverTimestamp() }); }).catch(() => {});
    return r;
  };
})();
/* Quick sync safety net: a write that didn't stamp _u (an app that hasn't reloaded since the update,
   a bulk import) gets stamped here, so every device's quick sync picks it up. A delete gets its tomb. */
async function syncStamp(ev) {
  const col = ev.params.col; if (!SYNC_COLS.has(col)) return;
  const { FieldValue } = require('firebase-admin/firestore');
  const b = ev.data && ev.data.before, a = ev.data && ev.data.after; if (!a) return;
  const isTs = v => v && typeof v.toMillis === 'function';
  if (!a.exists) {
    const ref = a.ref; const now = await ref.get().catch(() => null); if (now && now.exists) return;
    const base = ev.params.w ? `ws/${ev.params.w}/` : '';
    const tref = db.doc(`${base}tomb/${col}__${ev.params.id}`); const t = await tref.get().catch(() => null);
    if (t && t.exists) return;
    await tref.set({ p: ref.parent.path, id: ev.params.id, _u: FieldValue.serverTimestamp() }).catch(() => {});
    return;
  }
  const au = a.get('_u'), bu = b && b.exists ? b.get('_u') : null;
  if (isTs(au) && !(isTs(bu) && au.isEqual(bu))) return;
  await a.ref.update({ _u: FieldValue.serverTimestamp() }).catch(() => {});
}
exports.syncStamp = onDocumentWritten({ document: '{col}/{id}', memory: '256MiB' }, syncStamp);
exports.syncStampWs = onDocumentWritten({ document: 'ws/{w}/{col}/{id}', memory: '256MiB' }, syncStamp);
async function isTeam(email) {
  if (!email) return false; if (ADMINS.includes(email)) return true;
  const c = _teamC[email]; if (c && Date.now() - c.at < 10 * 60e3) return c.v; // every mail request asks; remember for 10 minutes
  const s = await db.doc('logins/' + email).get(); _teamC[email] = { v: s.exists, at: Date.now() }; return s.exists;
}
async function status(patch) {
  const ref = db.doc('settings/srvstatus'); const cur = (await ref.get()).data() || {};
  const next = Object.assign({}, cur, patch, { id: 'srvstatus' });
  const keys = ['ok', 'sendOk', 'mailOk', 'watchOk', 'err', 'mailErr', 'watchErr', 'outErr', 'box', 'clientId', 'archErr'];
  const changed = keys.some(k => JSON.stringify(cur[k]) !== JSON.stringify(next[k]));
  if (changed || !cur.at || Date.now() - cur.at > 10 * 60e3) { next.at = Date.now(); next.updatedAt = Date.now(); await ref.set(clean(next)); }
}

/* ---------- Google tokens (no keys: the server signs its own requests) ---------- */
async function saToken() {
  const r = await fetch('http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token', { headers: { 'Metadata-Flavor': 'Google' } });
  if (!r.ok) throw new Error('metadata token ' + r.status); return (await r.json()).access_token;
}

/* ---------- each person's own Google connection ----------
   Someone outside the team's Google Workspace (a gmail.com address, another company) connects their own Google
   account on Google's consent screen. Google hands the server a long-lived key for that one account; it is kept in
   srv/ (the app cannot read it) and can be withdrawn from Settings or from the person's Google account.
   A connected person's mailbox is used through their own key. Everyone else keeps going through the team's
   Workspace access exactly as before. Off until srv/gclient = { id, secret } holds the Google sign-in client. */
const G_OWN = ['openid', 'email', 'https://www.googleapis.com/auth/gmail.modify', 'https://www.googleapis.com/auth/gmail.settings.basic', 'https://www.googleapis.com/auth/calendar.events', 'https://www.googleapis.com/auth/drive.file'];
const G_HOSTS = ['app.derrick.club', PROJECT + '.web.app'];
const gKey = email => 'gtok_' + String(email || '').toLowerCase().replace(/[^\w.@+-]/g, '_');
let _gcl = { at: 0, v: null }; const _gtC = {};
async function gClient() {
  if (Date.now() - _gcl.at < 5 * 60e3) return _gcl.v;
  let v = null; try { const d = (await db.doc('srv/gclient').get()).data(); if (d && d.id && d.secret) v = { id: String(d.id).trim(), secret: String(d.secret).trim() }; } catch (e) {}
  _gcl = { at: Date.now(), v }; return v;
}
// what was granted covers what is asked for (gmail.modify includes reading and sending)
function gCovers(granted, want) {
  const G = new Set(String(granted || '').split(/\s+/).filter(Boolean)); const MOD = 'https://www.googleapis.com/auth/gmail.modify';
  return (want || []).every(x => G.has(x) || (/\/auth\/gmail\.(send|readonly|labels|compose|insert)$/.test(x) && G.has(MOD)));
}
const gB64 = b => Buffer.from(b).toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
function gState(secret, o) { const body = gB64(JSON.stringify(o)); return body + '.' + gB64(require('crypto').createHmac('sha256', secret).update(body).digest()); }
function gStateOk(secret, st, maxAgeMs) {
  const [body, sig] = String(st || '').split('.'); if (!body || !sig) return null;
  const good = gB64(require('crypto').createHmac('sha256', secret).update(body).digest());
  const a = Buffer.from(sig), b = Buffer.from(good); if (a.length !== b.length || !require('crypto').timingSafeEqual(a, b)) return null;
  let o; try { o = JSON.parse(Buffer.from(body.replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString()); } catch (e) { return null; }
  if (!o || !o.e || !o.t || Date.now() - o.t > (maxAgeMs || 15 * 60e3) || Date.now() < o.t - 60e3) return null; return o;
}
// an access token from the person's own connection, or null when they have none (or it does not cover the ask)
async function ownTok(sub, want) {
  sub = String(sub || '').toLowerCase(); if (!sub) return null;
  let c = _gtC[sub];
  if (!c || Date.now() - c.at > 5 * 60e3) { let d = null; try { d = (await db.doc('srv/' + gKey(sub)).get()).data() || null; } catch (e) {} c = _gtC[sub] = { at: Date.now(), d }; }
  const d = c.d; if (!d || !d.rt || d.bad || !gCovers(d.scope, want)) return null;
  if (c.tok && c.exp > Date.now() + 120e3) return c.tok;
  const cl = await gClient(); if (!cl) return null;
  const r = await fetch('https://oauth2.googleapis.com/token', { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'refresh_token', refresh_token: d.rt, client_id: cl.id, client_secret: cl.secret }) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) {
    // withdrawn at Google or expired: remember that, so Settings can say "connect again"
    if (j.error === 'invalid_grant') { try { await db.doc('srv/' + gKey(sub)).set({ bad: true, badAt: Date.now() }, { merge: true }); } catch (e) {} delete _gtC[sub]; }
    console.warn('own google token', sub.split('@')[1] || '', j.error || r.status); return null;
  }
  c.tok = j.access_token; c.exp = Date.now() + Math.max(60, (+j.expires_in || 3600) - 100) * 1000; return c.tok;
}
async function gApi(login, act, req, res) {
  const cl = await gClient(); const ref = db.doc('srv/' + gKey(login));
  if (act === 'status') { const d = (await ref.get()).data(); res.json({ ready: !!cl, connected: !!(d && d.rt && !d.bad), expired: !!(d && d.bad), at: (d && d.at) || 0, scope: (d && d.scope) || '' }); return; }
  if (act === 'off') {
    const d = (await ref.get()).data();
    if (d && d.rt) { try { await fetch('https://oauth2.googleapis.com/revoke', { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ token: d.rt }) }); } catch (e) {} }
    await ref.delete().catch(() => {}); delete _gtC[login]; res.json({ ok: true }); return;
  }
  if (act === 'start') {
    if (!cl) { res.status(412).json({ error: 'Google connections are not set up on the server yet' }); return; }
    const h = String(req.get('x-forwarded-host') || req.get('host') || '').toLowerCase(); const host = G_HOSTS.includes(h) ? h : G_HOSTS[0];
    const redirect = 'https://' + host + '/api/gcb';
    const state = gState(cl.secret, { e: login, t: Date.now(), r: redirect, n: require('crypto').randomBytes(8).toString('hex') });
    const q = new URLSearchParams({ client_id: cl.id, redirect_uri: redirect, response_type: 'code', scope: G_OWN.join(' '), access_type: 'offline', prompt: 'consent', include_granted_scopes: 'true', login_hint: login, state });
    res.json({ url: 'https://accounts.google.com/o/oauth2/v2/auth?' + q.toString() }); return;
  }
  res.status(400).json({ error: 'Unknown request' });
}
const gPage = (title, msg) => `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TC Desk</title><body style="font:16px/1.5 system-ui,sans-serif;max-width:460px;margin:15vh auto;padding:0 20px;color:#1d2433"><h2 style="margin:0 0 8px">${title}</h2><p>${msg}</p><p><a href="/#v=settings">Back to TC Desk</a></p></body>`;
// Google sends the person back here after the consent screen
async function gCallback(req, res) {
  res.set('Cache-Control', 'no-store'); const esc2 = v => String(v || '').replace(/[&<>"']/g, '');
  try {
    const cl = await gClient(); if (!cl) { res.status(412).send(gPage('Not set up yet', 'Google connections are not set up on the server yet.')); return; }
    if (req.query.error) { res.status(200).send(gPage('Not connected', 'Google did not finish the connection (' + esc2(req.query.error) + '). Nothing was changed.')); return; }
    const st = gStateOk(cl.secret, req.query.state); if (!st || !req.query.code) { res.status(400).send(gPage('That link has expired', 'Start the connection again from Settings in TC Desk.')); return; }
    const r = await fetch('https://oauth2.googleapis.com/token', { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'authorization_code', code: String(req.query.code), client_id: cl.id, client_secret: cl.secret, redirect_uri: st.r }) });
    const j = await r.json().catch(() => ({}));
    if (!r.ok) { console.warn('google connect', j.error || r.status); res.status(400).send(gPage('Not connected', 'Google did not accept the connection. Start again from Settings in TC Desk.')); return; }
    let who = {}; try { who = JSON.parse(Buffer.from(String(j.id_token || '').split('.')[1] || '', 'base64').toString()); } catch (e) {}
    const email = String(who.email || '').toLowerCase();
    if (!email || who.email_verified === false || email !== String(st.e).toLowerCase()) {
      if (j.refresh_token || j.access_token) { try { await fetch('https://oauth2.googleapis.com/revoke', { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ token: j.refresh_token || j.access_token }) }); } catch (e) {} }
      res.status(400).send(gPage('Wrong Google account', 'Pick the Google account that matches your TC Desk sign-in, then try again from Settings.')); return;
    }
    if (!j.refresh_token) { res.status(400).send(gPage('Not connected', 'Google did not return a lasting connection. Start again from Settings in TC Desk.')); return; }
    await db.doc('srv/' + gKey(email)).set({ email, rt: j.refresh_token, scope: String(j.scope || ''), at: Date.now() });
    delete _gtC[email];
    res.status(200).send(gPage('Google connected', 'TC Desk can now work with ' + esc2(email) + '. You can disconnect any time in Settings.'));
  } catch (e) { console.warn('google callback', e.message); res.status(500).send(gPage('Something went wrong', 'Please try again from Settings in TC Desk.')); }
}
exports._gTest = { gState, gStateOk, gCovers, gKey };
const tokCache = {};
const DRIVE_SCOPE = 'https://www.googleapis.com/auth/drive.file';
async function mailToken(sub, scopes) {
  { const own = await ownTok(sub, scopes || SCOPES); if (own) return own; }
  const sc = (scopes || SCOPES).join(' '); const ck = sub + '|' + sc;
  const c = tokCache[ck]; if (c && c.exp > Date.now() + 120e3) return c.t;
  const now = Math.floor(Date.now() / 1000);
  const claims = { iss: SA, sub, scope: sc, aud: 'https://oauth2.googleapis.com/token', iat: now, exp: now + 3600 };
  const r = await fetch(`https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/${SA}:signJwt`, {
    method: 'POST', headers: { Authorization: 'Bearer ' + await saToken(), 'Content-Type': 'application/json' }, body: JSON.stringify({ payload: JSON.stringify(claims) })
  });
  const j = await r.json(); if (!r.ok) throw new Error('Could not sign: ' + ((j.error && j.error.message) || r.status));
  const r2 = await fetch('https://oauth2.googleapis.com/token', { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams({ grant_type: 'urn:ietf:params:oauth:grant-type:jwt-bearer', assertion: j.signedJwt }) });
  const j2 = await r2.json();
  if (!r2.ok) { const e = new Error((scopes ? 'Google Workspace has not allowed TC Desk to use Google Drive yet' : 'Google Workspace has not allowed TC Desk to use this mailbox yet') + ' (' + (j2.error_description || j2.error || r2.status) + ')'); e.code = 'dwd'; throw e; }
  tokCache[ck] = { t: j2.access_token, exp: Date.now() + 3500e3 }; return j2.access_token;
}
async function gmail(box, path, opt = {}) {
  const url = path.startsWith('http') ? path : 'https://gmail.googleapis.com/gmail/v1/users/me/' + path;
  const r = await fetch(url, Object.assign({}, opt, { headers: Object.assign({ Authorization: 'Bearer ' + await mailToken(box) }, opt.json ? { 'Content-Type': 'application/json' } : {}, opt.headers || {}), body: opt.json ? JSON.stringify(opt.json) : opt.body }));
  if (!r.ok) { let m = ''; try { m = (await r.json()).error.message } catch (e) {} const e = new Error(m || ('Gmail ' + r.status)); e.status = r.status; throw e; }
  return r.json();
}

/* ---------- building and sending email ---------- */
const b64 = s => Buffer.from(String(s), 'utf8').toString('base64');
const wrap76 = s => s.replace(/.{1,76}/g, m => m + '\r\n');
const hdr = s => /[^\x20-\x7e]/.test(s) ? '=?UTF-8?B?' + b64(s) + '?=' : s;
const addrHdr = list => splitList(list).map(a => { const m = /^(.*)<([^>]+)>$/.exec(a); return m && m[1].trim() ? hdr(m[1].trim().replace(/^"|"$/g, '')) + ' <' + m[2].trim() + '>' : a; }).join(', ');
function buildMime({ from, to, cc, bcc, subject, html, text, files, replyTo }) {
  const imgs = []; let n = 0;
  html = String(html || '').replace(/src=(["'])data:(image\/[a-z+.-]+);base64,([^"']+)\1/gi, (all, q, type, data) => { const id = 'img' + (++n) + '.' + Date.now().toString(36) + '@tcdesk'; imgs.push({ id, type, data }); return `src=${q}cid:${id}${q}`; });
  const R = 'rel_' + Date.now().toString(36), A = 'alt_' + Math.random().toString(36).slice(2), M = 'mix_' + Math.random().toString(36).slice(2);
  const att = files || []; const L = [];
  if (from) L.push('From: ' + addrHdr(from));
  L.push('To: ' + addrHdr(to)); if (cc) L.push('Cc: ' + addrHdr(cc)); if (bcc) L.push('Bcc: ' + addrHdr(bcc));
  if (replyTo) L.push('Reply-To: ' + addrHdr(replyTo));
  L.push('Subject: ' + hdr(subject || ''), 'MIME-Version: 1.0');
  if (att.length) L.push(`Content-Type: multipart/mixed; boundary="${M}"`, '', `--${M}`);
  L.push(`Content-Type: multipart/related; boundary="${R}"`, '', `--${R}`, `Content-Type: multipart/alternative; boundary="${A}"`, '', `--${A}`,
    'Content-Type: text/plain; charset="UTF-8"', 'Content-Transfer-Encoding: base64', '', wrap76(b64(text || '')),
    `--${A}`, 'Content-Type: text/html; charset="UTF-8"', 'Content-Transfer-Encoding: base64', '', wrap76(b64(html || '')), `--${A}--`);
  imgs.forEach((im, k) => { const fn = 'image' + (k + 1) + '.' + ((im.type.split('/')[1] || 'png').replace('jpeg', 'jpg').replace(/[^a-z0-9]/gi, '') || 'png'); L.push(`--${R}`, `Content-Type: ${im.type}; name="${fn}"`, 'Content-Transfer-Encoding: base64', `Content-ID: <${im.id}>`, `Content-Disposition: inline; filename="${fn}"`, '', wrap76(im.data.replace(/\s+/g, ''))); });
  L.push(`--${R}--`);
  att.forEach(f => { const nm = String(f.name || 'file').replace(/["\r\n]/g, ''); const en = /[^\x20-\x7e]/.test(nm) ? `filename*=UTF-8''${encodeURIComponent(nm)}` : `filename="${nm}"`;
    L.push(`--${M}`, `Content-Type: ${f.type || 'application/octet-stream'}; name="${hdr(nm)}"`, 'Content-Transfer-Encoding: base64', `Content-Disposition: attachment; ${en}`, '', wrap76(String(f.data || '').replace(/\s+/g, ''))); });
  if (att.length) L.push(`--${M}--`);
  L.push(''); return L.join('\r\n');
}
async function sendOne(m, byEmail, cfg) {
  const box = mailboxOf(cfg); if (!box) throw new Error('No team mailbox is set');
  const allowed = splitList(cfg.from);
  let from = m.from || '';
  if (allowed.length) { if (!allowed.some(a => addrOf(a) === addrOf(from))) from = allowed[0]; } else from = box;
  let cc = m.cc || ''; const ccTo = String(cfg.ccTo || '').trim();
  if (!m.noCc && cfg.cc && ccTo && byEmail !== ccTo.toLowerCase() && !(String(m.to) + ',' + cc + ',' + String(m.bcc || '')).toLowerCase().includes(ccTo.toLowerCase())) cc = cc ? cc + ', ' + ccTo : ccTo;
  if (!splitList(m.to).length && !splitList(cc).length && !splitList(m.bcc).length) throw new Error('Add at least one recipient');
  // Portal invites carry %%SIGNIN_LINK%%: swap in a one-tap sign-in link for the person it's addressed to.
  if (/%%SIGNIN_LINK%%/.test(String(m.html || '') + String(m.text || ''))) {
    const who = addrOf(splitList(m.to)[0]); let link = APP_URL + '/';
    try { if (who) link = await admin.auth().generateSignInWithEmailLink(who, { url: APP_URL + '/?le=' + encodeURIComponent(who), handleCodeInApp: true }); } catch (e) { console.warn('invite link', e.message); }
    const r = s => String(s || '').split('%%SIGNIN_LINK%%').join(link);
    m = Object.assign({}, m, { html: r(m.html), text: r(m.text) });
  }
  const mime = buildMime({ from, to: m.to || '', cc, bcc: m.bcc || '', subject: m.subject || '', html: m.html || '', text: m.text || '', files: m.files || [], replyTo: m.replyTo || '' });
  const r = await gmail(box, 'https://gmail.googleapis.com/upload/gmail/v1/users/me/messages/send?uploadType=media', { method: 'POST', body: mime, headers: { 'Content-Type': 'message/rfc822' } });
  return { id: r.id, thread: r.threadId || '', box, from, cc };
}

/* ---------- scheduled and queued email ---------- */
async function getOutAtt(o) {
  const files = [];
  for (let i = 0; i < (o.att || []).length; i++) {
    const a = o.att[i]; let d = '';
    for (let c = 0; c < (a.n || 0); c++) { const x = await db.doc(`outatt/${o.id}_${i}_${c}`).get(); if (!x.exists) throw new Error('An attachment is missing (' + a.name + ')'); d += dec(x.data()).d || ''; }
    files.push({ name: a.name, type: a.type, data: d });
  }
  return files;
}
// "Send now" emails carry the sender's computer clock. A clock a few seconds fast used to look like a send time in the future,
// so the email sat until the 5 minute sweep. Send-now emails are treated as due when they are within two minutes.
const dueSlack = o => (o && o.direct ? 120000 : 5000);
async function sendDoc(ref, cfg) {
  // One send per outbox email, whatever happens to its status afterwards. A browser holding an older copy can write "queued"
  // back over "sent"; the marker in outsent/ is only ever written here, so a second send is refused and the status is put right.
  const mref = db.doc('outsent/' + ref.id);
  const claimed = await db.runTransaction(async tr => {
    const s = await tr.get(ref); if (!s.exists) return null; const o = Object.assign(dec(s.data()), { id: ref.id });
    if (o.st !== 'queued' || !o.sendAt || o.sendAt > Date.now() + dueSlack(o)) return null;
    const mk = await tr.get(mref); const m = mk.exists ? (mk.data() || {}) : null;
    if (m && !((+o.again || 0) > (+m.at || 0))) { o.st = 'sent'; o.sentAt = m.sentAt || m.at || Date.now(); o.srv = true; delete o.err; tr.set(ref, enc(clean(o))); console.warn('outbox: refused a repeat send of', ref.id); return null; }
    o.st = 'sending'; o.sAt = Date.now(); tr.set(ref, enc(clean(o))); tr.set(mref, { at: Date.now() }); return o;
  });
  if (!claimed) return false;
  const o = claimed;
  try {
    const files = await getOutAtt(o);
    const r = await sendOne({ from: o.from, to: o.to, cc: o.cc, bcc: o.bcc, subject: o.subject, html: o.html, text: o.text, files }, String(o.by || '').toLowerCase(), cfg || await setting('sending'));
    o.st = 'sent'; o.sentAt = Date.now(); o.sentFrom = r.from; o.cc = r.cc; o.srv = true; delete o.err;
    await ref.set(enc(clean(o))); await mref.set({ at: o.sAt || Date.now(), sentAt: o.sentAt }).catch(() => {});
    if (o.txId && r.thread) await sentTidy(r.box, r.id, r.thread, o.txId);
    for (let i = 0; i < (o.att || []).length; i++) for (let c = 0; c < (o.att[i].n || 0); c++) await db.doc(`outatt/${o.id}_${i}_${c}`).delete().catch(() => {});
    return true;
  } catch (e) { o.st = 'failed'; o.err = e.message || 'Could not send'; await mref.delete().catch(() => {}); await ref.set(enc(clean(o))); try { await sendFailNotify(o); } catch (x) { console.warn('fail notice', x.message); } return false; }
}
async function sendDue(cfg) {
  const snap = await db.collection('outbox').where('st', '==', 'queued').get(); let n = 0;
  for (const d of snap.docs) { const o = dec(d.data()); if (o.sendAt && o.sendAt <= Date.now() + (o.direct ? dueSlack(o) : 0)) { if (await sendDoc(d.ref, cfg)) n++; } }
  return n;
}
// "Send" in TC Desk drops the email in the outbox with the time set to now; this sends it within seconds.
exports.outSend = onDocumentWritten({ document: 'outbox/{id}', memory: '512MiB', timeoutSeconds: 120 }, async ev => {
  const after = ev.data && ev.data.after; if (!after || !after.exists) return;
  const o = dec(after.data()); if (o.st !== 'queued' || !o.sendAt || o.sendAt > Date.now() + dueSlack(o)) return;
  await sendDoc(after.ref);
});

/* ---------- file email: mail sent to each deal's address ---------- */
let codeCache = { at: 0, map: {} };
async function dealCodes() {
  if (Date.now() - codeCache.at < 6 * 3600e3) return codeCache.map;
  const map = {};
  for (const col of ['transactions', 'archive']) {
    const s = await db.collection(col).get();
    s.docs.forEach(d => { const t = dec(d.data()); const f = (t && t.f) || {}; if (f.file_code) map[String(f.file_code).toLowerCase()] = { id: d.id, addr: f.address || '' }; });
  }
  codeCache = { at: Date.now(), map }; return map;
}
const b64u = s => String(s || '').replace(/-/g, '+').replace(/_/g, '/');
const txt = s => { try { return Buffer.from(b64u(s), 'base64').toString('utf8'); } catch (e) { return ''; } };
function walk(p, o) {
  if (!p) return o; const mt = (p.mimeType || '').toLowerCase(); const hd = {}; (p.headers || []).forEach(h => hd[h.name.toLowerCase()] = h.value);
  const disp = (hd['content-disposition'] || '').toLowerCase();
  // small pictures placed inside the message (signatures, logos): remembered so the stored copy can show them
  if (/^image\//.test(mt) && hd['content-id'] && p.body && (p.body.attachmentId || p.body.data) && (p.body.size || 0) < 200000 && (/^inline/.test(disp) || !p.filename)) (o.inl = o.inl || []).push({ cid: String(hd['content-id']).replace(/[<>\s]/g, ''), type: mt, aid: p.body.attachmentId || '', data: p.body.data || '' });
  if (p.filename && p.body && (p.body.attachmentId || p.body.data)) {
    const inlineImg = /^inline/.test(disp) && hd['content-id'] && /^image\//.test(mt) && (p.body.size || 0) < 200000;
    if (!inlineImg) o.atts.push({ name: p.filename, type: mt, size: p.body.size || 0, aid: p.body.attachmentId || '', data: p.body.data || '' });
  } else if (mt === 'text/html' && p.body && p.body.data && !o.html) o.html = txt(p.body.data);
  else if (mt === 'text/plain' && p.body && p.body.data && !o.text) o.text = txt(p.body.data);
  (p.parts || []).forEach(x => walk(x, o)); return o;
}
// Put small in-message pictures into the stored HTML itself, so File email shows them to the whole team.
async function inlineCids(box, id, o, html) {
  if (!html || !/cid:/i.test(html) || !(o.inl || []).length) return html;
  let budget = 600000 - html.length;
  for (const im of o.inl) {
    try {
      const esc = im.cid.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); if (!new RegExp('cid:' + esc, 'i').test(html)) continue;
      let d = im.data; if (!d && im.aid) d = (await gmail(box, `messages/${id}/attachments/${im.aid}`)).data;
      d = b64u(d || '').replace(/\s+/g, ''); if (!d || d.length > budget) continue;
      budget -= d.length; html = html.replace(new RegExp('cid:' + esc, 'gi'), 'data:' + im.type + ';base64,' + d);
    } catch (e) { console.warn('inline image', e.message); }
  }
  return html;
}
function boxRe(box) {
  const i = box.indexOf('@'); const q = s => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(q(box.slice(0, i)) + '\\+([a-z0-9-]+)@' + q(box.slice(i + 1)), 'gi');
}
const INTAKE = { listing: 'listing', listings: 'listing', transaction: 'transaction', transactions: 'transaction', expense: 'expense', expenses: 'expense' };
// tc+expense@: a receipt or bill for Derrick's private Analytics page (fin/ is readable only by the admin login).
async function expenseOne(box, id) {
  const fid = 'exp_in_' + id; const ref = db.doc('fin/' + fid);
  if ((await ref.get()).exists) return;
  const m = await gmail(box, `messages/${id}?format=full`);
  const hd = {}; ((m.payload && m.payload.headers) || []).forEach(h => hd[h.name.toLowerCase()] = h.value);
  const o = walk(m.payload, { html: '', text: '', atts: [] }); const photos = [];
  for (let i = 0; i < o.atts.length && photos.length < 10; i++) {
    const a = o.atts[i]; if (a.size > 15 * 1048576) continue;
    try {
      let d = a.data; if (!d && a.aid) d = (await gmail(box, `messages/${id}/attachments/${a.aid}`)).data;
      d = b64u(d || '').replace(/\s+/g, ''); const n = Math.max(1, Math.ceil(d.length / 700000)); const key = 'e' + id + '_' + i;
      for (let c = 0; c < n; c++) await db.doc(`finatt/${key}_${c}`).set({ id: `${key}_${c}`, d: d.slice(c * 700000, (c + 1) * 700000) });
      photos.push({ key, name: a.name, type: a.type, n });
    } catch (e) { console.error('expense att', e.message); }
  }
  const from = hd.from || ''; const who = (/^\s*"?([^"<]*?)"?\s*</.exec(from) || [])[1] || addrOf(from);
  const body = (o.text || String(o.html || '').replace(/<style[\s\S]*?<\/style>/gi, '').replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&')).replace(/\s+/g, ' ').trim();
  const subj = hd.subject || '';
  const mm = /\$\s?([0-9][0-9,]*(?:\.[0-9]{2})?)/.exec(subj) || /(?:total|amount|paid|charged)[^$0-9]{0,30}\$?\s?([0-9][0-9,]*\.[0-9]{2})/i.exec(body) || /\$\s?([0-9][0-9,]*\.[0-9]{2})/.exec(body);
  const amount = mm ? +mm[1].replace(/,/g, '') : 0;
  let date = new Date().toISOString().slice(0, 10); try { const d = new Date(hd.date); if (!isNaN(d)) date = d.toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' }); } catch (e) {}
  const payee = String(subj.replace(/^(fwd?|fw|re):\s*/i, '').split(/[-|:]/)[0] || who).trim().slice(0, 80) || who;
  await ref.set(enc({ id: fid, kind: 'exp', date, amount, payee, cat: '', note: subj.slice(0, 200), from, subject: subj, photos, review: true, src: 'email', at: Date.now() }));
}
async function intakeOne(box, id, kind) {
  const cid = 'in_' + id; const ref = db.doc('chat/' + cid);
  if ((await ref.get()).exists) return;
  const m = await gmail(box, `messages/${id}?format=full`);
  const hd = {}; ((m.payload && m.payload.headers) || []).forEach(h => hd[h.name.toLowerCase()] = h.value);
  const o = walk(m.payload, { html: '', text: '', atts: [] }); const atts = [];
  for (let i = 0; i < o.atts.length && atts.length < 20; i++) {
    const a = o.atts[i]; if (a.size > 15 * 1048576) continue;
    try {
      let d = a.data; if (!d && a.aid) d = (await gmail(box, `messages/${id}/attachments/${a.aid}`)).data;
      d = b64u(d || '').replace(/\s+/g, ''); const n = Math.max(1, Math.ceil(d.length / 700000)); const k = atts.length;
      for (let c = 0; c < n; c++) await db.doc(`chatatt/${cid}_${k}_${c}`).set({ id: `${cid}_${k}_${c}`, d: d.slice(c * 700000, (c + 1) * 700000) });
      atts.push({ name: a.name, type: a.type, size: a.size, n });
    } catch (e) { console.error('intake att', e.message); }
  }
  const from = hd.from || ''; const who = (/^\s*"?([^"<]*?)"?\s*</.exec(from) || [])[1] || addrOf(from);
  let body = (o.text || String(o.html || '').replace(/<style[\s\S]*?<\/style>/gi, '').replace(/<br\s*\/?>/gi, '\n').replace(/<\/p>/gi, '\n').replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&')).replace(/[ \t]+/g, ' ').replace(/\n\s*\n\s*\n+/g, '\n\n').trim();
  if (body.length > 700) body = body.slice(0, 700) + '…';
  const now = Date.now();
  const msg = { id: cid, txId: '__team', by: '📥 ' + (who || 'Email'), byLogin: '', text: `New ${kind} email from ${from}\nSubject: ${hd.subject || '(no subject)'}${body ? '\n\n' + body : ''}`, at: now, createdAt: now, updatedAt: now, atts, intake: { kind, from, subject: hd.subject || '', mid: id } };
  await ref.set(enc(msg));
}
let _teamMails = { at: 0, set: new Set() };
/* File email marked Done in TC Desk → in Gmail the conversation gets the ".old" label, is marked read and archived.
   Reopened → the label comes off and it goes back to the inbox. Settings → Sending → "When a file email is marked done".
   Needs the same gmail.modify scope as below. */
const GM_MOD = 'https://www.googleapis.com/auth/gmail.modify';
async function gmLabelId(tok, name, box) {
  name = String(name || '').trim().replace(/\/+$/, ''); if (!name) return '';
  const ref = db.doc('srv/gmlabel'); const st = (await ref.get()).data() || {}; const map = st.names || {}; const ck = String(box || '').toLowerCase() + '|' + name;
  if (map[ck]) return map[ck];
  const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' };
  const L = await (await fetch('https://gmail.googleapis.com/gmail/v1/users/me/labels', { headers: H })).json();
  let lb = (L.labels || []).find(x => x.name.toLowerCase() === name.toLowerCase());
  if (!lb) {
    // make the parent first so Gmail shows the new label nested under it
    if (name.includes('/')) await gmLabelId(tok, name.slice(0, name.lastIndexOf('/')), box);
    const pf = name.includes('/') ? name.slice(0, name.lastIndexOf('/')) : ''; let color = null;
    if (pf) { const c = {}; (L.labels || []).forEach(x => { const i = x.name.lastIndexOf('/'); if (i > 0 && x.name.slice(0, i) === pf && x.color && x.color.backgroundColor) { const k = x.color.backgroundColor + '|' + (x.color.textColor || '#ffffff'); c[k] = (c[k] || 0) + 1; } }); const k = Object.keys(c).sort((a, b) => c[b] - c[a])[0]; if (k) { const [bg, fg] = k.split('|'); color = { backgroundColor: bg, textColor: fg }; } }
    const r = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/labels', { method: 'POST', headers: H, body: JSON.stringify(Object.assign({ name, labelListVisibility: 'labelShow', messageListVisibility: 'show' }, color ? { color } : {})) });
    lb = await r.json(); if (!r.ok) throw new Error((lb.error || {}).message || 'Could not create the label ' + name);
  }
  const st2 = (await ref.get()).data() || {}; await ref.set({ names: Object.assign({}, st2.names || {}, { [ck]: lb.id }) }, { merge: true });
  return lb.id;
}
// What to do in Gmail when a File email is marked done (Settings → Sending). Defaults match the first version.
function fmDoneCfg(cfg) {
  if (cfg.fmDoneArch === false && !cfg.fmDoneV2) return null;
  return {
    label: cfg.fmDoneLabel != null ? String(cfg.fmDoneLabel) : '',
    prop: !!cfg.fmDoneProp, parent: String(cfg.fmDonePropParent || '').trim(),
    read: cfg.fmDoneRead !== false, act: cfg.fmDoneAct || 'archive'
  };
}
const propLabel = (parent, addr) => { const a = String(addr || '').split(',')[0].replace(/[\/\\]/g, '-').trim(); return a ? (parent ? parent.replace(/\/+$/, '') + '/' : '') + a : ''; };
async function teamArchive(a, skip, markRead) {
  if (!a || !a.msgid) return;
  const mid = String(a.msgid).trim().replace(/[<>]/g, '');
  const keep = dec((await db.doc('settings/mailkeep').get()).data() || {}) || {};
  const people = new Map(); ADMINS.forEach(x => people.set(String(x).toLowerCase(), ''));
  (await db.collection('logins').get()).docs.forEach(d => people.set(String(d.id).toLowerCase(), (d.data() || {}).name || ''));
  for (const [lg, name] of people) {
    if (skip(lg, name) || keep[lg] === true) continue;
    try {
      const t2 = await mailToken(lg, [GM_MOD]); const H2 = { Authorization: 'Bearer ' + t2, 'Content-Type': 'application/json' };
      const j = await (await fetch('https://gmail.googleapis.com/gmail/v1/users/me/messages?maxResults=1&q=' + encodeURIComponent('rfc822msgid:' + mid), { headers: H2 })).json();
      const th = ((j.messages || [])[0] || {}).threadId; if (!th) continue;
      try { await mailLabel(lg, th, a.tx); } catch (e) {}
      await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/threads/${th}/modify`, { method: 'POST', headers: H2, body: JSON.stringify({ removeLabelIds: markRead ? ['INBOX', 'UNREAD'] : ['INBOX'] }) });
    } catch (e) { /* not a Google Workspace mailbox, or no access */ }
  }
}
async function notMeGmail(a, lg) {
  if (!a || !a.msgid || !lg || !(await isTeam(lg))) return;
  const cfg = await setting('sending'); const P = await mailPref(lg).catch(() => ({})); const own = P && P.done;
  const label = String(own ? (P.done.label || '') : (cfg.fmDoneLabel || '')); const read = own ? P.done.read !== false : cfg.fmDoneRead !== false;
  const tok = await mailToken(lg, [GM_MOD]); const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' };
  const j = await (await fetch('https://gmail.googleapis.com/gmail/v1/users/me/messages?maxResults=1&q=' + encodeURIComponent('rfc822msgid:' + String(a.msgid).trim().replace(/[<>]/g, '')), { headers: H })).json();
  const th = ((j.messages || [])[0] || {}).threadId; if (!th) return;
  try { await mailLabel(lg, th, a.tx); } catch (e) {}
  const ids = []; if (label.trim()) { try { ids.push(await gmLabelId(tok, label, lg)); } catch (e) {} }
  await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/threads/${th}/modify`, { method: 'POST', headers: H, body: JSON.stringify({ addLabelIds: ids, removeLabelIds: read ? ['INBOX', 'UNREAD'] : ['INBOX'] }) });
}
const _fmDone = (async ev => {
  const b = ev.data.before && ev.data.before.exists ? dec(ev.data.before.data()) : null;
  const a = ev.data.after && ev.data.after.exists ? dec(ev.data.after.data()) : null;
  if (!b || !a || a.del) return; // new mail is handled when it's filed
  // someone said it is not theirs: it leaves their own Gmail inbox, everyone else keeps it
  { const was0 = b.notme || {}; for (const lg of Object.keys(a.notme || {})) { if (was0[lg] || !/@/.test(lg)) continue; try { await notMeGmail(a, lg.toLowerCase()); } catch (e) { console.warn('not me', e.message); } } }
  // assigned to someone: it leaves everyone else's inbox (the assignee keeps it)
  if (a.who && a.who !== b.who && !a.done) { try { await teamArchive(a, (lg, name) => String(name).trim().toLowerCase() === String(a.who).trim().toLowerCase(), false); } catch (e) { console.warn('assign archive', e.message); } }
  const was = !!b.done, now = !!a.done; if (was === now) return;
  const cfg = await setting('sending');
  // each person's own choice (Settings → When a File email is marked done) wins over the team's
  const box0 = a.login || mailboxOf(cfg); const P0 = box0 ? await mailPref(box0).catch(() => ({})) : {};
  const D = fmDoneCfg(P0 && P0.done ? Object.assign({}, cfg, { fmDoneV2: true, fmDoneAct: P0.done.act || 'archive', fmDoneLabel: P0.done.label || '', fmDoneProp: !!P0.done.prop, fmDonePropParent: P0.done.parent || '', fmDoneRead: P0.done.read !== false }) : cfg); if (!D || D.act === 'off') return;
  const box = a.login || mailboxOf(cfg); if (!box) return;
  let tok; try { tok = await mailToken(box, [GM_MOD]); } catch (e) { await status({ archErr: 'To change done file emails in Gmail, add https://www.googleapis.com/auth/gmail.modify to TC Desk in Google Admin → Security → API controls → Domain-wide delegation.' }); return; }
  const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' };
  const base = a.thread ? `https://gmail.googleapis.com/gmail/v1/users/me/threads/${a.thread}` : `https://gmail.googleapis.com/gmail/v1/users/me/messages/${ev.params.id}`;
  const call = async (path, body) => { const r = await fetch(base + path, { method: 'POST', headers: H, body: body ? JSON.stringify(body) : undefined }); if (!r.ok) { let m = ''; try { m = (await r.json()).error.message; } catch (e) {} throw new Error(m || 'Gmail ' + r.status); } };
  try {
    const ids = [];
    if (D.label.trim()) ids.push(await gmLabelId(tok, D.label, box));
    if (D.prop && (await mailPref(box)).auto !== false) { const tx = await txFor(a.tx); const nm = await ownLabel(tok, box, tx, ''); if (nm) ids.push(await gmLabelId(tok, nm, box)); }
    if (now) {
      const rm = []; if (D.read) rm.push('UNREAD'); if (D.act === 'archive' || D.act === 'trash') rm.push('INBOX');
      if (ids.length || rm.length) await call('/modify', { addLabelIds: ids, removeLabelIds: rm });
      if (D.act === 'trash') await call('/trash');
    } else {
      if (D.act === 'trash') { try { await call('/untrash'); } catch (e) {} }
      await call('/modify', { addLabelIds: D.act === 'keep' ? [] : ['INBOX'], removeLabelIds: ids });
    }
    await status({ archErr: '' });
    // done by anyone = done for everyone: the same email leaves teammates' inboxes too (unless they keep theirs)
    if (now && (D.act === 'archive' || D.act === 'trash')) await teamArchive(a, lg => lg === String(box).toLowerCase(), !!D.read);
  } catch (e) { console.warn('fm done gmail', e.message); if (/not found|invalid label/i.test(e.message)) await db.doc('srv/gmlabel').set({ names: {} }, { merge: true }); await status({ archErr: 'Gmail could not update a done file email: ' + e.message }); }
});
/* Settings → Sending → "File email copies in the inbox": 'ours' (default) archives copies of emails the team sent,
   'all' archives everything that was only addressed to a file address, 'off' leaves the inbox alone.
   Needs the gmail.modify scope added to TC Desk's domain-wide access; until then it reports why in Settings. */
async function fmSkipInbox(box, id, rec, hd) {
  const cfg = await setting('sending'); const mode = cfg.fmSkip || 'ours'; if (mode === 'off') return;
  if (mode === 'ours' && !rec.done) return;
  if (mode === 'all' && !rec.done) {
    // someone wrote to the team address directly as well: leave it in the inbox
    const direct = splitList([hd.to, hd.cc].join(',')).map(addrOf).some(a => a === String(box).toLowerCase());
    if (direct) return;
  }
  let tok; try { tok = await mailToken(box, ['https://www.googleapis.com/auth/gmail.modify']); }
  catch (e) { await status({ archErr: 'To keep file email copies out of the inbox, add https://www.googleapis.com/auth/gmail.modify to TC Desk in Google Admin → Security → API controls → Domain-wide delegation.' }); return; }
  const r = await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/messages/${id}/modify`, { method: 'POST', headers: { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, body: JSON.stringify({ removeLabelIds: ['INBOX', 'UNREAD'] }) });
  await status({ archErr: r.ok ? '' : 'Gmail would not archive filed copies (' + r.status + ')' });
}
async function importOne(box, id) {
  const md = await gmail(box, `messages/${id}?format=metadata&metadataHeaders=To&metadataHeaders=Cc&metadataHeaders=Bcc&metadataHeaders=Delivered-To&metadataHeaders=X-Original-To`);
  if ((md.labelIds || []).includes('DRAFT')) return null; // a draft still being written (Gmail saves a copy every few seconds), not a sent email
  const hs = ((md.payload && md.payload.headers) || []).map(h => h.value).join(', ');
  const re = boxRe(box); const found = []; let mm;
  while ((mm = re.exec(hs))) found.push(mm[1].toLowerCase());
  if (!found.length) return null; // not for a deal: no database reads at all
  // tc+listing@ / tc+transaction@ (or plural): a new file to set up. Post it to Team chat with its attachments.
  const ik = found.find(c => INTAKE[c]);
  if (ik) { if (INTAKE[ik] === 'expense') await expenseOne(box, id); else await intakeOne(box, id, INTAKE[ik]); return null; }
  // A reply to a client-chat email: tc+<code>-chat-<token>@...
  const ck = found.find(c => c.includes('-chat-'));
  let chatNote = '';
  if (ck) {
    const r = await chatReply(box, id, ck.slice(ck.lastIndexOf('-chat-') + 6));
    if (r === 'done' || r === 'dup') return null;
    if (r && r.atts) chatNote = r.atts; // posted to chat; attachments still go to File email below
    for (let i = 0; i < found.length; i++) if (found[i].includes('-chat-')) found[i] = found[i].slice(0, found[i].lastIndexOf('-chat-'));
  }
  let codes = await dealCodes(); if (!found.some(c => codes[c]) && Date.now() - codeCache.at > 30e3) { codeCache.at = 0; codes = await dealCodes(); }
  const k = found.find(c => codes[c]); const hit = k && codes[k];
  if (!hit) return null;
  return importFull(box, id, hit, {});
}
// Copy one Gmail message (from the team mailbox, or a teammate's own mailbox when they file it from the Mail tab) onto a deal.
async function importFull(box, id, hit, extra) {
  extra = extra || {};
  const ex = await db.doc('fmail/' + id).get();
  if (ex.exists) {
    if (!extra.refile) return null;
    const x = dec(ex.data()); if (x.tx === hit.id && !x.del) return null;
    x.tx = hit.id; delete x.del; x.at = Date.now(); if (extra.rec) Object.assign(x, extra.rec);
    await db.doc('fmail/' + id).set(enc(clean(x))); return x;
  }
  const m = await gmail(box, `messages/${id}?format=full`);
  if ((m.labelIds || []).includes('DRAFT')) return null;
  const hd = {}; ((m.payload && m.payload.headers) || []).forEach(h => hd[h.name.toLowerCase()] = h.value);
  // the same email already filed on this deal (e.g. it reached the team mailbox too)
  const mid0 = String(hd['message-id'] || '').trim();
  if (mid0) { const dup = await db.collection('fmail').where('msgid', '==', mid0).limit(3).get(); if (dup.docs.some(d => { const x = dec(d.data()); return x.tx === hit.id && !x.del; })) return null; }
  // an older copy filed without its Message-ID (the browser's backup filing): same deal, sender, subject and minute. Give it the ID and stop here.
  try { const fa0 = addrOf(hd.from), sj0 = String(hd.subject || '').trim(), dt0 = +m.internalDate || 0; const nrm = v => String(v || '').replace(/&#39;|&quot;|&amp;|&lt;|&gt;/g, '').replace(/[^a-z0-9]/gi, '').toLowerCase().slice(0, 60); const sn0 = nrm(m.snippet);
    if (fa0 && dt0) {
      // only copies filed without an ID can match, and there are rarely any: look the deal's list up once every few minutes, not once per email
      let c = _twinC[hit.id]; if (!c || Date.now() - c.at > 3 * 60e3) { const same = await db.collection('fmail').where('tx', '==', hit.id).get(); c = _twinC[hit.id] = { at: Date.now(), list: same.docs.map(d => ({ id: d.id, x: dec(d.data()) })).filter(o => !o.x.del && !o.x.msgid).map(o => ({ id: o.id, from: addrOf(o.x.from), subject: String(o.x.subject || '').trim(), date: +o.x.date || 0, sn: nrm(o.x.snippet) })) }; const ks = Object.keys(_twinC); if (ks.length > 200) ks.slice(0, 100).forEach(k => delete _twinC[k]); }
      const tw = c.list.find(o => o.id !== id && o.from === fa0 && o.subject === sj0 && Math.abs(o.date - dt0) < 3 * 60e3 && o.sn === sn0);
      if (tw) { if (mid0) { const ref2 = db.doc('fmail/' + tw.id); const s2 = await ref2.get(); if (s2.exists) { const x = dec(s2.data()); x.msgid = mid0; await ref2.set(enc(clean(x))); } c.list = c.list.filter(o => o.id !== tw.id); } return null; } } } catch (e) { console.warn('twin check', e.message); }
  const o = walk(m.payload, { html: '', text: '', atts: [] }); const atts = [];
  for (let i = 0; i < o.atts.length; i++) {
    const a = o.atts[i]; const meta = { name: a.name, type: a.type, size: a.size, n: 0 };
    if (a.size > 15 * 1048576) { meta.big = true; atts.push(meta); continue; }
    try {
      let d = a.data; if (!d && a.aid) d = (await gmail(box, `messages/${id}/attachments/${a.aid}`)).data;
      d = b64u(d || '').replace(/\s+/g, ''); const n = Math.max(1, Math.ceil(d.length / 700000));
      for (let c = 0; c < n; c++) await db.doc(`fmatt/${id}_${i}_${c}`).set({ d: d.slice(c * 700000, (c + 1) * 700000) });
      meta.n = n;
    } catch (e) { meta.big = true; }
    atts.push(meta);
  }
  let html = o.html, text = o.text; try { html = await inlineCids(box, id, o, html); } catch (e) {} if (html.length > 700000) html = ''; if (text.length > 300000) text = text.slice(0, 300000);
  await db.doc('fmbody/' + id).set({ html, text });
  const unq = s => String(s || '').replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/&amp;/g, '&');
  const rec = { id, tx: hit.id, thread: m.threadId || '', from: hd.from || '', to: hd.to || '', cc: hd.cc || '', subject: hd.subject || '(no subject)',
    date: +m.internalDate || Date.now(), snippet: unq(m.snippet).slice(0, 200), atts, who: '', at: Date.now(), srv: true,
    msgid: String(hd['message-id'] || '').trim(), refs: String(hd.references || '').trim().slice(0, 2000), replyTo: hd['reply-to'] || '' };
  // Sent by the team (from TC Desk / the team mailbox, or a teammate's own address): file it as already done, no alert.
  try { const fa = addrOf(hd.from); let ours = fa && fa === String(box).toLowerCase();
    if (!ours && fa) { if (!_teamMails.at || Date.now() - _teamMails.at > 10 * 60e3) _teamMails = { at: Date.now(), set: new Set((await db.collection('members').get()).docs.map(d => String(dec(d.data()).email || '').toLowerCase()).filter(Boolean)) }; ours = _teamMails.set.has(fa); }
    if (ours) rec.done = { by: 'Sent by the team', at: Date.now(), auto: true }; } catch (e) { console.warn('ours', e.message); }
  Object.assign(rec, extra.rec || {});
  await db.doc('fmail/' + id).set(rec);
  try { await ruleFanout(box, hit.id, hd, mid0, m.threadId); } catch (e) { console.warn('fanout', e.message); }
  // Keep the team inbox clean: once filed, take the copy out of the Inbox (it stays in All Mail / Sent and on the deal).
  if (!extra.rec || !extra.rec.login) { try { await fmSkipInbox(box, id, rec, hd); } catch (e) { console.warn('skip inbox', e.message); } }
  return { rec, addr: hit.addr };
}
/* ---------- push helpers: each device picks which kinds it gets (push/{token}.types[kind] === false turns one off) ---------- */
async function pushDocs(kind) { const snap = await db.collection('push').get(); return snap.docs.map(d => ({ ref: d.ref, ...dec(d.data()) })).filter(x => x.token && x.on !== false && (PUSH_OPTIN.includes(kind) ? !!(x.types && x.types[kind] === true) : !(x.types && x.types[kind] === false))); }
async function pushSend(docs, data, notification, link) {
  if (!docs.length) return;
  const res = await admin.messaging().sendEachForMulticast({ tokens: docs.map(x => x.token), data: data || {}, webpush: { notification: Object.assign({ icon: '/icon-192.png' }, notification), fcmOptions: { link } } });
  res.responses.forEach((r, i) => { const c = r.error && r.error.code; if (c && /registration-token-not-registered|invalid-registration-token/.test(c)) docs[i].ref.delete().catch(() => {}); });
}
const notMe = (x, by, login) => { const n = String(x.name || '').toLowerCase(), e = String(x.email || '').toLowerCase(); return !((by && n && n === String(by).toLowerCase()) || (login && e && e === String(login).toLowerCase())); };
async function addrOfTx(id) { const t = await txFor(id); return ((t && t.f) || {}).address || ''; }

// Team chat (a deal's chat or Team chat): everyone but the writer.
exports.chatPush = onDocumentCreated({ document: 'chat/{id}', memory: '256MiB' }, async ev => {
  const m = ev.data && dec(ev.data.data()); if (!m || !m.text && !(m.atts || []).length) return;
  if (Date.now() - (m.at || m.createdAt || Date.now()) > 10 * 60e3) return;
  // Direct chat (dm:<a>|<b>): only the other person's devices.
  if (String(m.txId || '').startsWith('dm:')) {
    const mem = String(m.txId).slice(3).split('|'); const by = String(m.byLogin || '').toLowerCase();
    const dd = (await pushDocs('chat')).filter(x => { const e = String(x.email || '').toLowerCase(); return e && mem.includes(e) && e !== by && notMe(x, m.by, m.byLogin); });
    await pushSend(dd, { tx: '' }, { title: '👤 ' + String(m.by || 'Team'), body: String(m.text || '📎 Attachment').slice(0, 180), tag: 'ch-' + ev.params.id }, `${APP_URL}/#v=chat&ct=${encodeURIComponent(m.txId)}`);
    return;
  }
  const docs = (await pushDocs('chat')).filter(x => notMe(x, m.by, m.byLogin)); if (!docs.length) return;
  const team = !m.txId || m.txId === '__team'; const addr = team ? '' : await addrOfTx(m.txId);
  await pushSend(docs, { tx: team ? '' : m.txId }, { title: '💬 ' + String(m.by || 'Team') + (team ? ' · Team chat' : addr ? ' · ' + addr : ''), body: String(m.text || '📎 Attachment').slice(0, 180), tag: 'ch-' + ev.params.id },
    team ? `${APP_URL}/#v=chat&ct=__team` : `${APP_URL}/#v=chat&ct=${encodeURIComponent(m.txId)}`);
});

// Push kinds a device only gets when it turns them on (the rest are on unless turned off).
const PUSH_OPTIN = ['eod'];

/* ---------- activity log: every change to a deal is compared with the version before it and written to act/ ----------
   act/{id}: { day (Pacific), at, tx, by, k, t, key }. The end of day update is built from these plus emails and chats. */
let _flCache = { at: 0, m: {} };
async function fieldLabels() { if (Date.now() - _flCache.at > 10 * 60e3) { _flCache = { at: Date.now(), m: ((await setting('fieldlabels')).m) || {} }; } return _flCache.m; }
const humanKey = k => String(k || '').replace(/^cx_/, '').replace(/_/g, ' ').replace(/\b\w/g, c => c.toUpperCase());
const ACT_IGNORE = new Set(['status', 'phase', 'file_code', 'owner_seen', 'roll']);
function actDiff(b, a, L) {
  const out = []; const bf = b.f || {}, af = a.f || {}; const push = (k, t, key) => out.push({ k, t: String(t).slice(0, 240), key: key || '' });
  if (bf.status !== af.status && af.status) push('status', `Status: ${bf.status || 'none'} → ${af.status}`, 'status');
  if (bf.phase !== af.phase && af.phase) push('phase', `Phase: ${af.phase}`, 'phase');
  // tasks
  const bc = new Map((b.checklist || []).map(i => [i.id, i])); let added = 0;
  (a.checklist || []).forEach(i => { if (!i || !i.id) return; const o = bc.get(i.id);
    if (!o) { added++; return; }
    if (i.done && !o.done) push('task', i.text || 'Task', 'task:' + i.id);
    else if (!i.done && i.who === '*') { const was = o.doneBy || {}; Object.keys(i.doneBy || {}).filter(n => !was[n]).forEach(n => push('task', `${i.text || 'Task'} (${n}'s part)`, 'task:' + i.id + ':' + n)); }
  });
  if (added && b.checklist && b.checklist.length) push('tasks', `Added ${added} task${added === 1 ? '' : 's'}`, '');
  // critical dates
  const bd = new Map((b.cont || []).map(c => [c.id, c])); const ad = new Set();
  (a.cont || []).forEach(c => { if (!c || !c.id) return; ad.add(c.id); const o = bd.get(c.id); const nm = c.label || 'Critical date';
    if (!o) { if ((b.cont || []).length) push('date', `Added critical date: ${nm}`, 'date:' + c.id + ':add'); return; }
    if (c.removed && !o.removed) push('date', `${nm}: marked done${c.doneOn ? ' ' + fmtD(c.doneOn) : ''}`, 'date:' + c.id + ':st');
    else if (!c.removed && o.removed) push('date', `${nm}: reopened`, 'date:' + c.id + ':st');
    else if (c.waived && !o.waived) push('date', `${nm}: waived`, 'date:' + c.id + ':st');
    else if (c.na && !o.na) push('date', `${nm}: marked N/A`, 'date:' + c.id + ':st');
    if (c.date !== o.date || String(c.days) !== String(o.days) || c.from !== o.from) push('date', `${nm}: date changed${c.date ? ' to ' + fmtD(c.date) : ''}`, 'date:' + c.id + ':d');
    if (o.label && c.label && o.label !== c.label) push('date', `Renamed ${o.label} to ${c.label}`, 'date:' + c.id + ':n');
  });
  (b.cont || []).forEach(c => { if (c && c.id && !ad.has(c.id)) push('date', `Deleted critical date: ${c.label || ''}`, 'date:' + c.id + ':del'); });
  // documents
  const bs = new Map((b.sdocs || []).map(d => [d.id, d]));
  (a.sdocs || []).forEach(d => { if (!d || !d.id) return; const o = bs.get(d.id);
    if (!o) push('doc', `${d.side === 'us' ? 'Needed from us' : /^c_/.test(d.side || '') ? 'Added' : d.req ? 'Requested' : 'Sent'}: ${d.name || 'document'}`, 'doc:' + d.id + ':add');
    else if (d.done && !o.done) push('doc', `${d.side === 'us' ? 'Done' : 'Back'}: ${d.name || 'document'}`, 'doc:' + d.id + ':done');
  });
  // DocuSign
  if (a.dsqSt === 'ready' && b.dsqSt !== 'ready' && ((a.dsq || []).filter(x => x && x.k)).length) push('dsign', `DocuSign ready to send: Documents to send (${(a.dsq || []).filter(x => x && x.k).length})`, 'dsq:' + Date.now());
  const bds = new Map((b.dsign || []).map(d => [d.id, d]));
  (a.dsign || []).forEach(d => { if (!d || !d.id) return; const o = bds.get(d.id);
    if (!o) push('dsign', `DocuSign added: ${d.name || 'envelope'}${d.st === 'ready' ? ' (ready to send)' : d.note ? ' (waiting on ' + d.note + ')' : ''}`, 'ds:' + d.id + ':add');
    else if (d.st !== o.st) push('dsign', d.st === 'ready' ? `DocuSign ready to send: ${d.name}` : d.st === 'sent' ? `DocuSign sent: ${d.name}` : `DocuSign waiting: ${d.name}${d.note ? ' (' + d.note + ')' : ''}`, 'ds:' + d.id + ':st');
  });
  // notes
  const bn = new Set((b.notes || []).map(n => n && n.id)); (a.notes || []).forEach(n => { if (n && n.id && !bn.has(n.id)) push('note', `Note added${n.title ? ': ' + n.title : ''}`, 'note:' + n.id); });
  // fields
  const keys = new Set(Object.keys(bf).concat(Object.keys(af))); const upd = [];
  keys.forEach(k => { if (ACT_IGNORE.has(k) || k[0] === '_') return; const bv = bf[k], av = af[k]; if (JSON.stringify(bv == null ? '' : bv) === JSON.stringify(av == null ? '' : av)) return;
    const lab = L[k] || humanKey(k);
    if ((/_name$|_officer$/.test(k) || k === 'buyers' || k === 'sellers') && !String(bv || '').trim() && String(av || '').trim()) push('people', `Added ${String(lab).replace(/ name(\(s\))?$/i, '')}: ${String(av).slice(0, 80)}`, 'f:' + k);
    else upd.push(lab);
  });
  if (upd.length) push('fields', upd.join(', '), 'fields');
  return out;
}
async function actWrite(id, b, a, col) {
  const kind = a.kind === 'listing' ? 'listing' : 'transaction'; const kname = await kindName(a.kind); let items;
  if (!b) items = col === 'archive' ? [{ k: 'status', t: 'Moved to the archive', key: 'status' }] : [{ k: 'new', t: kname ? 'New ' + kname.toLowerCase() + ' opened' : kind === 'listing' ? 'New listing opened' : 'New transaction opened', key: 'new' }];
  else items = actDiff(b, a, await fieldLabels());
  if (!items.length) return;
  const now = Date.now(); const day = ptParts(new Date(now)).day; const by = String(a.lastBy || (b ? '' : a.createdBy) || '').slice(0, 80);
  const batch = db.batch(); items.slice(0, 60).forEach((it, n) => batch.set(db.doc(`act/${now}_${id}_${n}`), clean({ day, at: now, tx: id, by, k: it.k, t: it.t, key: it.key, kind })));
  await batch.commit();
}

// New deals and DocuSign envelopes (added, or turned ready to send) on a deal. Also writes the activity log.
async function dealWritten(ev, col) {
  const b = ev.data.before && ev.data.before.exists ? dec(ev.data.before.data()) : null;
  const a = ev.data.after && ev.data.after.exists ? dec(ev.data.after.data()) : null; if (!a) return;
  const f = a.f || {}; const id = ev.params.id; const kind = a.kind === 'listing' ? 'listing' : 'transaction';
  const fresh0 = !b && Date.now() - (a.createdAt || Date.now()) < 15 * 60e3;
  if (b || fresh0 || col === 'archive') { try { await actWrite(id, b, a, col); } catch (e) { console.error('act', e.message); } }
  if (col !== 'transactions') return;
  if (!b) {
    if (!fresh0) return; // restores and imports aren't news
    const docs = (await pushDocs('newdeal')).filter(x => notMe(x, a.createdBy)); if (!docs.length) return;
    await pushSend(docs, { tx: id }, { title: (await kindName(a.kind) ? '🗂 New ' + String(await kindName(a.kind)).toLowerCase() : kind === 'listing' ? '🏡 New listing' : '📄 New transaction') + (a.createdBy ? ' · ' + a.createdBy : ''), body: [f.address, f.city].filter(Boolean).join(', ') || 'Untitled', tag: 'nd-' + id }, `${APP_URL}/#v=detail&tx=${encodeURIComponent(id)}`);
    return;
  }
  // the Documents to send tray switched to Ready
  { const nq = ((a.dsq || []).filter(x => x && x.k)).length;
    if (nq && a.dsqSt === 'ready' && b.dsqSt !== 'ready') { const docs = (await pushDocs('dsign')).filter(x => notMe(x, a.lastBy)); if (docs.length) await pushSend(docs, { tx: id }, { title: '✅ Ready to send in DocuSign' + (a.lastBy ? ' · ' + a.lastBy : ''), body: `Documents to send (${nq}) · ${f.address || 'a file'}${a.dsqNote ? ' · ' + a.dsqNote : ''}`.slice(0, 180), tag: 'dsq-' + id }, `${APP_URL}/#v=detail&tx=${encodeURIComponent(id)}&tab=sdocs`); } }
  const had = new Map((b.dsign || []).map(d => [d.id, d]));
  for (const d of (a.dsign || [])) {
    if (!d || !d.id) continue; const o = had.get(d.id);
    const link = `${APP_URL}/#v=detail&tx=${encodeURIComponent(id)}&tab=sdocs&it=${encodeURIComponent(d.id)}`;
    // Only when an envelope is ready to send: added as Ready, or switched to Ready later.
    if (!o && d.st === 'ready' && Date.now() - (d.at || 0) < 10 * 60e3) {
      const docs = (await pushDocs('dsign')).filter(x => notMe(x, d.by)); if (!docs.length) continue;
      await pushSend(docs, { tx: id }, { title: (d.st === 'ready' ? '✅ Ready to send in DocuSign' : '🖊️ New DocuSign envelope') + (d.by ? ' · ' + d.by : ''), body: `${d.name || 'Envelope'} · ${f.address || 'a file'}${d.st === 'ready' ? (d.rnote ? ' · ' + d.rnote : '') : d.note ? ' · waiting on ' + d.note : ''}`.slice(0, 180), tag: 'ds-' + d.id }, link);
    } else if (o && o.st !== 'ready' && d.st === 'ready') {
      const docs = (await pushDocs('dsign')).filter(x => notMe(x, a.lastBy)); if (!docs.length) continue;
      await pushSend(docs, { tx: id }, { title: '✅ Ready to send in DocuSign' + (a.lastBy ? ' · ' + a.lastBy : ''), body: `${d.name || 'Envelope'} · ${f.address || 'a file'}${d.rnote ? ' · ' + d.rnote : ''}`.slice(0, 180), tag: 'ds-' + d.id }, link);
    }
  }
}
exports.txPush = onDocumentWritten({ document: 'transactions/{id}', memory: '256MiB' }, ev => dealWritten(ev, 'transactions'));
exports.arPush = onDocumentWritten({ document: 'archive/{id}', memory: '256MiB' }, ev => dealWritten(ev, 'archive'));

/* ---------- team chat attachments go to Google Drive ----------
   The app uploads a chat file in pieces to chatatt/. Once the message is saved, the server puts the file in a
   "TC Desk chat files" folder in the team mailbox's Drive (the same drive.file access as the nightly backup),
   shares it with the team's domain, saves the link on the message and deletes the pieces. If Drive isn't set up
   yet, the file just stays in TC Desk as before. */
async function chatFolder(tok) {
  const ref = db.doc('srv/chatdrive'); const st = (await ref.get()).data() || {};
  if (st.folderId) { try { const f = await drive(tok, `files/${st.folderId}?fields=id,trashed`); if (!f.trashed) return st.folderId; } catch (e) {} }
  const f = await drive(tok, 'files?fields=id', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: 'TC Desk chat files', mimeType: 'application/vnd.google-apps.folder' }) });
  await ref.set({ folderId: f.id, at: Date.now() }, { merge: true }); return f.id;
}
exports.chatDrive = onDocumentWritten({ document: 'chat/{id}', memory: '1GiB', timeoutSeconds: 300 }, async ev => {
  return; // files now move in the nightly run below (chatDriveDaily), a week after they're sent
  const a = ev.data.after && ev.data.after.exists ? dec(ev.data.after.data()) : null;
  if (!a || a.up || !(a.atts || []).some(x => x && x.n > 0 && !x.drive && !x.driveErr)) return;
  const cfg = await setting('sending'); const box = mailboxOf(cfg); if (!box) return;
  let tok; try { tok = await mailToken(box, [DRIVE_SCOPE]); } catch (e) { console.warn('chat drive token', e.message); return; }
  let folder; try { folder = await chatFolder(tok); } catch (e) { console.warn('chat drive folder', e.message); return; }
  const dom = box.split('@')[1] || ''; const tx = a.txId && a.txId !== '__team' ? await txFor(a.txId) : null; const addr = ((tx && tx.f) || {}).address || '';
  const done = {};
  for (let i = 0; i < a.atts.length; i++) {
    const at = a.atts[i]; if (!at || !(at.n > 0) || at.drive || at.driveErr) continue;
    try {
      let data = ''; for (let c = 0; c < at.n; c++) { const x = await db.doc(`chatatt/${ev.params.id}_${i}_${c}`).get(); if (x.exists) data += dec(x.data()).d || ''; }
      if (!data) continue;
      const name = (addr ? addr + ' · ' : '') + at.name; const bnd = 'tcd' + Date.now() + i;
      const body = Buffer.concat([Buffer.from(`--${bnd}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${JSON.stringify({ name, parents: [folder], description: `Sent in TC Desk chat by ${a.by || 'the team'}` })}\r\n--${bnd}\r\nContent-Type: ${at.type || 'application/octet-stream'}\r\n\r\n`), Buffer.from(data, 'base64'), Buffer.from(`\r\n--${bnd}--`)]);
      const up = await drive(tok, 'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,webViewLink', { method: 'POST', headers: { 'Content-Type': 'multipart/related; boundary=' + bnd }, body });
      if (dom) { try { await drive(tok, `files/${up.id}/permissions?sendNotificationEmail=false`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ type: 'domain', domain: dom, role: 'reader' }) }); } catch (e) { console.warn('chat drive share', e.message); } }
      done[i] = { drive: { id: up.id, link: up.webViewLink || `https://drive.google.com/file/d/${up.id}/view` }, n: at.n };
    } catch (e) { done[i] = { driveErr: String(e.message || e).slice(0, 200) }; }
  }
  if (!Object.keys(done).length) return;
  const ref = ev.data.after.ref;
  await db.runTransaction(async tr => { const s0 = await tr.get(ref); if (!s0.exists) return; const m = dec(s0.data());
    (m.atts || []).forEach((x, i) => { if (done[i] && x) { if (done[i].drive) { x.drive = done[i].drive; } else x.driveErr = done[i].driveErr; } });
    tr.set(ref, enc(m)); });
  // the file now lives in Drive: remove the pieces from TC Desk
  for (const [i, r] of Object.entries(done)) if (r.drive) for (let c = 0; c < r.n; c++) await db.doc(`chatatt/${ev.params.id}_${i}_${c}`).delete().catch(() => {});
});

/* ---------- test notification: the app writes pushtest/{id} with this device's token (or all:true for every device of the login) ---------- */
exports.pushTest = onDocumentCreated({ document: 'pushtest/{id}', memory: '256MiB' }, async ev => {
  const r = ev.data && dec(ev.data.data()); if (!r) return; const ref = ev.data.ref;
  try {
    const snap = await db.collection('push').get(); let docs = snap.docs.map(d => ({ ref: d.ref, ...dec(d.data()) })).filter(x => x.token);
    docs = r.token ? docs.filter(x => x.token === r.token) : docs.filter(x => r.email && String(x.email || '').toLowerCase() === String(r.email).toLowerCase());
    if (!docs.length) { await ref.set({ done: true, sent: 0, err: r.token ? "This device isn't registered on the server. Turn notifications off and on again." : 'No devices are registered for your login.' }, { merge: true }); return; }
    const res = await admin.messaging().sendEachForMulticast({ tokens: docs.map(x => x.token), data: { test: '1' }, webpush: { notification: { title: 'TC Desk test', body: 'Notifications are working on this device. Sent ' + new Date().toLocaleTimeString('en-US', { timeZone: 'America/Los_Angeles', hour: 'numeric', minute: '2-digit' }), icon: '/icon-192.png', tag: 'test-' + ev.params.id }, fcmOptions: { link: APP_URL + '/#v=settings' } } });
    const per = res.responses.map((x, i) => ({ id: docs[i].ref.id, ok: !!x.success, err: x.error ? (x.error.code || x.error.message || '') : '' }));
    per.forEach((x, i) => { if (/registration-token-not-registered|invalid-registration-token/.test(x.err)) docs[i].ref.delete().catch(() => {}); });
    await ref.set({ done: true, sent: res.successCount, failed: res.failureCount, per }, { merge: true });
  } catch (e) { await ref.set({ done: true, sent: 0, err: e.message || String(e) }, { merge: true }); }
});

/* ---------- agent requests: answers come in from the link page (areqans), and skipped questions are asked again ---------- */
const fmtD = d => { const x = new Date(String(d).slice(0, 10) + 'T12:00:00Z'); return isNaN(x) ? String(d || '') : x.toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric', timeZone: 'UTC' }); };
exports.reqAns = onDocumentCreated({ document: 'areqans/{id}', memory: '512MiB', timeoutSeconds: 120 }, async ev => {
  const a = ev.data && dec(ev.data.data()); if (!a) return;
  try {
    const tok = String(a.tok || ''); const pubRef = db.doc('areqpub/' + tok); const ps = await pubRef.get(); if (!ps.exists) return;
    const pub = dec(ps.data()); const reqRef = db.doc('areq/' + pub.rid); const rs = await reqRef.get(); const R = rs.exists ? dec(rs.data()) : null; if (!R) return;
    const now = Date.now(); const byTx = {};
    for (const it of (a.items || []).slice(0, 200)) {
      const ri = (R.items || []).find(x => x.id === it.id); const pi = (pub.items || []).find(x => x.id === it.id); if (!ri || !pi || ri.st === 'canceled') continue;
      if (it.st === 'skipped') {
        const until = /^\d{4}-\d{2}-\d{2}$/.test(it.skipUntil || '') ? it.skipUntil : new Date(now + 864e5).toISOString().slice(0, 10);
        Object.assign(ri, { st: 'skipped', skipUntil: until, skippedAt: now }); Object.assign(pi, { st: 'skipped', skipUntil: until });
        (byTx[ri.txId] = byTx[ri.txId] || []).push({ ri, skip: true });
      } else if (it.st === 'answered') {
        const files = (it.files || []).filter(f => f && String(f.key || '').startsWith(tok + '_')).slice(0, 10).map(f => ({ key: f.key, name: String(f.name || 'file').slice(0, 120), type: String(f.type || ''), size: +f.size || 0, n: Math.min(40, +f.n || 1) }));
        const ans = Array.isArray(it.ans) ? it.ans.map(x => String(x).slice(0, 300)).slice(0, 30) : String(it.ans == null ? '' : it.ans).slice(0, 5000);
        const note = String(it.note || '').slice(0, 2000);
        Object.assign(ri, { st: 'answered', ans, note, files: (ri.files || []).concat(files), answeredAt: now }); delete ri.skipUntil;
        Object.assign(pi, { st: 'answered', ans, note, files: (pi.files || []).concat(files.map(f => ({ name: f.name }))) }); delete pi.skipUntil;
        (byTx[ri.txId] = byTx[ri.txId] || []).push({ ri, files });
      }
    }
    R.st = (R.items || []).every(x => x.st === 'answered' || x.st === 'canceled') ? 'done' : 'open'; R.upd = now; pub.upd = now;
    await reqRef.set(enc(clean(R))); await pubRef.set(enc(clean(pub)));
    // Post what came in on each deal's team chat (this also sends the chat notification).
    for (const txId of Object.keys(byTx)) {
      if (!txId) continue;
      const cid = 'rq_' + ev.params.id + '_' + txId.slice(0, 20); const atts = [];
      const lines = byTx[txId].map(({ ri, skip }) => {
        if (skip) return `⏭ ${ri.q}\n   Skipped. Ask again ${fmtD(ri.skipUntil)}`;
        const ans = Array.isArray(ri.ans) ? ri.ans.join(', ') : String(ri.ans || '');
        return `❓ ${ri.q}\n   ${ri.type === 'file' ? '📎 ' + (ri.files || []).map(f => f.name).join(', ') : ans || '(no answer)'}${ri.note ? '\n   Note: ' + ri.note : ''}`;
      });
      for (const { files } of byTx[txId]) for (const f of (files || [])) {
        const k = atts.length;
        try { for (let c = 0; c < f.n; c++) { const d = await db.doc(`reqatt/${f.key}_${c}`).get(); await db.doc(`chatatt/${cid}_${k}_${c}`).set({ id: `${cid}_${k}_${c}`, d: (d.data() || {}).d || '' }); } atts.push({ name: f.name, type: f.type, size: f.size, n: f.n }); } catch (e) { console.error('req att', e.message); }
      }
      await db.doc('chat/' + cid).set(enc({ id: cid, txId, by: '📝 ' + (R.name || R.email), byLogin: '', text: `${R.name || R.email} answered your questions:\n\n` + lines.join('\n\n'), at: now, createdAt: now, updatedAt: now, atts, req: R.id }));
    }
  } catch (e) { console.error('reqAns', e.message); }
  finally { try { await ev.data.ref.delete(); } catch (e) {} }
});
function reqMail(R, link, intro) {
  const open = (R.items || []).filter(x => x.st === 'open'); const groups = {};
  open.forEach(x => { (groups[x.addr || 'Your file'] = groups[x.addr || 'Your file'] || []).push(x); });
  const html = `<div style="font-family:Arial,sans-serif;font-size:15px;color:#101828;max-width:600px"><p>Hi ${escH(String(R.name || '').split(/\s+/)[0] || 'there')},</p><p>${escH(intro)}</p>${Object.keys(groups).map(a => `<p style="margin:14px 0 4px"><b>${escH(a)}</b></p><ul style="margin:0;padding-left:18px">${groups[a].map(x => `<li style="margin:3px 0">${escH(x.q)}</li>`).join('')}</ul>`).join('')}<p style="margin:20px 0"><a href="${link}" style="display:inline-block;background:#101828;color:#fff;padding:12px 22px;border-radius:8px;text-decoration:none;font-weight:bold">Answer now</a></p><p style="color:#667085;font-size:13px">No sign-in needed. You can answer some now and skip the rest; we'll ask again when you choose.</p></div>`;
  const text = `Hi,\n\n${intro}\n\n` + Object.keys(groups).map(a => a + ':\n' + groups[a].map(x => '- ' + x.q).join('\n')).join('\n\n') + `\n\nAnswer here (no sign-in needed): ${link}`;
  return { html, text, n: open.length };
}
async function reqRemind(cfg) {
  const now = ptParts(); const wdN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(now.wd);
  const BH = await setting('bizhours'); const bd = Array.isArray(BH.days) && BH.days.length ? BH.days : [1, 2, 3, 4, 5];
  if (now.hour < 8 || !bd.includes(wdN) || (BH.hol || []).includes(now.day)) return;
  const st = db.doc('srv/reqrem'); if (((await st.get()).data() || {}).last === now.day) return;
  await st.set({ last: now.day, at: Date.now() });
  const box = mailboxOf(cfg); if (!box) return;
  const all = (await db.collection('areq').get()).docs.map(d => dec(d.data())).filter(R => R && R.st !== 'done' && R.st !== 'canceled' && R.tok && R.email);
  for (const R of all) {
    const due = (R.items || []).filter(x => x.st === 'skipped' && x.skipUntil && x.skipUntil <= now.day); if (!due.length) continue;
    due.forEach(x => { x.st = 'open'; delete x.skipUntil; x.reasked = (x.reasked || 0) + 1; });
    const pr = db.doc('areqpub/' + R.tok); const ps = await pr.get(); if (ps.exists) { const pub = dec(ps.data()); (pub.items || []).forEach(p => { if (due.some(x => x.id === p.id)) { p.st = 'open'; delete p.skipUntil; } }); await pr.set(enc(clean(pub))); }
    R.lastRemind = Date.now(); await db.doc('areq/' + R.id).set(enc(clean(R)));
    const M = reqMail(R, `${APP_URL}/?r=${R.tok}`, `Following up on ${due.length === 1 ? 'a question' : 'some questions'} you asked us to check back on:`);
    try { await sendOne({ to: R.email, subject: `Following up: ${M.n} question${M.n === 1 ? '' : 's'} from your TC`, html: M.html, text: M.text, noCc: true }, '', cfg); } catch (e) { console.error('req remind mail', e.message); }
  }
}

// Morning count on each person's phone: overdue and due today (business days, at the morning summary hour).
async function morningPush() {
  const G = await setting('digest'); const now = ptParts(); const wdN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(now.wd);
  const BH = await setting('bizhours'); const bd = Array.isArray(BH.days) && BH.days.length ? BH.days : [1, 2, 3, 4, 5];
  if (now.hour !== (+G.hour || 7) || !bd.includes(wdN) || (BH.hol || []).includes(now.day)) return;
  const ref = db.doc('srv/mpush'); const st = (await ref.get()).data() || {}; if (st.last === now.day) return;
  await ref.set({ last: now.day, at: Date.now() });
  const items = ((await setting('digestdata')).items || []).filter(i => i.d && i.d <= now.day);
  const docs = (await pushDocs('morning')).filter(x => x.name); const by = {};
  docs.forEach(x => { (by[x.name] = by[x.name] || []).push(x); });
  for (const name of Object.keys(by)) {
    const mine = items.filter(i => !i.w || i.w === name || i.w === '*'); const od = mine.filter(i => i.d < now.day).length, td = mine.filter(i => i.d === now.day).length;
    await pushSend(by[name], {}, { title: (now.hour < 12 ? '☀️ Good morning, ' : '📋 Daily summary, ') + name, body: od || td ? `${od} overdue · ${td} due today` : 'Nothing overdue or due today.', tag: 'mp-' + now.day }, `${APP_URL}/#v=tasks&hub=1`);
  }
}

/* ---------- end of day update: what happened today, grouped by agent and then by file ----------
   Built into eod/{day} from act/ (deal changes), sent emails, team chat, file email and portal chat.
   The app asks for a fresh build by writing settings/eodnow; at the set hour it's emailed and pushed. */
function ptDayStart(day) { for (const h of [7, 8, 6, 9]) { const t = Date.parse(`${day}T${String(h).padStart(2, '0')}:00:00Z`); const p = ptParts(new Date(t)); if (p.day === day && p.hour === 0) return t; } return Date.parse(day + 'T08:00:00Z'); }
const EOD_ICON = { new: '🆕', status: '🔄', phase: '🔄', task: '✅', tasks: '➕', date: '📅', doc: '📄', dsign: '🖊️', note: '📝', people: '👤', fields: '✏️', email: '📤', remind: '🔁', fmail: '📥', chat: '💬', portal: '🗨️' };
async function eodBuild(day, since, until) {
  // With since: everything from the last update until now (so a 5 PM update covers 5 PM yesterday to 5 PM today). Without: the calendar day.
  const start = since || ptDayStart(day), end = until || (since ? Date.now() : start + 864e5); const inDay = ms => +ms >= start && +ms < end;
  const days = new Set(); for (let t = start; t < end && days.size < 10; t += 6 * 36e5) days.add(ptParts(new Date(t)).day); if (days.size < 10) days.add(ptParts(new Date(end - 1)).day);
  const tx = {};
  const per = {}; const add = (id, it) => { if (!id || id === '__team') return; (per[id] = per[id] || []).push(it); };
  const since0 = start - 864e5; // a day of slack for mail dated earlier than it was filed
  (await db.collection('act').where('day', 'in', [...days]).get()).docs.forEach(d => { const a = d.data(); if (a.at ? !inDay(a.at) : a.day !== day) return; add(a.tx, { k: a.k, t: a.t, by: a.by || '', at: a.at, key: a.key || '' }); });
  (await db.collection('outbox').where('sentAt', '>=', start).get()).docs.forEach(d => { const o = dec(d.data()); if (!o || o.st !== 'sent' || !inDay(o.sentAt)) return; add(o.txId, { k: o.sd ? 'remind' : 'email', t: (o.sd ? 'Document reminder: ' : 'Emailed: ') + (o.subject || '(no subject)') + (o.to ? ' → ' + String(o.to).replace(/<[^>]*>/g, '').slice(0, 80) : ''), by: o.byName || '', at: o.sentAt }); });
  (await db.collection('fmail').where('at', '>=', since0).get()).docs.forEach(d => { const r = dec(d.data()); if (!r || r.del || !inDay(r.at || r.date)) return; add(r.tx, { k: 'fmail', t: `File email from ${String(r.from || '').replace(/<.*>/, '').replace(/"/g, '').trim() || 'someone'}: ${r.subject || ''}`, by: '', at: r.at || r.date }); });
  const chatN = {}; let teamChat = 0; const teamBy = {};
  (await db.collection('chat').where('at', '>=', since0).get()).docs.forEach(d => { const m = dec(d.data()); const at = m && (m.at || m.createdAt); if (!m || !inDay(at)) return;
    if (!m.txId || m.txId === '__team') { teamChat++; if (m.by) teamBy[m.by] = 1; return; }
    const c = chatN[m.txId] = chatN[m.txId] || { n: 0, by: {}, at: 0 }; c.n++; if (m.by) c.by[m.by] = (c.by[m.by] || 0) + 1; c.at = Math.max(c.at, at); });
  Object.entries(chatN).forEach(([id, c]) => add(id, { k: 'chat', t: `${c.n} chat message${c.n === 1 ? '' : 's'}${Object.keys(c.by).length ? ' (' + Object.keys(c.by).join(', ') + ')' : ''}`, by: '', at: c.at, n: c.n }));
  const pN = {};
  (await db.collection('pchat').where('at', '>=', since0).get()).docs.forEach(d => { const m = dec(d.data()); if (!m || !inDay(m.at) || !m.txId) return; const k = m.txId + '|' + (m.from === 'client' ? 'in' : 'out');
    const c = pN[k] = pN[k] || { n: 0, by: {}, at: 0 }; c.n++; if (m.by) c.by[m.by] = 1; c.at = Math.max(c.at, m.at); });
  Object.entries(pN).forEach(([k, c]) => { const [id, dir] = k.split('|'); add(id, { k: 'portal', t: dir === 'in' ? `${c.n} portal message${c.n === 1 ? '' : 's'} from ${Object.keys(c.by).join(', ') || 'the agent'}` : `${c.n} portal repl${c.n === 1 ? 'y' : 'ies'} sent`, by: dir === 'in' ? '' : Object.keys(c.by).join(', '), at: c.at, n: c.n }); });
  for (const id of Object.keys(per)) { for (const c of ['transactions', 'archive']) { const d = await db.doc(c + '/' + id).get(); if (d.exists) { tx[id] = dec(d.data()); break; } } }
  const KN0 = {}; try { const kc0 = await setting('kinds'); (((kc0 || {}).extra) || []).forEach(x => { if (x && x.k) KN0[x.k] = x.many || x.one || 'Other'; }); } catch (e) {}
  const agentOf = t => { const f = (t && t.f) || {}; if (t && t.kind && t.kind !== 'listing' && t.kind !== 'transaction') return KN0[t.kind] || 'Other'; return String((t && t.kind === 'listing' || f.side === 'Seller' ? f.la_name : f.ba_name) || (f.side === 'Dual' ? f.la_name : '') || '').trim() || 'No agent'; };
  const groups = {}; const tot = { files: 0, items: 0, task: 0, email: 0, fmail: 0, chat: 0, portal: 0, date: 0, doc: 0 }; const people = {};
  Object.entries(per).forEach(([id, L]) => {
    // keep the last of repeated changes (a date changed twice), and merge field edits into one line
    const seen = new Map(); const flds = new Set(); let fBy = new Set(), fAt = 0;
    L.sort((x, y) => (x.at || 0) - (y.at || 0)).forEach(it => { if (it.k === 'fields') { String(it.t).split(', ').forEach(x => flds.add(x)); if (it.by) fBy.add(it.by); fAt = Math.max(fAt, it.at || 0); return; } if (it.key) seen.delete(it.key); seen.set(it.key || Math.random(), it); });
    const items = [...seen.values()]; if (flds.size) items.push({ k: 'fields', t: 'Updated ' + [...flds].slice(0, 8).join(', ') + (flds.size > 8 ? ` and ${flds.size - 8} more` : ''), by: [...fBy].join(', '), at: fAt });
    items.sort((x, y) => (x.at || 0) - (y.at || 0));
    const t = tx[id]; const f = (t && t.f) || {}; const ag = agentOf(t);
    const cnt = {}; items.forEach(it => { const n = it.n || 1; cnt[it.k] = (cnt[it.k] || 0) + n; if (tot[it.k] != null) tot[it.k] += n; if (it.by && !['fmail'].includes(it.k)) String(it.by).split(', ').forEach(b => { if (b) people[b] = (people[b] || 0) + 1; }); });
    tot.files++; tot.items += items.length;
    (groups[ag] = groups[ag] || []).push({ tx: id, addr: [f.address, f.city].filter(Boolean).join(', ') || (t ? 'Untitled' : 'Deleted file'), kind: t && t.kind === 'listing' ? 'listing' : 'transaction', status: f.status || '', cnt, items: items.slice(-80).map(it => ({ k: it.k, t: it.t, by: it.by || '', at: it.at || 0 })) });
  });
  const G = Object.entries(groups).map(([agent, files]) => ({ agent, files: files.sort((a, b) => b.items.length - a.items.length), n: files.reduce((s, x) => s + x.items.length, 0) }))
    .sort((a, b) => a.agent === 'No agent' ? 1 : b.agent === 'No agent' ? -1 : b.n - a.n || a.agent.localeCompare(b.agent));
  const out = { day, at: Date.now(), from: start, to: end, groups: G, tot, people, team: { chat: teamChat, by: Object.keys(teamBy) } };
  await db.doc('eod/' + day).set(enc(out));
  return out;
}
const eodCounts = c => [['task', '✅', 'task'], ['email', '📤', 'email'], ['fmail', '📥', 'file email'], ['chat', '💬', 'message'], ['portal', '🗨️', 'portal message'], ['date', '📅', 'date change'], ['doc', '📄', 'document']].filter(([k]) => c[k]).map(([k, i, w]) => `${i} ${c[k]} ${w}${c[k] === 1 ? '' : 's'}`).join(' · ');
function eodEmail(E, name) {
  const tm = ms => new Date(ms).toLocaleTimeString('en-US', { timeZone: 'America/Los_Angeles', hour: 'numeric', minute: '2-digit' });
  const T = E.tot || {}; const head = `${T.files || 0} file${T.files === 1 ? '' : 's'} touched · ${eodCounts(T) || 'no updates'}`;
  const span = E.from && E.from < ptDayStart(E.day) ? 'since the last update (' + new Date(E.from).toLocaleString('en-US', { timeZone: 'America/Los_Angeles', weekday: 'short', hour: 'numeric', minute: '2-digit' }) + ')' : 'today (' + fmtD(E.day) + ')';
  const file = x => `<div style="margin:8px 0 10px 10px;padding-left:10px;border-left:3px solid #d0d5dd"><a href="${APP_URL}/#v=detail&tx=${encodeURIComponent(x.tx)}" style="color:#175cd3;text-decoration:none;font-weight:bold">${escH(x.addr)}</a>${x.status ? ` <span style="color:#667085;font-size:12px">${escH(x.status)}</span>` : ''}<ul style="margin:4px 0 0;padding-left:16px">${x.items.slice(0, 8).map(it => `<li style="margin:2px 0;font-size:13px">${EOD_ICON[it.k] || '•'} ${escH(it.t)}<span style="color:#98a2b3">${it.by ? ' · ' + escH(it.by) : ''}${it.at ? ' · ' + tm(it.at) : ''}</span></li>`).join('')}${x.items.length > 8 ? `<li style="color:#667085;font-size:13px;list-style:none">+${x.items.length - 8} more in TC Desk</li>` : ''}</ul></div>`;
  const html = `<div style="font-family:Arial,sans-serif;font-size:14px;color:#101828;max-width:640px"><p>Hi ${escH(name)}, here's what happened in TC Desk ${escH(span)}.</p><p style="color:#475467">${escH(head)}${E.team && E.team.chat ? ` · 💬 ${E.team.chat} Team chat message${E.team.chat === 1 ? '' : 's'}` : ''}</p>${(E.groups || []).map(g => `<h3 style="margin:18px 0 2px;font-size:15px">${escH(g.agent)} <span style="color:#667085;font-weight:normal;font-size:13px">${g.files.length} file${g.files.length === 1 ? '' : 's'} · ${g.n} update${g.n === 1 ? '' : 's'}</span></h3>${g.files.map(file).join('')}`).join('') || '<p>Nothing was done in TC Desk today.</p>'}<p style="margin-top:18px"><a href="${APP_URL}/#v=outbox" style="color:#175cd3">See it all in TC Desk →</a></p><p style="color:#667085;font-size:12px">From TC Desk. Change who gets this under Settings → End of day update.</p></div>`;
  const text = `Here's what happened in TC Desk ${span}.\n${head}\n\n` + (E.groups || []).map(g => `${g.agent}\n` + g.files.map(x => `  ${x.addr}\n` + x.items.slice(0, 8).map(it => `   - ${it.t}${it.by ? ' (' + it.by + ')' : ''}`).join('\n')).join('\n')).join('\n\n');
  return { html, text, head };
}
async function eodDaily(cfg) {
  const now = ptParts(); const ref = db.doc('srv/eod'); const st = (await ref.get()).data() || {};
  const req = await setting('eodnow');
  const prevAt = st.at && Date.now() - st.at < 8 * 864e5 ? st.at : 0; // when the last update went out
  if (req.at && req.at > (st.reqDone || 0)) { st.reqDone = req.at; await ref.set(st); const rd = /^\d{4}-\d\d-\d\d$/.test(req.day || '') ? req.day : now.day; try { if (rd !== now.day) await eodBuild(rd); else if (st.last !== now.day) await eodBuild(now.day, prevAt || 0, prevAt ? Date.now() : 0); } catch (e) { console.error('eod build', e.message); } }
  const G = await setting('eod'); const forced = G.force && G.force !== st.forceDone;
  const BH = await setting('bizhours'); const bd = Array.isArray(BH.days) && BH.days.length ? BH.days : [1, 2, 3, 4, 5]; const wdN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(now.wd);
  const hr = G.hour == null ? 17 : +G.hour;
  if (!forced && (G.on === false || now.hour !== hr || st.last === now.day || !bd.includes(wdN) || (BH.hol || []).includes(now.day))) return;
  await ref.set(Object.assign({}, st, forced ? { forceDone: G.force } : { last: now.day }, { at: Date.now() }));
  const E = await eodBuild(now.day, prevAt || 0, prevAt ? Date.now() : 0); const T = E.tot || {};
  // email to the people checked in Settings
  const box = mailboxOf(cfg); let sent = 0;
  if (box) {
    const mems = (await db.collection('members').get()).docs.map(d => dec(d.data())).filter(m => m && m.email && (G.who || {})[m.name] === true);
    const from = 'TC Desk <' + addrOf(splitList(cfg.from)[0] || box) + '>';
    for (const m of mems) { const M = eodEmail(E, m.name); try { await sendOne({ from, to: m.email, subject: `End of day · ${fmtD(E.day)} · ${T.files || 0} file${T.files === 1 ? '' : 's'}, ${T.items || 0} update${T.items === 1 ? '' : 's'}`, html: M.html, text: M.text, noCc: true }, '', cfg); sent++; } catch (e) { console.error('eod mail', e.message); } }
  }
  // push to devices that turned on End of day
  try { const docs = await pushDocs('eod'); await pushSend(docs, {}, { title: '🌙 End of day · ' + (T.files || 0) + ' file' + (T.files === 1 ? '' : 's') + ' touched', body: eodCounts(T) || 'Nothing was done in TC Desk today.', tag: 'eod-' + now.day }, `${APP_URL}/#v=outbox&eod=${now.day}`); } catch (e) { console.error('eod push', e.message); }
  await db.doc('settings/eod').set(enc(Object.assign({}, G, { lastSent: Date.now(), lastCount: sent })));
}

/* Drafts used to get filed while being written (Gmail saves a new copy every few seconds). Each hour, any filed email
   from the team mailbox in the last 3 days that is still a draft, or was replaced and no longer exists, is removed. */
async function fmDraftSweep(cfg) {
  const ref = db.doc('srv/fmsweep'); const st = (await ref.get()).data() || {}; if (st.fix1 && Date.now() - (st.at || 0) < 60 * 60e3) return;
  await ref.set({ at: Date.now() }, { merge: true });
  const box = mailboxOf(cfg); if (!box) return; let n = 0, back = 0;
  // A message's ID belongs to the mailbox it was read from, so each record is checked in its own mailbox (a teammate's, when they filed it).
  const exists = async (mb, id) => { try { const m = await gmail(mb, `messages/${id}?format=minimal`); return (m.labelIds || []).includes('DRAFT') ? 'draft' : 'yes'; } catch (e) { return e.status === 404 ? 'gone' : 'unknown'; } };
  const snap = await db.collection('fmail').where('at', '>=', Date.now() - (st.fix1 ? 3 : 30) * 864e5).get();
  for (const d of snap.docs) {
    const raw = d.data(); const r = dec(raw); if (!r) continue; const mb = String(r.login || box).toLowerCase();
    const wasDraft = (r.del || raw.del) && (r.delWhy || raw.delWhy) === 'draft';
    if (wasDraft) {
      // put back the ones that were checked in the wrong mailbox and are real, sent emails
      if (!r.login || mb === String(box).toLowerCase()) continue;
      if ((await exists(mb, d.id)) === 'yes') { const x = Object.assign({}, r); delete x.del; delete x.delWhy; await d.ref.set(enc(clean(x))); back++; }
      continue;
    }
    if (r.del || raw.del || !String(r.from || '').toLowerCase().includes(box)) continue;
    const e = await exists(mb, d.id);
    if (e === 'draft' || e === 'gone') { const x = Object.assign({}, r, { del: true, delWhy: 'draft' }); await d.ref.set(enc(clean(x))); n++; }
  }
  // one time: conversations filed in the last day and a half get followed in the other teammates' mailboxes too
  let fan = 0;
  if (!st.fix1) { const rec = snap.docs.map(d => dec(d.data())).filter(r => r && !r.del && r.login && r.msgid && r.tx && (r.at || 0) > Date.now() - 36 * 3600e3).sort((a, b) => (b.at || 0) - (a.at || 0)).slice(0, 80);
    for (const r of rec) { try { await ruleFanout(r.login, r.tx, { from: r.from, to: r.to, cc: r.cc }, r.msgid); fan++; } catch (e) {} } }
  await ref.set({ at: Date.now(), removed: n, restored: back, fanned: fan, fix1: true }, { merge: true });
}
/* When an email is filed from one teammate's mailbox, the other teammates on it get the same conversation followed in their own Gmail,
   so a reply any of them sends from Gmail lands on the deal too (the conversation has a different ID in each mailbox). */
const _twinC = {}; const _fanC = {};
async function ruleFanout(fromBox, txId, hd, mid, srcThread) {
  if (!mid || !txId) return;
  if (!_teamMails.at || Date.now() - _teamMails.at > 10 * 60e3) _teamMails = { at: Date.now(), set: new Set((await db.collection('members').get()).docs.map(d => String(dec(d.data()).email || '').toLowerCase()).filter(Boolean)) };
  const on = [...new Set(splitList([hd.from, hd.to, hd.cc].filter(Boolean).join(',')).map(addrOf))].filter(a => a && a !== String(fromBox).toLowerCase() && _teamMails.set.has(a)).slice(0, 4);
  for (const b of on) {
    // one look per conversation per teammate is enough: the rest of its emails belong to the same conversation
    const fk = b + '|' + (srcThread || mid); if (_fanC[fk] && Date.now() - _fanC[fk] < 15 * 60e3) continue; _fanC[fk] = Date.now(); { const ks = Object.keys(_fanC); if (ks.length > 500) ks.slice(0, 250).forEach(k => delete _fanC[k]); }
    try {
      const r = await gmail(b, 'messages?maxResults=1&q=' + encodeURIComponent('rfc822msgid:' + String(mid).replace(/[<>]/g, '')));
      const m = (r.messages || [])[0]; if (!m || !m.threadId) continue;
      const rref = db.doc('mailrule/' + (b + '_' + m.threadId).replace(/[^\w.@+-]/g, '_')); if ((await rref.get()).exists) continue;
      await rref.set({ login: b, thread: m.threadId, tx: String(txId), by: 'team', at: Date.now(), subject: '', label: '' });
    } catch (e) { console.warn('rule fanout', e.message); }
  }
}
async function notify(items) {
  if (!items.length) return;
  const snap = await db.collection('push').get(); const docs = snap.docs.map(d => ({ ref: d.ref, ...dec(d.data()) })).filter(x => x.token && x.on !== false && !(x.types && x.types['fmail'] === false));
  if (!docs.length) return;
  for (const it of items) {
    const name = (/^\s*"?([^"<]*?)"?\s*</.exec(it.rec.from) || [])[1] || addrOf(it.rec.from);
    const res = await admin.messaging().sendEachForMulticast({
      tokens: docs.map(x => x.token),
      data: { tx: it.rec.tx, fm: it.rec.id },
      webpush: { notification: { title: 'New email · ' + (it.addr || 'File email'), body: name + ': ' + it.rec.subject, icon: '/icon-192.png', tag: it.rec.id },
        fcmOptions: { link: `${APP_URL}/#v=detail&tx=${encodeURIComponent(it.rec.tx)}&tab=fmail&fm=${encodeURIComponent(it.rec.id)}` } }
    });
    res.responses.forEach((r, i) => { const c = r.error && r.error.code; if (c && /registration-token-not-registered|invalid-registration-token|invalid-argument/.test(c)) docs[i].ref.delete().catch(() => {}); });
  }
}
async function withLock(fn) {
  const ref = db.doc('srv/lock');
  const got = await db.runTransaction(async tr => { const s = (await tr.get(ref)).data() || {}; if (s.until && s.until > Date.now()) { tr.set(ref, { again: true }, { merge: true }); return false; } tr.set(ref, { until: Date.now() + 150e3, again: false }); return true; });
  if (!got) return false;
  try { for (let k = 0; k < 3; k++) { await fn(); const s = (await ref.get()).data() || {}; if (!s.again) break; await ref.set({ again: false }, { merge: true }); } }
  finally { await ref.set({ until: 0, again: false }, { merge: true }); }
  return true;
}
async function mailCheck(cfg) {
  const box = mailboxOf(cfg); if (!box) return 0;
  const ref = db.doc('srv/gmail'); let st = (await ref.get()).data() || {};
  if (st.box !== box) st = { box };
  const found = [];
  if (!st.historyId) {
    // First run: pick up anything from the last two days, then follow the mailbox history from here on.
    const prof = await gmail(box, 'profile'); const since = Math.floor((Date.now() - 2 * 864e5) / 1000);
    let pt = '', pages = 0; do { const r = await gmail(box, 'messages?maxResults=100&q=' + encodeURIComponent('after:' + since) + (pt ? '&pageToken=' + pt : ''));
      for (const m of (r.messages || [])) { const x = await importOne(box, m.id); if (x) found.push(x); } pt = r.nextPageToken || ''; pages++; } while (pt && pages < 5);
    st.historyId = prof.historyId;
  } else {
    let pt = '', ids = new Set(), last = st.historyId;
    try {
      do { const r = await gmail(box, `history?startHistoryId=${st.historyId}&historyTypes=messageAdded&maxResults=500` + (pt ? '&pageToken=' + pt : ''));
        (r.history || []).forEach(h => (h.messagesAdded || []).forEach(x => ids.add(x.message.id))); last = r.historyId || last; pt = r.nextPageToken || ''; } while (pt);
    } catch (e) { if (e.status === 404) { st.historyId = (await gmail(box, 'profile')).historyId; await ref.set(clean(st)); return 0; } throw e; }
    for (const id of ids) { try { const x = await importOne(box, id); if (x) found.push(x); } catch (e) { if (e.status !== 404) throw e; } }
    st.historyId = last;
  }
  await ref.set(clean(st), { merge: true });
  try { await notify(found.filter(x => !(x && x.rec && x.rec.done))); } catch (e) { console.error('notify', e); }
  return found.length;
}
async function watchRenew(cfg) {
  const box = mailboxOf(cfg); const ref = db.doc('srv/watch'); const st = (await ref.get()).data() || {};
  if (st.box === box && st.exp && st.exp > Date.now() + 864e5) return true;
  const r = await gmail(box, 'watch', { method: 'POST', json: { topicName: `projects/${PROJECT}/topics/${TOPIC}` } });
  await ref.set({ box, exp: +r.expiration || 0, at: Date.now() }); return true;
}

/* Gmail tells us the moment mail arrives in (or is sent from) a teammate's own mailbox. We read just what changed and file any new
   message that belongs to a conversation already followed for a deal. No waiting for the periodic check. */
async function watchPeople(cfg) {
  const ref = db.doc('srv/watchp'); const st = (await ref.get()).data() || {}; if (st.at && Date.now() - st.at < 6 * 3600e3) return;
  const box = String(mailboxOf(cfg) || '').toLowerCase(); const people = new Set(ADMINS.map(x => String(x).toLowerCase()));
  (await db.collection('logins').get()).docs.forEach(d => people.add(String(d.id).toLowerCase()));
  const exp = Object.assign({}, st.exp || {}); const err = {};
  for (const lg of people) {
    if (!lg || lg === box) continue; const k = lg.replace(/\./g, '_'); if ((exp[k] || 0) > Date.now() + 2 * 864e5) continue;
    try { const r = await gmail(lg, 'watch', { method: 'POST', json: { topicName: `projects/${PROJECT}/topics/${TOPIC}`, labelIds: ['INBOX', 'SENT'], labelFilterBehavior: 'INCLUDE' } }); exp[k] = +r.expiration || 0; }
    catch (e) { err[k] = String(e.message || e).slice(0, 120); }
  }
  await ref.set({ at: Date.now(), exp, err });
}
/* An email that was filed onto a deal from a teammate's own inbox gets the same "New email" notification as mail sent to the
   file address. Mail the team sent is skipped, and the same email arriving in several inboxes notifies once. */
async function ruleNotify(ids, txId) {
  const items = [];
  let addr = '';
  for (const col of ['transactions', 'archive']) { const t = await db.doc(col + '/' + txId).get(); if (t.exists) { addr = ((dec(t.data()).f) || {}).address || ''; break; } }
  for (const id of ids) {
    const d = await db.doc('fmail/' + id).get(); if (!d.exists) continue;
    const rec = Object.assign({ id }, dec(d.data())); if (rec.del || rec.done) continue;
    const from = String(addrOf(rec.from || '') || '').toLowerCase(); if (!from || (await isTeam(from))) continue;
    const key = String(rec.msgid || id).replace(/[^\w.@+-]/g, '_').slice(0, 200);
    try { await db.doc('pushseen/' + key).create({ at: Date.now() }); } catch (e) { continue; }
    items.push({ rec, addr });
  }
  if (items.length) await notify(items);
}
/* ---------- new inbox mail is filed to its deal without TC Desk being open ----------
   Only for a person who has "File confident matches automatically" on (the app mirrors it to mailprefs.<login>.srvfile).
   Only on signs that name one property: that person's Gmail label for it, the street number and street in the subject or
   opening lines, an escrow number or a file code. Who the email is from is never enough here. Newsletters and other list
   mail, a conversation taken off a deal before (mailno/), and anything that points at more than one property are left alone. */
let _dealIx = null;
async function dealIndex() {
  if (_dealIx && Date.now() - _dealIx.at < 3 * 60e3) return _dealIx.L;
  const snap = await db.collection('transactions').get(); const L = [];
  snap.docs.forEach(d => {
    let t = null; try { t = dec(d.data()); } catch (e) { return; } const f = (t && t.f) || null; if (!f) return;
    if (['Canceled', 'Expired', 'Archived'].includes(f.status)) return;
    const a = String(f.address || '').toLowerCase(); const mm = /^(\d+)\s+([a-z0-9']+)/.exec(a);
    const esc = Object.keys(f).filter(x => /^(escrow_?(no|num|number|#)|esc_no|escrow_file_?(no|number))$/i.test(x)).map(x => String(f[x] || '').trim()).filter(x => x.length >= 5 && (x.match(/\d/g) || []).length >= 4);
    const code = String(f.file_code || '').toLowerCase().trim();
    L.push({ id: d.id, kind: t.kind || 'transaction', status: String(f.status || ''), copy: /\(copy\)/i.test(a + ' ' + String(f.title || '')), up: +t.updatedAt || 0, num: mm ? mm[1] : '', street: mm ? mm[2] : '', esc, code: code.length >= 4 ? code : '' });
  });
  _dealIx = { at: Date.now(), L }; return L;
}
/*AUTOPICK*/
function autoPickFrom(L, lbls, txt) {
  const rx = s => new RegExp('(^|[^\\w])' + String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '($|[^\\w])');
  lbls = (lbls || []).map(x => String(x || '').toLowerCase()); txt = String(txt || '').toLowerCase();
  if (lbls.filter(l => /(^|\/)\.{1,2}(property|listing) files\//i.test(l)).length > 1) return null; // filed under two properties by hand: not ours to decide
  const sc = [];
  for (const d of (L || [])) {
    const why = []; let s = 0, lb = false, ad = false;
    if (d.num && d.street) {
      if (lbls.some(l => rx(d.num).test(l) && rx(d.street).test(l))) { lb = true; s += 6; why.push('your Gmail label'); }
      if (rx(d.num).test(txt) && rx(d.street).test(txt)) { ad = true; s += 5; why.push('address in the email'); }
    }
    if ((d.esc || []).some(x => txt.includes(String(x).toLowerCase()))) { s += 5; why.push('escrow number'); }
    if (d.code && rx(d.code).test(txt)) { s += 4; why.push('file code'); }
    if (s) sc.push({ d, s, lb, ad, why });
  }
  if (!sc.length) return null;
  // several records at one address (a listing and its transaction, a copy): the open transaction stands for all of them
  const rank = x => (x.d.kind === 'transaction' ? 40 : 0) + (/clos|cancel|expir|withdr/i.test(x.d.status) ? -15 : 20) - (x.d.copy ? 30 : 0) + x.s * 0.01 + (x.d.up || 0) / 1e15;
  const G = new Map();
  sc.forEach(x => { const k = x.d.num && x.d.street ? x.d.num + '|' + x.d.street : 'id:' + x.d.id; const o = G.get(k);
    if (!o) { G.set(k, x); return; } const keep = rank(x) > rank(o) ? x : o, drop = keep === x ? o : x;
    keep.s = Math.max(keep.s, drop.s); keep.lb = keep.lb || drop.lb; keep.ad = keep.ad || drop.ad; keep.why = [...new Set(keep.why.concat(drop.why))]; G.set(k, keep); });
  const R = [...G.values()].sort((a, b) => b.s - a.s);
  if (R.filter(x => x.lb).length > 1 || R.filter(x => x.ad).length > 2) return null; // a summary that touches several deals
  const top = R[0], two = R[1];
  if (top.s < 5 || (two && top.s < two.s * 2)) return null;
  return { id: top.d.id, why: top.why.join(', ') };
}
/*/AUTOPICK*/
async function autoFileNew(login, th, ids) {
  const pref = await mailPref(login); if (pref.srvfile !== true) return 0;
  const key = (login + '_' + th).replace(/[^\w.@+-]/g, '_');
  if ((await db.doc('mailno/' + key).get()).exists) return 0;
  const t = await gmail(login, `threads/${th}?format=metadata&metadataHeaders=Subject&metadataHeaders=List-Unsubscribe&metadataHeaders=List-Id&metadataHeaders=Precedence`);
  const msgs = (t.messages || []).filter(m => !(m.labelIds || []).includes('DRAFT')); if (!msgs.length) return 0;
  if (!msgs.some(m => (m.labelIds || []).includes('INBOX'))) return 0; // only mail that reached the inbox, never something we just sent
  const H = (m, n) => { const h = (((m.payload || {}).headers) || []).find(x => String(x.name || '').toLowerCase() === n); return h ? String(h.value || '') : ''; };
  if (msgs.some(m => H(m, 'list-unsubscribe') || H(m, 'list-id') || /bulk|list|junk/i.test(H(m, 'precedence')))) return 0;
  const subject = H(msgs[0], 'subject'); const txt = subject + ' ' + msgs.map(m => String(m.snippet || '')).join(' ');
  const used = new Set(); msgs.forEach(m => (m.labelIds || []).forEach(x => used.add(x)));
  const lab = await gmail(login, 'labels'); const lbls = ((lab && lab.labels) || []).filter(l => l && l.type === 'user' && used.has(l.id)).map(l => String(l.name || ''));
  const pick = autoPickFrom(await dealIndex(), lbls, txt); if (!pick) return 0;
  const n = await mailThreadFile(login, th, pick.id, true);
  await db.doc('mailrule/' + key).set({ login, thread: th, tx: pick.id, by: 'TC Desk', at: Date.now(), subject: subject.slice(0, 200), label: '', srv: 1, why: pick.why });
  if (n) { try { await ruleNotify(msgs.map(m => m.id), pick.id); } catch (e) { console.warn('auto notify', e.message); } try { await mailLabel(login, th, pick.id, ''); } catch (e) {} }
  return n || 0;
}
async function rulePush(login, hid) {
  login = String(login || '').toLowerCase(); if (!login || !(await isTeam(login))) return 0;
  const ref = db.doc('srv/rp_' + login.replace(/[^\w@+-]/g, '_')); const st = (await ref.get()).data() || {};
  if (!st.hid) { await ref.set({ hid: String(hid || ''), at: Date.now() }); return 0; }
  let res; try { res = await gmail(login, `history?startHistoryId=${encodeURIComponent(st.hid)}&historyTypes=messageAdded&maxResults=200`); }
  catch (e) { if (e.status === 404) { await ref.set({ hid: String(hid || ''), at: Date.now() }); return 0; } throw e; }
  const byT = new Map();
  (res.history || []).forEach(h => (h.messagesAdded || []).forEach(x => { const m = x.message; if (!m || !m.threadId || (m.labelIds || []).includes('DRAFT')) return; if (!byT.has(m.threadId)) byT.set(m.threadId, []); byT.get(m.threadId).push(m.id); }));
  let filed = 0;
  for (const [th, ids] of byT) {
    const rref = db.doc('mailrule/' + (login + '_' + th).replace(/[^\w.@+-]/g, '_')); const rs = await rref.get();
    if (!rs.exists) { try { filed += await autoFileNew(login, th, ids); } catch (e) { console.warn('auto file', e.message); } continue; }
    const r = dec(rs.data()); if (!r.tx) continue;
    try {
      const n = await mailThreadFile(login, th, r.tx, true, ids); filed += n || 0;
      if (n) { try { await ruleNotify(ids, r.tx); } catch (e) { console.warn('rule notify', e.message); } }
      if (n) { try { await mailLabel(login, th, r.tx, r.label); } catch (e) {} }
      const up = { chk: Date.now() }; if (n) up.last = Date.now(); if (Array.isArray(r.seen)) up.seen = [...new Set(r.seen.concat(ids))];
      await rref.set(up, { merge: true });
    } catch (e) { console.warn('rule push', e.message); }
  }
  await ref.set({ hid: String(res.historyId || hid || st.hid), at: Date.now(), filed: (st.filed || 0) + filed });
  return filed;
}
exports.mailIn = onMessagePublished({ topic: TOPIC, memory: '512MiB', timeoutSeconds: 300 }, async ev => {
  const cfg = await setting('sending');
  let who = '', hid = '';
  try { const m = ev && ev.data && ev.data.message; const j = m && (m.json || JSON.parse(Buffer.from(m.data || '', 'base64').toString() || '{}')); who = String((j && j.emailAddress) || '').toLowerCase(); hid = String((j && j.historyId) || ''); } catch (e) {}
  const box = String(mailboxOf(cfg) || '').toLowerCase();
  if (who) { try { await rulePush(who, hid); } catch (e) { console.warn('rule push', who.split('@')[0], e.message); } }
  if (who && who !== box) return; // a teammate's own mailbox: nothing else to do
  await withLock(() => mailCheck(cfg).then(() => status({ mailOk: true, mailErr: '' })).catch(e => status({ mailOk: false, mailErr: e.message })));
});

/* ---------- chat files move to Google Drive three weeks after they're sent ----------
   Every night at 11 PM Pacific (inside tick) any chat file older than 21 days is copied into the "TC Desk chat files"
   folder (a folder of its own per deal, named by the address; team and direct chats stay in the main folder), the link is saved on the message, a small preview is kept, and the pieces in TC Desk are deleted.
   Direct-chat files are not shared with the domain. When someone opens a moved file in TC Desk, the app writes
   drvget/{id}; drvGet copies the file back into TC Desk for the preview, and the nightly run clears those copies. */
const CHAT_DRIVE_DAYS = 21;
async function chatDriveUpload(tok, folder, dom, m, i, at, addr, plain) {
  let data = ''; for (let c = 0; c < at.n; c++) { const x = await db.doc(`chatatt/${m.id}_${i}_${c}`).get(); if (x.exists) data += dec(x.data()).d || ''; }
  if (!data) return null;
  const name = (addr && !plain ? addr + ' · ' : '') + at.name; const bnd = 'tcd' + Date.now() + i;
  const body = Buffer.concat([Buffer.from(`--${bnd}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${JSON.stringify({ name, parents: [folder], description: `Sent in TC Desk chat by ${m.by || 'the team'}` })}\r\n--${bnd}\r\nContent-Type: ${at.type || 'application/octet-stream'}\r\n\r\n`), Buffer.from(data, 'base64'), Buffer.from(`\r\n--${bnd}--`)]);
  const up = await drive(tok, 'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,webViewLink', { method: 'POST', headers: { 'Content-Type': 'multipart/related; boundary=' + bnd }, body });
  const dm = String(m.txId || '').startsWith('dm:');
  if (dom && !dm) { try { await drive(tok, `files/${up.id}/permissions?sendNotificationEmail=false`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ type: 'domain', domain: dom, role: 'reader' }) }); } catch (e) { console.warn('chat drive share', e.message); } }
  return { id: up.id, link: up.webViewLink || `https://drive.google.com/file/d/${up.id}/view`, at: Date.now() };
}
async function chatDriveDaily(cfg) {
  const now = ptParts(); const ref = db.doc('srv/chatdrive'); const st = (await ref.get()).data() || {};
  if (!st.force && (now.hour < 23 || st.lastDay === now.day)) return;
  if (st.run && Date.now() - st.run < 200e3) return;
  const box = mailboxOf(cfg); if (!box) return;
  await ref.set({ run: Date.now() }, { merge: true });
  const t0 = Date.now(); let moved = 0, failed = 0, finished = true, firstLeft = 0;
  try {
    let tok; try { tok = await mailToken(box, [DRIVE_SCOPE]); } catch (e) { await ref.set({ run: 0, lastErr: e.message, lastDay: now.day, force: false }, { merge: true }); return; }
    const folder = await chatFolder(tok); const dom = box.split('@')[1] || '';
    // 1) clear copies brought back for previews more than a day ago
    const old = await db.collection('drvget').where('at', '<', Date.now() - 864e5).get();
    for (const d of old.docs) { const r = dec(d.data()); const pre = r.kind === 'pk' ? (/^sdatt\/pkt_/.test(r.pre || '') ? r.pre : 'drvget/none_') : r.kind === 'fm' ? `fmatt/${r.msg}_${r.k != null ? r.k : r.i}_` : `chatatt/${r.msg}_${r.i}_`; for (let c = 0; c < (r.n || 0); c++) await db.doc(pre + c).delete().catch(() => {}); await d.ref.delete().catch(() => {}); }
    // 2) move files older than a week
    const cut = Date.now() - CHAT_DRIVE_DAYS * 864e5;
    const sn = await db.collection('chat').where('at', '>', st.from || 0).where('at', '<', cut).get();
    const txCache = {};
    // one folder per deal inside the main folder, made the first time a file of that deal moves
    const fref = db.doc('srv/chatdrivef'); const fmap = (await fref.get()).data() || {};
    const fkey = id => 'f_' + String(id).replace(/[^\w-]/g, '_');
    const dealFolder = async (txId, addr) => {
      if (!addr || !txId || txId === '__team' || String(txId).startsWith('dm:')) return folder;
      const k = fkey(txId); if (fmap[k]) return fmap[k];
      const nf = await drive(tok, 'files?fields=id', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: (String(addr).split(',')[0].trim() || String(addr)).slice(0, 110) + ' Files', mimeType: 'application/vnd.google-apps.folder', parents: [folder] }) });
      fmap[k] = nf.id; await fref.set({ [k]: nf.id }, { merge: true }); return nf.id;
    };
    for (const doc of sn.docs) {
      const m = Object.assign({ id: doc.id }, dec(doc.data()));
      if (m.up || !(m.atts || []).some(x => x && x.n > 0 && !x.drive)) continue;
      if (Date.now() - t0 > 150e3) { finished = false; firstLeft = firstLeft || m.at; continue; }
      if (!(m.txId in txCache)) { const tx = m.txId && m.txId !== '__team' && !String(m.txId).startsWith('dm:') ? await txFor(m.txId) : null; txCache[m.txId] = ((tx && tx.f) || {}).address || ''; }
      const done = {};
      for (let i = 0; i < m.atts.length; i++) { const at = m.atts[i]; if (!at || !(at.n > 0) || at.drive) continue;
        try {
          let d = null, df = folder; try { df = await dealFolder(m.txId, txCache[m.txId]); } catch (e) { console.warn('chat drive folder', e.message); }
          try { d = await chatDriveUpload(tok, df, dom, m, i, at, txCache[m.txId], df !== folder); }
          catch (e) { if (df === folder) throw e; delete fmap[fkey(m.txId)]; try { await fref.set({ [fkey(m.txId)]: admin.firestore.FieldValue.delete() }, { merge: true }); } catch (e2) {} d = await chatDriveUpload(tok, folder, dom, m, i, at, txCache[m.txId]); } // the deal's folder was removed in Drive: main folder this time, a new one next time
          if (d) done[i] = d; } catch (e) { failed++; firstLeft = firstLeft || m.at; console.warn('chat drive', doc.id, e.message); } }
      if (!Object.keys(done).length) continue;
      await db.runTransaction(async tr => { const s0 = await tr.get(doc.ref); if (!s0.exists) return; const x = dec(s0.data());
        (x.atts || []).forEach((a, i) => { if (done[i] && a) { a.drive = done[i]; delete a.driveErr; } }); tr.set(doc.ref, enc(x)); });
      for (const [i, d] of Object.entries(done)) { moved++; for (let c = 0; c < m.atts[i].n; c++) await db.doc(`chatatt/${m.id}_${i}_${c}`).delete().catch(() => {}); }
    }
    // 3) attachments on filed emails older than three weeks: same folder per deal. Pictures inside the email body stay.
    let fmMoved = 0, fmFailed = 0, fmFrom = st.fmFrom || 0, fmDone = true;
    try {
      const fs = await db.collection('fmail').where('date', '>', fmFrom).where('date', '<', cut).orderBy('date').limit(300).get();
      for (const doc of fs.docs) {
        const x = dec(doc.data()); const when = +x.date || 0;
        if (Date.now() - t0 > 170e3) { fmDone = false; break; }
        const todo = []; (x.atts || []).forEach((at, i) => { if (!at || at.del || at.big || at.drive || !(at.n > 0) || at.inl || at.cid) return; if (/^image\//.test(at.type || '') && (at.size || 0) < 60000) return; todo.push(i); });
        if (x.del || !x.tx || !todo.length) { fmFrom = when; continue; }
        if (!(x.tx in txCache)) { const tx = await txFor(x.tx); txCache[x.tx] = ((tx && tx.f) || {}).address || ''; }
        const done = {}; let bad = false;
        for (const i of todo) { const at = x.atts[i]; const k = at.ix != null ? at.ix : i;
          try {
            let data = ''; for (let c = 0; c < at.n; c++) { const p = await db.doc(`fmatt/${doc.id}_${k}_${c}`).get(); if (!p.exists) { data = ''; break; } data += dec(p.data()).d || ''; }
            if (!data) continue; // nothing stored to move
            let df = folder; try { df = await dealFolder(x.tx, txCache[x.tx]); } catch (e) { console.warn('mail drive folder', e.message); }
            const name = (df === folder && txCache[x.tx] ? txCache[x.tx] + ' · ' : '') + (at.name || 'attachment'); const bnd = 'tcf' + Date.now() + i;
            const body = Buffer.concat([Buffer.from(`--${bnd}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${JSON.stringify({ name, parents: [df], description: 'Attachment from an email filed in TC Desk' })}\r\n--${bnd}\r\nContent-Type: ${at.type || 'application/octet-stream'}\r\n\r\n`), Buffer.from(data, 'base64'), Buffer.from(`\r\n--${bnd}--`)]);
            const up = await drive(tok, 'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,webViewLink,size', { method: 'POST', headers: { 'Content-Type': 'multipart/related; boundary=' + bnd }, body });
            // only count it when Drive holds every byte
            if (up && up.id && (!up.size || Math.abs(+up.size - Buffer.from(data, 'base64').length) < 2)) {
              if (dom) { try { await drive(tok, `files/${up.id}/permissions?sendNotificationEmail=false`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ type: 'domain', domain: dom, role: 'reader' }) }); } catch (e) { console.warn('mail drive share', e.message); } }
              done[i] = { id: up.id, link: up.webViewLink || `https://drive.google.com/file/d/${up.id}/view`, at: Date.now() };
            } else bad = true;
          } catch (e) { bad = true; fmFailed++; console.warn('mail drive', doc.id, e.message); }
        }
        if (Object.keys(done).length) {
          await db.runTransaction(async tr => { const s0 = await tr.get(doc.ref); if (!s0.exists) return; const y = dec(s0.data()); (y.atts || []).forEach((a2, i) => { if (done[i] && a2) a2.drive = done[i]; }); tr.set(doc.ref, enc(y)); });
          for (const i of Object.keys(done)) { fmMoved++; const at = x.atts[i]; const k = at.ix != null ? at.ix : i; for (let c = 0; c < at.n; c++) await db.doc(`fmatt/${doc.id}_${k}_${c}`).delete().catch(() => {}); }
        }
        if (bad) { try { await ref.set({ fmSkipped: admin.firestore.FieldValue.arrayUnion(doc.id) }, { merge: true }); } catch (e) {} } // it stays in TC Desk; the rest carry on
        fmFrom = when;
      }
      if (fs.size >= 300) fmDone = false;
    } catch (e) { fmDone = false; console.warn('mail drive step', e.message); await ref.set({ fmErr: String(e.message || e).slice(0, 200) }, { merge: true }); }
    if (!fmDone) finished = finished && false;
    // 4) disclosure packet files older than three weeks: same folder per deal. pktq/<deal>_<n> says where the pieces are.
    let pkMoved = 0, pkFailed = 0, pkDone = true;
    try {
      const ps = await db.collection('pktq').where('mv', '==', 0).get();
      for (const doc of ps.docs) {
        const q = dec(doc.data()); if (!(q.at < cut) || !q.txId || !(q.n > 0) || q.driveId) continue;
        if (Date.now() - t0 > 200e3) { pkDone = false; break; }
        try {
          const pre = `sdatt/pkt_${q.txId}_${q.ix}_`;
          let data = ''; for (let c = 0; c < q.n; c++) { const p = await db.doc(pre + c).get(); if (!p.exists) { data = ''; break; } data += dec(p.data()).d || ''; }
          if (!data) { await doc.ref.set({ mv: 2 }, { merge: true }); continue; } // nothing stored to move
          if (!(q.txId in txCache)) { const tx = await txFor(q.txId); txCache[q.txId] = ((tx && tx.f) || {}).address || ''; }
          let df = folder; try { df = await dealFolder(q.txId, txCache[q.txId]); } catch (e) { console.warn('packet drive folder', e.message); }
          const name = (df === folder && txCache[q.txId] ? txCache[q.txId] + ' · ' : '') + (q.name || 'document.pdf'); const bnd = 'tcp' + Date.now() + pkMoved;
          const buf = Buffer.from(data, 'base64');
          const body = Buffer.concat([Buffer.from(`--${bnd}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${JSON.stringify({ name, parents: [df], description: 'Disclosure packet document from TC Desk' })}\r\n--${bnd}\r\nContent-Type: application/pdf\r\n\r\n`), buf, Buffer.from(`\r\n--${bnd}--`)]);
          const up = await drive(tok, 'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,webViewLink,size', { method: 'POST', headers: { 'Content-Type': 'multipart/related; boundary=' + bnd }, body });
          if (!(up && up.id && (!up.size || Math.abs(+up.size - buf.length) < 2))) { pkFailed++; continue; } // only count it when Drive holds every byte
          if (dom) { try { await drive(tok, `files/${up.id}/permissions?sendNotificationEmail=false`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ type: 'domain', domain: dom, role: 'reader' }) }); } catch (e) { console.warn('packet drive share', e.message); } }
          await doc.ref.set({ mv: 1, driveId: up.id, driveLink: up.webViewLink || `https://drive.google.com/file/d/${up.id}/view`, driveAt: Date.now() }, { merge: true });
          for (let c = 0; c < q.n; c++) await db.doc(pre + c).delete().catch(() => {});
          pkMoved++;
        } catch (e) { pkFailed++; console.warn('packet drive', doc.id, e.message); }
      }
    } catch (e) { pkDone = false; console.warn('packet drive step', e.message); }
    if (!pkDone) finished = false;
    const patch = { run: 0, lastAt: Date.now(), lastMoved: moved, lastFailed: failed, lastErr: '', force: false, from: firstLeft ? firstLeft - 1 : cut, fmFrom, fmMoved, fmFailed, fmAt: Date.now(), pkMoved, pkFailed };
    if (finished) patch.lastDay = now.day;
    await ref.set(patch, { merge: true });
  } catch (e) { await ref.set({ run: 0, lastErr: e.message || String(e), lastDay: now.day, force: false }, { merge: true }); }
}
exports.drvGet = onDocumentCreated({ document: 'drvget/{id}', memory: '1GiB', timeoutSeconds: 120 }, async ev => {
  const r = ev.data && dec(ev.data.data()); if (!r) return; const ref = ev.data.ref;
  if (r.kind === 'pk') {
    try {
      const qs = await db.doc('pktq/' + r.msg).get(); if (!qs.exists) throw new Error('That file is gone');
      const q = dec(qs.data()); if (!q.driveId) throw new Error('That file is not in Google Drive');
      const pre = `sdatt/pkt_${q.txId}_${q.ix}_`;
      if ((await db.doc(pre + '0').get()).exists) { await ref.set({ done: true, n: q.n, pre, at: Date.now() }, { merge: true }); return; }
      const cfg = await setting('sending'); const tok = await mailToken(mailboxOf(cfg), [DRIVE_SCOPE]);
      const res = await fetch(`https://www.googleapis.com/drive/v3/files/${q.driveId}?alt=media`, { headers: { Authorization: 'Bearer ' + tok } });
      if (!res.ok) throw new Error(res.status === 404 ? 'The file was deleted from Google Drive' : 'Google Drive said ' + res.status);
      const d = Buffer.from(await res.arrayBuffer()).toString('base64'); const n = Math.max(1, Math.ceil(d.length / 700000));
      for (let c = 0; c < n; c++) await db.doc(pre + c).set({ id: `pkt_${q.txId}_${q.ix}_${c}`, d: d.slice(c * 700000, (c + 1) * 700000) });
      if (n !== q.n) await qs.ref.set({ n }, { merge: true });
      await ref.set({ done: true, n, pre, at: Date.now() }, { merge: true });
    } catch (e) { await ref.set({ done: true, err: String(e.message || e).slice(0, 200), at: Date.now() }, { merge: true }); }
    return;
  }
  if (r.kind === 'fm') {
    try {
      const ms = await db.doc('fmail/' + r.msg).get(); if (!ms.exists) throw new Error('That email is gone');
      const m = dec(ms.data()); const at = (m.atts || [])[r.i]; if (!at || !at.drive) throw new Error('That file is not in Google Drive');
      const k = at.ix != null ? at.ix : r.i;
      if ((await db.doc(`fmatt/${r.msg}_${k}_0`).get()).exists) { await ref.set({ done: true, n: at.n, k, at: Date.now() }, { merge: true }); return; }
      const cfg = await setting('sending'); const tok = await mailToken(mailboxOf(cfg), [DRIVE_SCOPE]);
      const res = await fetch(`https://www.googleapis.com/drive/v3/files/${at.drive.id}?alt=media`, { headers: { Authorization: 'Bearer ' + tok } });
      if (!res.ok) throw new Error(res.status === 404 ? 'The file was deleted from Google Drive' : 'Google Drive said ' + res.status);
      const d = Buffer.from(await res.arrayBuffer()).toString('base64'); const n = Math.max(1, Math.ceil(d.length / 700000));
      for (let c = 0; c < n; c++) await db.doc(`fmatt/${r.msg}_${k}_${c}`).set({ d: d.slice(c * 700000, (c + 1) * 700000) });
      if (n !== at.n) await db.runTransaction(async tr => { const s0 = await tr.get(ms.ref); const x = dec(s0.data()); if (x.atts && x.atts[r.i]) x.atts[r.i].n = n; tr.set(ms.ref, enc(x)); });
      await ref.set({ done: true, n, k, at: Date.now() }, { merge: true });
    } catch (e) { await ref.set({ done: true, err: String(e.message || e).slice(0, 200), at: Date.now() }, { merge: true }); }
    return;
  }
  try {
    const ms = await db.doc('chat/' + r.msg).get(); if (!ms.exists) throw new Error('That message is gone');
    const m = dec(ms.data()); const at = (m.atts || [])[r.i]; if (!at || !at.drive) throw new Error('That file is not in Google Drive');
    if ((await db.doc(`chatatt/${r.msg}_${r.i}_0`).get()).exists) { await ref.set({ done: true, n: at.n, at: Date.now() }, { merge: true }); return; }
    const cfg = await setting('sending'); const tok = await mailToken(mailboxOf(cfg), [DRIVE_SCOPE]);
    const res = await fetch(`https://www.googleapis.com/drive/v3/files/${at.drive.id}?alt=media`, { headers: { Authorization: 'Bearer ' + tok } });
    if (!res.ok) throw new Error(res.status === 404 ? 'The file was deleted from Google Drive' : 'Google Drive said ' + res.status);
    const d = Buffer.from(await res.arrayBuffer()).toString('base64'); const n = Math.max(1, Math.ceil(d.length / 700000));
    for (let c = 0; c < n; c++) await db.doc(`chatatt/${r.msg}_${r.i}_${c}`).set({ d: d.slice(c * 700000, (c + 1) * 700000) });
    if (n !== at.n) await db.runTransaction(async tr => { const s0 = await tr.get(ms.ref); const x = dec(s0.data()); if (x.atts && x.atts[r.i]) x.atts[r.i].n = n; tr.set(ms.ref, enc(x)); });
    await ref.set({ done: true, n, at: Date.now() }, { merge: true });
  } catch (e) { await ref.set({ done: true, err: String(e.message || e).slice(0, 200), at: Date.now() }, { merge: true }); }
});
/* ---------- Mail tab: a teammate files an email from their OWN Gmail onto a deal ----------
   The app writes mailfile/{id} = { login, thread, msg, tx, auto } (rules: login must be the writer's own address).
   The server reads that person's mailbox (domain-wide access), copies every message of the thread onto the deal's
   File email tab, adds the property label in their Gmail (Settings → Sending), and with auto keeps filing new replies. */
async function mailThreadFile(login, thread, txId, onlyNew, only) {
  let tx = await txFor(txId); if (!tx) { await new Promise(r => setTimeout(r, 6000)); tx = await txFor(txId); } if (!tx) throw new Error('That deal was not found');
  const hit = { id: txId, addr: (tx.f || {}).address || '' };
  const t = await gmail(login, `threads/${thread}?format=minimal`); let n = 0;
  for (const m of (t.messages || [])) {
    if ((m.labelIds || []).includes('DRAFT')) continue;
    if (only && !only.includes(m.id)) continue;
    if (onlyNew && (await db.doc('fmail/' + m.id).get()).exists) continue;
    try { const r = await importFull(login, m.id, hit, { rec: { login, via: 'mail' }, refile: !onlyNew }); if (r) n++; } catch (e) { console.warn('mail file', m.id, e.message); }
  }
  return n;
}
/* ---------- each person's own property label ----------
   Their label for the deal if they picked one; else one they already have for the address (nested ones first,
   e.g. "..Property Files/Foxworthy 1424 Ave"); else a new one in that style ("Main 123 St") under their parent label. */
const SV_SFX = new Set(['st','street','ave','avenue','rd','road','blvd','boulevard','dr','drive','ln','lane','ct','court','way','pl','place','cir','circle','ter','terrace','pkwy','parkway','hwy','loop','sq','trl']);
const SV_LEAD = new Set(['paseo','avenida','calle','camino','via','vía','corte','plaza','sendero','vereda','circulo','calzada']);
const SV_ART = new Set(['de','del','la','las','los','el']);
function svStreet(a) {
  const T = String(a || '').split(',')[0].trim().split(/\s+/).filter(Boolean); if (!T.length) return '';
  const SUF = { avenue: 'Ave', street: 'St', boulevard: 'Blvd', road: 'Rd', drive: 'Dr', lane: 'Ln', court: 'Ct', place: 'Pl', circle: 'Cir', terrace: 'Ter', parkway: 'Pkwy', highway: 'Hwy', square: 'Sq', trail: 'Trl', expressway: 'Expy', freeway: 'Fwy' };
  const DIR = { north: 'N', south: 'S', east: 'E', west: 'W', northeast: 'NE', northwest: 'NW', southeast: 'SE', southwest: 'SW' }; const UNIT = { apartment: 'Apt', suite: 'Ste' };
  const k = w => w.replace(/\.$/, '').toLowerCase();
  const u = T.findIndex((w, ix) => ix > 1 && (UNIT[k(w)] || /^(apt|ste|unit|#)/i.test(w)));
  const body = u > 0 ? T.slice(0, u) : T.slice(), tail = u > 0 ? T.slice(u).map(w => UNIT[k(w)] || w) : [];
  let end = body.length - 1; if (end > 1 && DIR[k(body[end])]) { body[end] = DIR[k(body[end])]; end--; } if (end > 1 && SUF[k(body[end])]) body[end] = SUF[k(body[end])];
  if (/^\d/.test(body[0]) && body.length > 3 && DIR[k(body[1])]) body[1] = DIR[k(body[1])];
  return body.concat(tail).join(' ');
}
function svLblFmt(a) {
  const raw = String(a || '').split(',')[0].trim(); const T = svStreet(raw).split(' ').filter(Boolean); if (T.length < 2 || !/^\d/.test(T[0])) return raw; const num = T[0];
  const u = T.findIndex((w, i) => i > 1 && /^(#|unit|apt|ste|suite|bldg)/i.test(w)); const body = u > 0 ? T.slice(1, u) : T.slice(1), unit = u > 0 ? T.slice(u) : []; const lw = w => w.toLowerCase().replace(/\./g, '');
  if (body.length > 1 && SV_LEAD.has(lw(body[0]))) { const lead = body.shift(); while (body.length > 1 && SV_ART.has(lw(body[0]))) body.shift(); return [].concat(body, [num, lead], unit).join(' '); }
  let sx = -1; for (let i = 1; i < body.length; i++) if (SV_SFX.has(lw(body[i]))) sx = i;
  const name = sx > 0 ? body.slice(0, sx) : body, tail = sx > 0 ? body.slice(sx) : []; return [].concat(name, [num], tail, unit).join(' ');
}
const _lblC = {};
async function gmLabels(tok, login) {
  const c = _lblC[login]; if (c && Date.now() - c.at < 5 * 60e3) return c.L;
  const L = (((await (await fetch('https://gmail.googleapis.com/gmail/v1/users/me/labels', { headers: { Authorization: 'Bearer ' + tok } })).json()).labels) || []).filter(l => l.type === 'user');
  _lblC[login] = { at: Date.now(), L }; return L;
}
// the name of one of the team's own sections ('' for transactions and listings)
async function kindName(k) { if (!k || k === 'listing' || k === 'transaction') return ''; try { const kc = await setting('kinds'); return ((((kc || {}).extra) || []).find(x => x && x.k === k) || {}).one || 'Record'; } catch (e) { return 'Record'; } }
async function mailPref(login) { const all = await setting('mailprefs').catch(() => ({})); const v = (all || {})[String(login || '').toLowerCase()]; return (v && typeof v === 'object') ? v : {}; }
// each person's label folders by stage: new listings, transactions, closed, canceled/expired (set in Settings > My email, or found in their labels)
const LBL_PAST = /(^z*|[^a-z])(archive[sd]?|old|closed|done|past|dead|cancel+ed|expired|sold)([^a-z]|$)/i;
const LBL_X = /cancel|expired|dead|withdrawn/i;
function lblFolders(L, pref) {
  const par = n => { const i = String(n).lastIndexOf('/'); return i > 0 ? String(n).slice(0, i) : ''; };
  const clean = v => String(v || '').trim().replace(/\/+$/, '');
  const LST = /listing/i; const cnt = {}, lcnt = {}, ccnt = {}, xcnt = {};
  L.forEach(l => { const fo = par(l.name); if (!fo) return; const leaf = l.name.slice(fo.length + 1);
    if (LBL_PAST.test(fo)) { (LBL_X.test(fo) ? xcnt : ccnt)[fo] = ((LBL_X.test(fo) ? xcnt : ccnt)[fo] || 0) + 1; return; }
    if (LST.test(fo)) { lcnt[fo] = (lcnt[fo] || 0) + 1; return; }
    if (/(^|\s)\d+[a-z]?(\s|$)/i.test(leaf)) cnt[fo] = (cnt[fo] || 0) + 1; });
  const top = o => Object.keys(o).sort((x, y) => o[y] - o[x])[0] || '';
  const tparent = clean(pref.parent) || top(cnt) || (L.some(l => l.name === '..Property Files') ? '..Property Files' : '');
  const lparent = clean(pref.lparent) || top(lcnt) || ((L.find(l => !l.name.includes('/') && LST.test(l.name) && !LBL_PAST.test(l.name)) || {}).name || '');
  const cparent = clean(pref.cparent) || top(ccnt);
  const xparent = clean(pref.xparent) || top(xcnt) || cparent;
  return { tparent, lparent, cparent, xparent };
}
// which stage a deal is in, for its label: 'x' canceled/expired, 'c' closed, 'l' listing, 't' transaction
// the status's group from the team's Statuses setting (built-ins default as below)
const ST_BASE_G = { transaction: { Open: 'open', 'Clear To Close': 'open', Closed: 'closed', Compliance: 'closed', 'Awaiting Payment': 'closed', Completed: 'closed', Holding: 'hold', Canceled: 'cancel' }, listing: { Incomplete: 'open', 'First Look': 'open', Active: 'open', Pending: 'hold', Closed: 'closed', Completed: 'closed', Holding: 'hold', Expired: 'cancel', Canceled: 'cancel' } };
function stGroupOf(cfg, kind, v) { kind = kind === 'listing' ? 'listing' : 'transaction'; if (v === 'Archived') return 'closed'; const L = (cfg || {})[kind]; const o = Array.isArray(L) && L.find(x => x && x.v === v); if (o && o.g) return o.g; return ST_BASE_G[kind][v] || (/^cancel+ed$/i.test(v) ? 'cancel' : 'open'); }
function lblStage(tx, twin, cfg) {
  const st = t => String(((t && t.f) || {}).status || '');
  if (tx && tx.kind === 'listing' && twin && stGroupOf(cfg, twin.kind, st(twin)) !== 'cancel') tx = twin; // a listing that became a transaction follows the transaction
  const s = st(tx); const g = s === 'Archived' ? (((tx && tx.f) || {}).canceled_on ? 'cancel' : 'closed') : stGroupOf(cfg, tx && tx.kind, s);
  if (g === 'cancel') return 'x';
  if (g === 'closed' || (tx && tx.vault)) return 'c';
  return tx && tx.kind === 'listing' ? 'l' : 't';
}
async function lblMove(tok, login, L, old, parent) {
  const par = n => { const i = String(n).lastIndexOf('/'); return i > 0 ? String(n).slice(0, i) : ''; };
  const nm = parent + '/' + old.name.split('/').pop();
  const ex = L.find(x => x.name.toLowerCase() === nm.toLowerCase()); if (ex) return ex.name;
  const c = {}; L.forEach(x => { if (par(x.name) === parent && x.color && x.color.backgroundColor) { const k = x.color.backgroundColor + '|' + (x.color.textColor || '#ffffff'); c[k] = (c[k] || 0) + 1; } }); const k = Object.keys(c).sort((a, b) => c[b] - c[a])[0];
  const body = { name: nm }; if (k) { const [bg, fg] = k.split('|'); body.color = { backgroundColor: bg, textColor: fg }; }
  try { const r = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/labels/' + encodeURIComponent(old.id), { method: 'PATCH', headers: { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
    if (!r.ok) return null;
    delete _lblC[login]; const ref = db.doc('srv/gmlabel'); const st = (await ref.get()).data() || {}; const map = st.names || {}; Object.keys(map).forEach(x => { if (x.startsWith(login + '|')) delete map[x]; }); await ref.set({ names: map }, { merge: false }).catch(() => {});
    return nm; } catch (e) { console.warn('label move', e.message); return null; }
}
async function ownLabel(tok, login, tx, parentCfg) {
  login = String(login || '').toLowerCase(); const f = (tx && tx.f) || {};
  const L = await gmLabels(tok, login); const pref = await mailPref(login);
  const par = n => { const i = String(n).lastIndexOf('/'); return i > 0 ? String(n).slice(0, i) : ''; };
  if (tx && tx.kind && tx.kind !== 'listing' && tx.kind !== 'transaction') { // your own sections: one folder per section, and the record's name as the label
    const nm = String(f.address || '').replace(/\//g, '-').trim(); if (!nm) return '';
    const hasL = n => L.find(l => l.name.toLowerCase() === String(n).toLowerCase());
    const own0 = String((f.gmail_labels || {})[login] || '').trim(); if (own0 && hasL(own0)) return hasL(own0).name;
    const kc = await setting('kinds').catch(() => ({})); const ke = (((kc || {}).extra) || []).find(x => x && x.k === tx.kind) || {};
    const sfk = String((pref.sfold || {})[tx.kind + '|' + String(f.status || '')] || '').trim().replace(/\/+$/, '');
    const folder = sfk || String(pref['kfold_' + tx.kind] || '').trim().replace(/\/+$/, '') || ke.many || (ke.one ? ke.one + 's' : '') || 'Records';
    const hit = hasL(folder + '/' + nm) || L.find(l => l.name.split('/').pop().trim().toLowerCase() === nm.toLowerCase());
    return hit ? hit.name : folder + '/' + nm;
  }
  const { tparent, lparent, cparent, xparent } = lblFolders(L, pref);
  let twin = null; if (tx && tx.kind === 'listing' && f.tx_id) twin = await txFor(f.tx_id).catch(() => null);
  const stCfg = await setting('statuses').catch(() => ({}));
  const stage = lblStage(tx, twin, stCfg);
  const fin = stage === 'c' || stage === 'x';
  // this person's own folder for the deal's exact status, if they set one
  const sfold = pref.sfold || {}; const sd = (tx && tx.kind === 'listing' && twin && stage !== 'l') ? twin : tx;
  const sf = String(sfold[((sd && sd.kind) === 'listing' ? 'listing' : 'transaction') + '|' + String(((sd && sd.f) || {}).status || '')] || '').trim().replace(/\/+$/, '');
  const want = sf || (stage === 'x' ? xparent : stage === 'c' ? cparent : stage === 'l' && lparent && lparent !== tparent ? lparent : tparent);
  const managed = new Set([tparent, lparent, cparent, xparent].concat(Object.values(sfold).map(v => String(v || '').trim().replace(/\/+$/, ''))).filter(Boolean));
  const move = pref.move !== false;
  const has = n => L.find(l => l.name.toLowerCase() === String(n).toLowerCase());
  // the deal's label: the one this person picked if it still exists, otherwise the best match by street number and name
  const ownPick = String((f.gmail_labels || {})[login] || '').trim();
  let cur = ownPick && has(ownPick) && (fin || !LBL_PAST.test(par(ownPick))) ? has(ownPick) : null;
  if (!cur) { const a = String(f.address || '').split(',')[0].trim(); const mm = /^(\d+[A-Za-z]?)\s+(.+)$/.exec(a);
    if (mm) { const num = mm[1].toLowerCase(); const words = mm[2].toLowerCase().split(/\s+/).filter(w => w.length > 1 && !SV_SFX.has(w) && !/^(#|unit|apt)/.test(w));
      const hits = L.filter(l => { const seg = l.name.split('/').pop().toLowerCase(); return new RegExp('(^|\\s)' + num + '(\\s|$)').test(seg) && words.length && seg.includes(words[0]); });
      const okHit = l => fin || !LBL_PAST.test(par(l.name));
      cur = hits.find(l => want && par(l.name) === want) || hits.find(l => okHit(l) && managed.has(par(l.name))) || hits.find(l => okHit(l) && l.name.includes('/')) || hits.find(okHit) || null; } }
  if (cur) {
    if (!want || par(cur.name) === want) return cur.name;
    // move it to the folder for the deal's stage, but only out of this person's own stage folders (labels kept anywhere else are left alone)
    if (move && managed.has(par(cur.name))) { const nm = await lblMove(tok, login, L, cur, want); if (nm) return nm; }
    return cur.name;
  }
  if (fin) return ''; // a finished deal never gets a brand-new label
  const a = String(f.address || '').split(',')[0].trim(); if (!/^\d/.test(a)) return '';
  const nm = svLblFmt(a); return want ? want + '/' + nm : nm;
}
async function mailLabel(login, thread, txId, name) {
  // the deal's own Gmail label (picked in the Email tab, or matched to one you already have) wins over the setting
  // each person's own label for the deal (labels never cross from one teammate's Gmail into another's)
  const tx = await txFor(txId); const own = (tx && tx.f && tx.f.gmail_labels) || {}; let nm = own[String(login).toLowerCase()] ? String(own[String(login).toLowerCase()]).trim() : '';
  const pref = await mailPref(login); const cfg0 = await setting('sending');
  if (pref.auto === false || (pref.auto == null && !cfg0.fmDoneProp)) return;
  const tok = await mailToken(login, [GM_MOD]);
  // the saved pick only counts if it still sits in this person's folder (an old pick in Archives/Old is ignored)
  nm = await ownLabel(tok, login, tx, '');
  if (!nm) return;
  const id = await gmLabelId(tok, nm, login);
  await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/threads/${thread}/modify`, { method: 'POST', headers: { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, body: JSON.stringify({ addLabelIds: [id] }) });
}
exports.mailFile = onDocumentCreated({ document: 'mailfile/{id}', memory: '1GiB', cpu: 1, concurrency: 4, timeoutSeconds: 300, maxInstances: 8 }, async ev => {
  const r = ev.data && dec(ev.data.data()); if (!r) return; const ref = ev.data.ref;
  try {
    const login = String(r.login || '').toLowerCase(); if (!login || !(await isTeam(login))) throw new Error('Not a team mailbox');
    const n = await mailThreadFile(login, r.thread, r.tx, false);
    if (r.auto) await db.doc('mailrule/' + (login + '_' + r.thread).replace(/[^\w.@+-]/g, '_')).set({ login, thread: r.thread, tx: r.tx, by: r.by || '', at: Date.now(), subject: r.subject || '', label: r.label || '' });
    try { await mailLabel(login, r.thread, r.tx, r.label); } catch (e) { console.warn('mail label', e.message); }
    await ref.set({ done: true, n, at2: Date.now() }, { merge: true });
  } catch (e) { await ref.set({ done: true, err: String(e.message || e).slice(0, 200) }, { merge: true }); }
});
// Archive / read / unread / trash in the writer's own Gmail (mailact/{id} = { login, thread, act }).
exports.mailAct = onDocumentCreated({ document: 'mailact/{id}', memory: '512MiB', cpu: 1, concurrency: 20, maxInstances: 10 }, async ev => {
  const r = ev.data && dec(ev.data.data()); if (!r) return; const ref = ev.data.ref;
  try {
    const login = String(r.login || '').toLowerCase(); if (!login || !(await isTeam(login))) throw new Error('Not a team mailbox');
    const tok = await mailToken(login, [GM_MOD]); const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' };
    const base = `https://gmail.googleapis.com/gmail/v1/users/me/threads/${r.thread}`;
    if (r.act === 'unfile') {
      // wrong deal: stop auto-filing, take this mailbox's copies of the thread off the deal, remove the property label
      await db.doc('mailrule/' + (login + '_' + r.thread).replace(/[^\w.@+-]/g, '_')).delete().catch(() => {});
      await db.doc('mailno/' + (login + '_' + r.thread).replace(/[^\w.@+-]/g, '_')).set({ at: Date.now(), tx: r.tx || '' }).catch(() => {});
      const t = await gmail(login, `threads/${r.thread}?format=minimal`);
      for (const m of (t.messages || [])) {
        const fr = db.doc('fmail/' + m.id); const s = await fr.get(); if (!s.exists) continue;
        const x = dec(s.data()); if (String(x.login || '').toLowerCase() === login && (!r.tx || x.tx === r.tx)) await fr.delete();
      }
      const cfg = await setting('sending');
      if (r.tx) { const tx = await txFor(r.tx); const nm = await ownLabel(tok, login, tx, '');
        if (nm) { try { const id = await gmLabelId(tok, nm, login); await fetch(base + '/modify', { method: 'POST', headers: H, body: JSON.stringify({ removeLabelIds: [id] }) }); } catch (e) { console.warn('unfile label', e.message); } } }
      await ref.delete(); return;
    }
    if (r.act === 'draft' || r.act === 'draftdel') {
      // a reply being written in TC Desk is kept as a Gmail draft in the same conversation
      const dref = db.doc('maildraft/' + (login + '_' + r.thread).replace(/[^\w.@+-]/g, '_')); const cur = (await dref.get()).data() || {};
      const D = 'https://gmail.googleapis.com/gmail/v1/users/me/drafts';
      if (r.act === 'draftdel') {
        let id = cur.draftId || '';
        // a draft written in Gmail itself: find it by its message
        if (!id && r.msg) { try { const L = await (await fetch(D + '?maxResults=100&q=' + encodeURIComponent('in:drafts'), { headers: H })).json(); const hit = (L.drafts || []).find(x => x.message && x.message.id === r.msg); if (hit) id = hit.id; } catch (e) {} }
        if (id) await fetch(D + '/' + id, { method: 'DELETE', headers: H }).catch(() => {}); await dref.delete().catch(() => {}); await ref.delete(); return; }
      const body = { message: { raw: String(r.raw || ''), threadId: r.thread } }; let res = null; let id = cur.draftId || '';
      if (id) { res = await fetch(D + '/' + id, { method: 'PUT', headers: H, body: JSON.stringify(Object.assign({ id }, body)) }); if (res.status === 404) id = ''; }
      if (!id) res = await fetch(D, { method: 'POST', headers: H, body: JSON.stringify(body) });
      if (!res.ok) { let m = ''; try { m = (await res.json()).error.message; } catch (e) {} throw new Error(m || 'Gmail ' + res.status); }
      const j = await res.json(); await dref.set({ login, thread: r.thread, draftId: j.id || id, at: Date.now() }); await ref.delete(); return;
    }
    if (r.act === 'mod') {
      // labels / move to: add and remove Gmail labels (new label names are created first)
      const add = (r.add || []).filter(Boolean).map(String); for (const nm of (r.addNames || [])) { if (String(nm || '').trim()) add.push(await gmLabelId(tok, nm, login)); }
      const rm = (r.rm || []).filter(Boolean).map(String).filter(x => !add.includes(x));
      const res = await fetch(base + '/modify', { method: 'POST', headers: H, body: JSON.stringify({ addLabelIds: add, removeLabelIds: rm }) });
      if (!res.ok) { let m = ''; try { m = (await res.json()).error.message; } catch (e) {} if (/invalid label|not found/i.test(m)) await db.doc('srv/gmlabel').set({ names: {} }, { mergeFields: ['names'] }); throw new Error(m || 'Gmail ' + res.status); }
      await ref.delete(); return;
    }
    const body = { archive: { removeLabelIds: ['INBOX', 'UNREAD'] }, read: { removeLabelIds: ['UNREAD'] }, unread: { addLabelIds: ['UNREAD'] }, inbox: { addLabelIds: ['INBOX'] } }[r.act];
    const res = (r.act === 'trash' || r.act === 'untrash') ? await fetch(base + '/' + r.act, { method: 'POST', headers: H }) : await fetch(base + '/modify', { method: 'POST', headers: H, body: JSON.stringify(body || {}) });
    if (!res.ok) { let m = ''; try { m = (await res.json()).error.message; } catch (e) {} throw new Error(m || 'Gmail ' + res.status); }
    await ref.delete();
  } catch (e) { await ref.set({ done: true, err: String(e.message || e).slice(0, 200) }, { merge: true }); }
});
// Schedule send (Email tab → Send ▾): at its time, send it from that teammate's own Gmail, in the same conversation.
async function schedSweep() {
  const sn = await db.collection('mailsched').where('at', '<=', Date.now()).limit(20).get();
  for (const d of sn.docs) {
    const r = dec(d.data()); const login = String(r.login || '').toLowerCase();
    if (r.err && (r.tries || 0) >= 3) continue;
    try {
      if (!login || !(await isTeam(login))) { await d.ref.delete(); continue; }
      const tok = await mailToken(login, [GM_MOD]); const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' };
      const body = { raw: String(r.raw || '') }; if (r.thread) body.threadId = String(r.thread);
      let res = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/messages/send', { method: 'POST', headers: H, body: JSON.stringify(body) });
      if (!res.ok && body.threadId && (res.status === 400 || res.status === 404)) { delete body.threadId; res = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/messages/send', { method: 'POST', headers: H, body: JSON.stringify(body) }); }
      if (!res.ok) { let m = ''; try { m = (await res.json()).error.message; } catch (e) {} await d.ref.set({ err: m || ('Gmail ' + res.status), tries: (r.tries || 0) + 1 }, { merge: true }); continue; }
      await d.ref.delete();
    } catch (e) { console.warn('sched', e.message); await d.ref.set({ err: String(e.message || e).slice(0, 200), tries: (r.tries || 0) + 1 }, { merge: true }).catch(() => {}); }
  }
}
// Snoozed emails (Email tab → 💤): when their time comes, back into the inbox as unread.
async function snoozeSweep() {
  const sn = await db.collection('mailsnooze').where('until', '<=', Date.now()).limit(40).get();
  for (const d of sn.docs) {
    const r = dec(d.data()); const login = String(r.login || '').toLowerCase();
    try {
      if (login && r.thread && (await isTeam(login))) {
        const tok = await mailToken(login, [GM_MOD]);
        const res = await fetch(`https://gmail.googleapis.com/gmail/v1/users/me/threads/${r.thread}/modify`, { method: 'POST', headers: { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, body: JSON.stringify({ addLabelIds: ['INBOX', 'UNREAD'] }) });
        if (!res.ok && res.status !== 404) { console.warn('snooze', res.status); continue; }
      }
      await d.ref.delete();
    } catch (e) { console.warn('snooze', e.message); }
  }
}

/* Email tab: read (and send from) the signed-in teammate's own Gmail through the server, so it works on every device
   without a Google sign-in in the browser that runs out every hour. Only your own mailbox, only these read paths. */
const MAIL_OK = /^(labels(\/[\w-]+)?|threads\?[^#\s]*|threads\/[\w]+(\?[^#\s]*)?|messages\?[^#\s]*|messages\/[\w]+(\?[^#\s]*)?|messages\/[\w]+\/attachments\/[\w-]+)$/;
/* ---------- AI reading on the hosted site, with the team's own Claude API key.
   The key lives only in srv/aikey = { key, model?, daily? } (server-only; the app can never read it).
   Off until that doc exists. Team members only. Nothing that is sent or returned is written to the logs. ---------- */
let _aik = { at: 0, v: null };
async function aiCfg() {
  if (Date.now() - _aik.at < 2 * 60e3) return _aik.v;
  let v = null; try { const d = (await db.doc('srv/aikey').get()).data(); if (d && d.key) v = { key: String(d.key).trim(), model: String(d.model || 'claude-sonnet-5-5').trim(), daily: Math.max(1, Math.min(5000, +d.daily || 200)) }; } catch (e) {}
  _aik = { at: Date.now(), v }; return v;
}
const aiDay = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
async function aiUsed() { try { const d = (await db.doc('srv/aiuse').get()).data() || {}; return d.day === aiDay() ? (+d.n || 0) : 0; } catch (e) { return 0; } }
async function aiCount(daily) {
  const ref = db.doc('srv/aiuse'); const day = aiDay();
  return db.runTransaction(async t => { const d = (await t.get(ref)).data() || {}; const n = d.day === day ? (+d.n || 0) : 0; if (n >= daily) return false; t.set(ref, { day, n: n + 1, at: Date.now() }); return true; });
}
function aiJson(text) {
  let s = String(text || '').trim().replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '');
  try { return JSON.parse(s); } catch (e) {}
  const a = s.indexOf('{'), b = s.lastIndexOf('}'); if (a >= 0 && b > a) { try { return JSON.parse(s.slice(a, b + 1)); } catch (e) {} }
  const c = s.indexOf('['), d = s.lastIndexOf(']'); if (c >= 0 && d > c) { try { return JSON.parse(s.slice(c, d + 1)); } catch (e) {} }
  return null;
}
exports.aiApi = onRequest({ memory: '1GiB', timeoutSeconds: 300, cors: G_HOSTS.map(h => 'https://' + h) }, async (req, res) => {
  try {
    if (req.method !== 'POST') { res.status(405).json({ error: 'POST only' }); return; }
    const m = /^Bearer (.+)$/.exec(req.get('Authorization') || ''); if (!m) { res.status(401).json({ error: 'Not signed in' }); return; }
    let who; try { who = await admin.auth().verifyIdToken(m[1]); } catch (e) { res.status(401).json({ error: 'Sign-in expired' }); return; }
    const login = String(who.email || '').toLowerCase();
    if (!login || !(await isTeam(login))) { res.status(403).json({ error: 'Only the team can use AI reading' }); return; }
    const cfg = await aiCfg(); const b = req.body || {};
    if (b.status) { res.json({ ready: !!cfg, used: cfg ? await aiUsed() : 0, daily: cfg ? cfg.daily : 0, model: cfg ? cfg.model : '' }); return; }
    if (!cfg) { res.status(400).json({ error: 'AI reading is not switched on yet', code: 'no_key' }); return; }
    const prompt = String(b.prompt || '').slice(0, 600000); if (!prompt.trim()) { res.status(400).json({ error: 'Nothing to read' }); return; }
    const content = [];
    (Array.isArray(b.images) ? b.images : []).slice(0, 20).forEach(im => { if (!im || typeof im.data !== 'string' || im.data.length > 7e6) return; const mt = /^image\/(jpeg|png|gif|webp)$/.test(im.media_type || '') ? im.media_type : 'image/jpeg'; content.push({ type: 'image', source: { type: 'base64', media_type: mt, data: im.data } }); });
    (Array.isArray(b.pdfs) ? b.pdfs : []).slice(0, 4).forEach(p => { if (!p || typeof p.data !== 'string' || p.data.length > 24e6) return; content.push({ type: 'document', source: { type: 'base64', media_type: 'application/pdf', data: p.data } }); });
    content.push({ type: 'text', text: prompt });
    if (!(await aiCount(cfg.daily))) { res.status(429).json({ error: 'The daily limit for AI reading (' + cfg.daily + ') is used up. It starts over at midnight.', code: 'rate_limited' }); return; }
    const body = { model: cfg.model, max_tokens: Math.max(500, Math.min(16000, +b.max || 8000)), messages: [{ role: 'user', content }] };
    if (b.system) body.system = String(b.system).slice(0, 20000);
    const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', headers: { 'x-api-key': cfg.key, 'anthropic-version': '2026-10-21', 'content-type': 'application/json' }, body: JSON.stringify(body) });
    let j = {}; try { j = await r.json(); } catch (e) {}
    if (!r.ok) {
      const et = (j && j.error && j.error.type) || '';
      console.warn('ai upstream', r.status, et);
      if (r.status === 401 || r.status === 403) { res.status(502).json({ error: 'The AI key was not accepted. Check the key in the server settings.', code: 'bad_key' }); return; }
      if (r.status === 429 || r.status >= 500) { res.status(503).json({ error: 'The AI service is overloaded right now (503)', code: 'busy' }); return; }
      res.status(502).json({ error: 'The AI service could not read that' + (et ? ' (' + et + ')' : ''), code: 'upstream' }); return;
    }
    const text = (Array.isArray(j.content) ? j.content : []).filter(x => x && x.type === 'text').map(x => x.text || '').join('');
    console.log('ai ok', { chars: prompt.length, images: content.length - 1, in: j.usage && j.usage.input_tokens, out: j.usage && j.usage.output_tokens });
    if (b.json) { const o = aiJson(text); if (o == null) { res.status(502).json({ error: 'The AI answer was not in the expected format. Try again.', code: 'format' }); return; } res.json({ json: o }); return; }
    res.json({ text });
  } catch (e) { console.error('aiApi', String(e && e.message || e)); res.status(500).json({ error: 'AI reading failed on the server' }); }
});

/* ---------- DocuSign pass-through: each person connects their own DocuSign account, and TC Desk builds a draft
   envelope there (documents, recipients, and the signature, date and initial fields set in the packet preview).
   Nothing is sent from here: the draft opens in DocuSign's own screen, where the person reviews it and presses Send.
   Off until srv/dsclient = { id, secret, env } holds the DocuSign app (env "demo" for the developer sandbox, "prod" for live). ---------- */
let _dsc = { at: 0, v: null }; const _dsT = {};
async function dsClient() {
  if (Date.now() - _dsc.at < 2 * 60e3) return _dsc.v;
  let v = null; try { const d = (await db.doc('srv/dsclient').get()).data(); if (d && d.id && d.secret) v = { id: String(d.id).trim(), secret: String(d.secret).trim(), env: d.env === 'prod' ? 'prod' : 'demo' }; } catch (e) {}
  _dsc = { at: Date.now(), v }; return v;
}
const dsHost = cl => cl.env === 'prod' ? 'https://account.docusign.com' : 'https://account-d.docusign.com';
const dsKey = email => 'dstok_' + String(email || '').toLowerCase().replace(/[^\w.@+-]/g, '_');
const dsBasic = cl => 'Basic ' + Buffer.from(cl.id + ':' + cl.secret).toString('base64');
async function dsTok(login) {
  const cl = await dsClient(); if (!cl) return null; const ref = db.doc('srv/' + dsKey(login));
  const c = _dsT[login]; if (c && c.exp > Date.now() + 120e3) return c;
  const d = (await ref.get()).data(); if (!d || !d.rt || d.bad || !d.acct || !d.base) return null;
  const r = await fetch(dsHost(cl) + '/oauth/token', { method: 'POST', headers: { Authorization: dsBasic(cl), 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'refresh_token', refresh_token: d.rt }) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok || !j.access_token) { if (j.error === 'invalid_grant') { try { await ref.set({ bad: true, badAt: Date.now() }, { merge: true }); } catch (e) {} } console.warn('docusign token', j.error || r.status); return null; }
  if (j.refresh_token && j.refresh_token !== d.rt) { try { await ref.set({ rt: j.refresh_token, rtAt: Date.now() }, { merge: true }); } catch (e) {} }
  return (_dsT[login] = { tok: j.access_token, exp: Date.now() + Math.max(60, (+j.expires_in || 3600) - 100) * 1000, acct: d.acct, base: d.base });
}
async function dsCall(t, method, path, body) {
  const r = await fetch(t.base + '/restapi/v2.1/accounts/' + t.acct + path, { method, headers: { Authorization: 'Bearer ' + t.tok, 'Content-Type': 'application/json', Accept: 'application/json' }, body: body == null ? undefined : JSON.stringify(body) });
  let j = {}; try { j = await r.json(); } catch (e) {}
  if (!r.ok) { const er = new Error((j && (j.message || j.errorCode)) || ('DocuSign answered ' + r.status)); er.ds = (j && j.errorCode) || String(r.status); throw er; }
  return j;
}
async function dsCallback(req, res) {
  res.set('Cache-Control', 'no-store'); const esc2 = v => String(v || '').replace(/[&<>"']/g, '');
  try {
    const cl = await dsClient(); if (!cl) { res.status(412).send(gPage('Not set up yet', 'The DocuSign connection is not set up on the server yet.')); return; }
    if (req.query.error) { res.status(200).send(gPage('Not connected', 'DocuSign did not finish the connection (' + esc2(req.query.error) + '). Nothing was changed.')); return; }
    const st = gStateOk(cl.secret, req.query.state); if (!st || !req.query.code) { res.status(400).send(gPage('That link has expired', 'Start the connection again from Settings in TC Desk.')); return; }
    const r = await fetch(dsHost(cl) + '/oauth/token', { method: 'POST', headers: { Authorization: dsBasic(cl), 'Content-Type': 'application/x-www-form-urlencoded' }, body: new URLSearchParams({ grant_type: 'authorization_code', code: String(req.query.code) }) });
    const j = await r.json().catch(() => ({}));
    if (!r.ok || !j.access_token || !j.refresh_token) { const why = String(j.error || (r.ok ? (j.access_token ? 'no_refresh_token' : 'no_token') : r.status)).replace(/[^\w .-]/g, '').slice(0, 60); console.error('docusign code', why); const hint = why === 'invalid_client' ? 'DocuSign did not accept the app key and secret. Check that srv/dsclient has the integration key in id and the current secret key in secret.' : why === 'invalid_grant' ? 'The sign-in code was not accepted. It may have been used already or expired, so start again from Settings.' : 'Try again from Settings.'; res.status(200).send(gPage('Not connected', 'DocuSign would not complete the connection (' + esc2(why) + '). ' + hint)); return; }
    const u = await (await fetch(dsHost(cl) + '/oauth/userinfo', { headers: { Authorization: 'Bearer ' + j.access_token } })).json().catch(() => ({}));
    const A = Array.isArray(u.accounts) ? u.accounts : []; const a = A.find(x => String(x.is_default) === 'true') || A[0];
    if (!a || !a.account_id || !a.base_uri) { res.status(200).send(gPage('Not connected', 'DocuSign did not say which account to use.')); return; }
    await db.doc('srv/' + dsKey(st.e)).set({ rt: j.refresh_token, acct: String(a.account_id), base: String(a.base_uri).replace(/\/+$/, ''), acctName: String(a.account_name || ''), name: String(u.name || ''), env: cl.env, at: Date.now() });
    delete _dsT[st.e];
    res.status(200).send(gPage('DocuSign is connected', 'TC Desk can now put disclosure packets into your DocuSign account as drafts. You can disconnect in Settings at any time.'));
  } catch (e) { console.error('dsCallback', String(e && e.message || e)); res.status(500).send(gPage('Something went wrong', 'The connection was not saved. Try again from Settings.')); }
}
exports.dsApi = onRequest({ memory: '1GiB', timeoutSeconds: 300, cors: G_HOSTS.map(h => 'https://' + h) }, async (req, res) => {
  try {
    if (req.method === 'GET') { await dsCallback(req, res); return; }
    if (req.method !== 'POST') { res.status(405).json({ error: 'POST only' }); return; }
    const m = /^Bearer (.+)$/.exec(req.get('Authorization') || ''); if (!m) { res.status(401).json({ error: 'Not signed in' }); return; }
    let who; try { who = await admin.auth().verifyIdToken(m[1]); } catch (e) { res.status(401).json({ error: 'Sign-in expired' }); return; }
    const login = String(who.email || '').toLowerCase();
    if (!login || !(await isTeam(login))) { res.status(403).json({ error: 'Only the team can use DocuSign here' }); return; }
    const bin = String(req.query.op || '') === 'file';
    const cl = await dsClient(); const b = bin ? { op: 'file', envelopeId: req.query.envelopeId, documentId: req.query.documentId, name: req.query.name } : (req.body || {}); const op = String(b.op || ''); const ref = db.doc('srv/' + dsKey(login));
    if (op === 'status') { const d = (await ref.get()).data(); res.json({ ready: !!cl, env: cl ? cl.env : '', connected: !!(d && d.rt && !d.bad), expired: !!(d && d.bad), name: (d && d.name) || '', account: (d && d.acctName) || '' }); return; }
    if (op === 'off') { await ref.delete().catch(() => {}); delete _dsT[login]; res.json({ ok: true }); return; }
    if (!cl) { res.status(412).json({ error: 'The DocuSign connection is not set up on the server yet', code: 'no_client' }); return; }
    if (op === 'start') {
      const redirect = 'https://' + G_HOSTS[0] + '/api/dscb';
      const state = gState(cl.secret, { e: login, t: Date.now(), r: redirect, n: require('crypto').randomBytes(8).toString('hex') });
      res.json({ url: dsHost(cl) + '/oauth/auth?' + new URLSearchParams({ response_type: 'code', scope: 'signature extended', client_id: cl.id, redirect_uri: redirect, state, login_hint: login }).toString() }); return;
    }
    const t = await dsTok(login); if (!t) { res.status(412).json({ error: 'Connect your DocuSign account in Settings first', code: 'not_connected' }); return; }
    const envId = String(b.envelopeId || '').replace(/[^a-f0-9-]/gi, '');
    if (op === 'create') {
      const S = (Array.isArray(b.signers) ? b.signers : []).slice(0, 12).filter(s => s && s.email && s.name).map((s, i) => ({ recipientId: String(s.id || i + 1).replace(/\D/g, '') || String(i + 1), name: String(s.name).slice(0, 100), email: String(s.email).trim().slice(0, 100), routingOrder: String(+s.order || 1) }));
      if (!S.length) { res.status(400).json({ error: 'Nobody to send it to' }); return; }
      const j = await dsCall(t, 'POST', '/envelopes', { emailSubject: String(b.subject || 'Please sign').slice(0, 100), emailBlurb: String(b.message || '').slice(0, 9000), status: 'created', recipients: { signers: S } });
      res.json({ envelopeId: j.envelopeId }); return;
    }
    if (!envId) { res.status(400).json({ error: 'Which envelope?' }); return; }
    const dsTabs = async (docId, tabs) => {
      const by = {}; (Array.isArray(tabs) ? tabs : []).slice(0, 400).forEach(f => { const rid = String(f.rid || '').replace(/\D/g, ''); if (!rid) return; const k = f.t === 'sign' ? 'signHereTabs' : f.t === 'date' ? 'dateSignedTabs' : f.t === 'init' ? 'initialHereTabs' : f.t === 'name' ? 'fullNameTabs' : f.t === 'text' ? 'textTabs' : f.t === 'chk' ? 'checkboxTabs' : f.t === 'fill' ? 'textTabs' : ''; if (!k) return;
        const tab = { documentId: docId, pageNumber: String(Math.max(1, +f.p || 1)), xPosition: String(Math.max(0, Math.round(+f.x || 0))), yPosition: String(Math.max(0, Math.round(+f.y || 0))) }; if (f.scale && (k === 'signHereTabs' || k === 'initialHereTabs')) tab.scaleValue = String(f.scale); if (k === 'dateSignedTabs' || k === 'fullNameTabs' || k === 'textTabs') { tab.font = 'helvetica'; tab.fontSize = 'size9'; } if (k === 'textTabs') { tab.width = String(Math.max(20, Math.round(+f.w || 130))); tab.height = String(Math.max(10, Math.round(+f.h || 16))); tab.required = 'false'; } if (f.t === 'fill') { tab.value = String(f.v || '').slice(0, 200); tab.locked = 'true'; } if (f.t === 'text' && f.v) tab.value = String(f.v).slice(0, 200); if (k === 'checkboxTabs' && f.on) tab.selected = 'true';
        ((by[rid] = by[rid] || {})[k] = by[rid][k] || []).push(tab); });
      let n = 0; for (const rid of Object.keys(by)) { await dsCall(t, 'POST', '/envelopes/' + envId + '/recipients/' + rid + '/tabs', by[rid]); n += Object.values(by[rid]).reduce((a, x) => a + x.length, 0); } return n;
    };
    if (op === 'file') {
      const docId = String(+b.documentId || 0); const raw = req.rawBody; if (docId === '0' || !raw || !raw.length) { res.status(400).json({ error: 'No document' }); return; }
      if (raw.length > 25 * 1048576) { res.status(413).json({ error: 'That file is over the 25 MB limit' }); return; }
      await dsCall(t, 'PUT', '/envelopes/' + envId + '/documents', { documents: [{ documentId: docId, name: String(b.name || 'Document').slice(0, 100), fileExtension: 'pdf', order: docId, documentBase64: Buffer.from(raw).toString('base64') }] });
      res.json({ ok: true }); return;
    }
    if (op === 'tabs') { const docId = String(+b.documentId || 0); if (docId === '0') { res.status(400).json({ error: 'Which document?' }); return; } res.json({ ok: true, tabs: await dsTabs(docId, b.tabs) }); return; }
    if (op === 'doc') {
      const docId = String(+b.documentId || 0); if (docId === '0' || typeof b.data !== 'string' || !b.data) { res.status(400).json({ error: 'No document' }); return; }
      await dsCall(t, 'PUT', '/envelopes/' + envId + '/documents', { documents: [{ documentId: docId, name: String(b.name || 'Document').slice(0, 100), fileExtension: 'pdf', order: docId, documentBase64: b.data }] });
      const by = {}; (Array.isArray(b.tabs) ? b.tabs : []).slice(0, 400).forEach(f => { const rid = String(f.rid || '').replace(/\D/g, ''); if (!rid) return; const k = f.t === 'sign' ? 'signHereTabs' : f.t === 'date' ? 'dateSignedTabs' : f.t === 'init' ? 'initialHereTabs' : f.t === 'name' ? 'fullNameTabs' : f.t === 'text' ? 'textTabs' : f.t === 'chk' ? 'checkboxTabs' : f.t === 'fill' ? 'textTabs' : ''; if (!k) return;
        const tab = { documentId: docId, pageNumber: String(Math.max(1, +f.p || 1)), xPosition: String(Math.max(0, Math.round(+f.x || 0))), yPosition: String(Math.max(0, Math.round(+f.y || 0))) }; if (f.scale && (k === 'signHereTabs' || k === 'initialHereTabs')) tab.scaleValue = String(f.scale); if (k === 'dateSignedTabs' || k === 'fullNameTabs' || k === 'textTabs') { tab.font = 'helvetica'; tab.fontSize = 'size9'; } if (k === 'textTabs') { tab.width = String(Math.max(20, Math.round(+f.w || 130))); tab.height = String(Math.max(10, Math.round(+f.h || 16))); tab.required = 'false'; } if (f.t === 'fill') { tab.value = String(f.v || '').slice(0, 200); tab.locked = 'true'; } if (f.t === 'text' && f.v) tab.value = String(f.v).slice(0, 200); if (k === 'checkboxTabs' && f.on) tab.selected = 'true';
        ((by[rid] = by[rid] || {})[k] = by[rid][k] || []).push(tab); });
      let n = 0; for (const rid of Object.keys(by)) { await dsCall(t, 'POST', '/envelopes/' + envId + '/recipients/' + rid + '/tabs', by[rid]); n += Object.values(by[rid]).reduce((a, x) => a + x.length, 0); }
      res.json({ ok: true, tabs: n }); return;
    }
    /* where an envelope stands: created (still a draft), sent, delivered, completed, voided */
    if (op === 'env') { try { const j = await dsCall(t, 'GET', '/envelopes/' + envId); res.json({ status: String(j.status || ''), sent: j.sentDateTime || '', done: j.completedDateTime || '' }); } catch (e) { if (/ENVELOPE_DOES_NOT_EXIST|404|not found/i.test(String(e.ds || '') + ' ' + String(e.message || ''))) res.json({ status: 'notfound' }); else throw e; } return; }
    if (op === 'view') { const j = await dsCall(t, 'POST', '/envelopes/' + envId + '/views/sender', { returnUrl: 'https://' + G_HOSTS[0] + '/' }); res.json({ url: j.url }); return; }
    res.status(400).json({ error: 'Unknown request' });
  } catch (e) { console.error('dsApi', (e && e.ds) || '', String(e && e.message || e).slice(0, 200)); res.status(e && e.ds ? 502 : 500).json({ error: e && e.ds ? 'DocuSign: ' + String(e.message).slice(0, 300) : 'The DocuSign request failed on the server', code: (e && e.ds) || '' }); }
});

exports.mailApi = onRequest({ memory: '512MiB', timeoutSeconds: 120 }, async (req, res) => {
  try {
    if (req.method === 'GET' && /\/api\/gcb\/?$/.test(String(req.path || req.url || '').split('?')[0])) { await gCallback(req, res); return; }
    if (req.method !== 'POST') { res.status(405).json({ error: 'POST only' }); return; }
    const m = /^Bearer (.+)$/.exec(req.get('Authorization') || ''); if (!m) { res.status(401).json({ error: 'Not signed in' }); return; }
    let who; try { who = await admin.auth().verifyIdToken(m[1]); } catch (e) { res.status(401).json({ error: 'Sign-in expired' }); return; }
    const login = String(who.email || '').toLowerCase();
    // a person's own Google connection: open to any signed-in person with a confirmed email, on the team or not
    if (req.body && req.body.g) { if (!login || who.email_verified === false || (who.firebase && who.firebase.sign_in_provider === 'anonymous')) { res.status(403).json({ error: 'Sign in with your email first' }); return; } await gApi(login, String(req.body.g), req, res); return; }
    if (!login || !(await isTeam(login))) { res.status(403).json({ error: 'Not a team mailbox' }); return; }
    const tok = await mailToken(login, [GM_MOD]); const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' };
    const b = req.body || {};
    if (b.send) {
      const body = { raw: String(b.send.raw || '') }; if (b.send.threadId) body.threadId = String(b.send.threadId);
      let r = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/messages/send', { method: 'POST', headers: H, body: JSON.stringify(body) });
      if (!r.ok && body.threadId && (r.status === 400 || r.status === 404)) { delete body.threadId; r = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/messages/send', { method: 'POST', headers: H, body: JSON.stringify(body) }); }
      const j = await r.json().catch(() => ({})); if (!r.ok) { res.status(r.status).json({ error: (j.error || {}).message || 'Gmail ' + r.status }); return; }
      if (b.send.tx && b.send.tidy !== false && j.threadId) await sentTidy(login, j.id, j.threadId, String(b.send.tx));
      res.json({ sent: j }); return;
    }
    if (b.lbl) {
      // property labels: make / rename labels, and list / add / remove Gmail filters (filters need the gmail.settings.basic scope)
      const o = b.lbl; const G = 'https://gmail.googleapis.com/gmail/v1/users/me/';
      const jr = async (r) => { const j = await r.json().catch(() => ({})); if (!r.ok) { const e = new Error((j.error || {}).message || 'Gmail ' + r.status); e.status = r.status; throw e; } return j; };
      const ftok = async () => { try { return await mailToken(login, ['https://www.googleapis.com/auth/gmail.settings.basic']); } catch (e) { const x = new Error('Gmail filters aren\'t turned on for TC Desk yet. In Google Admin, add the gmail.settings.basic scope to the TC Desk client (same place as calendar.events).'); x.status = 412; throw x; } };
      const clearCache = async () => { const ref = db.doc('srv/gmlabel'); const st = (await ref.get()).data() || {}; const map = st.names || {}; Object.keys(map).forEach(k => { if (k.startsWith(login + '|')) delete map[k]; }); await ref.set({ names: map }, { merge: false }).catch(() => {}); };
      try {
        if (o.op === 'create') { const id = await gmLabelId(tok, String(o.name || ''), login); res.json({ id }); return; }
        if (o.op === 'del') { const id = String(o.id || ''); if (!id) throw new Error('No label');
          const r = await fetch(G + 'labels/' + encodeURIComponent(id), { method: 'DELETE', headers: H }); if (!r.ok && r.status !== 404) { const j = await r.json().catch(() => ({})); throw new Error((j.error || {}).message || 'Gmail ' + r.status); }
          await clearCache(); delete _lblC[login]; res.json({ ok: true }); return; }
        if (o.op === 'update') {
          // rename and/or recolor a label; renaming a folder renames the labels inside it too
          const id = String(o.id || ''); if (!id) throw new Error('No label'); const body = {};
          if (o.name != null && String(o.name).trim()) body.name = String(o.name).trim();
          if (o.color === null) body.color = { backgroundColor: null, textColor: null }; else if (o.color && o.color.backgroundColor) body.color = { backgroundColor: String(o.color.backgroundColor), textColor: String(o.color.textColor || '#ffffff') };
          const old = String(o.oldName || '');
          const j = await jr(await fetch(G + 'labels/' + encodeURIComponent(id), { method: 'PATCH', headers: H, body: JSON.stringify(body) }));
          if (body.name && old && body.name !== old) { const all = (await jr(await fetch(G + 'labels', { headers: H }))).labels || []; for (const l of all) if (l.type === 'user' && l.name.startsWith(old + '/')) await jr(await fetch(G + 'labels/' + encodeURIComponent(l.id), { method: 'PATCH', headers: H, body: JSON.stringify({ name: body.name + l.name.slice(old.length) }) })).catch(() => {}); }
          await clearCache(); delete _lblC[login]; res.json({ label: j }); return;
        }
        if (o.op === 'rename') { const j = await jr(await fetch(G + 'labels/' + encodeURIComponent(String(o.id)), { method: 'PATCH', headers: H, body: JSON.stringify({ name: String(o.name || '').trim() }) })); await clearCache(); res.json({ label: j }); return; }
        if (o.op === 'filters') { const ft = await ftok(); const j = await jr(await fetch(G + 'settings/filters', { headers: { Authorization: 'Bearer ' + ft } })); res.json({ filters: j.filter || [] }); return; }
        if (o.op === 'fadd') { const ft = await ftok(); const j = await jr(await fetch(G + 'settings/filters', { method: 'POST', headers: { Authorization: 'Bearer ' + ft, 'Content-Type': 'application/json' }, body: JSON.stringify({ criteria: o.criteria || { query: String(o.query || '') }, action: o.action || { addLabelIds: [String(o.labelId)] } }) })); res.json({ filter: j }); return; }
        if (o.op === 'fdel') { const ft = await ftok(); const r = await fetch(G + 'settings/filters/' + encodeURIComponent(String(o.id)), { method: 'DELETE', headers: { Authorization: 'Bearer ' + ft } }); if (!r.ok && r.status !== 404) await jr(r); res.json({ ok: true }); return; }
        if (o.op === 'applyq') {
          // label the emails already in the mailbox that the filter would have caught
          const q = String(o.query || ''); if (!q || !o.labelId) throw new Error('Missing search');
          let ids = [], pt = ''; for (let i = 0; i < 4; i++) { const j = await jr(await fetch(G + 'messages?maxResults=500&q=' + encodeURIComponent(q) + (pt ? '&pageToken=' + pt : ''), { headers: H })); ids = ids.concat((j.messages || []).map(m => m.id)); pt = j.nextPageToken; if (!pt) break; }
          for (let i = 0; i < ids.length; i += 1000) await jr(await fetch(G + 'messages/batchModify', { method: 'POST', headers: H, body: JSON.stringify({ ids: ids.slice(i, i + 1000), addLabelIds: [String(o.labelId)] }) })).catch(e => { if (e.status !== 204) throw e; });
          res.json({ n: ids.length }); return;
        }
        if (o.op === 'rmq') {
          // take labels off the emails a search finds (used to clean TC Desk's own summary emails)
          const q = String(o.query || ''); const L = (Array.isArray(o.labelIds) ? o.labelIds : []).map(String).filter(Boolean).slice(0, 100); if (!q || !L.length) throw new Error('Missing search');
          let ids = [], pt = ''; for (let i = 0; i < 4; i++) { const j = await jr(await fetch(G + 'messages?maxResults=500&q=' + encodeURIComponent(q) + (pt ? '&pageToken=' + pt : ''), { headers: H })); ids = ids.concat((j.messages || []).map(m => m.id)); pt = j.nextPageToken; if (!pt) break; }
          for (let i = 0; i < ids.length; i += 1000) await jr(await fetch(G + 'messages/batchModify', { method: 'POST', headers: H, body: JSON.stringify({ ids: ids.slice(i, i + 1000), removeLabelIds: L }) })).catch(e => { if (e.status !== 204) throw e; });
          res.json({ n: ids.length }); return;
        }
        res.status(400).json({ error: 'Unknown label action' }); return;
      } catch (e) { res.status(e.status && e.status < 600 ? e.status : 500).json({ error: String(e.message || e).slice(0, 300) }); return; }
    }
    const paths = (Array.isArray(b.paths) ? b.paths : []).slice(0, 25).map(String);
    if (!paths.length || !paths.every(p => MAIL_OK.test(p))) { res.status(400).json({ error: 'Not allowed' }); return; }
    const out = await Promise.all(paths.map(async p => {
      const r = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/' + p, { headers: H }); const j = await r.json().catch(() => ({}));
      return r.ok ? { ok: true, data: j } : { ok: false, status: r.status, error: (j.error || {}).message || ('Gmail ' + r.status) };
    }));
    res.json({ out });
  } catch (e) { console.warn('mailApi', e.message); res.status(500).json({ error: String(e.message || e).slice(0, 200) }); }
});

/* Calendar invites (Critical dates → 📅 Calendar invites → Send invites): put the deal's contingency and closing dates on the
   teammate's own Google Calendar and invite the people they picked. Later changes move or remove the same events. */
const CAL_SCOPE = 'https://www.googleapis.com/auth/calendar.events';
exports.calSync = onDocumentCreated({ document: 'calsync/{id}', memory: '256MiB', timeoutSeconds: 120 }, async (event) => {
  const snap = event.data; if (!snap) return; const ref = snap.ref; const r = dec(snap.data());
  const login = String(r.login || '').toLowerCase();
  try {
    if (!login || !r.tx || !(await isTeam(login))) throw new Error('Not a team account');
    let tok; try { tok = await mailToken(login, [CAL_SCOPE]); } catch (e) { throw new Error('Google Calendar access isn\'t turned on for TC Desk yet (add the calendar.events scope in Google Admin). ' + e.message); }
    const H = { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }; const C = 'https://www.googleapis.com/calendar/v3/calendars/primary/events';
    if (r.act === 'dups' || r.act === 'dupfix') { // Settings › Calendar check: TC Desk events that are on this person's calendar more than once
      const mine = new Set(); (await db.collection('calmap').where('login', '==', login).get()).docs.forEach(d => Object.values((d.data() || {}).ids || {}).forEach(id => mine.add(id)));
      const tmin = new Date(Date.now() - 200 * 864e5).toISOString(), tmax = new Date(Date.now() + 500 * 864e5).toISOString(); let items = [], pt = '';
      do { const u = `${C}?singleEvents=true&showDeleted=false&maxResults=2500&timeMin=${encodeURIComponent(tmin)}&timeMax=${encodeURIComponent(tmax)}&fields=${encodeURIComponent('nextPageToken,items(id,summary,description,start,status,created)')}` + (pt ? '&pageToken=' + encodeURIComponent(pt) : '');
        const j = await (await fetch(u, { headers: H })).json(); if (j.error) throw new Error(j.error.message || 'Calendar error'); items = items.concat(j.items || []); pt = j.nextPageToken || ''; } while (pt && items.length < 12000);
      const tcd = items.filter(e => e.status !== 'cancelled' && e.start && e.start.date && (mine.has(e.id) || /From TC Desk\s*$/.test(e.description || '')));
      const g = {}; tcd.forEach(e => { const k = String(e.summary || '').trim().toLowerCase() + '|' + e.start.date; (g[k] = g[k] || []).push(e); });
      const dups = Object.values(g).filter(L => L.length > 1).map(L => { L.sort((a, b) => (mine.has(b.id) ? 1 : 0) - (mine.has(a.id) ? 1 : 0) || String(a.created || '').localeCompare(String(b.created || ''))); return { title: L[0].summary || '', date: L[0].start.date, n: L.length, extra: L.slice(1).map(e => e.id) }; }).sort((a, b) => a.date < b.date ? -1 : 1);
      let removed = 0;
      if (r.act === 'dupfix') { const ok = new Set([].concat(...dups.map(d => d.extra))); for (const id of (r.ids || [])) { if (!ok.has(id)) continue; const rs = await fetch(`${C}/${encodeURIComponent(id)}?sendUpdates=none`, { method: 'DELETE', headers: H }); if (rs.ok || rs.status === 410) removed++; }
        await ref.set({ done: Date.now(), dups: dups.filter(d => !d.extra.every(id => (r.ids || []).includes(id))), scanned: tcd.length, removed }, { merge: true }); return; }
      await ref.set({ done: Date.now(), dups: dups.slice(0, 300), scanned: tcd.length }, { merge: true }); return;
    }
    const mref = db.doc('calmap/' + (login + '_' + r.tx).replace(/[^\w.@+-]/g, '_')); const ids = Object.assign({}, ((await mref.get()).data() || {}).ids || {});
    const want = Array.isArray(r.events) ? r.events : []; const keep = new Set(); const att = (Array.isArray(r.att) ? r.att : []).map(String).filter(x => /@/.test(x)).map(email => ({ email }));
    for (const e of want) {
      keep.add(e.key);
      const body = { summary: e.title, description: e.desc, location: e.loc, start: { date: e.d }, end: { date: e.end }, attendees: att, transparency: 'transparent', guestsCanModify: false };
      let res = null;
      if (ids[e.key]) { res = await fetch(`${C}/${ids[e.key]}?sendUpdates=all`, { method: 'PATCH', headers: H, body: JSON.stringify(body) }); if (res.status === 404 || res.status === 410) delete ids[e.key]; else { const j0 = await res.clone().json().catch(() => ({})); if (j0.status === 'cancelled') delete ids[e.key]; } }
      if (!ids[e.key]) { res = await fetch(`${C}?sendUpdates=all`, { method: 'POST', headers: H, body: JSON.stringify(Object.assign({}, body, { reminders: { useDefault: true } })) }); if (!res.ok && res.status === 400) res = await fetch(`${C}?sendUpdates=all`, { method: 'POST', headers: H, body: JSON.stringify(body) }); }
      if (!res.ok) { let m = ''; try { m = (await res.json()).error.message; } catch (x) {} throw new Error(m || 'Calendar ' + res.status); }
      const j = await res.json(); ids[e.key] = j.id; await mref.set({ login, tx: r.tx, ids, at: Date.now() }).catch(() => {}); // saved as we go, so a later failure can't make this event twice
    }
    for (const k of Object.keys(ids)) if (!keep.has(k)) { await fetch(`${C}/${ids[k]}?sendUpdates=all`, { method: 'DELETE', headers: H }).catch(() => {}); delete ids[k]; }
    await mref.set({ login, tx: r.tx, ids, at: Date.now() });
    await ref.set({ done: Date.now(), n: want.length }, { merge: true });
  } catch (e) { console.warn('calSync', e.message); await ref.set({ err: String(e.message || e).slice(0, 300) }, { merge: true }).catch(() => {}); }
});
// Every 5 minutes: new replies in auto-filed threads go onto their deal.
/* An email TC Desk sent about a deal: give the conversation the deal's Gmail label and take the sent copy out of the inbox
   (it lands there when you're on the CC). Done right away, then once more on the next run in case the copy arrived late. */
async function sentTidy(login, msgId, thread, txId, again) {
  login = String(login || '').toLowerCase(); if (!login || !thread) return;
  try { await mailLabel(login, thread, txId); } catch (e) { console.warn('sent label', e.message); }
  if (!again) await db.collection('mailpost').add({ login, msg: msgId || '', thread, tx: txId, at: Date.now() }).catch(() => {});
  // replies to an email sent from TC Desk keep filing to the deal (unless someone already set this conversation up)
  if (!again && txId) { const rref = db.doc('mailrule/' + (login + '_' + thread).replace(/[^\w.@+-]/g, '_')); try { const ex = await rref.get(); if (!ex.exists) await rref.set({ login, thread, tx: String(txId), by: 'sent', at: Date.now(), subject: '', label: '' }); } catch (e) { console.warn('sent rule', e.message); } }
}
/* ---------- Out of office: turn each person's Gmail auto-reply on and off on their schedule ---------- */
const GM_SET = 'https://www.googleapis.com/auth/gmail.settings.basic';
function oooParts(tz, t) {
  const f = new Intl.DateTimeFormat('en-US', { timeZone: tz || 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', weekday: 'short', hourCycle: 'h23' });
  const p = {}; f.formatToParts(new Date(t)).forEach(x => { p[x.type] = x.value; });
  return { day: `${p.year}-${p.month}-${p.day}`, wd: ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(p.weekday), min: (+p.hour % 24) * 60 + (+p.minute) };
}
const hm = s => { const m = /^(\d{1,2}):(\d{2})/.exec(String(s || '')); return m ? (+m[1]) * 60 + (+m[2]) : null; };
function oooActive(c, t) {
  if (!c) return false; const p = oooParts(c.tz, t);
  if ((c.custom || []).some(r => r && r.from && p.day >= r.from && p.day <= (r.to || r.from))) return true;
  if (c.weeklyOn && (c.days || []).includes(p.wd)) return true;
  if (c.dailyOn) { const f = hm(c.from), to = hm(c.to); if (f != null && to != null && f !== to) { if (f > to ? (p.min >= f || p.min < to) : (p.min >= f && p.min < to)) return true; } }
  return false;
}
function oooBack(c, t) { let x = Math.ceil(t / 9e5) * 9e5; for (let i = 0; i < 96 * 60; i++, x += 9e5) if (!oooActive(c, x)) return x; return 0; }
function oooFill(s, c, t) {
  const back = oooBack(c, t);
  const txt = back ? new Date(back).toLocaleString('en-US', { timeZone: c.tz || 'America/Los_Angeles', weekday: 'long', month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' }) : 'soon';
  return String(s || '').split('{back}').join(txt);
}
async function oooSweep() {
  const all = dec((await db.doc('settings/ooo').get()).data() || {}) || {};
  const stRef = db.doc('settings/ooostate'); const st = dec((await stRef.get()).data() || {}) || {}; let changed = false;
  const now = Date.now();
  for (const [lg, c] of Object.entries(all)) {
    if (!c || typeof c !== 'object' || !/@/.test(lg)) continue;
    const want = !!(c.on && oooActive(c, now));
    const cur = st[lg] || {};
    // refresh the "back at" time every few hours while it's on
    if (cur.on === want && !(want && now - (cur.at || 0) > 3 * 3600e3) && cur.v === c.v) continue;
    try {
      const tok = await mailToken(lg, [GM_SET]);
      const subj = c.subject || 'Out of office';
      const body = oooFill(c.reply || "Thank you for your email. I'm out of the office until {back} and will reply when I'm back.", c, now);
      const r = await fetch('https://gmail.googleapis.com/gmail/v1/users/me/settings/vacation', { method: 'PUT', headers: { Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' },
        body: JSON.stringify(want ? { enableAutoReply: true, responseSubject: subj, responseBodyPlainText: body, restrictToContacts: false, restrictToDomain: false } : { enableAutoReply: false }) });
      if (!r.ok) { const j = await r.json().catch(() => ({})); throw new Error((j.error || {}).message || ('Gmail ' + r.status)); }
      st[lg] = { on: want, at: now, v: c.v || 0, err: '' }; changed = true;
    } catch (e) {
      const msg = /scope|unauthorized|not allowed|delegation/i.test(e.message) ? 'Add the gmail.settings.basic scope for TC Desk in Google Admin (same place as calendar.events).' : e.message;
      if (cur.err !== msg) { st[lg] = Object.assign({}, cur, { err: msg, at: now }); changed = true; }
    }
  }
  if (changed) await stRef.set(Object.assign({}, st, { id: 'ooostate' }));
}
async function postSweep() {
  const sn = await db.collection('mailpost').where('at', '<=', Date.now() - 30e3).limit(30).get();
  for (const d of sn.docs) { const r = d.data(); try { await sentTidy(r.login, r.msg, r.thread, r.tx, true); } catch (e) {} await d.ref.delete().catch(() => {}); }
}
async function mailRuleSweep() {
  const ref = db.doc('srv/mailrules'); const st = (await ref.get()).data() || {};
  if (st.at && Date.now() - st.at < 30 * 60e3) return; await ref.set({ at: Date.now() }, { merge: true });
  const rules = await db.collection('mailrule').get(); const t0 = Date.now();
  // new conversations first, then the ones checked longest ago, so a long list never leaves some waiting
  const order = rules.docs.map(d => ({ d, r: dec(d.data()) })).sort((a, b) => ((Array.isArray(a.r.seen) ? 1 : 0) - (Array.isArray(b.r.seen) ? 1 : 0)) || ((a.r.chk || 0) - (b.r.chk || 0))).map(x => x.d);
  for (const d of order) {
    if (Date.now() - t0 > 90e3) break;
    const r = dec(d.data()); if (!r.login || !r.thread || !r.tx) continue;
    // conversations quiet for 5 days stop being checked
    if ((r.last || r.at || 0) < Date.now() - 5 * 864e5) { await d.ref.delete().catch(() => {}); continue; }
    try {
      const t = await gmail(r.login, `threads/${r.thread}?format=minimal`);
      const ids = (t.messages || []).filter(m => !(m.labelIds || []).includes('DRAFT')).map(m => m.id);
      const seen = new Set(Array.isArray(r.seen) ? r.seen : []); if (Array.isArray(r.seen) && ids.every(i => seen.has(i))) { await d.ref.set({ chk: Date.now() }, { merge: true }); continue; }
      const n = await mailThreadFile(r.login, r.thread, r.tx, true, Array.isArray(r.seen) ? ids.filter(i => !seen.has(i)) : null);
      if (n) { try { await mailLabel(r.login, r.thread, r.tx, r.label); } catch (e) {} }
      await d.ref.set(n ? { last: Date.now(), seen: ids, chk: Date.now() } : { seen: ids, chk: Date.now() }, { merge: true });
    }
    catch (e) { if (e.status === 404 || /not found/i.test(e.message)) await d.ref.delete().catch(() => {}); else console.warn('mail rule', e.message); }
  }
}
// One-time: fill in the Message-ID on emails filed before replies needed it (so replies stay in the same conversation).
async function fmMsgidFill(cfg) {
  const ref = db.doc('srv/msgidfill'); const st = (await ref.get()).data() || {}; if (st.done) return;
  const box = mailboxOf(cfg); if (!box) return;
  let q = db.collection('fmail').orderBy(admin.firestore.FieldPath.documentId()).limit(60); if (st.cur) q = q.startAfter(st.cur);
  const sn = await q.get(); if (!sn.size) { await ref.set({ done: true }, { merge: true }); return; }
  for (const d of sn.docs) {
    const x = dec(d.data()); if (x.msgid || x.del) continue;
    try { const m = await gmail(x.login || box, `messages/${d.id}?format=metadata&metadataHeaders=Message-ID&metadataHeaders=References&metadataHeaders=Reply-To`);
      const h = {}; ((m.payload && m.payload.headers) || []).forEach(y => h[y.name.toLowerCase()] = y.value);
      if (h['message-id']) { Object.assign(x, { msgid: String(h['message-id']).trim(), refs: String(h.references || '').slice(0, 2000), replyTo: h['reply-to'] || '' }); await d.ref.set(enc(clean(x))); }
    } catch (e) {}
  }
  await ref.set({ cur: sn.docs[sn.docs.length - 1].id }, { merge: true });
}
/* Send now on a documents list: the email leaves as soon as the request lands, without waiting for the five minute pass.
   The same transaction as the timed pass marks it taken, so the two can never both send it. */
exports.sdNow = onDocumentWritten({ document: 'sdq/{id}', memory: '512MiB', timeoutSeconds: 120 }, async ev => {
  const af = ev.data && ev.data.after && ev.data.after.exists ? dec(ev.data.after.data()) : null;
  if (!af || !af.force || !(af.pending > 0)) return;
  try { const cfg = await setting('sending'); if (!mailboxOf(cfg)) return; await sdDaily(cfg, ev.params.id); } catch (e) { console.error('sdNow', e.message); }
});
const _cid = { v: '', at: 0 };
exports.tick = onSchedule({ schedule: 'every 5 minutes', memory: '512MiB', timeoutSeconds: 240 }, async () => {
  const cfg = await setting('sending'); const box = mailboxOf(cfg); const p = { box, sa: SA, scopes: SCOPES.concat([DRIVE_SCOPE]).join(',') };
  // the service account's client ID never changes: look it up once an hour, not every minute
  if (!_cid.v || Date.now() - _cid.at > 3600e3) { try { const info = await (await fetch('https://oauth2.googleapis.com/tokeninfo?access_token=' + await saToken())).json(); _cid.v = info.azp || info.aud || ''; _cid.at = Date.now(); } catch (e) {} }
  p.clientId = _cid.v;
  try { await mailToken(box); p.ok = true; p.sendOk = true; p.err = ''; } catch (e) { p.ok = false; p.sendOk = false; p.err = e.message; await status(p); return; }
  try { await sendDue(cfg); p.outErr = ''; } catch (e) { p.outErr = e.message; }
  try { await sdDaily(cfg); p.sdErr = ''; } catch (e) { p.sdErr = e.message; }
  try { await cdDaily(cfg); p.cdErr = ''; } catch (e) { p.cdErr = e.message; }
  try { await digestDaily(cfg); p.dgErr = ''; } catch (e) { p.dgErr = e.message; }
  try { await driveBackup(cfg); } catch (e) { console.error('backup', e.message); }
  try { await morningPush(); } catch (e) { console.error('morning push', e.message); }
  try { await eodDaily(cfg); } catch (e) { console.error('eod', e.message); }
  try { await fmDraftSweep(cfg); } catch (e) { console.error('draft sweep', e.message); }
  try { await reqRemind(cfg); } catch (e) { console.error('req remind', e.message); }
  try { await chatDriveDaily(cfg); } catch (e) { console.error('chat drive daily', e.message); }
  try { await mailRuleSweep(); } catch (e) { console.error('mail rules', e.message); }
  try { await snoozeSweep(); } catch (e) { console.error('snooze', e.message); }
  try { await schedSweep(); } catch (e) { console.error('sched', e.message); }
  try { await postSweep(); } catch (e) { console.error('post', e.message); }
  try { await oooSweep(); } catch (e) { console.error('ooo', e.message); }   try { await reqDocSweep(); } catch (e) { console.error('request sweep', e.message); }
  try { await fmMsgidFill(cfg); } catch (e) { console.error('msgid fill', e.message); }
  try { await watchRenew(cfg); p.watchOk = true; p.watchErr = ''; } catch (e) { p.watchOk = false; p.watchErr = e.message; }
  try { await watchPeople(cfg); } catch (e) { console.error('watch people', e.message); }
  try { await withLock(() => mailCheck(cfg)); p.mailOk = true; p.mailErr = ''; } catch (e) { p.mailOk = false; p.mailErr = e.message; }
  await status(p);
});


/* ---------- Sent docs: weekday 8 AM reminders to the other side, until every document is signed ----------
   The app keeps sdq/<deal> ready to send (recipients, message, file list). "Send reminder now" sets force. */
function ptParts(d = new Date()) {
  const s = new Intl.DateTimeFormat('en-US', { timeZone: 'America/Los_Angeles', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', hour12: false, weekday: 'short' }).formatToParts(d);
  const g = k => (s.find(x => x.type === k) || {}).value; return { day: `${g('year')}-${g('month')}-${g('day')}`, hour: +g('hour') % 24, wd: g('weekday') };
}
/* ---------- nightly backup to Google Drive (weekdays) ----------
   Saves everything as one JSON file in a "TC Desk backups" folder in the team mailbox's Drive.
   Needs the drive.file scope added to TC Desk's domain-wide access in the Google Admin console. */
const BK_COLS = ['transactions', 'archive', 'contacts', 'emailTemplates', 'checklistTemplates', 'noteTemplates', 'phases', 'members', 'roles', 'settings', 'contactBooks', 'chat', 'outbox', 'portal', 'pchat', 'fin'];
async function drive(tok, path, opt = {}) {
  const r = await fetch(path.startsWith('http') ? path : 'https://www.googleapis.com/drive/v3/' + path, Object.assign({}, opt, { headers: Object.assign({ Authorization: 'Bearer ' + tok }, opt.headers || {}) }));
  if (!r.ok) { let m = ''; try { m = (await r.json()).error.message } catch (e) {} throw new Error(m || ('Drive ' + r.status)); }
  return r.status === 204 ? {} : r.json();
}
async function driveBackup(cfg) {
  const ref = db.doc('settings/backup'); const B = (await ref.get()).data() || {};
  if (!B.drive && !B.force) return;
  const now = ptParts(); const wdN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(now.wd);
  const hr = B.hour == null ? 22 : +B.hour;
  if (!B.force && (wdN < 1 || wdN > 5 || now.hour < hr || B.lastDay === now.day)) return;
  const box = mailboxOf(cfg); const patch = { lastTry: Date.now(), force: false };
  try {
    const tok = await mailToken(box, [DRIVE_SCOPE]);
    let folder = B.folderId;
    if (folder) { try { const f = await drive(tok, `files/${folder}?fields=id,trashed`); if (f.trashed) folder = ''; } catch (e) { folder = ''; } }
    if (!folder) { const f = await drive(tok, 'files?fields=id', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: 'TC Desk backups', mimeType: 'application/vnd.google-apps.folder' }) }); folder = f.id; }
    const out = { app: 'TC Desk', version: 1, exportedAt: new Date().toISOString(), data: {} }; let n = 0;
    for (const c of BK_COLS) { const sn = await db.collection(c).get(); out.data[c] = sn.docs.map(d => Object.assign({ id: d.id }, dec(d.data()))); n += sn.size; }
    const name = `TC Desk backup ${now.day}.json`; const bnd = 'tcd' + Date.now();
    const body = `--${bnd}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${JSON.stringify({ name, parents: [folder], mimeType: 'application/json' })}\r\n--${bnd}\r\nContent-Type: application/json\r\n\r\n${JSON.stringify(out)}\r\n--${bnd}--`;
    const up = await drive(tok, 'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,name,size', { method: 'POST', headers: { 'Content-Type': 'multipart/related; boundary=' + bnd }, body });
    // keep 90 days of backups
    try {
      const old = new Date(Date.now() - 90 * 864e5).toISOString();
      const L = await drive(tok, `files?q=${encodeURIComponent(`'${folder}' in parents and trashed=false and createdTime < '${old}'`)}&fields=files(id)&pageSize=100`);
      for (const f of (L.files || [])) await drive(tok, `files/${f.id}`, { method: 'DELETE' }).catch(() => {});
    } catch (e) {}
    Object.assign(patch, { folderId: folder, lastDay: B.force ? (B.lastDay || '') : now.day, lastAt: Date.now(), lastFile: up.name || name, lastSize: +up.size || 0, lastCount: n, lastErr: '' });
    if (B.force && wdN >= 1 && wdN <= 5 && now.hour >= hr) patch.lastDay = now.day;
  } catch (e) { patch.lastErr = e.message || String(e); if (!B.force) patch.lastDay = now.day; }
  await ref.set(patch, { merge: true });
}

/* ---------- daily summary: overdue + due today, per team member, at the hour set in Settings ---------- */
async function digestDaily(cfg) {
  const G = await setting('digest'); if (!G.on && !G.force) return;
  const now = ptParts(); const wdN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(now.wd);
  const ref = db.doc('srv/digest'); const st = (await ref.get()).data() || {};
  const forced = G.force && G.force !== st.forceDone;
  if (!forced) {
    const BH = await setting('bizhours'); const bizDays = Array.isArray(BH.days) && BH.days.length ? BH.days : [1, 2, 3, 4, 5];
    if (!G.on || now.hour !== (+G.hour || 7) || st.last === now.day || !bizDays.includes(wdN) || (BH.hol || []).includes(now.day)) return;
  }
  const box = mailboxOf(cfg); if (!box) return;
  const BH2 = await setting('bizhours'); const bd2 = Array.isArray(BH2.days) && BH2.days.length ? BH2.days : [1, 2, 3, 4, 5]; const hol2 = BH2.hol || [];
  const ah = Math.max(0, Math.min(2, +G.ahead || 0)); let lim = now.day;
  if (ah) { const x = new Date(now.day + 'T12:00:00Z'); let k = 0; while (k < ah) { x.setUTCDate(x.getUTCDate() + 1); const v = x.toISOString().slice(0, 10); if (bd2.includes(x.getUTCDay()) && !hol2.includes(v)) k++; } lim = x.toISOString().slice(0, 10); }
  const data = await setting('digestdata'); const items = (data.items || []).filter(i => i.d && i.d <= lim);
  const mems = (await db.collection('members').get()).docs.map(d => dec(d.data())).filter(m => m && m.email && (G.who || {})[m.name] !== false);
  const fmt = d => { const x = new Date(d + 'T12:00:00Z'); return x.toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric', timeZone: 'UTC' }); };
  const from = 'TC Desk <' + addrOf(splitList(cfg.from)[0] || box) + '>';
  const greet = now.hour < 12 ? 'Good morning' : now.hour < 17 ? 'Good afternoon' : 'Good evening';
  let sent = 0;
  for (const m of mems) {
    const mine = items.filter(i => !i.w || i.w === m.name || i.w === '*');
    const od = mine.filter(i => i.d < now.day), td = mine.filter(i => i.d === now.day), up = mine.filter(i => i.d > now.day);
    if (!od.length && !td.length && !up.length && !forced) continue;
    const li = i => `<li style="margin:3px 0"><a href="${APP_URL}/#v=detail&tx=${encodeURIComponent(i.x)}" style="color:#175cd3;text-decoration:none"><b>${escH(i.t)}</b></a>${i.c ? ' <span style="color:#6941c6;font-size:12px">critical date</span>' : ''}<br><span style="color:#667085;font-size:13px">${escH(i.a)} · ${fmt(i.d)}</span></li>`;
    const sec = (h, L, col) => L.length ? `<h3 style="margin:16px 0 4px;font-size:15px;color:${col}">${h} (${L.length})</h3><ul style="padding-left:18px;margin:0">${L.map(li).join('')}</ul>` : '';
    const html = `<div style="font-family:Arial,sans-serif;font-size:14px;color:#101828;max-width:600px"><p>${greet} ${escH(m.name)},</p>${od.length || td.length ? '' : '<p>Nothing overdue or due today.</p>'}${sec('Overdue', od, '#b42318')}${sec('Due today', td, '#b54708')}${ah ? sec('Look ahead: next ' + ah + ' business day' + (ah > 1 ? 's' : '') + ', through ' + fmt(lim), up, '#175cd3') : ''}<p style="margin-top:18px;color:#667085;font-size:12px">From TC Desk. Change who gets this, or the time, under Settings → Daily summary email.</p></div>`;
    const text = `${greet} ${m.name},\n\n` + (od.length ? 'Overdue:\n' + od.map(i => `- ${i.t} (${i.a}, ${fmt(i.d)})`).join('\n') + '\n\n' : '') + (td.length ? 'Due today:\n' + td.map(i => `- ${i.t} (${i.a})`).join('\n') + '\n\n' : '') + (up.length ? 'Look ahead:\n' + up.map(i => `- ${i.t} (${i.a}, ${fmt(i.d)})`).join('\n') : '');
    await sendOne({ from, to: m.email, subject: `Daily summary · ${od.length} overdue, ${td.length} due today${ah ? ', ' + up.length + ' coming up' : ''}`, html, text, noCc: true }, '', cfg); sent++;
  }
  await ref.set(Object.assign({}, st, forced ? { forceDone: G.force } : { last: now.day }, { at: Date.now(), sent }));
  await db.doc('settings/digest').set(enc(Object.assign({}, G, { lastSent: Date.now() })));
}
const _sdScan = {};
async function sdDaily(cfg, onlyId) {
  const now = ptParts(); const wdN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(now.wd);
  const dayDiff = (a, b) => Math.round((Date.parse(a + 'T12:00:00Z') - Date.parse(b + 'T12:00:00Z')) / 864e5);
  const BH = await setting('bizhours'); const bizDays = Array.isArray(BH.days) && BH.days.length ? BH.days : [1, 2, 3, 4, 5];
  const offToday = !bizDays.includes(wdN) || (BH.hol || []).includes(now.day);
  /* onlyId: one list whose Send now was just pressed. It goes straight out, whatever the hour. */
  let snap;
  if (onlyId) { const one = await db.doc('sdq/' + onlyId).get(); snap = { docs: one.exists ? [one] : [] }; }
  else {
    if (offToday || now.hour < 6 || now.hour >= 21) { if (Date.now() - (_sdScan.at || 0) < 55 * 60e3) return; }
    _sdScan.at = Date.now();
    snap = await db.collection('sdq').where('pending', '>', 0).get();
  }
  const due = x => { if (offToday) return false;
    const days = Array.isArray(x.days) && x.days.length ? x.days : [1, 2, 3, 4, 5]; const hour = +x.hour || 9;
    if (!x.auto || !days.includes(wdN) || now.hour < hour || now.hour >= hour + 3 || x.last === now.day) return false;
    if (x.pause && now.day < x.pause) return false; // paused for a few days
    if (x.chg) { const c = ptParts(new Date(x.chg)); if (c.day === now.day && c.hour >= hour) return false; } // list changed after today's send time: wait for the next send day
    if (x.last && dayDiff(now.day, x.last) < (+x.every || 1)) return false; return true;
  };
  const ready = x => (x.items || []).filter(it => x.force || !it.sent || dayDiff(now.day, it.sent) >= (+x.delay || 0));
  for (const d of snap.docs) {
    const q0 = dec(d.data()); if (!q0.items) continue; // old single-list records
    if (!q0.force && !(due(q0) && ready(q0).length)) continue;
    const q = await db.runTransaction(async tr => {
      const s = await tr.get(d.ref); if (!s.exists) return null; const x = dec(s.data());
      if (!(x.pending > 0) || !(x.force || (due(x) && ready(x).length))) return null;
      tr.update(d.ref, { last: now.day, lastAt: Date.now(), force: false, err: '' }); return x;
    });
    if (!q) continue;
    try {
      const its = ready(q); if (!its.length) continue;
      const files = []; let total = 0;
      for (const it of its) for (const f of (it.files || [])) {
        let data = ''; for (let c = 0; c < (f.n || 0); c++) { const x = await db.doc(`sdatt/${f.key}_${c}`).get(); if (x.exists) data += dec(x.data()).d || ''; }
        if (!data) continue; total += data.length * 0.75; if (total > 20 * 1024 * 1024) break; files.push({ name: f.name, type: f.type, data });
      }
      /* files the list always sends along, without a line of their own */
      for (const f of (q.xfiles || [])) {
        let data = ''; for (let c = 0; c < (f.n || 0); c++) { const x = await db.doc(`sdatt/${f.key}_${c}`).get(); if (x.exists) data += dec(x.data()).d || ''; }
        if (!data) continue; total += data.length * 0.75; if (total > 20 * 1024 * 1024) break; files.push({ name: f.name, type: f.type, data });
      }
      const esc2 = s => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
      const sgs = await setting('signature'); const sgv = String((q.sigBy && sgs.by && sgs.by[q.sigBy]) || sgs.text || '').trim();
      const tail = sgv ? '<p>Thank you,</p>' + (/<[a-z][\s\S]*>/i.test(sgv) ? sgv : esc2(sgv).replace(/\n/g, '<br>')) + '</div>' : (q.tail || '');
      const html = (q.head || '') + '<ul style="margin-top:4px">' + its.map(it => `<li style="margin:4px 0"><b>${esc2(it.name)}</b> <span style="color:#667085">(${esc2(it.word || q.word || 'sent')} ${esc2(it.sentS || it.sent || '')})</span>${it.note ? `<br><span style="color:#475467">${esc2(it.note).replace(/\n/g, '<br>')}</span>` : ''}</li>`).join('') + '</ul>' + (typeof q.xnote === 'string' ? q.xnote : '') + tail;
      const text = `${q.hi == null ? 'Hello,\n\n' : q.hi ? q.hi + '\n\n' : ''}${q.msg || ''}\n\n${q.addr || ''}:\n${its.map(it => '- ' + it.name + (it.note ? '\n  ' + it.note : '')).join('\n')}\n\nThank you`;
      if (!splitList(q.to).length) throw new Error('No one to send it to');
      await sendOne({ to: q.to, cc: q.cc || '', subject: q.subject, html, text, files }, '', cfg);
      try { const oid = 'sd_' + d.id + '_' + Date.now(); await db.doc('outbox/' + oid).set(enc({ id: oid, txId: q.txId || String(d.id).replace(/_(oth|us)$/, ''), name: 'Document reminder', addr: q.addr || '', st: 'sent', sentAt: Date.now(), at: Date.now(), subject: q.subject || '', to: q.to || '', cc: q.cc || '', html, text, att: [], attNames: files.map(f => f.name), byName: 'Automatic', by: '', srv: true, logged: true, sd: true, sdItems: its.map(it => it.id).filter(Boolean) })); } catch (e) { console.error('sd log', e.message); }
    } catch (e) { console.error('sent docs', d.id, e.message); await d.ref.update({ err: e.message, last: q.last || '' }).catch(() => {}); }
  }
}

/* ---------- Critical date reminders: one email per deal per send day ----------
   The app keeps cdq/<deal> ready (open dates, recipients, wording, timing). Each date gets a reminder so many days
   before, the day of, then every N days until it's done (the app drops finished dates from the list).
   log[<date id>|<due>] remembers the last reminder slot used, so a reminder never repeats and a moved deadline starts fresh. */
const cdAdd = (d, n) => new Date(Date.parse(d + 'T12:00:00Z') + n * 864e5).toISOString().slice(0, 10);
const cdDiff = (a, b) => Math.round((Date.parse(a + 'T12:00:00Z') - Date.parse(b + 'T12:00:00Z')) / 864e5);
function cdFire(q, day, nextSend) {
  const W = nextSend ? cdAdd(nextSend, -1) : day; const log = q.log || {}; const out = [];
  const before = (Array.isArray(q.before) ? q.before : []).map(n => +n).filter(n => n > 0); const after = Math.max(0, +q.after || 0);
  for (const it of (q.items || [])) {
    if (!it || !it.due || (it.hold && day < it.hold)) continue; let T = '';
    before.forEach(b => { const d = cdAdd(it.due, -b); if (d <= W && d > T) T = d; });
    if (q.dayOf !== false && it.due <= W && it.due > T) T = it.due;
    // follow-ups are spaced from the last email this date was on, so a weekend never bunches two together
    if (after > 0 && day > it.due) { const L0 = log[it.id + '|' + it.due] || ''; const base = L0 > it.due ? L0 : it.due; if (cdDiff(day, base) >= after) T = day; }
    if (!T || (q.since && T < q.since)) continue; if (T <= (log[it.id + '|' + it.due] || '')) continue;
    out.push(Object.assign({}, it, { T }));
  }
  return out;
}
function cdListHtml(items, day, done) {
  const esc2 = s => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  const fm = d => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', weekday: 'short', month: 'short', day: 'numeric' });
  const G = [['Past due', '#b3202a', items.filter(i => i.due < day)], ['Due today', '#b54708', items.filter(i => i.due === day)], ['Coming up', '#101828', items.filter(i => i.due > day)]];
  const when = i => { const n = cdDiff(i.due, day); return n < 0 ? `was due ${fm(i.due)} (${-n} day${n === -1 ? '' : 's'} ago)` : n === 0 ? `due today, ${fm(i.due)}` : `due ${fm(i.due)} (${n === 1 ? 'tomorrow' : 'in ' + n + ' days'})`; };
  const html = G.filter(g => g[2].length).map(g => `<p style="margin:12px 0 2px"><b style="color:${g[1]}">${g[0]}</b></p><ul style="margin-top:2px">${g[2].map(i => `<li style="margin:4px 0"><b>${esc2(i.label)}</b> <span style="color:#475467">${when(i)}</span></li>`).join('')}</ul>`).join('');
  const text = G.filter(g => g[2].length).map(g => g[0] + ':\n' + g[2].map(i => '- ' + i.label + ' ' + when(i)).join('\n')).join('\n\n');
  const D = (Array.isArray(done) ? done : []).filter(i => i && i.label); if (!D.length) return { html, text };
  const dw = i => (i.w === 'waived' ? 'waived' : 'completed') + (i.on ? ' ' + fm(i.on) : '');
  return { html: html + `<p style="margin:12px 0 2px"><b style="color:#027a48">Completed</b></p><ul style="margin-top:2px">${D.map(i => `<li style="margin:4px 0;color:#667085"><s>${esc2(i.label)}</s> <span style="font-size:12px">${dw(i)}</span></li>`).join('')}</ul>`, text: text + '\n\nCompleted:\n' + D.map(i => '- ' + i.label + ' ' + dw(i)).join('\n') };
}
const _cdScan = {};
async function cdDaily(cfg) {
  const now = ptParts(); const wdOf = d => new Date(d + 'T12:00:00Z').getUTCDay();
  const BH = await setting('bizhours'); const bizDays = Array.isArray(BH.days) && BH.days.length ? BH.days : [1, 2, 3, 4, 5]; const hol = BH.hol || [];
  const isBiz = d => bizDays.includes(wdOf(d)) && !hol.includes(d);
  const offToday = !isBiz(now.day);
  if (offToday || now.hour < 6 || now.hour >= 21) { if (Date.now() - (_cdScan.at || 0) < 55 * 60e3) return; }
  _cdScan.at = Date.now();
  let nextSend = cdAdd(now.day, 1); for (let k = 1; k < 15; k++) { const d = cdAdd(now.day, k); if (isBiz(d)) { nextSend = d; break; } }
  const snap = await db.collection('cdq').where('pending', '>', 0).get();
  const due = x => { if (offToday) return false; const hour = +x.hour || 9;
    if (!x.auto || now.hour < hour || now.hour >= hour + 3 || x.last === now.day) return false;
    if (x.chg) { const c = ptParts(new Date(x.chg)); if (c.day === now.day && c.hour >= hour) return false; } // changed after today's send time: wait for the next send day
    return true; };
  const pick = x => x.force ? (x.items || []).filter(it => it && it.due) : (due(x) ? cdFire(x, now.day, nextSend) : []);
  for (const d of snap.docs) {
    const q0 = dec(d.data()); if (!q0.auto || !pick(q0).length) continue;
    let its = [];
    const q = await db.runTransaction(async tr => {
      const s = await tr.get(d.ref); if (!s.exists) return null; const x = dec(s.data());
      if (!x.auto || !(x.pending > 0)) return null; its = pick(x); if (!its.length) return null;
      const up = { force: false, err: '', lastAt: Date.now() };
      if (!x.force) { const log = Object.assign({}, x.log || {}); const live = new Set((x.items || []).map(it => it.id + '|' + it.due)); Object.keys(log).forEach(k => { if (!live.has(k)) delete log[k]; }); its.forEach(it => { log[it.id + '|' + it.due] = it.T; }); up.log = log; up.last = now.day; }
      tr.set(d.ref, enc(Object.assign({}, x, up))); return x;
    });
    if (!q) continue;
    try {
      if (!splitList(q.to).length) throw new Error('No one to send it to');
      const L = cdListHtml(its, now.day, q.done);
      const esc2 = s => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
      const sgs = await setting('signature'); const sgv = String((q.sigBy && sgs.by && sgs.by[q.sigBy]) || sgs.text || '').trim();
      const tail = sgv ? '<p>Thank you,</p>' + (/<[a-z][\s\S]*>/i.test(sgv) ? sgv : esc2(sgv).replace(/\n/g, '<br>')) + '</div>' : (q.tail || '');
      const html = (q.head || '') + L.html + tail;
      const text = `${q.hi ? q.hi + '\n\n' : ''}${q.msg || ''}\n\nProperty: ${q.addr || ''}\n\n${L.text}\n\nThank you`;
      await sendOne({ to: q.to, cc: q.cc || '', subject: q.subject, html, text, files: [] }, '', cfg);
      try { const oid = 'cd_' + d.id + '_' + Date.now(); await db.doc('outbox/' + oid).set(enc({ id: oid, txId: q.txId || d.id, name: 'Critical date reminder', addr: q.addr || '', st: 'sent', sentAt: Date.now(), at: Date.now(), subject: q.subject || '', to: q.to || '', cc: q.cc || '', html, text, att: [], byName: 'Automatic', by: '', srv: true, logged: true, cdr: true, cdItems: its.map(it => it.id) })); } catch (e) { console.error('cd log', e.message); }
    } catch (e) {
      console.error('cd reminders', d.id, e.message);
      await d.ref.set(enc(Object.assign({}, q, { err: e.message, force: false }))).catch(() => {});
    }
  }
}
exports._cdTest = { cdFire, cdListHtml, cdAdd };

/* ---------- @mentions in a file email's team chat ---------- */
const _fmMention = (async ev => {
  const before = ev.data.before && ev.data.before.exists ? dec(ev.data.before.data()) : {};
  const after = ev.data.after && ev.data.after.exists ? dec(ev.data.after.data()) : null;
  if (!after || after.del) return;
  const had = new Set((before.notes || []).map(n => n.id));
  const fresh = (after.notes || []).filter(n => !had.has(n.id) && (n.men || []).length && Date.now() - (n.at || 0) < 10 * 60e3);
  if (!fresh.length) return;
  const snap = await db.collection('push').get(); const docs = snap.docs.map(d => ({ ref: d.ref, ...dec(d.data()) })).filter(x => x.token && x.on !== false && !(x.types && x.types['mention'] === false));
  if (!docs.length) return;
  let addr = '';
  for (const col of ['transactions', 'archive']) { const t = await db.doc(col + '/' + after.tx).get(); if (t.exists) { addr = ((dec(t.data()).f) || {}).address || ''; break; } }
  for (const n of fresh) {
    const want = new Set(n.men.map(x => String(x).toLowerCase())); const by = String(n.by || '').toLowerCase();
    const to = docs.filter(x => x.name && want.has(String(x.name).toLowerCase()) && String(x.name).toLowerCase() !== by);
    if (!to.length) continue;
    const res = await admin.messaging().sendEachForMulticast({
      tokens: to.map(x => x.token), data: { tx: after.tx, fm: after.id },
      webpush: { notification: { title: (n.by || 'Someone') + ' mentioned you' + (addr ? ' · ' + addr : ''), body: String(n.text || '').slice(0, 180), icon: '/icon-192.png', tag: 'men-' + n.id },
        fcmOptions: { link: `${APP_URL}/#v=detail&tx=${encodeURIComponent(after.tx)}&tab=fmail&fm=${encodeURIComponent(after.id)}` } }
    });
    res.responses.forEach((r, i) => { const c = r.error && r.error.code; if (c && /registration-token-not-registered|invalid-registration-token/.test(c)) to[i].ref.delete().catch(() => {}); });
  }
});

/* ---------- portal chat: tell the team when a client writes ---------- */
exports.pchatIn = onDocumentCreated({ document: 'pchat/{id}', memory: '256MiB' }, async ev => {
  const m = ev.data && dec(ev.data.data()); if (!m) return;
  if (m.from === 'team') { if (m.mail && !m.mailed) { try { await chatMail(m, ev.data.ref); } catch (e) { console.error('chatMail', e.message); await ev.data.ref.set({ mailErr: e.message }, { merge: true }); } } return; }
  if (m.from !== 'client') return;
  const snap = await db.collection('push').get(); const docs = snap.docs.map(d => ({ ref: d.ref, ...dec(d.data()) })).filter(x => x.token && x.on !== false && !(x.types && x.types['portal'] === false));
  if (!docs.length) return;
  let addr = ''; const t = await db.doc('transactions/' + m.txId).get(); if (t.exists) addr = ((dec(t.data()).f) || {}).address || '';
  const res = await admin.messaging().sendEachForMulticast({
    tokens: docs.map(x => x.token), data: { tx: m.txId },
    webpush: { notification: { title: '💬 ' + (m.by || m.email) + (addr ? ' · ' + addr : ''), body: (String(m.text || '') || ((m.atts || []).length ? '📎 ' + m.atts.map(a => a.name).join(', ') : '')).slice(0, 180), icon: '/icon-192.png', tag: 'pc-' + m.id },
      fcmOptions: { link: `${APP_URL}/#v=chat&ct=${encodeURIComponent(m.txId)}&cm=portal&pe=${encodeURIComponent(String(m.email || '').toLowerCase())}` } }
  });
  res.responses.forEach((r, i) => { const c = r.error && r.error.code; if (c && /registration-token-not-registered|invalid-registration-token/.test(c)) docs[i].ref.delete().catch(() => {}); });
});

/* ---------- first portal sign-in by an agent: email the TC ---------- */
// portalseen/{email} is written each time someone opens their portal; it's created only on the very first visit.
exports.portalFirst = onDocumentCreated({ document: 'portalseen/{email}', memory: '256MiB' }, async ev => {
  const email = String(ev.params.email || '').toLowerCase();
  try {
    const sn = await db.collection('portal').where('email', '==', email).get();
    const rows = sn.docs.map(d => dec(d.data())).filter(p => p.group === 'rep' || p.group === 'oth');
    if (!rows.length) return;
    const cfg = await setting('sending'); const box = mailboxOf(cfg); if (!box) return;
    const name = rows[0].name || email;
    const deals = [];
    for (const p of rows) { const tx = await txFor(p.txId); const f = (tx && tx.f) || {}; deals.push({ id: p.txId, addr: f.address || 'a file', side: p.group === 'rep' ? 'our agent' : 'other side agent' }); }
    const list = deals.map(d => `<li><a href="${APP_URL}/#v=detail&tx=${encodeURIComponent(d.id)}">${escH(d.addr)}</a> <span style="color:#667085">(${d.side})</span></li>`).join('');
    const when = new Date().toLocaleString('en-US', { timeZone: 'America/Los_Angeles', dateStyle: 'medium', timeStyle: 'short' });
    const html = `<div style="font-family:Arial,sans-serif;font-size:15px;color:#101828;max-width:560px"><p><b>${escH(name)}</b> (${escH(email)}) just signed in to their portal for the first time, ${escH(when)}.</p><p>Files they can see:</p><ul>${list}</ul><p style="color:#667085;font-size:12.5px">You only get this email the first time each agent signs in.</p></div>`;
    const text = `${name} (${email}) just signed in to their portal for the first time, ${when}.\n\nFiles they can see:\n` + deals.map(d => `- ${d.addr} (${d.side})`).join('\n');
    const from = 'TC Desk <' + addrOf(splitList(cfg.from)[0] || box) + '>';
    await sendOne({ from, to: box, subject: `${name} signed in to the portal`, html, text, noCc: true }, '', cfg);
  } catch (e) { console.error('portalFirst', e.message); }
});

/* ---------- sign-in links sent from the team address ---------- */
const LINK_ORIGINS = ['https://app.derrick.club', 'https://tc-desk.web.app', 'https://tc-desk.firebaseapp.com'];
// Kept warm (one idle copy) so sign-in codes go out in seconds instead of waiting for a cold start.
exports.linkSend = onDocumentCreated({ document: 'linkreq/{id}', memory: '256MiB' }, async ev => {
  const r = ev.data && ev.data.data(); if (!r) return;
  try {
    const email = String(r.email || '').trim().toLowerCase();
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return;
    let ok = ADMINS.includes(email) || (await db.doc('logins/' + email).get()).exists;
    if (!ok) ok = !(await db.collection('portal').where('email', '==', email).limit(1).get()).empty;
    if (!ok) {
      // New person signing up: allow, but cap how many links go to unknown addresses each hour.
      const g = db.doc('srv/linkglobal'); const hr = Math.floor(Date.now() / 3600e3);
      const cur = (await g.get()).data() || {}; const n = cur.hr === hr ? (cur.n || 0) : 0;
      if (n >= 40) return;
      await g.set({ hr, n: n + 1 });
    }
    const rl = db.doc('srv/lr_' + Buffer.from(email).toString('base64url').slice(0, 120));
    const last = ((await rl.get()).data() || {}).at || 0; if (Date.now() - last < 15e3) return;
    await rl.set({ at: Date.now() });
    if (r.mode === 'code') {
      const code = String(require('crypto').randomInt(0, 1000000)).padStart(6, '0');
      await db.doc('otp/' + otpKey(email)).set({ h: otpHash(email, code), exp: Date.now() + 10 * 60e3, tries: 0, at: Date.now() });
      const cfg = await setting('sending'); const box = splitList(cfg.from)[0] || mailboxOf(cfg);
      const html = `<div style="font-family:Arial,sans-serif;font-size:15px;color:#101828;max-width:520px"><p>Hello,</p><p>Here's your code to sign in to TC Desk as <b>${escH(email)}</b>:</p><p style="font-family:'Courier New',monospace;font-size:34px;font-weight:bold;letter-spacing:8px;background:#f2f4f7;border:1px solid #d0d5dd;border-radius:10px;padding:14px 18px;display:inline-block;margin:6px 0">${code}</p><p style="color:#475467;font-size:13px">Copy it into the sign-in screen. It expires in 10 minutes and works once. If you didn't ask to sign in, you can ignore this email.</p></div>`;
      await sendOne({ from: 'TC Desk <' + addrOf(box) + '>', to: email, subject: `${code} is your TC Desk sign-in code`, html, text: `Your TC Desk sign-in code: ${code}\n\nIt expires in 10 minutes and works once. If you didn't ask to sign in, ignore this email.`, noCc: true }, '', cfg);
      return;
    }
    const origin = LINK_ORIGINS.find(o => String(r.url || '').startsWith(o)) || LINK_ORIGINS[0];
    const link = await admin.auth().generateSignInWithEmailLink(email, { url: origin + '/', handleCodeInApp: true });
    const cfg = await setting('sending');
    const html = `<div style="font-family:Arial,sans-serif;font-size:15px;color:#101828;max-width:520px"><p>Hello,</p><p>Here's your link to sign in to TC Desk as <b>${email}</b>:</p><p><a href="${link}" style="display:inline-block;background:#101828;color:#fff;padding:11px 20px;border-radius:8px;text-decoration:none">Sign in</a></p><p style="color:#475467;font-size:13px">Open it on the same device where you asked for it. The link works once and expires soon. If you didn't ask to sign in, you can ignore this email.</p></div>`;
    const box = splitList(cfg.from)[0] || mailboxOf(cfg); const when = new Date().toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit', timeZone: 'America/Los_Angeles' });
    await sendOne({ from: 'TC Desk <' + addrOf(box) + '>', to: email, subject: 'Your TC Desk sign-in link (' + when + ')', html, text: `Sign in to TC Desk as ${email}:\n${link}\n\nOpen it on the same device where you asked for it. If you didn't ask to sign in, ignore this email.`, noCc: true }, '', cfg);
  } catch (e) { console.error('linkSend', e.message); }
  finally {
    try { await ev.data.ref.delete(); } catch (e) {}
    try { if (r.uid) await admin.auth().deleteUser(r.uid); } catch (e) {}
  }
});


/* ---------- sign-in codes ----------
   The guest writes otpchk/{id} with the code; we check it and answer in otpres/{id} with a one-time sign-in token. */
const otpKey = email => require('crypto').createHash('sha256').update('k:' + email).digest('hex').slice(0, 40);
const otpHash = (email, code) => require('crypto').createHash('sha256').update(email + ':' + code + ':' + PROJECT).digest('hex');
exports.otpCheck = onDocumentCreated({ document: 'otpchk/{id}', memory: '256MiB', timeoutSeconds: 60 }, async ev => {
  const r = ev.data && ev.data.data(); if (!r) return; const id = ev.params.id; const res = db.doc('otpres/' + id);
  const answer = o => res.set(Object.assign({ uid: r.uid, at: Date.now() }, o));
  try {
    const email = String(r.email || '').trim().toLowerCase(); const code = String(r.code || '').replace(/\D/g, '');
    const ref = db.doc('otp/' + otpKey(email)); const o = (await ref.get()).data();
    if (!o) { await answer({ ok: false, err: 'none' }); return; }
    if (Date.now() > o.exp) { await ref.delete(); await answer({ ok: false, err: 'expired' }); return; }
    if ((o.tries || 0) >= 5) { await ref.delete(); await answer({ ok: false, err: 'toomany' }); return; }
    if (otpHash(email, code) !== o.h) { await ref.set({ tries: (o.tries || 0) + 1 }, { merge: true }); await answer({ ok: false, err: 'wrong', left: 4 - (o.tries || 0) }); return; }
    await ref.delete();
    let u; try { u = await admin.auth().getUserByEmail(email); } catch (e) { u = await admin.auth().createUser({ email, emailVerified: true }); }
    if (!u.emailVerified) await admin.auth().updateUser(u.uid, { emailVerified: true });
    const token = await admin.auth().createCustomToken(u.uid);
    await answer({ ok: true, token });
  } catch (e) { console.error('otpCheck', e.message); try { await answer({ ok: false, err: 'server' }); } catch (e2) {} }
  finally {
    try { await ev.data.ref.delete(); } catch (e) {}
    await new Promise(x => setTimeout(x, 20000));
    try { await res.delete(); } catch (e) {}
    try { if (r.uid) await admin.auth().deleteUser(r.uid); } catch (e) {}
  }
});

/* ---------- client chat by email ----------
   A team message with "email them" ticked goes out from the team address with:
   - a one-tap link that signs the client straight into their portal, and
   - Reply-To set to the file's own address plus a chat token (tc+<code>-chat-<token>@...),
     so a reply lands back in that client's chat on the file. */
const rnd = n => require('crypto').randomBytes(n).toString('base64url').replace(/[^a-z0-9]/gi, '').toLowerCase().slice(0, n);
async function txFor(id) { for (const col of ['transactions', 'archive']) { const s = await db.doc(col + '/' + id).get(); if (s.exists) return dec(s.data()); } return null; }
async function chatToken(pid, txId, email) {
  const ref = db.doc('pmail/' + pid); const cur = (await ref.get()).data();
  if (cur && cur.tok) return cur.tok;
  const tok = rnd(12); await db.doc('pmtok/' + tok).set({ pid, txId, email, at: Date.now() }); await ref.set({ tok, txId, email, at: Date.now() });
  return tok;
}
const escH = s => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
async function chatMail(m, ref) {
  const mt = String(m.text || '') + ((m.atts || []).length ? (m.text ? '\n\n' : '') + '📎 ' + m.atts.map(a => a.name).join(', ') + ' (open the chat to download)' : '');
  const cfg = await setting('sending'); const box = mailboxOf(cfg); if (!box) throw new Error('No team mailbox is set');
  const p = await db.doc('portal/' + m.pid).get(); const pd = p.exists ? dec(p.data()) : null;
  const tx = await txFor(m.txId); const f = (tx && tx.f) || {};
  const addr = f.address || 'your file';
  const first = String((pd && pd.name) || '').split(/[\s&]+/)[0] || 'there';
  const chatOn = !!(pd && pd.data && pd.data.show && pd.data.show.chat);
  let replyTo = '';
  if (chatOn && f.file_code) { const tok = await chatToken(m.pid, m.txId, m.email); const i = box.indexOf('@'); replyTo = `TC Desk <${box.slice(0, i)}+${String(f.file_code).toLowerCase()}-chat-${tok}${box.slice(i)}>`; }
  let link = APP_URL + '/';
  try { link = await admin.auth().generateSignInWithEmailLink(m.email, { url: APP_URL + '/?le=' + encodeURIComponent(m.email) + '&chat=' + encodeURIComponent(m.txId), handleCodeInApp: true }); } catch (e) { console.warn('chat link', e.message); }
  const how = replyTo ? 'Just reply to this email to answer, or open the chat:' : 'Open the chat to reply:';
  const html = `<div style="font-family:Arial,sans-serif;font-size:15px;color:#101828;max-width:560px"><p>Hi ${escH(first)},</p><p>You have a new message about <b>${escH(addr)}</b> from ${escH(m.by || 'your TC team')}:</p><blockquote style="border-left:3px solid #d0d5dd;margin:0 0 14px;padding:4px 12px;color:#344054">${escH(mt).replace(/\n/g, '<br>')}</blockquote><p>${how}</p><p><a href="${link}" style="display:inline-block;background:#101828;color:#fff;padding:11px 20px;border-radius:8px;text-decoration:none">Open chat</a></p><p style="color:#667085;font-size:12.5px">The button signs you in as ${escH(m.email)}. After the first time, this device stays signed in at app.derrick.club. <b>This link is just for you, so please don't forward this email or share the link.</b></p></div>`;
  const text = `Hi ${first},\n\nYou have a new message about ${addr} from ${m.by || 'your TC team'}:\n\n${mt}\n\n${replyTo ? 'Just reply to this email to answer, or open the chat:' : 'Open the chat to reply:'}\n${link}`;
  const from = 'TC Desk <' + addrOf(splitList(cfg.from)[0] || box) + '>';
  await sendOne({ from, to: m.email, subject: 'Message about ' + addr, html, text, replyTo, noCc: true }, '', cfg);
  await ref.set({ mailed: Date.now() }, { merge: true });
}
// Keep only what the client typed: drop quoted history, signatures and "Sent from my iPhone".
function replyText(text, html) {
  let s = String(text || '');
  if (!s.trim() && html) s = String(html).replace(/<div[^>]*class="?gmail_quote[\s\S]*$/i, '').replace(/<blockquote[\s\S]*$/i, '')
    .replace(/<(br|\/p|\/div|\/li)[^>]*>/gi, '\n').replace(/<[^>]+>/g, '').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&#39;/g, "'").replace(/&quot;/g, '"');
  s = s.replace(/\r/g, '');
  const cuts = [/^On [^\n]*(\n[^\n]*)?wrote:\s*$/m, /^-{2,}\s*Original Message/mi, /^_{5,}/m, /^From: [^\n]+$/m, /^Sent from my /m, /^Get Outlook for/m, /^-- ?$/m, /^\S[^\n]{0,80}<[^>\s]+@[^>\s]+>\s*wrote:\s*$/m];
  let end = s.length; cuts.forEach(re => { const m = re.exec(s); if (m && m.index < end) end = m.index; });
  s = s.slice(0, end).split('\n').filter(l => !/^\s*>/.test(l)).join('\n').replace(/\n{3,}/g, '\n\n').trim();
  return s.slice(0, 3900);
}
async function chatReply(box, id, tok) {
  const t = await db.doc('pmtok/' + tok.replace(/[^a-z0-9]/g, '')).get(); if (!t.exists) return null;
  const k = t.data();
  if ((await db.doc('pchat/em_' + id).get()).exists) return 'dup';
  const m = await gmail(box, `messages/${id}?format=full`);
  const hd = {}; ((m.payload && m.payload.headers) || []).forEach(h => hd[h.name.toLowerCase()] = h.value);
  // The client the chat belongs to can post into it, and so can the team (a reply from the team mailbox or a teammate's
  // own address shows as a team message; it already went to the client by email). Anyone else's mail goes to File email.
  const fa = addrOf(hd.from); let team = null;
  if (fa !== String(k.email).toLowerCase()) {
    if (fa === String(box).toLowerCase()) team = 'TC Team';
    else { const mem = (await db.collection('members').get()).docs.map(d => dec(d.data())).find(x => x && String(x.email || '').toLowerCase() === fa); if (mem) team = mem.name || 'TC Team'; }
    if (!team) return null;
  }
  const p = await db.doc('portal/' + k.pid).get(); const pd = p.exists ? dec(p.data()) : null;
  if (!pd || !(pd.data && pd.data.show && pd.data.show.chat)) return null;
  const o = walk(m.payload, { html: '', text: '', atts: [] });
  let body = replyText(o.text, o.html);
  const n = o.atts.length;
  if (!body && !n) return 'done';
  if (n) body = (body ? body + '\n\n' : '') + `📎 Sent ${n} attachment${n > 1 ? 's' : ''} (saved in File email)`;
  const name = (/^\s*"?([^"<]*?)"?\s*</.exec(hd.from || '') || [])[1] || pd.name || k.email;
  const tname = team && ((/^\s*"?([^"<]*?)"?\s*</.exec(hd.from || '') || [])[1] || team);
  await db.doc('pchat/em_' + id).set({ id: 'em_' + id, txId: k.txId, email: k.email, pid: k.pid, from: team ? 'team' : 'client', by: (team ? tname : name).trim(), text: body, at: +m.internalDate || Date.now(), viaEmail: true });
  return n ? { atts: n } : 'done';
}

/* Every change to a file email: the done / assigned handling in Gmail, and @mention notifications. One function for both. */
exports.fmDoneGmail = onDocumentWritten({ document: 'fmail/{id}', memory: '512MiB', cpu: 1, concurrency: 40, maxInstances: 10 }, async ev => {
  const R = await Promise.allSettled([_fmDone(ev), _fmMention(ev)]);
  R.forEach(x => { if (x.status === 'rejected') console.error('file email change', x.reason && x.reason.message); });
});

/* Finished request records (file this email, mark it read, sync the calendar…) are removed after a week. */
async function reqDocSweep() {
  const ref = db.doc('srv/reqsweep'); const st = (await ref.get()).data() || {}; if (Date.now() - (st.at || 0) < 60 * 60e3) return;
  const old = Date.now() - 7 * 864e5; let n = 0;
  for (const c of ['mailfile', 'mailact', 'calsync', 'pushtest']) {
    const sn = await db.collection(c).select().limit(300).get(); const b = db.batch(); let k = 0;
    sn.docs.forEach(d => { if (d.createTime && d.createTime.toMillis() < old) { b.delete(d.ref); k++; } });
    if (k) { await b.commit(); n += k; }
  }
  await ref.set({ at: Date.now(), removed: n });
}

/* An Outbox email that could not be sent: say so in the deal's chat (which also sends the team's chat notification), or notify the sender's devices when it isn't on a deal. Once per email. */
async function sendFailNotify(o) {
  if (!o || !o.id) return; const mark = db.doc('srv/sf_' + String(o.id).replace(/[^\w.-]/g, '_')); if ((await mark.get()).exists) return; await mark.set({ at: Date.now() });
  const subj = String(o.subject || o.name || 'an email').slice(0, 120); const why = String(o.err || 'Could not send').slice(0, 200);
  if (o.txId) { const id = 'sf_' + String(o.id).replace(/[^\w.-]/g, '_'); await db.doc('chat/' + id).set({ txId: o.txId, by: 'TC Desk', byLogin: '', text: `⚠ An email didn't go out: "${subj}". ${why} Open the Outbox to fix it and send it again.`, at: Date.now(), sys: 1 }); return; }
  const who = String(o.by || '').toLowerCase(); let docs = await pushDocs('chat'); const mineD = docs.filter(x => String(x.email || '').toLowerCase() === who); if (mineD.length) docs = mineD;
  await pushSend(docs, { tx: '' }, { title: "⚠ An email didn't go out", body: subj + ' · ' + why, tag: 'sf-' + o.id }, `${APP_URL}/#v=outbox`);
}
