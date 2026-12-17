// TC Desk hosted shell: Firebase login + a small adapter so the TC Desk app runs unchanged.
import { initializeApp } from 'firebase/app';
import {
  getAuth, onAuthStateChanged, GoogleAuthProvider, signInWithPopup, signOut, reauthenticateWithPopup, linkWithPopup,
  sendSignInLinkToEmail, isSignInWithEmailLink, signInWithEmailLink, signInAnonymously, signInWithCustomToken,
  setPersistence, browserLocalPersistence, initializeAuth, inMemoryPersistence
} from 'firebase/auth';
import {
  initializeFirestore, persistentLocalCache, persistentMultipleTabManager, collection, doc, setDoc, deleteDoc, onSnapshot,
  getDocs, getDoc, query, limit, writeBatch, where, collectionGroup, getDocsFromCache, serverTimestamp, Timestamp, CACHE_SIZE_UNLIMITED
} from 'firebase/firestore';
import { getAI, getGenerativeModel, GoogleAIBackend } from 'firebase/ai';
import { getMessaging, getToken, deleteToken, onMessage, isSupported as msgSupported } from 'firebase/messaging';

const firebaseConfig = {
  apiKey: 'AIzaSyBj-SgpUHdzVjZQPDeTj-PxFdYgH6tvROo',
  authDomain: 'tc-desk.firebaseapp.com',
  projectId: 'tc-desk',
  storageBucket: 'tc-desk.firebasestorage.app',
  messagingSenderId: '836507322815',
  appId: '1:836507322815:web:8fd4240539c259ffe0390a'
};
const ADMINS = ['tc@derrick.club'];

const fbApp = initializeApp(firebaseConfig);
const auth = getAuth(fbApp);
let fs;
try { fs = initializeFirestore(fbApp, { ignoreUndefinedProperties: true, localCache: persistentLocalCache({ tabManager: persistentMultipleTabManager(), cacheSizeBytes: CACHE_SIZE_UNLIMITED }) }) }
catch (e) { fs = initializeFirestore(fbApp, { ignoreUndefinedProperties: true }) }
setPersistence(auth, browserLocalPersistence).catch(() => {});

const $ = s => document.querySelector(s);
const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

/* Firestore can't store arrays inside arrays. Those docs are stored as JSON text instead. */
const hasNested = (v, inArr) => {
  if (Array.isArray(v)) { if (inArr) return true; return v.some(x => hasNested(x, true)); }
  if (v && typeof v === 'object') return Object.values(v).some(x => hasNested(x, false));
  return false;
};
const enc = d => hasNested(d, false) ? { __json: JSON.stringify(d) } : d;
const dec = d => (d && typeof d.__json === 'string') ? JSON.parse(d.__json) : d;

// Another TC's workspace keeps all its data under ws/{id}/. Derrick's own TC Desk stays at the top level.
let WSP = '';
const dbShim = {
  collection(path) {
    path = WSP + path;
    return {
      doc: id => ({
        set: data => { const o = enc(JSON.parse(JSON.stringify(data))); if (SYNC_COLS.has(colName(path))) o._u = serverTimestamp(); return setDoc(doc(fs, path, id), o); },
        delete: () => { const r = deleteDoc(doc(fs, path, id)); if (SYNC_COLS.has(colName(path))) r.then(() => setDoc(doc(fs, tombPath(path), colName(path) + '__' + id), { p: path, id, _u: serverTimestamp() })).catch(() => {}); return r; },
        get: async () => { const d = await getDoc(doc(fs, path, id)); return d.exists() ? dec(d.data()) : null },
        onSnapshot: (next, err) => onSnapshot(doc(fs, path, id), s => next({ id, exists: s.exists(), data: () => s.exists() ? dec(s.data()) : undefined }), e => { console.error(path + '/' + id, e); err && err(e); })
      }),
      onSnapshot(next, err) { return liveCol(path, next, err); }
    };
  }
};
const downloadsShim = {
  async save({ filename, data }) {
    if (!(data instanceof Blob)) data = new Blob([typeof data === 'string' ? data : JSON.stringify(data)], { type: 'application/octet-stream' });
    const a = document.createElement('a'); a.href = URL.createObjectURL(data); a.download = filename;
    document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove() }, 2000);
  }
};

/* ---------- quick sync ----------
   The big lists (deals, file emails, chat, sent mail, contacts) stay on this device. A visit asks the server only
   for what changed since the last one (_u is the server time of each write; tomb/ records deletes). Once a day
   each list is read in full to be sure nothing was missed. Tabs left in the background stop listening after 10
   minutes and catch up when you come back. */
const SYNC_COLS = new Set(['transactions', 'archive', 'fmail', 'chat', 'outbox', 'contacts', 'mailnote', 'mailfu']);
const colName = p => String(p).split('/').pop();
const tombPath = p => String(p).replace(/[^/]+$/, 'tomb');
const tsMs = v => (v && typeof v.toMillis === 'function') ? v.toMillis() : 0;
const syncKey = p => 'tcdSync2:' + ((auth.currentUser && auth.currentUser.uid) || '') + ':' + p;
const LIVE = new Set(); let liveTimer = null, livePaused = false;
document.addEventListener('visibilitychange', () => {
  if (document.hidden) { clearTimeout(liveTimer); liveTimer = setTimeout(() => { livePaused = true; LIVE.forEach(l => l.stop()); }, 10 * 60e3); }
  else { clearTimeout(liveTimer); if (livePaused) { livePaused = false; LIVE.forEach(l => l.start()); } else resyncAll(); }
});
let resyncAt = 0;
const resyncAll = force => { if (force !== true && Date.now() - resyncAt < 20e3) return; resyncAt = Date.now(); LIVE.forEach(l => { try { l.poke && l.poke(); } catch (e) {} }); };
window.tcdResync = () => resyncAll(true);
setInterval(() => { if (!document.hidden) resyncAll(); }, 3 * 60e3);
window.addEventListener('focus', () => { resyncAll(); });
window.addEventListener('online', () => { resyncAll(); });
function liveCol(path, next, err) {
  const delta = SYNC_COLS.has(colName(path));
  let unsubs = [], map = new Map(), maxU = 0, gen = 0;
  const emit = fc => next({ docs: [...map.values()].map(d => ({ id: d.id, data: () => d.v })), metadata: { fromCache: fc && map.size === 0 } });
  // a listener that errors is gone for good unless it is started again: try again shortly
  let retryT = null, retryN = 0;
  const fail = e => { console.error(path, e); err && err(e); clearTimeout(retryT); retryT = setTimeout(() => { if (!livePaused && LIVE.has(L)) start(); }, Math.min(5 * 60e3, 15e3 * Math.pow(2, retryN++))); };
  /* Safety net for the quick-sync lists: ask the server directly for anything written in the last while and merge
     what this window does not have yet. Cheap when nothing was missed, and it catches a listener that went quiet. */
  let pokeBusy = false;
  const poke = async () => {
    if (!delta || !maxU || pokeBusy || livePaused) return; pokeBusy = true;
    try {
      const s = await getDocs(query(collection(fs, path), where('_u', '>', Timestamp.fromMillis(Math.max(0, maxU - 30 * 60e3)))));
      if (s.metadata && s.metadata.fromCache) return;
      let ch = false;
      s.docs.forEach(d => { const u = tsMs(d.get('_u')); const cur = map.get(d.id); if (cur && cur.u >= u) return; map.set(d.id, { id: d.id, v: dec(d.data()), u }); ch = true; if (u > maxU) maxU = u; });
      if (ch) { console.warn('quick sync caught up', path); emit(false); keep(maxU, false); }
    } catch (e) { console.warn('quick sync check', path, e && e.message); } finally { pokeBusy = false; }
  };
  const meta = () => { try { return JSON.parse(localStorage.getItem(syncKey(path)) || 'null'); } catch (e) { return null; } };
  // ids deleted since the last full read: the device copy still has them, so they're skipped until the next full read
  const deadK = () => syncKey(path) + ':dead';
  const dead = () => { try { return new Set(JSON.parse(localStorage.getItem(deadK()) || '[]')); } catch (e) { return new Set(); } };
  const addDead = id => { try { const d = dead(); d.add(id); localStorage.setItem(deadK(), JSON.stringify([...d].slice(-3000))); } catch (e) {} };
  const keep = (since, full) => { if (full) { try { localStorage.removeItem(deadK()); } catch (e) {} } try { const m = meta() || {}; localStorage.setItem(syncKey(path), JSON.stringify({ since, at: full ? Date.now() : (m.at || Date.now()), n: map.size })); } catch (e) {} };
  const full = () => {
    let lastFC = null;
    unsubs.push(onSnapshot(collection(fs, path), { includeMetadataChanges: true }, s => {
      const fc = s.metadata.fromCache; if (!s.docChanges().length && fc === lastFC) return; lastFC = fc;
      map = new Map(s.docs.map(d => [d.id, { id: d.id, v: dec(d.data()), u: tsMs(d.get('_u')) }]));
      if (delta && !fc && !s.metadata.hasPendingWrites) { let m = 0; s.docs.forEach(d => { m = Math.max(m, tsMs(d.get('_u'))); }); maxU = m || (Date.now() - 15 * 60e3); keep(maxU, true); }
      emit(fc);
    }, fail));
  };
  const start = async () => {
    const my = ++gen; unsubs.forEach(u => u()); unsubs = [];
    if (!delta) { full(); return; }
    const m = meta(); let cached = [];
    if (m && m.since && Date.now() - (m.at || 0) < 24 * 3600e3) { try { cached = (await getDocsFromCache(collection(fs, path))).docs; } catch (e) { cached = []; } }
    if (my !== gen) return;
    if (!m || !m.since || Date.now() - (m.at || 0) >= 24 * 3600e3 || cached.length < (m.n || 0) * 0.9) { full(); return; }
    if (!map.size) { const D = dead(); map = new Map(cached.filter(d => !D.has(d.id)).map(d => [d.id, { id: d.id, v: dec(d.data()), u: tsMs(d.get('_u')) }])); emit(true); }
    maxU = Math.max(maxU, m.since); const since = Timestamp.fromMillis(Math.max(0, maxU - 120e3));
    unsubs.push(onSnapshot(query(collection(fs, path), where('_u', '>', since)), s => {
      let ch = false;
      s.docChanges().forEach(c => { if (c.type === 'removed') return; const D = dead(); if (D.has(c.doc.id)) { D.delete(c.doc.id); try { localStorage.setItem(deadK(), JSON.stringify([...D])); } catch (e) {} } const u = tsMs(c.doc.get('_u')); map.set(c.doc.id, { id: c.doc.id, v: dec(c.doc.data()), u }); ch = true; if (u > maxU) maxU = u; });
      if (!s.metadata.fromCache && !s.metadata.hasPendingWrites) keep(maxU, false);
      if (ch || !s.metadata.fromCache) emit(false);
    }, fail));
    unsubs.push(onSnapshot(query(collection(fs, tombPath(path)), where('_u', '>', since)), s => {
      let ch = false; s.docChanges().forEach(c => { const t = c.doc.data() || {}; if (t.p !== path) return; const cur = map.get(t.id); if (cur && cur.u > tsMs(t._u)) return; addDead(t.id); if (map.delete(t.id)) ch = true; }); if (ch) emit(false);
    }, e => console.warn('tomb', e)));
  };
  const L = { start: () => { retryN = 0; start(); }, stop: () => { gen++; clearTimeout(retryT); unsubs.forEach(u => u()); unsubs = []; }, poke };
  LIVE.add(L); if (!livePaused) start();
  return () => { L.stop(); LIVE.delete(L); };
}

/* ---------- login screen ---------- */
const shell = html => { $('#app').innerHTML = `<div class="login"><div class="lbox"><div class="brand big"><img src="/favicon.svg" width="30" height="30" alt="">TC Desk</div>${html}<p class="mut" style="font-size:12.5px;margin:16px 0 0;text-align:center">By continuing you agree to the <a href="/terms" target="_blank" rel="noopener">Terms</a> and <a href="/privacy" target="_blank" rel="noopener">Privacy Policy</a>, which explains how TC Desk uses Google data.</p></div></div>`; };
let linkBusy = false;
const SU_ROLES = [['agent', "I'm an agent"], ['client', "I'm a buyer or seller"], ['lender', "I'm a lender"], ['escrow', "I'm with escrow or title"], ['other', 'Other']];
let suMode = /[?&](signup|start)\b/.test(location.search);
let suTC = /[?&]start\b/.test(location.search);
function suPending() { try { return JSON.parse(localStorage.getItem('tcdSignup') || 'null') } catch (e) { return null } }
function signupScreen(msg) {
  const p = suPending() || {};
  const tc = p.role ? p.role === 'tc' : suTC;
  shell(`<div class="ltabs"><button type="button" id="tIn">Sign in</button><button type="button" class="on">Create account</button></div>
  <div class="lkind"><button type="button" data-k="tc" class="${tc ? 'on' : ''}"><b>I'm a transaction coordinator</b><span>Get my own TC Desk for my deals and team</span></button><button type="button" data-k="other" class="${tc ? '' : 'on'}"><b>I'm an agent, client, lender or escrow</b><span>See the files my TC shares with me</span></button></div>
  <p class="mut">${tc ? 'Free while TC Desk is new. You start with an empty workspace that only you and the team you add can see.' : 'Once your transaction coordinator connects your files, they show up here.'}</p>
  ${msg ? `<div class="lmsg">${msg}</div>` : ''}
  <form id="suPre" class="lsu"><input id="sN" placeholder="Full name" required value="${esc(p.name || '')}" autocomplete="name">
  ${tc ? '<input type="hidden" id="sR" value="tc">' : `<select id="sR">${SU_ROLES.map(([v, l]) => `<option value="${v}" ${p.role === v ? 'selected' : ''}>${l}</option>`).join('')}</select>`}
  <input id="sC" placeholder="${tc ? 'Business name (optional)' : 'Brokerage or company (optional)'}" value="${esc(p.company || '')}" autocomplete="organization">
  <input id="sP" placeholder="Phone (optional)" value="${esc(p.phone || '')}" autocomplete="tel" type="tel">
  ${tc ? '<input type="hidden" id="sA" value="">' : `<input id="sA" placeholder="Property address you're working on (optional)" value="${esc(p.note || '')}">`}
  <div class="lor"><span>then confirm your email</span></div>
  <button class="btn pri lbtn" type="button" id="sG">${tc ? 'Create my TC Desk with Google' : 'Create account with Google'}</button>
  <div class="lrow" style="margin-top:8px"><input id="sE" type="email" placeholder="you@example.com" autocomplete="email" value="${esc(p.email || '')}"><button class="btn" type="submit">Email me a code</button></div></form>`);
  const grab = () => { const name = $('#sN').value.trim(); if (!name) { $('#sN').focus(); $('#sN').reportValidity && $('#sN').reportValidity(); return null }
    const d = { name: name.slice(0, 120), role: $('#sR').value, company: $('#sC').value.trim().slice(0, 120), phone: $('#sP').value.trim().slice(0, 40), note: $('#sA').value.trim().slice(0, 200), email: $('#sE').value.trim().toLowerCase() };
    localStorage.setItem('tcdSignup', JSON.stringify(d)); return d };
  $('#tIn').onclick = () => { suMode = false; loginScreen() };
  document.querySelectorAll('.lkind button').forEach(b => b.onclick = () => {
    const keep = { name: $('#sN').value, company: $('#sC').value, phone: $('#sP').value, email: $('#sE').value, role: b.dataset.k === 'tc' ? 'tc' : '' };
    suTC = b.dataset.k === 'tc'; localStorage.setItem('tcdSignup', JSON.stringify(keep)); signupScreen(msg);
  });
  $('#sG').onclick = async () => { if (!grab()) return;
    try { await signInWithPopup(auth, new GoogleAuthProvider()) } catch (e) { if (e.code !== 'auth/popup-closed-by-user') signupScreen('Google sign-in did not finish: ' + esc(e.code || e.message)) } };
  $('#suPre').onsubmit = ev => { ev.preventDefault(); const d = grab(); if (!d) return; if (!d.email) { $('#sE').focus(); return } sendLink(d.email, true) };
}
// Email sign-in: the server emails a 6-digit code (good for 10 minutes) that the person pastes here.
const CODE_MS = 10 * 60e3;
const rid2 = () => Math.random().toString(36).slice(2) + Date.now().toString(36);
let _sc = null;
function signinConn() { if (_sc) return _sc; const app2 = initializeApp(firebaseConfig, 'signin'); const a2 = initializeAuth(app2, { persistence: inMemoryPersistence }); const f2 = initializeFirestore(app2, { ignoreUndefinedProperties: true }); _sc = { a2, f2 }; return _sc; }
function codePending() { try { const p = JSON.parse(localStorage.getItem('tcdCodeFor') || 'null'); return p && Date.now() - p.at < CODE_MS ? p : null } catch (e) { return null } }
async function sendLink(email, isNew) {
  linkBusy = true;
  localStorage.setItem('tcdLinkEmail', email);
  localStorage.setItem('tcdCodeFor', JSON.stringify({ email, isNew: !!isNew, at: Date.now() }));
  codeScreen(email, isNew, '', true);
  const st = t => { const el = document.getElementById('lnkSt'); if (el) el.textContent = t; };
  // The request goes through a separate, in-memory connection: no waiting on the page's saved offline data, and other open TC Desk tabs aren't signed out.
  const t0 = Date.now(); const S2 = signinConn();
  try {
    const a = await signInAnonymously(S2.a2);
    await setDoc(doc(S2.f2, 'linkreq', rid2()), { uid: a.user.uid, email, url: location.origin + '/', at: Date.now(), mode: 'code' });
    signOut(S2.a2).catch(() => {});
    console.info('code request sent in', Date.now() - t0, 'ms');
    st('Sent. It usually arrives within a few seconds. Check spam if you don\'t see it.');
  } catch (e) {
    try { if (S2.a2.currentUser) await signOut(S2.a2); } catch (e2) {}
    linkBusy = false; localStorage.removeItem('tcdCodeFor');
    (isNew ? signupScreen : loginScreen)('Could not send the code: ' + esc(e.code || e.message));
  }
}
function codeScreen(email, isNew, msg, sending) {
  linkBusy = true;
  shell(`<h3>Enter your code</h3><p>${isNew ? `We're emailing a 6-digit code to <b>${esc(email)}</b> to finish creating your account.` : `If <b>${esc(email)}</b> has access, a 6-digit code is on its way from our team address.`} Copy it from the email and paste it here. It expires in 10 minutes.</p>
  ${msg ? `<div class="lmsg">${msg}</div>` : ''}
  <form id="otpF" class="lotp"><input id="otpIn" inputmode="numeric" autocomplete="one-time-code" pattern="[0-9]*" maxlength="12" placeholder="123456" aria-label="6-digit code" style="font-size:28px;letter-spacing:8px;text-align:center;font-family:ui-monospace,Menlo,monospace;padding:10px;width:100%;box-sizing:border-box"><button class="btn pri lbtn" type="submit" id="otpGo" style="margin-top:10px">Sign in</button></form>
  <p class="mut small" id="lnkSt">${sending ? 'Sending…' : ''}</p>
  <div class="row" style="gap:14px;justify-content:center;flex-wrap:wrap"><button class="linkbtn" type="button" id="otpRe">Send a new code</button><button class="linkbtn" type="button" id="back">Use a different email</button></div>`);
  const inp = $('#otpIn'); setTimeout(() => inp && inp.focus(), 50);
  const go = () => { const c = inp.value.replace(/\D/g, ''); if (c.length !== 6) { inp.focus(); return } verifyCode(email, isNew, c) };
  inp.addEventListener('input', () => { const c = inp.value.replace(/\D/g, '').slice(0, 6); if (inp.value !== c) inp.value = c; if (c.length === 6) go(); });
  $('#otpF').onsubmit = ev => { ev.preventDefault(); go() };
  $('#otpRe').onclick = () => sendLink(email, isNew);
  $('#back').onclick = () => { linkBusy = false; localStorage.removeItem('tcdCodeFor'); isNew ? signupScreen() : loginScreen(); };
}
let otpBusy = false;
async function verifyCode(email, isNew, code) {
  if (otpBusy) return; otpBusy = true;
  const btn = $('#otpGo'), inp = $('#otpIn'); if (btn) { btn.disabled = true; btn.textContent = 'Checking…' } if (inp) inp.disabled = true;
  const fail = m => { otpBusy = false; codeScreen(email, isNew, m) };
  let unsub = null, timer = null;
  try {
    // The check runs on the separate in-memory connection too; only the final sign-in uses the page's own login.
    const S2 = signinConn();
    const a = await signInAnonymously(S2.a2); const id = rid2();
    const res = await new Promise((ok, no) => {
      timer = setTimeout(() => no(new Error('timeout')), 30000);
      setDoc(doc(S2.f2, 'otpchk', id), { uid: a.user.uid, email, code, at: Date.now() }).then(() => {
        unsub = onSnapshot(doc(S2.f2, 'otpres', id), s => { if (s.exists()) ok(s.data()) }, no);
      }).catch(no);
    });
    clearTimeout(timer); unsub && unsub(); signOut(S2.a2).catch(() => {});
    if (res.ok && res.token) {
      localStorage.removeItem('tcdCodeFor'); localStorage.removeItem('tcdLinkEmail');
      if (btn) btn.textContent = 'Signing in…';
      linkBusy = false; await signInWithCustomToken(auth, res.token); otpBusy = false; return;
    }
    try { await signOut(auth) } catch (e) {}
    if (res.err === 'wrong') return fail(`That code doesn't match. ${res.left > 0 ? `You have ${res.left} more ${res.left === 1 ? 'try' : 'tries'}.` : 'Send a new code to try again.'}`);
    if (res.err === 'expired') return fail('That code has expired. Tap "Send a new code".');
    if (res.err === 'toomany') return fail('Too many tries. Tap "Send a new code".');
    if (res.err === 'none') return fail('There\'s no active code for this email. Tap "Send a new code".');
    return fail('Something went wrong on our side. Please try again.');
  } catch (e) {
    clearTimeout(timer); unsub && unsub();
    try { if (auth.currentUser && auth.currentUser.isAnonymous) await signOut(auth) } catch (e2) {}
    fail(e && e.message === 'timeout' ? 'Checking took too long. Please try again.' : 'Could not check the code: ' + esc((e && (e.code || e.message)) || ''));
  }
}
function loginScreen(msg) {
  if (suMode) return signupScreen(msg);
  if (!msg) { const pc = codePending(); if (pc) return codeScreen(pc.email, pc.isNew); }
  shell(`<div class="ltabs"><button type="button" class="on">Sign in</button><button type="button" id="tUp">Create account</button></div>
  <p class="mut">Sign in to continue.</p>
  ${msg ? `<div class="lmsg">${msg}</div>` : ''}
  <button class="btn pri lbtn" id="gBtn"><svg width="18" height="18" viewBox="0 0 48 48"><path fill="#fff" d="M44.5 20H24v8.5h11.8C34.7 33.9 30.1 37 24 37c-7.2 0-13-5.8-13-13s5.8-13 13-13c3.1 0 5.9 1.1 8.1 2.9l6.4-6.4C34.6 4.1 29.6 2 24 2 11.8 2 2 11.8 2 24s9.8 22 22 22c11 0 21-8 21-22 0-1.3-.2-2.7-.5-4z"/></svg> Sign in with Google</button>
  <div class="lor"><span>or get a sign-in code by email</span></div>
  <form id="elForm" class="lrow"><input id="elEmail" type="email" placeholder="you@example.com" required autocomplete="email"><button class="btn" type="submit">Email me a code</button></form>`);
  $('#gBtn').onclick = async () => {
    localStorage.removeItem('tcdSignup');
    try { await signInWithPopup(auth, new GoogleAuthProvider()); }
    catch (e) { if (e.code !== 'auth/popup-closed-by-user') loginScreen('Google sign-in did not finish: ' + esc(e.code || e.message)); }
  };
  $('#tUp').onclick = () => { suMode = true; signupScreen() };
  $('#elForm').onsubmit = ev => {
    ev.preventDefault(); localStorage.removeItem('tcdSignup');
    // Ask TC Desk's server to email the link from the team address.
    sendLink($('#elEmail').value.trim().toLowerCase(), false);
  };
}
async function finishEmailLink() {
  if (!isSignInWithEmailLink(auth, location.href)) return;
  // Links in chat emails carry the address (le=), so the client doesn't have to type it.
  const le = (new URLSearchParams(location.search).get('le') || '').trim().toLowerCase();
  let email = le || localStorage.getItem('tcdLinkEmail');
  if (!email) email = (prompt('Confirm your email to finish signing in') || '').trim().toLowerCase();
  if (!email) return;
  try { await auth.authStateReady(); } catch (e) {}
  if (auth.currentUser && !auth.currentUser.isAnonymous && (auth.currentUser.email || '').toLowerCase() === email) { history.replaceState(null, '', '/'); return; }
  try { await signInWithEmailLink(auth, email, location.href); localStorage.removeItem('tcdLinkEmail'); history.replaceState(null, '', '/'); }
  catch (e) {
    history.replaceState(null, '', '/');
    if (auth.currentUser && !auth.currentUser.isAnonymous) return;
    linkBusy = true; // keep this message on screen
    loginScreen(le ? 'That link has expired. Tap "Email me a code" to sign in, or just reply to the email.' : 'That sign-in link did not work. It may have expired. Tap "Email me a code" instead.');
    const f = document.getElementById('elEmail'); if (f && email) f.value = email;
  }
}

/* ---------- user chip (sign out) ---------- */
function userChip(email) {
  const d = document.createElement('div'); d.className = 'uchip';
  d.innerHTML = `<button id="ucBtn" title="${esc(email)}">${esc(email[0].toUpperCase())}</button><div class="ucm hidden" id="ucMenu"><div class="mut small">${esc(email)}</div><button id="ucOut">Sign out</button></div>`;
  document.body.appendChild(d);
  d.querySelector('#ucBtn').onclick = () => d.querySelector('#ucMenu').classList.toggle('hidden');
  d.querySelector('#ucOut').onclick = async () => { await signOut(auth); location.reload(); };
  document.addEventListener('click', e => { if (!d.contains(e.target)) d.querySelector('#ucMenu').classList.add('hidden'); });
}

/* ---------- admin: keep the login list in step with Team emails ---------- */
function syncLogins() {
  onSnapshot(collection(fs, 'members'), async s => {
    const want = new Map(); s.docs.forEach(d => { const m = dec(d.data()); const e = String(m.email || '').trim().toLowerCase(); if (e) want.set(e, m.name || '') });
    try {
      const have = await getDocs(collection(fs, 'logins'));
      const b = writeBatch(fs); let n = 0;
      have.docs.forEach(d => { if (!want.has(d.id)) { b.delete(d.ref); n++ } });
      want.forEach((name, e) => { const cur = have.docs.find(d => d.id === e); if (!cur || cur.data().name !== name) { b.set(doc(fs, 'logins', e), { name }); n++ } });
      if (n) await b.commit();
    } catch (e) { console.error('logins', e); }
  });
}

/* ---------- restore from a TC Desk backup file ---------- */
window.tcdRestore = () => {
  const inp = document.createElement('input'); inp.type = 'file'; inp.accept = '.json,application/json';
  inp.onchange = async () => {
    const f = inp.files[0]; if (!f) return;
    let data; try { data = JSON.parse(await f.text()) } catch (e) { alert("That file isn't a TC Desk backup."); return }
    if (!data || data.app !== 'TC Desk' || !data.cols) { alert("That file isn't a TC Desk backup."); return }
    const jobs = []; Object.entries(data.cols).forEach(([col, arr]) => (arr || []).forEach(o => jobs.push([col, o.id, o.data])));
    if (!confirm(`Restore ${jobs.length} records from this backup? Records with the same ID are replaced. Nothing else is deleted.`)) return;
    const ov = document.createElement('div'); ov.className = 'rover'; ov.innerHTML = '<div class="lbox"><h3>Restoring backup…</h3><div class="prog"><i id="rBar" style="width:0%"></i></div><p class="mut" id="rStat"></p><p class="hint">Keep this page open.</p></div>';
    document.body.appendChild(ov);
    let done = 0, fail = 0;
    for (let i = 0; i < jobs.length; i += 200) {
      const b = writeBatch(fs);
      jobs.slice(i, i + 200).forEach(([col, id, d]) => b.set(doc(fs, WSP + col, id), enc(d)));
      try { await b.commit() } catch (e) {
        console.error(e);
        for (const [col, id, d] of jobs.slice(i, i + 200)) { try { await setDoc(doc(fs, WSP + col, id), enc(d)) } catch (e2) { fail++; console.error(col, id, e2) } }
      }
      done = Math.min(jobs.length, i + 200);
      ov.querySelector('#rBar').style.width = (done / jobs.length * 100) + '%';
      ov.querySelector('#rStat').textContent = `${done} of ${jobs.length}`;
    }
    ov.querySelector('.lbox').innerHTML = `<h3>Backup restored</h3><p>${jobs.length - fail} records restored${fail ? `, ${fail} failed` : ''}.</p><button class="btn pri" id="rOk">Done</button>`;
    ov.querySelector('#rOk').onclick = () => location.reload();
  };
  inp.click();
};

/* ---------- Gmail: send from the signed-in person's own Gmail (or a Send-as alias) ---------- */
const GSCOPES = ['https://www.googleapis.com/auth/gmail.send', 'https://www.googleapis.com/auth/gmail.settings.basic'];
const GREAD = 'https://www.googleapis.com/auth/gmail.readonly';
let gTok = null, gExp = 0, gRead = false, wantRead = false;
try { const c = JSON.parse(sessionStorage.getItem('tcdG') || 'null'); if (c && c.exp > Date.now() + 60000) { gTok = c.t; gExp = c.exp; gRead = !!c.r } } catch (e) {}
async function gmailToken(force) {
  if (!force && gTok && Date.now() < gExp - 60000 && (!wantRead || gRead)) return gTok;
  const u = auth.currentUser; const p = new GoogleAuthProvider(); GSCOPES.forEach(x => p.addScope(x)); if (wantRead) p.addScope(GREAD);
  p.setCustomParameters({ login_hint: u.email || '' });
  const hasG = u.providerData.some(d => d.providerId === 'google.com');
  const res = hasG ? await reauthenticateWithPopup(u, p) : await linkWithPopup(u, p);
  const cred = GoogleAuthProvider.credentialFromResult(res);
  if (!cred || !cred.accessToken) throw new Error('Gmail did not give permission');
  gTok = cred.accessToken; gExp = Date.now() + 55 * 60 * 1000; gRead = wantRead;
  try { sessionStorage.setItem('tcdG', JSON.stringify({ t: gTok, exp: gExp, r: gRead })) } catch (e) {}
  return gTok;
}
/* The Email tab reads (and sends) through TC Desk's server with your own mailbox, so it works on every device and
   never needs a Google sign-in that runs out after an hour. Falls back to the browser sign-in if the server can't. */
let srvMail = true, srvOffAt = 0; try { sessionStorage.removeItem('tcdSrvMail'); } catch (e) {}
const srvMailOk = () => (srvMail || Date.now() - srvOffAt > 120000) && !window.TCD_WS && !!auth.currentUser && !auth.currentUser.isAnonymous && location.protocol === 'https:';
async function srvMailCall(body) {
  const u = auth.currentUser; const t = await u.getIdToken();
  const r = await fetch('/api/mail', { method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + t }, body: JSON.stringify(body) });
  const j = await r.json().catch(() => ({}));
  // only when the server itself says it can't serve this person (not on the team, or the mail route is missing); tried again after 2 minutes
  if ((r.status === 403 && /not a team/i.test(j.error || '')) || ((r.status === 404 || r.status === 405) && !j.error)) { srvMail = false; srvOffAt = Date.now(); } else if (r.ok) srvMail = true;
  if (!r.ok) { const e = new Error(j.error || ('Server ' + r.status)); e.status = r.status; e.srv = true; throw e; }
  return j;
}
// A person's own Google connection (Settings): 'status', 'start' (returns Google's consent page) or 'off'.
window.tcdGoogle = async act => {
  const u = auth.currentUser; if (!u || u.isAnonymous) throw new Error('Sign in first');
  const r = await fetch('/api/mail', { method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + await u.getIdToken() }, body: JSON.stringify({ g: act }) });
  const j = await r.json().catch(() => ({})); if (!r.ok) throw new Error(j.error || ('Server ' + r.status)); return j;
};
// Reads that happen together (a page of emails, label counts) go to the server in one request of up to 25.
let _bq = [], _bt = null;
function srvBatchGet(path) {
  return new Promise((res, rej) => {
    _bq.push({ path, res, rej });
    if (_bq.length >= 25) { clearTimeout(_bt); _bflush(); } else if (!_bt) _bt = setTimeout(_bflush, 30);
  });
}
async function _bflush() {
  _bt = null; const q = _bq.splice(0, 25); if (!q.length) return; if (_bq.length) _bt = setTimeout(_bflush, 0);
  try { const j = await srvMailCall({ paths: q.map(x => x.path) }); q.forEach((x, i) => x.res((j.out || [])[i] || {})); }
  catch (e) { q.forEach(x => x.rej(e)); }
}
const utf8b64 = str => { const b = new TextEncoder().encode(str); let s = ''; for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode.apply(null, b.subarray(i, i + 0x8000)); return btoa(s) };
const wrap76 = s => s.replace(/.{1,76}/g, m => m + '\r\n');
const hdr = s => /[^\x20-\x7e]/.test(s) ? '=?UTF-8?B?' + utf8b64(s) + '?=' : s;
// split a list of addresses on commas, but not the comma inside a quoted name ("Morgan, Michelle" <m@x.com>)
const splitList = v => { const out = []; let cur = '', q = false, a = false; for (const ch of String(v || '')) { if (ch === '"') q = !q; else if (ch === '<') a = true; else if (ch === '>') a = false; if ((ch === ',' || ch === ';' || ch === '\n') && !q && !a) { if (cur.trim()) out.push(cur.trim()); cur = ''; } else cur += ch; } if (cur.trim()) out.push(cur.trim()); return out; };
const addrHdr = list => splitList(list).map(a => {
  const m = /^(.*)<([^>]+)>$/.exec(a); if (!(m && m[1].trim())) return a;
  // a name with a comma or other special character ("Last, First") must stay in quotes, or Gmail calls the header invalid
  const nm = m[1].trim().replace(/^"|"$/g, '').replace(/\\"/g, '"');
  const shown = /[^\x20-\x7e]/.test(nm) ? hdr(nm) : /[,;:<>@()\[\]".\\]/.test(nm) ? '"' + nm.replace(/(["\\])/g, '\\$1') + '"' : nm;
  return shown + ' <' + m[2].trim() + '>' }).join(', ');
function buildMime({ from, to, cc, bcc, subject, html, text, files, inReplyTo, references }) {
  const imgs = []; let n = 0;
  html = html.replace(/src=(["'])data:(image\/[a-z+.-]+);base64,([^"']+)\1/gi, (all, q, type, data) => { const id = 'img' + (++n) + '.' + Date.now().toString(36) + '@tcdesk'; imgs.push({ id, type, data }); return `src=${q}cid:${id}${q}` });
  const R = 'rel_' + Date.now().toString(36), A = 'alt_' + Math.random().toString(36).slice(2), M = 'mix_' + Math.random().toString(36).slice(2);
  const att = files || [];
  const L = [];
  if (from) L.push('From: ' + addrHdr(from));
  L.push('To: ' + addrHdr(to)); if (cc) L.push('Cc: ' + addrHdr(cc)); if (bcc) L.push('Bcc: ' + addrHdr(bcc));
  L.push('Subject: ' + hdr(subject || ''), 'MIME-Version: 1.0');
  if (inReplyTo) { const mid = String(inReplyTo).replace(/[\r\n]/g, ''); L.push('In-Reply-To: ' + mid, 'References: ' + (references ? String(references).replace(/[\r\n]+/g, ' ') + ' ' : '') + mid); }
  if (att.length) L.push(`Content-Type: multipart/mixed; boundary="${M}"`, '', `--${M}`);
  L.push(`Content-Type: multipart/related; boundary="${R}"`, '', `--${R}`,
    `Content-Type: multipart/alternative; boundary="${A}"`, '', `--${A}`, 'Content-Type: text/plain; charset="UTF-8"', 'Content-Transfer-Encoding: base64', '', wrap76(utf8b64(text || '')),
    `--${A}`, 'Content-Type: text/html; charset="UTF-8"', 'Content-Transfer-Encoding: base64', '', wrap76(utf8b64(html || '')), `--${A}--`);
  imgs.forEach(im => L.push(`--${R}`, `Content-Type: ${im.type}`, 'Content-Transfer-Encoding: base64', `Content-ID: <${im.id}>`, 'Content-Disposition: inline', '', wrap76(im.data.replace(/\s+/g, ''))));
  L.push(`--${R}--`);
  att.forEach(f => { const nm = String(f.name || 'file').replace(/["\r\n]/g, ''); const enc = /[^\x20-\x7e]/.test(nm) ? `filename*=UTF-8''${encodeURIComponent(nm)}` : `filename="${nm}"`;
    L.push(`--${M}`, `Content-Type: ${f.type || 'application/octet-stream'}; name="${hdr(nm)}"`, 'Content-Transfer-Encoding: base64', `Content-Disposition: attachment; ${enc}`, '', wrap76(f.data)) });
  if (att.length) L.push(`--${M}--`);
  L.push('');
  return L.join('\r\n');
}
const b64url = s => utf8b64(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
async function gfetch(url, opt = {}) {
  let tok = await gmailToken(false);
  let r = await fetch(url, Object.assign({}, opt, { headers: Object.assign({ Authorization: 'Bearer ' + tok, 'Content-Type': 'application/json' }, opt.headers || {}) }));
  if (r.status === 401) { gTok = null; sessionStorage.removeItem('tcdG'); const e = new Error('Gmail sign-in expired. Click Send again to reconnect.'); e.code = 'reauth'; throw e }
  if (!r.ok) { let m = ''; try { m = (await r.json()).error.message } catch (e) {} const e = new Error(m || ('Gmail error ' + r.status)); e.code = 'gmail'; e.status = r.status; throw e }
  return r.json();
}
let useSrv = false;
window.tcdMail = {
  useServer(v) { useSrv = !!v },
  get server() { return useSrv },
  connected: () => useSrv || !!(gTok && Date.now() < gExp - 60000),
  connect: () => useSrv ? Promise.resolve('') : gmailToken(true),
  // Reading mail (for each deal's file email). Only asked of the person whose mailbox receives it.
  wantRead() { wantRead = true },
  readReady: () => srvMailOk() || !!(gTok && gRead && Date.now() < gExp - 60000),
  viaServer: () => srvMailOk(),
  // property labels and Gmail filters (server only)
  async lbl(op) { if (!srvMailOk()) throw new Error('Labels and filters are managed from the hosted TC Desk site'); return srvMailCall({ lbl: op }) },
  connectRead() { wantRead = true; return gmailToken(true) },
  async gget(path) {
    if (srvMailOk()) {
      try { const o = await srvBatchGet(path); if (!o.ok) { const e = new Error(o.error || 'Gmail error'); e.code = 'gmail'; e.status = o.status; throw e } return o.data; }
      catch (e) { if (e.code === 'gmail' || !(gTok && gRead && Date.now() < gExp - 60000)) { if (e.srv && !srvMailOk()) e.code = 'reauth'; throw e } }
    }
    if (!(gTok && gRead && Date.now() < gExp - 60000)) { const e = new Error('Mailbox not connected'); e.code = 'reauth'; throw e } return gfetch('https://gmail.googleapis.com/gmail/v1/users/me/' + path) },
  // the finished email as Gmail's "raw" text (for saving a draft through the server)
  // the whole email with its attachments, as Gmail's "raw" text (for Schedule send, sent later by the server)
  async rawFull(m) { const files = []; for (const f of (m.files || [])) { const b = new Uint8Array(await f.arrayBuffer()); let s = ''; for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode.apply(null, b.subarray(i, i + 0x8000)); files.push({ name: f.name, type: f.type, data: btoa(s) }); }
    const mime = buildMime(Object.assign({}, m, { files })); return btoa(unescape(encodeURIComponent(mime))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, ''); },
  rawOf(m) { const mime = buildMime(Object.assign({}, m, { files: [] })); return btoa(unescape(encodeURIComponent(mime))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, ''); },
  async sendAs() { const d = await gfetch('https://gmail.googleapis.com/gmail/v1/users/me/settings/sendAs'); return (d.sendAs || []).filter(x => x.verificationStatus !== 'pending').map(x => ({ email: x.sendAsEmail, name: x.displayName || '', primary: !!x.isPrimary, def: !!x.isDefault })) },
  async send(m) {
    if (m.viaServer && srvMailOk()) {
      const files = []; for (const f of (m.files || [])) { const b = new Uint8Array(await f.arrayBuffer()); let s = ''; for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode.apply(null, b.subarray(i, i + 0x8000)); files.push({ name: f.name, type: f.type, data: btoa(s) }); }
      const mime = buildMime(Object.assign({}, m, { files })); if (mime.length < 24000000) {
        const raw = btoa(unescape(encodeURIComponent(mime))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
        try { return (await srvMailCall({ send: { raw, threadId: m.threadId || '', tx: m.tx || '', tidy: m.tidy !== false } })).sent; } catch (e) { if (!e.srv || srvMailOk()) throw e; }
      }
    }
    await gmailToken(false); // ask for Gmail permission first, while the click still counts
    const files = [];
    for (const f of (m.files || [])) {
      const b = new Uint8Array(await f.arrayBuffer()); let s = ''; for (let i = 0; i < b.length; i += 0x8000) s += String.fromCharCode.apply(null, b.subarray(i, i + 0x8000));
      files.push({ name: f.name, type: f.type, data: btoa(s) });
    }
    const mime = buildMime(Object.assign({}, m, { files }));
    // Small emails go through the plain JSON endpoint (it answers the browser reliably and can keep the reply in its
    // Gmail conversation with threadId). Big ones with attachments still use the upload endpoint.
    if (mime.length < 3500000) {
      const raw = btoa(unescape(encodeURIComponent(mime))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
      const send = body => gfetch('https://gmail.googleapis.com/gmail/v1/users/me/messages/send', { method: 'POST', body: JSON.stringify(body) });
      if (m.threadId) { try { return await send({ raw, threadId: m.threadId }); } catch (e) { if (e.code === 'reauth' || !(e.status === 400 || e.status === 404)) throw e; } }
      return send({ raw });
    }
    return gfetch('https://gmail.googleapis.com/upload/gmail/v1/users/me/messages/send?uploadType=media', { method: 'POST', body: mime, headers: { 'Content-Type': 'message/rfc822' } });
  }
};

/* ---------- contract reading with Gemini (Firebase AI Logic) ---------- */
const GEMINI_MODELS = ['gemini-flash-latest', 'gemini-2.5-flash'];
let aiInst = null;
const blobB64 = b => new Promise((res, rej) => { const fr = new FileReader(); fr.onload = () => res(String(fr.result).split(',')[1]); fr.onerror = rej; fr.readAsDataURL(b) });
const sampleShim = {
  limits: async () => ({ images: true }),
  async json(prompt, opts = {}) {
    if (!aiInst) aiInst = getAI(fbApp, { backend: new GoogleAIBackend() });
    const parts = [{ text: prompt }];
    for (const im of (opts.images || []).slice(0, 16)) {
      if (im instanceof Blob) parts.push({ inlineData: { mimeType: im.type || 'image/jpeg', data: await blobB64(im) } });
      else if (typeof im === 'string' && im.startsWith('data:')) { const m = /^data:([^;]+);base64,(.*)$/.exec(im); if (m) parts.push({ inlineData: { mimeType: m[1], data: m[2] } }) }
    }
    let lastErr = null;
    for (const name of GEMINI_MODELS) {
      try {
        const model = getGenerativeModel(aiInst, { model: name, generationConfig: { responseMimeType: 'application/json', temperature: 0.1 } });
        const r = await model.generateContent(parts);
        let t = r.response.text().trim().replace(/^```(json)?/i, '').replace(/```$/, '').trim();
        return JSON.parse(t);
      } catch (e) {
        lastErr = e; const msg = String(e && (e.message || e));
        if (/App Check/i.test(msg)) { const er = new Error('Firebase is blocking Gemini because App Check is turned on for AI Logic. In Firebase, open Security, then App Check, then the APIs tab, click Firebase AI Logic and choose Unenforce. Then try again.'); er.code = 'setup'; throw er }
        const setup = /genai config not found|genai-config-not-found|API has not been used|disabled|PERMISSION_DENIED|403|api-not-enabled/i.test(msg);
        if (!setup && /not found|404|is not supported|unsupported model/i.test(msg)) continue;
        if (setup) { const er = new Error('Gemini isn\'t turned on for this project yet. In Firebase, open AI Logic and click Get started with the Gemini Developer API.'); er.code = 'setup'; throw er }
        if (/429|quota|RESOURCE_EXHAUSTED/i.test(msg)) {
          // Say which limit it is, so it's clear whether to wait or fix billing.
          let t;
          if (/prepay|credits? (are |is )?depleted|balance/i.test(msg)) t = 'Gemini\'s prepaid credit is used up. Add credit in Google AI Studio (aistudio.google.com), Billing, for the tc-desk project.';
          else if (/free.?tier|FreeTier/i.test(msg)) t = 'Gemini is still on its free tier for this project. Set up billing for tc-desk in Google AI Studio (aistudio.google.com), Billing, then try again.';
          else t = 'Gemini hit a usage limit. Try again in a minute or two.';
          const er = new Error(t + ' (Google said: ' + msg.replace(/\s+/g, ' ').slice(0, 220) + ')'); er.code = 'rate_limited'; throw er
        }
        throw e;
      }
    }
    throw lastErr || new Error('No Gemini model was available');
  }
};

/* ---------- start ---------- */
let started = false;
async function start(user) {
  if (started) return; started = true;
  const email = String(user.email || '').toLowerCase();
  const admin = ADMINS.includes(email);
  shell('<p class="mut">Loading…</p>');
  if (!admin) {
    let ok = false;
    // Ask for all three at once so the portal opens faster (the answers that aren't needed are ignored).
    const pLogin = getDoc(doc(fs, 'logins', email)), pMem = getDoc(doc(fs, 'wsmem', email));
    const pPortal = getDocs(query(collectionGroup(fs, 'portal'), where('email', '==', email)));
    pLogin.catch(() => {}); pMem.catch(() => {}); pPortal.catch(() => {});
    try { ok = (await pLogin).exists() } catch (e) { ok = false }
    if (!ok) {
      // Another TC's workspace? (their own, one they joined, or an invite to answer)
      let mem = null; try { const m0 = await pMem; mem = m0.exists() ? m0.data() : null; } catch (e) { console.warn('wsmem', e); }
      if (mem && (mem.role === 'owner' || mem.role === 'member')) return enterWs(user, email, mem);
      const pre0 = suPending();
      if (!mem && pre0 && pre0.role === 'tc' && pre0.name) {
        localStorage.removeItem('tcdSignup');
        try { return enterWs(user, email, await createWs(email, pre0)); }
        catch (e) { console.error('create ws', e); shell(`<h3>Could not create your TC Desk</h3><p class="mut">${esc(e.code || e.message)}</p><button class="btn" id="so">Sign out</button>`); $('#so').onclick = async () => { await signOut(auth); location.reload() }; return; }
      }
      // Not on a team: show the client portal (only files shared with this email, from any TC's workspace).
      let docs = [];
      const pdocs = sn => sn.docs.map(d => Object.assign({ id: d.id, _base: d.ref.parent.parent ? d.ref.parent.parent.path + '/' : '' }, dec(d.data())));
      try { docs = pdocs(await pPortal); }
      catch (e) { console.warn('portal group', e); try { docs = pdocs(await getDocs(query(collection(fs, 'portal'), where('email', '==', email)))); } catch (e2) { console.warn('portal', e2); } }
      if (mem && mem.role === 'invited') {
        const join = await new Promise(res => {
          shell(`<h3>You're invited</h3><p>You've been added to the team on <b>${esc(mem.name || 'a TC Desk workspace')}</b>. Join to work on their deals with them.</p><button class="btn pri lbtn" id="jY">Join the team</button>${docs.length ? '<button class="btn lbtn" id="jN">Not now, show my files</button>' : ''}<button class="btn" id="so" style="margin-top:10px">Sign out</button>`);
          $('#jY').onclick = () => res(true); const n = $('#jN'); if (n) n.onclick = () => res(false);
          $('#so').onclick = async () => { await signOut(auth); location.reload() };
        });
        if (join) { try { await setDoc(doc(fs, 'wsmem', email), Object.assign({}, mem, { role: 'member', at: Date.now() })); return enterWs(user, email, Object.assign({}, mem, { role: 'member' })); } catch (e) { alert('Could not join: ' + (e.code || e.message)); location.reload(); return; } }
      }
      if (!docs.length) {
        // Signed in, but nothing is shared yet: let them finish a short sign-up so the team knows who they are.
        let su = null; try { const d0 = await getDoc(doc(fs, 'signups', email)); su = d0.exists() ? d0.data() : null; } catch (e) {}
        // Filled in on the Create account screen before confirming the email: save it now.
        const pre = suPending();
        if (!su && pre && pre.name) { const d1 = { email, name: pre.name, role: pre.role || 'other', company: pre.company || '', phone: pre.phone || '', note: pre.note || '', at: Date.now() }; try { await setDoc(doc(fs, 'signups', email), d1); su = d1; } catch (e) { console.warn('signup', e) } }
        localStorage.removeItem('tcdSignup');
        const form = () => shell(`<h3>Welcome to TC Desk</h3>${su ? `<p>Thanks, <b>${esc(su.name || email)}</b>. Your account is set up. Your files will show here as soon as your transaction coordinator shares them with <b>${esc(email)}</b>. This page updates by itself.</p>` : `<p class="mut">You're signed in as <b>${esc(email)}</b>. Nothing is shared with this email yet. Tell us who you are and your transaction coordinator will connect your files.</p>
          <form id="suF" class="psu" style="display:flex;flex-direction:column;gap:8px;margin-top:10px"><input id="suN" placeholder="Full name" required><select id="suR"><option value="agent">I'm an agent</option><option value="client">I'm a buyer or seller</option><option value="lender">I'm a lender</option><option value="escrow">I'm with escrow or title</option><option value="other">Other</option></select><input id="suC" placeholder="Brokerage or company (optional)"><input id="suP" placeholder="Phone (optional)"><input id="suA" placeholder="Property address you're working on (optional)"><button class="btn pri" type="submit">Create my account</button></form>`}<div class="lor"><span>transaction coordinator?</span></div><button class="btn lbtn" id="mkWs">Start my own TC Desk</button><button class="btn" id="so" style="margin-top:10px">Sign out</button>`);
        const wire = () => { $('#so').onclick = async () => { await signOut(auth); location.reload() };
          $('#mkWs').onclick = async () => {
            const nm = (su && su.name) || ($('#suN') && $('#suN').value.trim()) || prompt('Your full name');
            if (!nm) return;
            if (!confirm('This creates a separate, empty TC Desk for a transaction coordinator to run their own deals.\n\nAgents, buyers, sellers and lenders should NOT do this. Your files appear here once your TC shares them with you.\n\nCreate your own TC Desk?')) return;
            $('#mkWs').disabled = true; $('#mkWs').textContent = 'Setting up…';
            try { enterWs(user, email, await createWs(email, { name: nm, company: (su && su.company) || '', phone: (su && su.phone) || '' })); }
            catch (e) { alert('Could not create your TC Desk: ' + (e.code || e.message)); $('#mkWs').disabled = false; $('#mkWs').textContent = 'Start my own TC Desk'; }
          }; const f = $('#suF'); if (f) f.onsubmit = async ev => { ev.preventDefault(); su = { email, name: $('#suN').value.trim().slice(0, 120), role: $('#suR').value, company: $('#suC').value.trim().slice(0, 120), phone: $('#suP').value.trim().slice(0, 40), note: $('#suA').value.trim().slice(0, 200), at: Date.now() }; try { await setDoc(doc(fs, 'signups', email), su) } catch (e) { alert('Could not save. Please try again.'); su = null; return } form(); wire(); }; };
        form(); wire();
        onSnapshot(query(collectionGroup(fs, 'portal'), where('email', '==', email)), sn => { if (!sn.empty) location.reload(); }, () => {});
        return;
      }
      document.title = 'Your transaction';
      $('#app').innerHTML = ''; userChip(email);
      let msgs = [];
      // Files go up in pieces to pchatatt first (up to 50 MB each), then the message is saved with the list of files.
      const b64of = f => new Promise((res, rej) => { const r = new FileReader(); r.onload = () => res(String(r.result).split(',')[1] || ''); r.onerror = () => rej(new Error('read')); r.readAsDataURL(f); });
      const send = async (d, text, files) => { const id = Math.random().toString(36).slice(2) + Date.now().toString(36); const F = (files || []).slice(0, 10);
        const m = { id, txId: d.txId, email, pid: d.id, from: 'client', by: d.name || email, text: String(text || '').slice(0, 3900), at: Date.now() };
        if (F.length) m.atts = F.map(f => ({ name: String(f.name).slice(0, 200), type: f.type || '', size: f.size, n: 0 }));
        msgs = msgs.concat([Object.assign({}, m, F.length ? { up: 1 } : {})]); view && view.update(null, { msgs });
        for (let i = 0; i < F.length; i++) { const data = await b64of(F[i]); const CH = 700000; const n = Math.max(1, Math.ceil(data.length / CH));
          for (let c = 0; c < n; c++) { const pid = `${id}_${i}_${c}`; await setDoc(doc(fs, (d._base || '') + 'pchatatt', pid), { id: pid, email, mid: id, d: data.slice(c * CH, (c + 1) * CH) }); }
          m.atts[i].n = n; }
        await setDoc(doc(fs, (d._base || '') + 'pchat', id), m); };
      const getAtt = async (d, m, i, o) => { const a = (m.atts || [])[i]; if (!a || !a.n) throw new Error('missing'); let data = '';
        for (let c = 0; c < a.n; c++) { const x = await getDoc(doc(fs, (d._base || '') + 'pchatatt', `${m.id}_${i}_${c}`)); if (!x.exists()) throw new Error('file piece ' + c + ' not found'); data += x.data().d || ''; }
        const bin = atob(data); const u8 = new Uint8Array(bin.length); for (let k = 0; k < bin.length; k++) u8[k] = bin.charCodeAt(k);
        const blob = new Blob([u8], { type: a.type || 'application/octet-stream' }); if (o && o.blob) return blob;
        const url = URL.createObjectURL(blob);
        const l = document.createElement('a'); l.href = url; l.download = a.name || 'file'; if (/^image\/|pdf$/.test(a.type || '')) { l.target = '_blank'; l.removeAttribute('download'); } document.body.appendChild(l); l.click(); l.remove(); setTimeout(() => URL.revokeObjectURL(url), 60000); };
      if (!window.tcdPortal) await new Promise(res => { const sc = document.createElement('script'); sc.src = '/portalview.js?v=' + (window.TCD_BUILD || ''); sc.onload = res; sc.onerror = res; document.body.appendChild(sc); });
      const view = window.tcdPortal ? window.tcdPortal($('#app'), docs, email, { msgs, send, getAtt }) : null;
      if (!view) $('#app').textContent = 'Please reload the page.';
      onSnapshot(query(collectionGroup(fs, 'portal'), where('email', '==', email)), sn => { docs = pdocs(sn); view && view.update(docs); }, e => console.warn('portal live', e));
      onSnapshot(query(collectionGroup(fs, 'pchat'), where('email', '==', email)), sn => { msgs = sn.docs.map(d => dec(d.data())); view && view.update(null, { msgs }); }, e => console.warn('pchat live', e));
      try { await setDoc(doc(fs, 'portalseen', email), { email, at: Date.now() }); } catch (e) {}
      // Questions from the TC waiting on this person: a card above their files with a link to answer.
      onSnapshot(query(collection(fs, 'areqpub'), where('email', '==', email)), sn => {
        const L = sn.docs.map(d => dec(d.data())).map(r => ({ r, n: (r.items || []).filter(x => x.st === 'open').length, s: (r.items || []).filter(x => x.st === 'skipped').length })).filter(x => x.n || x.s);
        let box = document.getElementById('preqs'); if (!L.length) { if (box) box.remove(); return; }
        if (!box) { box = document.createElement('div'); box.id = 'preqs'; box.className = 'preqs'; $('#app').parentNode.insertBefore(box, $('#app')); }
        box.innerHTML = `<div class="pcard preqcard"><h3>❓ Questions from your TC</h3>${L.map(x => `<div class="row between" style="gap:10px;margin-top:8px;flex-wrap:wrap"><div>${x.n ? `<b>${x.n} question${x.n === 1 ? '' : 's'}</b> waiting` : ''}${x.s ? `${x.n ? ' · ' : ''}${x.s} skipped for later` : ''}<div class="mut small">${esc([...new Set((x.r.items || []).map(i => i.addr))].join(', '))}</div></div><a class="btn pri sm" href="/?r=${encodeURIComponent(x.r.tok)}">Answer</a></div>`).join('')}</div>`;
      }, e => console.warn('requests', e));
      return;
    }
  } else syncLogins();
  boot(user, email, admin);
}

/* ---------- other TCs' workspaces ---------- */
const rid = () => Math.random().toString(36).slice(2, 10) + Date.now().toString(36);
async function createWs(email, pre) {
  const id = 'w' + rid();
  const nm = String(pre.name || '').trim().slice(0, 120);
  const name = (String(pre.company || '').trim() || (nm + "'s TC Desk")).slice(0, 120);
  const b = writeBatch(fs);
  b.set(doc(fs, 'ws', id), { owner: email, name, at: Date.now() });
  b.set(doc(fs, 'wsmem', email), { ws: id, role: 'owner', name, at: Date.now() });
  await b.commit();
  const mid = rid();
  const b2 = writeBatch(fs);
  b2.set(doc(fs, `ws/${id}/members`, mid), { id: mid, name: nm, email, createdAt: Date.now() });
  b2.set(doc(fs, `ws/${id}/settings`, 'mytc'), { id: 'mytc', name: nm, email, phone: String(pre.phone || '').slice(0, 40) });
  await b2.commit();
  return { ws: id, role: 'owner', name };
}
// Close a workspace (its owner) or remove one (Derrick). Members are let go first, then the workspace record.
window.tcdWs = {
  async list() { const s = await getDocs(collection(fs, 'ws')); return s.docs.map(d => Object.assign({ id: d.id }, d.data())).sort((a, b) => (b.at || 0) - (a.at || 0)); },
  async remove(id) {
    const m = await getDocs(query(collection(fs, 'wsmem'), where('ws', '==', id)));
    for (const d of m.docs) await deleteDoc(d.ref);
    await deleteDoc(doc(fs, 'ws', id));
  },
  async close() {
    const w = window.TCD_WS; const me = (window.TCD_HOSTED || {}).email; if (!w || !w.isOwner || !me) return;
    const m = await getDocs(query(collection(fs, 'wsmem'), where('ws', '==', w.id)));
    for (const d of m.docs) if (d.id !== me) await deleteDoc(d.ref);
    await deleteDoc(doc(fs, 'ws', w.id)); await deleteDoc(doc(fs, 'wsmem', me));
    location.reload();
  }
};
// The owner's Team list decides who may sign in to the workspace: new emails get an invite they accept.
function syncWsMembers(id, wsName, owner) {
  onSnapshot(collection(fs, `ws/${id}/members`), async s => {
    const want = new Set(); s.docs.forEach(d => { const m = dec(d.data()); const e = String(m.email || '').trim().toLowerCase(); if (e && e !== owner) want.add(e) });
    try {
      const have = await getDocs(query(collection(fs, 'wsmem'), where('ws', '==', id)));
      const had = new Set(have.docs.map(d => d.id));
      for (const d of have.docs) if (d.id !== owner && !want.has(d.id)) { try { await deleteDoc(d.ref) } catch (e) { console.warn('wsmem del', e) } }
      for (const e of want) if (!had.has(e)) { try { await setDoc(doc(fs, 'wsmem', e), { ws: id, role: 'invited', name: wsName, at: Date.now() }) } catch (er) { console.warn('wsmem add (already on another team?)', e, er) } }
    } catch (e) { console.error('ws members', e); }
  });
}
async function enterWs(user, email, mem) {
  WSP = `ws/${mem.ws}/`;
  let w = {}; try { const d = await getDoc(doc(fs, 'ws', mem.ws)); w = d.exists() ? d.data() : {}; } catch (e) {}
  const isOwner = mem.role === 'owner';
  window.TCD_WS = { id: mem.ws, name: w.name || mem.name || 'TC Desk', owner: w.owner || '', isOwner };
  if (isOwner) syncWsMembers(mem.ws, window.TCD_WS.name, email);
  boot(user, email, false);
}

function boot(user, email, admin) {
  window.TCD_HOSTED = { email, admin, ws: !!window.TCD_WS };
  window.claude = { use: async n => n === 'db' ? dbShim : n === 'downloads' ? downloadsShim : n === 'user' ? { id: async () => user.uid } : n === 'sample' ? sampleShim : null };
  window.TCD_AI = 'Gemini';
  userChip(email);
  // first run: offer to restore when the database is empty
  if (admin) getDocs(query(collection(fs, 'transactions'), limit(1))).then(s => {
    if (s.empty) setTimeout(() => { if (confirm('Your hosted TC Desk is empty. Restore from a TC Desk backup file now?')) window.tcdRestore() }, 1500);
  }).catch(() => {});
  const sc = document.createElement('script'); sc.src = '/app.js?v=' + (window.TCD_BUILD || ''); document.body.appendChild(sc);
}

/* ---------- answer page for agent requests: /?r=<token>, no sign-in needed (a temporary guest is used) ---------- */
const RQTYPE = { text: 'Short answer', long: 'Long answer', yesno: 'Yes / No', choice: 'Pick one', multi: 'Pick any', date: 'Date', file: 'Document upload' };
async function answerPage(tok) {
  document.title = 'Questions from your TC';
  const shellQ = h => { $('#app').innerHTML = `<div class="rqpage"><div class="brand big"><img src="/favicon.svg" width="26" height="26" alt="">TC Desk</div>${h}</div>`; };
  shellQ('<p class="mut">Loading your questions…</p>');
  try { await auth.authStateReady(); } catch (e) {}
  try { if (!auth.currentUser) await signInAnonymously(auth); } catch (e) { shellQ('<p>We couldn\'t open this page. Please try again in a minute.</p>'); return; }
  let P = null, edit = {}, sent = false, busy = false;
  const iso = d => d.toISOString().slice(0, 10);
  const plus = n => { const d = new Date(); d.setDate(d.getDate() + n); return iso(d); };
  const fmtD = d => { const x = new Date(String(d).slice(0, 10) + 'T12:00:00'); return isNaN(x) ? String(d || '') : x.toLocaleDateString([], { weekday: 'short', month: 'short', day: 'numeric' }); };
  const input = it => {
    const nm = 'a_' + it.id, cur = it.ans;
    if (it.type === 'long') return `<textarea name="${nm}" rows="3">${esc(cur || '')}</textarea>`;
    if (it.type === 'yesno') return `<div class="rqopts">${['Yes', 'No'].map(o => `<label><input type="radio" name="${nm}" value="${o}" ${cur === o ? 'checked' : ''}> ${o}</label>`).join('')}</div>`;
    if (it.type === 'choice') return `<div class="rqopts">${(it.opts || []).map(o => `<label><input type="radio" name="${nm}" value="${esc(o)}" ${cur === o ? 'checked' : ''}> ${esc(o)}</label>`).join('')}</div>`;
    if (it.type === 'multi') return `<div class="rqopts">${(it.opts || []).map(o => `<label><input type="checkbox" name="${nm}" value="${esc(o)}" ${(Array.isArray(cur) ? cur : []).includes(o) ? 'checked' : ''}> ${esc(o)}</label>`).join('')}</div>`;
    if (it.type === 'date') return `<input type="date" name="${nm}" value="${esc(cur || '')}">`;
    if (it.type === 'file') return `<input type="file" name="${nm}" multiple accept="image/*,application/pdf,.doc,.docx">`;
    return `<input name="${nm}" value="${esc(cur || '')}">`;
  };
  const card = it => {
    const open = it.st === 'open' || edit[it.id];
    const head = `<div class="rqq2"><b>${esc(it.q)}</b>${it.help ? `<div class="mut small">${esc(it.help)}</div>` : ''}</div>`;
    if (!open) {
      if (it.st === 'answered') return `<div class="rqitem done">${head}<div class="rqgot">✓ ${it.type === 'file' ? esc((it.files || []).map(f => f.name).join(', ') || 'Sent') : esc(Array.isArray(it.ans) ? it.ans.join(', ') : String(it.ans || ''))}${it.note ? `<div class="mut small">${esc(it.note)}</div>` : ''}</div><button type="button" class="linkbtn" data-ed="${it.id}">${it.type === 'file' ? 'Add more' : 'Change answer'}</button></div>`;
      if (it.st === 'skipped') return `<div class="rqitem skip">${head}<div class="mut">Skipped. We'll ask again ${esc(fmtD(it.skipUntil))}.</div><button type="button" class="linkbtn" data-ed="${it.id}">Answer now</button></div>`;
      return '';
    }
    return `<div class="rqitem" data-it="${it.id}">${head}${input(it)}${it.cbox ? `<textarea name="n_${it.id}" rows="2" placeholder="Anything to add? (optional)" style="margin-top:6px">${esc(typeof it.note === 'string' ? it.note : '')}</textarea>` : ''}
      <div class="rqskip"><label><input type="checkbox" name="s_${it.id}"> Skip for now</label><select name="w_${it.id}"><option value="${plus(1)}">Ask me tomorrow</option><option value="${plus(3)}">Ask me in 3 days</option><option value="${plus(7)}" selected>Ask me next week</option><option value="${plus(14)}">Ask me in 2 weeks</option><option value="pick">Pick a date…</option></select><input type="date" name="d_${it.id}" min="${plus(1)}" style="display:none"></div></div>`;
  };
  const draw = () => {
    if (!P) { shellQ('<h2>This link isn\'t active</h2><p class="mut">It may have been replaced by a newer email. Reach out to your transaction coordinator if you still have questions.</p>'); return; }
    const groups = {}; (P.items || []).forEach(it => { (groups[it.addr || 'Your file'] = groups[it.addr || 'Your file'] || []).push(it); });
    const nOpen = (P.items || []).filter(it => it.st === 'open' || edit[it.id]).length;
    shellQ(`<h2 style="margin:6px 0 2px">Questions from ${esc(P.from || 'your TC')}</h2><p class="mut" style="margin:0 0 14px">For ${esc(P.name || P.email)}. Answer what you can and skip the rest; we'll ask again on the day you pick.</p>
      ${sent ? '<div class="rqthanks">Thanks! Your answers were sent.</div>' : ''}
      <form id="rqForm">${Object.keys(groups).map(a => `<div class="rqfile2"><div class="rqaddr2">🏠 ${esc(a)}</div>${groups[a].map(card).join('')}</div>`).join('')}
      ${nOpen ? `<button class="btn pri lbtn" type="submit" id="rqGo">Send answers</button>` : '<p class="mut" style="text-align:center">All caught up. Nothing waiting on you.</p>'}</form>`);
    const f = $('#rqForm'); if (!f) return;
    f.querySelectorAll('[data-ed]').forEach(b => b.onclick = () => { edit[b.dataset.ed] = 1; draw(); });
    f.querySelectorAll('select[name^="w_"]').forEach(s => s.onchange = () => { const d = f.querySelector(`[name="d_${s.name.slice(2)}"]`); d.style.display = s.value === 'pick' ? '' : 'none'; const c = f.querySelector(`[name="s_${s.name.slice(2)}"]`); if (c) c.checked = true; });
    f.onsubmit = async ev => { ev.preventDefault(); if (busy) return; busy = true; const go = $('#rqGo'); if (go) { go.disabled = true; go.textContent = 'Sending…'; }
      try {
        const out = [];
        for (const it of P.items) {
          if (!(it.st === 'open' || edit[it.id])) continue;
          const skip = f.querySelector(`[name="s_${it.id}"]`); const w = f.querySelector(`[name="w_${it.id}"]`); const dd = f.querySelector(`[name="d_${it.id}"]`);
          const nt = f.querySelector(`[name="n_${it.id}"]`); const note = nt ? nt.value.trim() : '';
          let ans = null, files = [];
          if (it.type === 'multi') ans = [...f.querySelectorAll(`[name="a_${it.id}"]:checked`)].map(x => x.value);
          else if (['yesno', 'choice'].includes(it.type)) { const x = f.querySelector(`[name="a_${it.id}"]:checked`); ans = x ? x.value : ''; }
          else if (it.type === 'file') {
            const inp = f.querySelector(`[name="a_${it.id}"]`);
            for (const fl of [...(inp && inp.files || [])].slice(0, 10)) {
              if (fl.size > 20 * 1048576) { alert(fl.name + ' is over 20 MB. Please email it instead.'); continue; }
              if (go) go.textContent = 'Uploading ' + fl.name + '…';
              const b64 = await new Promise(r => { const fr = new FileReader(); fr.onload = () => r(String(fr.result).replace(/^data:[^,]*,/, '')); fr.readAsDataURL(fl); });
              const key = tok + '_' + Math.random().toString(36).slice(2, 10); const n = Math.max(1, Math.ceil(b64.length / 700000));
              for (let c = 0; c < n; c++) await setDoc(doc(fs, 'reqatt', key + '_' + c), { tok, id: key + '_' + c, d: b64.slice(c * 700000, (c + 1) * 700000) });
              files.push({ key, name: fl.name, type: fl.type || '', size: fl.size, n });
            }
          } else { const x = f.querySelector(`[name="a_${it.id}"]`); ans = x ? x.value.trim() : ''; }
          const has = Array.isArray(ans) ? ans.length : it.type === 'file' ? files.length : !!ans;
          if (skip && skip.checked && !has) { let until = w ? w.value : plus(7); if (until === 'pick') until = (dd && dd.value) || plus(7); out.push({ id: it.id, st: 'skipped', skipUntil: until }); }
          else if (has || note) out.push({ id: it.id, st: 'answered', ans: ans == null ? '' : ans, note, files });
        }
        if (!out.length) { alert('Answer at least one question, or tick "Skip for now".'); busy = false; if (go) { go.disabled = false; go.textContent = 'Send answers'; } return; }
        await setDoc(doc(fs, 'areqans', rid()), { tok, items: out, at: Date.now(), uid: auth.currentUser ? auth.currentUser.uid : '' });
        // Show the result right away; the server confirms in a few seconds.
        out.forEach(o => { const it = P.items.find(x => x.id === o.id); if (!it) return; Object.assign(it, o.st === 'skipped' ? { st: 'skipped', skipUntil: o.skipUntil } : { st: 'answered', ans: o.ans, note: o.note, files: (it.files || []).concat(o.files.map(x => ({ name: x.name }))) }); delete edit[o.id]; });
        sent = true; busy = false; draw(); window.scrollTo(0, 0);
      } catch (e) { busy = false; alert('Could not send: ' + (e.code || e.message)); if (go) { go.disabled = false; go.textContent = 'Send answers'; } }
    };
  };
  onSnapshot(doc(fs, 'areqpub', tok), s => { const fresh = s.exists() ? dec(s.data()) : null; const typing = document.activeElement && /INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName) && document.activeElement.closest('#rqForm'); P = fresh; if (!typing && !busy) draw(); }, () => { P = null; draw(); });
}
const RQ_TOK = new URLSearchParams(location.search).get('r');
if (RQ_TOK && /^[a-z0-9]{12,40}$/.test(RQ_TOK)) answerPage(RQ_TOK);
else finishEmailLink().finally(() => {
  onAuthStateChanged(auth, u => { if (u && u.isAnonymous) { if (!linkBusy) signOut(auth).catch(() => {}); return; } if (u) start(u); else if (!started && !linkBusy) loginScreen(); });
});


/* ---------- push notifications (Firebase Cloud Messaging) ---------- */
let msgInst = null, pushOK = false;
// A short two-note chime for notifications that arrive while TC Desk is open and in front
// (the Mac only plays its own sound for pop-ups). Turned off per device under Server & notifications.
window.tcdChime = () => { try { if (localStorage.getItem('tcdPushSound') === '0') return; const A = new (window.AudioContext || window.webkitAudioContext)(); const t0 = A.currentTime;
  [[880, 0], [1320, 0.13]].forEach(([f, d]) => { const o = A.createOscillator(), g = A.createGain(); o.type = 'sine'; o.frequency.value = f; g.gain.setValueAtTime(0.0001, t0 + d); g.gain.exponentialRampToValueAtTime(0.22, t0 + d + 0.02); g.gain.exponentialRampToValueAtTime(0.0001, t0 + d + 0.32); o.connect(g); g.connect(A.destination); o.start(t0 + d); o.stop(t0 + d + 0.34); });
  setTimeout(() => A.close(), 800); } catch (e) {} };
const tcdChime = () => window.tcdChime();
msgSupported().then(ok => { pushOK = ok && 'Notification' in window && 'serviceWorker' in navigator; if (pushOK) { try { msgInst = getMessaging(fbApp); onMessage(msgInst, p => { const n = (p && p.notification) || {};
        // With TC Desk open but in a background tab or another window, show a real notification; the in-app toast alone goes unseen.
        if (document.visibilityState !== 'visible' || (p && p.data && p.data.test === '1')) { const link = (p && p.fcmOptions && p.fcmOptions.link) || '/'; navigator.serviceWorker.getRegistration('/firebase-messaging-sw.js').then(reg => reg && reg.showNotification(n.title || 'TC Desk', { body: n.body || '', icon: n.icon || '/icon-192.png', tag: n.tag, data: { link } })).catch(() => {}); return; }
        tcdChime();
        const t = window.toast || (x => console.log(x)); try { t((n.title ? n.title + ': ' : '') + (n.body || 'New email')) } catch (e) {} }) } catch (e) { pushOK = false } } }).catch(() => {});
const tokHash = t => { let h = 0; for (let i = 0; i < t.length; i++) h = (h * 31 + t.charCodeAt(i)) | 0; return 'p' + (h >>> 0).toString(36) + t.length.toString(36) };
window.tcdPush = {
  get supported() { return pushOK },
  status() { if (!pushOK) return 'off'; if (Notification.permission === 'denied') return 'blocked'; return (Notification.permission === 'granted' && localStorage.getItem('tcdPushTok')) ? 'on' : 'off' },
  async enable(name) {
    if (!pushOK) throw new Error("This browser can't show notifications");
    const perm = await Notification.requestPermission(); if (perm !== 'granted') throw new Error('Notifications were not allowed');
    const reg = await navigator.serviceWorker.register('/firebase-messaging-sw.js');
    const token = await getToken(msgInst, { serviceWorkerRegistration: reg }); if (!token) throw new Error('Could not get a notification token');
    const u = auth.currentUser;
    await setDoc(doc(fs, 'push', tokHash(token)), { token, email: (u && u.email || '').toLowerCase(), name: name || '', on: true, at: Date.now(), seen: Date.now(), ua: navigator.userAgent.slice(0, 160), types: this.types() });
    localStorage.setItem('tcdPushTok', token); return true;
  },
  // Which kinds of notifications this device gets (anything not set to false is on).
  types() { try { return JSON.parse(localStorage.getItem('tcdPushTypes') || '{}') } catch (e) { return {} } },
  async setTypes(t, name) {
    localStorage.setItem('tcdPushTypes', JSON.stringify(t || {}));
    const tok = localStorage.getItem('tcdPushTok'); if (!tok) return;
    const u = auth.currentUser;
    await setDoc(doc(fs, 'push', tokHash(tok)), { token: tok, email: (u && u.email || '').toLowerCase(), name: name || '', on: true, at: Date.now(), types: t || {} }, { merge: true });
  },
  async disable() { const t = localStorage.getItem('tcdPushTok'); localStorage.removeItem('tcdPushTok'); if (t) { try { await deleteDoc(doc(fs, 'push', tokHash(t))) } catch (e) {} try { await deleteToken(msgInst) } catch (e) {} } },
  token() { return localStorage.getItem('tcdPushTok') || '' },
  // Each time the app opens: browsers sometimes swap the notification token, and the server drops dead ones.
  // Get the current token and make sure the server has it, so this device keeps getting notifications.
  async refresh(name) {
    if (!pushOK || Notification.permission !== 'granted') return '';
    const old = localStorage.getItem('tcdPushTok'); if (!old) return '';
    const u = auth.currentUser; if (!u) return '';
    const reg = await navigator.serviceWorker.register('/firebase-messaging-sw.js');
    const token = await getToken(msgInst, { serviceWorkerRegistration: reg }); if (!token) return '';
    if (token !== old) { try { await deleteDoc(doc(fs, 'push', tokHash(old))) } catch (e) {} localStorage.setItem('tcdPushTok', token); }
    const d = { token, email: (u.email || '').toLowerCase(), on: true, seen: Date.now(), ua: navigator.userAgent.slice(0, 160), types: this.types() };
    if (name) d.name = name;
    await setDoc(doc(fs, 'push', tokHash(token)), d, { merge: true });
    return token !== old ? 'new' : 'same';
  },
  async test() { const reg = await navigator.serviceWorker.getRegistration('/firebase-messaging-sw.js') || await navigator.serviceWorker.register('/firebase-messaging-sw.js'); await reg.showNotification('TC Desk', { body: 'Notifications are working on this computer.', icon: '/icon-192.png' }) }
};

/* ---------- AI reading with the team's own key. The key stays on the server; this only sends what is to be read.
   Same shape the contract reader already uses on claude.ai (limits, json), so the app treats both alike.
   Called at the function's own address: a reading can take longer than the 60 seconds a hosting rewrite allows. ---------- */
const AI_URL = 'https://us-west2-' + fbApp.options.projectId + '.cloudfunctions.net/aiApi';
const aiCall = async body => {
  const u = auth.currentUser; if (!u) throw new Error('Sign in first');
  const r = await fetch(AI_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + await u.getIdToken(), 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  let j = {}; try { j = await r.json() } catch (e) {}
  if (!r.ok) { const er = new Error(j.error || ('AI reading failed (' + r.status + ')')); er.code = j.code || ''; throw er }
  return j;
};
/* DocuSign pass-through: the person's own DocuSign account, reached through the server (which keeps the connection) */
const DS_URL = 'https://us-west2-' + fbApp.options.projectId + '.cloudfunctions.net/dsApi';
window.tcdDS = async body => {
  const u = auth.currentUser; if (!u) throw new Error('Sign in first');
  const r = await fetch(DS_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + await u.getIdToken(), 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  let j = {}; try { j = await r.json() } catch (e) {}
  if (!r.ok) { const er = new Error(j.error || ('DocuSign request failed (' + r.status + ')')); er.code = j.code || ''; throw er }
  return j;
};
// one PDF for a draft envelope, sent as plain bytes so a file up to DocuSign's 25 MB limit fits in one request
window.tcdDSFile = async (q, blob) => {
  const u = auth.currentUser; if (!u) throw new Error('Sign in first');
  const r = await fetch(DS_URL + '?' + new URLSearchParams({ op: 'file', envelopeId: String(q.envelopeId || ''), documentId: String(q.documentId || ''), name: String(q.name || 'Document.pdf').slice(0, 100) }).toString(), { method: 'POST', headers: { Authorization: 'Bearer ' + await u.getIdToken(), 'Content-Type': 'application/pdf' }, body: blob });
  let j = {}; try { j = await r.json() } catch (e) {}
  if (!r.ok) { const er = new Error(j.error || (r.status === 413 ? 'That file is too large to send' : 'DocuSign request failed (' + r.status + ')')); er.code = j.code || ''; throw er }
  return j;
};
const aiB64 = bl => new Promise((ok, no) => { const fr = new FileReader(); fr.onload = () => ok(String(fr.result).replace(/^data:[^,]*,/, '')); fr.onerror = no; fr.readAsDataURL(bl) });
let aiSt = { at: 0, v: null };
const aiBody = async (prompt, opts, json) => {
  const images = []; for (const im of ((opts && opts.images) || []).slice(0, 20)) { if (im instanceof Blob) images.push({ media_type: im.type || 'image/jpeg', data: await aiB64(im) }) }
  const pdfs = []; for (const f of ((opts && opts.pdfs) || []).slice(0, 4)) { if (f instanceof Blob) pdfs.push({ data: await aiB64(f) }) }
  const b = { prompt: String(prompt || ''), images, pdfs }; if (json) b.json = 1; if (opts && opts.max) b.max = opts.max; if (opts && opts.system) b.system = opts.system; return b;
};
window.tcdAI = {
  async status(force) { if (!force && aiSt.v && Date.now() - aiSt.at < 60000) return aiSt.v; const v = await aiCall({ status: 1 }); aiSt = { at: Date.now(), v }; return v },
  async limits() { return { images: true, pdfs: true } },
  async json(prompt, opts) { const j = await aiCall(await aiBody(prompt, opts, true)); aiSt.at = 0; return j.json },
  async text(prompt, opts) { const j = await aiCall(await aiBody(prompt, opts, false)); aiSt.at = 0; return j.text || '' }
};
