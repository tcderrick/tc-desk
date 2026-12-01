// Shows TC Desk notifications when the app is closed, and opens the right page when one is clicked.
import { initializeApp } from 'firebase/app';
import { getMessaging, onBackgroundMessage } from 'firebase/messaging/sw';

// Registered before Firebase's own click handler so this one decides where a click goes:
// an open TC Desk window is brought forward and moved to the page the notification is about;
// with none open, a new one opens on that page.
self.addEventListener('notificationclick', e => {
  const d = (e.notification && e.notification.data) || {};
  const F = d.FCM_MSG || {};
  const link = (F.fcmOptions && F.fcmOptions.link) || (F.notification && F.notification.click_action) || (F.data && F.data.link) || d.link || '/';
  e.stopImmediatePropagation();
  e.notification.close();
  e.waitUntil((async () => {
    const url = new URL(link, self.location.origin).href;
    const L = await clients.matchAll({ type: 'window', includeUncontrolled: true });
    const w = L.find(c => c.url.startsWith(self.location.origin));
    if (w) {
      try { w.postMessage({ type: 'tcd-nav', url }); } catch (er) {}
      try { await w.focus(); return; } catch (er) {}
    }
    await clients.openWindow(url);
  })());
});

const app = initializeApp({
  apiKey: 'AIzaSyBj-SgpUHdzVjZQPDeTj-PxFdYgH6tvROo', authDomain: 'tc-desk.firebaseapp.com', projectId: 'tc-desk',
  storageBucket: 'tc-desk.firebasestorage.app', messagingSenderId: '836507322815', appId: '1:836507322815:web:8fd4240539c259ffe0390a'
});
const messaging = getMessaging(app);
onBackgroundMessage(messaging, () => { /* the notification in the message is shown automatically */ });
