// Shows TC Desk notifications when the app is closed.
import { initializeApp } from 'firebase/app';
import { getMessaging, onBackgroundMessage } from 'firebase/messaging/sw';
const app = initializeApp({
  apiKey: 'AIzaSyBj-SgpUHdzVjZQPDeTj-PxFdYgH6tvROo', authDomain: 'tc-desk.firebaseapp.com', projectId: 'tc-desk',
  storageBucket: 'tc-desk.firebasestorage.app', messagingSenderId: '836507322815', appId: '1:836507322815:web:8fd4240539c259ffe0390a'
});
const messaging = getMessaging(app);
onBackgroundMessage(messaging, () => { /* the notification in the message is shown automatically */ });
self.addEventListener('notificationclick', e => {
  const d = (e.notification && e.notification.data) || {};
  // Notifications the open app shows itself carry data.link; Firebase handles its own links.
  if (d.FCM_MSG && d.FCM_MSG.fcmOptions && d.FCM_MSG.fcmOptions.link && d.FCM_MSG.fcmOptions.link !== '/') return;
  const link = d.link || '/';
  e.notification.close();
  e.waitUntil(clients.matchAll({ type: 'window', includeUncontrolled: true }).then(L => {
    const w = L.find(c => c.url.startsWith(self.location.origin));
    if (w) { return w.focus().then(() => { try { return w.navigate(link) } catch (er) {} }).catch(() => clients.openWindow(link)); }
    return clients.openWindow(link);
  }));
});
