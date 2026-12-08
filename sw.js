/* SAMGO BTP Manager — service worker (hors ligne) */
const C='samgo-btp-v5';
const FILES=['./','index.html','local.js','fonts.css','manifest.json','lib/xlsx.full.min.js','lib/html2canvas.min.js','lib/jspdf.umd.min.js','icons/icon-192.png','icons/icon-512.png','icons/maskable-512.png','icons/apple-touch-icon.png','icons/samgo-logo.png'];
self.addEventListener('install',e=>{e.waitUntil(caches.open(C).then(async c=>{await c.addAll(FILES);const r=await fetch('fonts.css');const t=await r.text();const fs=[...t.matchAll(/url\((fonts\/[^)]+)\)/g)].map(m=>m[1]);await c.addAll(fs)}).then(()=>self.skipWaiting()))});
self.addEventListener('activate',e=>{e.waitUntil(caches.keys().then(ks=>Promise.all(ks.filter(k=>k!==C).map(k=>caches.delete(k)))).then(()=>self.clients.claim()))});
function blob(id){return new Promise((ok,ko)=>{const r=indexedDB.open('samgo-btp',1);r.onupgradeneeded=()=>{const d=r.result;if(!d.objectStoreNames.contains('docs'))d.createObjectStore('docs');if(!d.objectStoreNames.contains('blobs'))d.createObjectStore('blobs')};r.onsuccess=()=>{const g=r.result.transaction('blobs').objectStore('blobs').get(id);g.onsuccess=()=>ok(g.result);g.onerror=()=>ko(g.error)};r.onerror=()=>ko(r.error)})}
self.addEventListener('fetch',e=>{const u=new URL(e.request.url);if(e.request.method!=='GET'||u.origin!==location.origin)return;
  const i=u.pathname.indexOf('/_blob/');
  if(i>=0){const id=decodeURIComponent(u.pathname.slice(i+7));e.respondWith(blob(id).then(r=>r?new Response(r.blob,{headers:{'Content-Type':r.type||'application/octet-stream','Content-Disposition':'inline; filename="'+encodeURIComponent(r.name||id)+'"'}}):new Response('Fichier introuvable',{status:404})));return}
  e.respondWith(caches.match(e.request,{ignoreSearch:true}).then(hit=>{const net=fetch(e.request).then(r=>{if(r&&r.ok){const cp=r.clone();caches.open(C).then(c=>c.put(e.request,cp))}return r});return hit?(net.catch(()=>{}),hit):net.catch(()=>caches.match('index.html'))}))});
