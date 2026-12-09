/* SAMGO — mode hors ligne : base de données locale (IndexedDB) sur cet appareil */
(()=>{
const DBN=window.SAMGO_DB||'samgo-btp',V=1;let idb=null;const store=new Map();const subs=new Set();
const clone=x=>x===undefined?undefined:JSON.parse(JSON.stringify(x));
function open(){return new Promise((ok,ko)=>{const r=indexedDB.open(DBN,V);r.onupgradeneeded=()=>{const d=r.result;if(!d.objectStoreNames.contains('docs'))d.createObjectStore('docs');if(!d.objectStoreNames.contains('blobs'))d.createObjectStore('blobs')};r.onsuccess=()=>ok(r.result);r.onerror=()=>ko(r.error)})}
function tx(st,mode,fn){return new Promise((ok,ko)=>{const t=idb.transaction(st,mode);const s=t.objectStore(st);const res=fn(s);t.oncomplete=()=>ok(res&&res.result!==undefined?res.result:res);t.onerror=()=>ko(t.error);t.onabort=()=>ko(t.error)})}
const ready=(async()=>{idb=await open();await new Promise((ok,ko)=>{const t=idb.transaction('docs','readonly');const s=t.objectStore('docs');const rq=s.openCursor();rq.onsuccess=()=>{const c=rq.result;if(c){store.set(c.key,c.value);c.continue()}else ok()};rq.onerror=()=>ko(rq.error)});
  try{if(navigator.storage&&navigator.storage.persist)navigator.storage.persist()}catch(e){}})();
let pend=null;const notify=()=>{if(pend)return;pend=setTimeout(()=>{pend=null;for(const f of [...subs])try{f()}catch(e){console.error(e)}},0)};
/* chaque écriture est horodatée (_mt) et chaque suppression laisse une trace (_suppr/…) : utile pour fusionner les envois entre appareils */
const stamp=v=>(v&&typeof v==='object'&&!Array.isArray(v))?{...v,_mt:new Date().toISOString()}:v;
const putRaw=(p,v)=>{store.set(p,v);notify();return tx('docs','readwrite',s=>s.put(v,p))};
const put=(p,v)=>{const w=stamp(v);const tb='_suppr/'+p.replace(/\//g,'|');if(store.has(tb)){store.delete(tb);tx('docs','readwrite',s=>s.delete(tb)).catch(()=>{})}return putRaw(p,w)};
const del=p=>{store.delete(p);notify();const tb=p.startsWith('_suppr/')?null:'_suppr/'+p.replace(/\//g,'|'),rec={p,at:new Date().toISOString()};if(tb)store.set(tb,rec);
  return tx('docs','readwrite',s=>{s.delete(p);if(tb)s.put(rec,tb)})};
const rid=()=>Date.now().toString(36)+Math.random().toString(36).slice(2,10);
const meta={fromCache:false,hasPendingWrites:false};
const snapDoc=p=>{const v=store.get(p);return {id:p.split('/').pop(),ref:docRef(p),exists:v!==undefined,data:()=>clone(v),metadata:meta}};
const parent=k=>k.slice(0,k.lastIndexOf('/'));
function coll(path,q={}){
  const list=()=>{let d=[];for(const k of store.keys())if(parent(k)===path)d.push(snapDoc(k));
    for(const w of q.w||[]){d=d.filter(x=>{const v=(x.data()||{})[w[0]];switch(w[1]){case '==':return v===w[2];case '!=':return v!==w[2];case '<':return v<w[2];case '<=':return v<=w[2];case '>':return v>w[2];case '>=':return v>=w[2];case 'in':return (w[2]||[]).includes(v);case 'array-contains':return Array.isArray(v)&&v.includes(w[2]);default:return true}})}
    if(q.o){const k=q.o,s=q.dir==='desc'?-1:1;d.sort((a,b)=>{const x=(a.data()||{})[k],y=(b.data()||{})[k];return (x>y?1:x<y?-1:0)*s})}
    if(q.l)d=d.slice(0,q.l);return d};
  const qs=()=>{const d=list();return {docs:d,size:d.length,empty:!d.length,forEach:f=>d.forEach(f),docChanges:()=>[],metadata:meta}};
  return {id:path.split('/').pop(),path,
    doc:id=>docRef(path+'/'+(id||rid())),
    add:async data=>{const r=docRef(path+'/'+rid());await r.set(data);return r},
    where:(f,op,v)=>coll(path,{...q,w:[...(q.w||[]),[f,op,v]]}),
    orderBy:(o,dir)=>coll(path,{...q,o,dir}),limit:l=>coll(path,{...q,l}),
    get:async()=>{await ready;return qs()},
    onSnapshot:(n,e)=>{let on=true;const f=()=>{if(on)n(qs())};subs.add(f);ready.then(f,er=>e&&e(er));return()=>{on=false;subs.delete(f)}}}}
function docRef(p){return {id:p.split('/').pop(),path:p,
  get:async()=>{await ready;return snapDoc(p)},
  set:async(d,o)=>{await ready;const v=o&&o.merge&&store.has(p)?{...store.get(p),...clone(d)}:clone(d);await put(p,v)},
  update:async d=>{await ready;if(!store.has(p))throw {code:'not_found',message:'Document introuvable'};const v={...store.get(p)};for(const [k,x] of Object.entries(clone(d))){if(k.includes('.')){const a=k.split('.');let o=v;for(const s of a.slice(0,-1)){o[s]={...(o[s]||{})};o=o[s]}o[a[a.length-1]]=x}else v[k]=x}await put(p,v)},
  delete:async()=>{await ready;const pre=p+'/';const ks=[...store.keys()].filter(k=>k===p||k.startsWith(pre));for(const k of ks)await del(k)},
  onSnapshot:(n,e)=>{let on=true,last='\u0000';const f=()=>{if(!on)return;const v=store.get(p);const j=v===undefined?'':JSON.stringify(v);if(j===last)return;last=j;n(snapDoc(p))};subs.add(f);ready.then(f,er=>e&&e(er));return()=>{on=false;subs.delete(f)}},
  collection:c=>coll(p+'/'+c)}}
const db={doc:docRef,collection:coll};

/* utilisateur local (propriétaire) */
const uname=()=>{try{return localStorage.getItem('btp.uname')||'Karim'}catch(e){return 'Karim'}};
/* comptes locaux : si au moins un compte actif existe, un code est demandé à l'ouverture */
async function hash(txt){try{if(crypto&&crypto.subtle){const b=await crypto.subtle.digest('SHA-256',new TextEncoder().encode('samgo|'+txt));return [...new Uint8Array(b)].map(x=>x.toString(16).padStart(2,'0')).join('')}}catch(e){}
  let h1=0x811c9dc5,h2=0x1b873593;for(const c of 'samgo|'+txt){h1=Math.imul(h1^c.charCodeAt(0),16777619);h2=Math.imul(h2^c.charCodeAt(0),2246822519)}return 'f'+(h1>>>0).toString(16)+(h2>>>0).toString(16)}
const accounts=()=>[...store.entries()].filter(([k])=>/^comptes\/[^/]+$/.test(k)).map(([k,v])=>({id:k.slice(8),...v})).filter(a=>a.actif!==false&&a.pin);
const lockMin=()=>Math.max(2,Number((store.get('config/entreprise')||{}).lockMin)||30);
let cur=null;
const meOf=a=>a?{id:a.id,name:a.nom||a.id,avatarUrl:'',isOwner:a.role==='admin',canEdit:a.role!=='cons',role:a.role}:{id:'local',name:uname(),avatarUrl:'',isOwner:true,canEdit:true,role:'admin'};
const sess={get(){try{return JSON.parse(sessionStorage.getItem('btp.sess')||'null')}catch(e){return null}},set(v){try{sessionStorage.setItem('btp.sess',JSON.stringify(v))}catch(e){}},clear(){try{sessionStorage.removeItem('btp.sess')}catch(e){}}};
function loginScreen(accs){return new Promise(ok=>{const w=document.createElement('div');w.id='samgo-login';
  w.style.cssText='position:fixed;inset:0;z-index:99999;background:#0a1226;color:#E6ECF7;display:grid;place-items:center;font:15px/1.5 "IBM Plex Sans",Arial,sans-serif;padding:20px';
  const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  w.innerHTML=`<form style="width:min(380px,100%);background:#14213D;border:1px solid #2A3B5E;border-radius:16px;padding:26px;box-shadow:0 20px 60px #0008">
   <div style="display:flex;gap:12px;align-items:center;margin-bottom:18px"><img src="icons/icon-192.png" alt="" width="48" height="48" style="border-radius:11px"><div><b style="font-size:18px">${esc(window.SAMGO_NAME||'SAMGO')}</b><br><small style="color:#9FB2D3">Accès protégé · الولوج محمي</small></div></div>
   <label style="display:block;margin-bottom:12px;font-size:13px;color:#9FB2D3">Utilisateur<select id="lgu" style="display:block;width:100%;margin-top:4px;padding:11px;border-radius:9px;border:1px solid #2A3B5E;background:#0E1730;color:#fff;font-size:16px">${accs.map(a=>`<option value="${esc(a.id)}">${esc(a.nom)}</option>`).join('')}</select></label>
   <label style="display:block;margin-bottom:8px;font-size:13px;color:#9FB2D3">Code d’accès<input id="lgp" type="password" autocomplete="current-password" style="display:block;width:100%;margin-top:4px;padding:11px;border-radius:9px;border:1px solid #2A3B5E;background:#0E1730;color:#fff;font-size:16px"></label>
   <p id="lge" style="color:#F07468;min-height:22px;margin:4px 0 10px;font-size:14px"></p>
   <button style="width:100%;padding:12px;border:0;border-radius:9px;background:#F0A04B;color:#14213D;font-weight:700;font-size:16px;cursor:pointer">Ouvrir · دخول</button></form>`;
  const mount=()=>{document.body.appendChild(w);const last=localStorage.getItem('btp.lastUser');if(last&&accs.some(a=>a.id===last))w.querySelector('#lgu').value=last;w.querySelector('#lgp').focus()};
  document.body?mount():addEventListener('DOMContentLoaded',mount);
  let fails=0,until=0;
  w.querySelector('form').onsubmit=async e=>{e.preventDefault();const er=w.querySelector('#lge');if(Date.now()<until){er.textContent='Trop d’essais : patientez '+Math.ceil((until-Date.now())/1000)+' s.';return}
   const a=accs.find(x=>x.id===w.querySelector('#lgu').value);const p=w.querySelector('#lgp').value;
   if(a&&await hash(a.salt+p)===a.pin){try{localStorage.setItem('btp.lastUser',a.id)}catch(x){}w.remove();ok(a)}
   else{fails++;if(fails>=5){until=Date.now()+30000;fails=0}er.textContent='Code incorrect.';w.querySelector('#lgp').value='';w.querySelector('#lgp').focus()}}})}
async function signIn(){await ready;const accs=accounts();if(!accs.length){cur=null;return meOf(null)}
  const s=sess.get();let a=s&&accs.find(x=>x.id===s.id);if(!(a&&Date.now()-s.last<lockMin()*60000)){a=await loginScreen(accs);
   const at=new Date().toISOString();try{await put('comptes/'+a.id,{...store.get('comptes/'+a.id),lastLogin:at});await put('journal/'+rid(),{a:'login',ref:'Connexion · '+(a.nom||''),uid:a.id,at})}catch(e){}}
  cur=a;sess.set({id:a.id,last:Date.now()});watch();return meOf(a)}
let watching=false;
function watch(){if(watching)return;watching=true;let t=0;const touch=()=>{const n=Date.now();if(n-t<15000)return;t=n;const s=sess.get();if(s)sess.set({...s,last:n})};
  ['pointerdown','keydown','wheel','touchstart'].forEach(ev=>addEventListener(ev,touch,{passive:true,capture:true}));
  setInterval(()=>{const s=sess.get();if(cur&&(!s||Date.now()-s.last>lockMin()*60000)){sess.clear();location.reload()}},20000)}
function logout(){sess.clear();location.reload()}
let meP=null;
const user={me:()=>meP||(meP=signIn()),can:async()=>{await (meP||(meP=signIn()));return !cur||cur.role!=='cons'},
  profiles:async ids=>{await ready;return Object.fromEntries([].concat(ids||[]).map(i=>[i,{id:i,name:i==='local'?uname():((store.get('comptes/'+i)||{}).nom||i),avatarUrl:''}]))},search:async()=>[],id:async()=>(cur&&cur.id)||'local'};

/* fichiers joints : stockés dans l'appareil, servis par le service worker sous _blob/<id> */
const assets={upload:async f=>{await ready;const id=rid();const rec={blob:f,type:f.type||'application/octet-stream',name:f.name||id,size:f.size};await tx('blobs','readwrite',s=>s.put(rec,id));return {id,contentType:rec.type,sizeBytes:rec.size,name:rec.name}},
  get:async id=>{await ready;return tx('blobs','readonly',s=>s.get(id))}};

/* téléchargements : fichier enregistré dans « Téléchargements » de l'appareil */
const downloads={save:async({filename,data})=>{const b=data instanceof Blob?data:new Blob([data]);const u=URL.createObjectURL(b);const a=document.createElement('a');a.href=u;a.download=filename;document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(u),30000);return {status:'saved'}}};

/* sauvegarde / restauration complète (données + fichiers joints) */
const b64=b=>new Promise(ok=>{const r=new FileReader();r.onload=()=>ok(r.result);r.readAsDataURL(b)});
async function backup(){await ready;const docs={};for(const [k,v] of store)docs[k]=v;const blobs={};
  await new Promise((ok,ko)=>{const t=idb.transaction('blobs','readonly');const rq=t.objectStore('blobs').openCursor();const all=[];rq.onsuccess=()=>{const c=rq.result;if(c){all.push([c.key,c.value]);c.continue()}else ok(Promise.all(all.map(async([k,v])=>{blobs[k]={type:v.type,name:v.name,data:await b64(v.blob)}})))};rq.onerror=()=>ko(rq.error)});
  return {app:'samgo-btp',version:1,at:new Date().toISOString(),docs,blobs}}
async function restore(obj){await ready;if(!obj||obj.app!=='samgo-btp'||!obj.docs)throw new Error('Fichier de sauvegarde non reconnu');
  await tx('docs','readwrite',s=>s.clear());store.clear();
  await tx('docs','readwrite',s=>{for(const [k,v] of Object.entries(obj.docs)){s.put(v,k);store.set(k,v)}});
  for(const [k,v] of Object.entries(obj.blobs||{})){const blob=await (await fetch(v.data)).blob();await tx('blobs','readwrite',s=>s.put({blob,type:v.type,name:v.name,size:blob.size},k))}
  notify()}
async function count(){await ready;return store.size}

/* copies automatiques quotidiennes (données sans les fichiers joints), 14 dernières conservées */
function snapDB(){return new Promise((ok,ko)=>{const r=indexedDB.open(DBN+'-snap',1);r.onupgradeneeded=()=>{if(!r.result.objectStoreNames.contains('snaps'))r.result.createObjectStore('snaps')};r.onsuccess=()=>ok(r.result);r.onerror=()=>ko(r.error)})}
function sx(mode,fn){return snapDB().then(d=>new Promise((ok,ko)=>{const t=d.transaction('snaps',mode);const res=fn(t.objectStore('snaps'));t.oncomplete=()=>{ok(res&&res.result!==undefined?res.result:undefined);try{d.close()}catch(e){}};t.onerror=()=>{ko(t.error);try{d.close()}catch(e){}}}))}
async function snapNow(key){await ready;if(!store.size)return;const at=new Date().toISOString();const k=key?key+'-'+at.slice(0,19).replace(/[:T]/g,'-'):at.slice(0,10);
  await sx('readwrite',s=>s.put({at,n:store.size,docs:Object.fromEntries(store)},k));
  const keys=(await sx('readonly',s=>s.getAllKeys()))||[];const days=keys.filter(x=>/^\d{4}-\d{2}-\d{2}$/.test(x)).sort();const other=keys.filter(x=>!/^\d{4}-\d{2}-\d{2}$/.test(x)).sort();
  for(const x of days.slice(0,Math.max(0,days.length-14)))await sx('readwrite',s=>s.delete(x));for(const x of other.slice(0,Math.max(0,other.length-3)))await sx('readwrite',s=>s.delete(x))}
async function snapshots(){const keys=(await sx('readonly',s=>s.getAllKeys()))||[];const out=[];for(const k of keys){const v=await sx('readonly',s=>s.get(k));if(v)out.push({key:k,at:v.at,n:v.n})}return out.sort((a,b)=>String(b.at).localeCompare(String(a.at)))}
const getSnap=k=>sx('readonly',s=>s.get(k));
async function restoreSnap(k){const v=await getSnap(k);if(!v||!v.docs)throw new Error('Copie introuvable');await snapNow('avant-restauration');
  await tx('docs','readwrite',s=>s.clear());store.clear();await tx('docs','readwrite',s=>{for(const [kk,vv] of Object.entries(v.docs)){s.put(vv,kk);store.set(kk,vv)}});notify()}
const autoSnap=async()=>{try{const d=new Date().toISOString().slice(0,10);const got=await getSnap(d);if(!got)await snapNow()}catch(e){}};
ready.then(()=>{setTimeout(autoSnap,4000);setInterval(autoSnap,10*60000)});

/* échanges entre appareils (paquets de chantier) */
async function allDocs(){await ready;return [...store.entries()].map(([k,v])=>[k,clone(v)])}
async function getBlobs(ids){await ready;const out={};for(const id of new Set(ids)){try{const r=await tx('blobs','readonly',s=>s.get(id));if(r&&r.blob)out[id]={type:r.type,name:r.name,data:await b64(r.blob)}}catch(e){}}return out}
async function applyMerge(puts,dels,blobs){await ready;
  for(const [k,v] of Object.entries(blobs||{})){const ex=await tx('blobs','readonly',s=>s.get(k));if(ex&&ex.blob)continue;const blob=await (await fetch(v.data)).blob();await tx('blobs','readwrite',s=>s.put({blob,type:v.type,name:v.name,size:blob.size},k))}
  await tx('docs','readwrite',s=>{for(const [k,v] of Object.entries(puts||{})){s.put(v,k);store.set(k,v)}for(const k of dels||[]){s.delete(k);store.delete(k)}});notify()}

/* réinitialisation complète : données, fichiers joints, copies automatiques, session */
async function resetAll(){await ready;
  await tx('docs','readwrite',s=>s.clear());await tx('blobs','readwrite',s=>s.clear());store.clear();
  if(typeof mem!=='undefined'){try{mem.docs.clear();mem.blobs.clear()}catch(e){}}
  try{await new Promise(r=>{const q=indexedDB.deleteDatabase(DBN+'-snap');q.onsuccess=q.onerror=q.onblocked=()=>r();setTimeout(r,3000)})}catch(e){}
  try{['btp.fav','btp.lastBackup','btp.lastUser','btp.seen','btp.coll','pc.prefs'].forEach(k=>localStorage.removeItem(k))}catch(e){}
  try{sessionStorage.removeItem('btp.sess');sessionStorage.removeItem('btp.splash')}catch(e){}
  notify()}
window.SAMGO_LOCAL={resetAll,backup,restore,count,ready,hash,logout,snapshots,getSnap,restoreSnap,snapNow,allDocs,getBlobs,applyMerge,db:DBN,mode:window.SAMGO_MODE||'complet'};
window.claude={use:async n=>({db,user,assets,downloads})[n]??null};

/* service worker : fonctionnement sans Internet */
if('serviceWorker' in navigator&&location.protocol!=='file:')addEventListener('load',()=>navigator.serviceWorker.register('sw.js').catch(()=>{}));
})();
