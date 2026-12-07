/* SAMGO BTP Manager — mode hors ligne : base de données locale (IndexedDB) sur cet appareil */
(()=>{
const DBN='samgo-btp',V=1;let idb=null;const store=new Map();const subs=new Set();
const clone=x=>x===undefined?undefined:JSON.parse(JSON.stringify(x));
function open(){return new Promise((ok,ko)=>{const r=indexedDB.open(DBN,V);r.onupgradeneeded=()=>{const d=r.result;if(!d.objectStoreNames.contains('docs'))d.createObjectStore('docs');if(!d.objectStoreNames.contains('blobs'))d.createObjectStore('blobs')};r.onsuccess=()=>ok(r.result);r.onerror=()=>ko(r.error)})}
function tx(st,mode,fn){return new Promise((ok,ko)=>{const t=idb.transaction(st,mode);const s=t.objectStore(st);const res=fn(s);t.oncomplete=()=>ok(res&&res.result!==undefined?res.result:res);t.onerror=()=>ko(t.error);t.onabort=()=>ko(t.error)})}
const ready=(async()=>{idb=await open();await new Promise((ok,ko)=>{const t=idb.transaction('docs','readonly');const s=t.objectStore('docs');const rq=s.openCursor();rq.onsuccess=()=>{const c=rq.result;if(c){store.set(c.key,c.value);c.continue()}else ok()};rq.onerror=()=>ko(rq.error)});
  try{if(navigator.storage&&navigator.storage.persist)navigator.storage.persist()}catch(e){}})();
let pend=null;const notify=()=>{if(pend)return;pend=setTimeout(()=>{pend=null;for(const f of [...subs])try{f()}catch(e){console.error(e)}},0)};
const put=(p,v)=>{store.set(p,v);notify();return tx('docs','readwrite',s=>s.put(v,p))};
const del=p=>{store.delete(p);notify();return tx('docs','readwrite',s=>s.delete(p))};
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
const user={me:async()=>({id:'local',name:uname(),avatarUrl:'',isOwner:true,canEdit:true}),can:async()=>true,
  profiles:async ids=>Object.fromEntries([].concat(ids||[]).map(i=>[i,{id:i,name:i==='local'?uname():i,avatarUrl:''}])),search:async()=>[],id:async()=>'local'};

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

window.SAMGO_LOCAL={backup,restore,count,ready};
window.claude={use:async n=>({db,user,assets,downloads})[n]??null};

/* service worker : fonctionnement sans Internet */
if('serviceWorker' in navigator&&location.protocol!=='file:')addEventListener('load',()=>navigator.serviceWorker.register('sw.js').catch(()=>{}));
})();
