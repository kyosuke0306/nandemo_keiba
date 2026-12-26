/* 複数台の同期。
   文書（パス → 中身）を MQTT の retained メッセージとして置き、同じ部屋の全員で共有する。
   ・場所（トピック）は部屋番号のハッシュ、中身は部屋番号から作った鍵で暗号化する
   ・1つの文書を書くのは1人だけ（index.html の「複数台」の説明を参照）
   ほかのサービス（Firebase など）に替えるときは、このファイルの Sync.open と返り値の形だけ合わせればよい */
const Sync=(()=>{
  const BROKER=window.KEIBA_BROKER||'wss://broker.emqx.io:8084/mqtt';
  const enc=new TextEncoder(),dec=new TextDecoder();
  const hex=b=>[...new Uint8Array(b)].map(x=>x.toString(16).padStart(2,'0')).join('');
  async function open(code,onState=()=>{}){
    const base='nandemo-keiba/v1/'+hex(await crypto.subtle.digest('SHA-256',enc.encode('topic:'+code))).slice(0,32)+'/';
    const raw=await crypto.subtle.importKey('raw',enc.encode(code),'PBKDF2',false,['deriveKey']);
    const key=await crypto.subtle.deriveKey({name:'PBKDF2',salt:enc.encode('nandemo-keiba'),iterations:100000,hash:'SHA-256'},raw,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
    const docs=new Map(),own=new Map(),subs=new Set();   // docs: パス → {v, d}
    const tell=p=>subs.forEach(f=>f(p));
    const client=mqtt.connect(BROKER,{protocolVersion:4,clean:true,keepalive:30,reconnectPeriod:2000,connectTimeout:10000,clientId:'nk_'+hex(crypto.getRandomValues(new Uint8Array(8)))});
    async function put(path){
      const x=docs.get(path),iv=crypto.getRandomValues(new Uint8Array(12));
      const body=new Uint8Array(await crypto.subtle.encrypt({name:'AES-GCM',iv},key,enc.encode(JSON.stringify(x))));
      const m=new Uint8Array(12+body.length);m.set(iv);m.set(body,12);
      if(docs.get(path)===x&&client.connected)client.publish(base+(path.split('/').slice(2).join('/')||'room'),m,{qos:1,retain:true});
    }
    client.on('message',async(topic,m)=>{try{
      const t=topic.slice(base.length),path='rooms/'+code+(t==='room'?'':'/'+t);
      const x=JSON.parse(dec.decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:m.slice(0,12)},key,m.slice(12))));
      if(!Number.isFinite(x?.v)||!x.d||typeof x.d!=='object'||x.v<=(docs.get(path)?.v||0))return;
      docs.set(path,x);tell(path);
    }catch{/* 読めないものは無視 */}});
    let first=true;
    const ready=new Promise((ok,ng)=>{
      const to=setTimeout(()=>{client.end(true);ng({code:'timeout'})},15000);
      client.on('connect',()=>client.subscribe(base+'#',{qos:1},e=>{
        if(e)return;onState(true);clearTimeout(to);ok();
        // つなぎ直したら、自分が最後に書いたものを置き直す（その間に新しいものが届いていれば置かない）
        if(!first)setTimeout(()=>own.forEach((x,p)=>docs.get(p)===x&&put(p)),1500);
        first=false;
      }));
    });
    client.on('close',()=>{if(!first)onState(false)});
    const wake=()=>{if(!document.hidden&&!client.connected&&!first)client.reconnect()};
    document.addEventListener('visibilitychange',wake);
    try{await ready}catch(e){document.removeEventListener('visibilitychange',wake);throw e}
    const snap=p=>({id:p.split('/').pop(),exists:docs.has(p),data:()=>docs.get(p)?.d});
    const list=c=>({docs:[...docs.keys()].filter(p=>p.startsWith(c+'/')&&!p.slice(c.length+1).includes('/')).sort().map(snap)});
    const listen=(hit,f,cb)=>{const g=p=>hit(p)&&cb(f());subs.add(g);queueMicrotask(()=>subs.has(g)&&cb(f()));return()=>subs.delete(g)};
    return{
      doc:p=>({
        // 届くのを少し待ってから返す。待っても来なければ「ない」
        get:()=>new Promise(ok=>{if(docs.has(p))return ok(snap(p));const g=q=>{if(q===p){subs.delete(g);clearTimeout(to);ok(snap(p))}};const to=setTimeout(()=>{subs.delete(g);ok(snap(p))},5000);subs.add(g)}),
        // weak: 部屋が消えていたときの作り直し。本物があとから届いたら、そちらが勝つ
        set:async(d,weak)=>{const x={v:weak?Math.random():Math.max(docs.get(p)?.v||0,Date.now())+1,d};docs.set(p,x);own.set(p,x);tell(p);await put(p)},
        onSnapshot:cb=>listen(q=>q===p,()=>snap(p),s=>s.exists&&cb(s))}),
      collection:c=>({
        get:()=>new Promise(ok=>setTimeout(()=>ok(list(c)),900)),
        onSnapshot:cb=>listen(q=>q.startsWith(c+'/'),()=>list(c),cb)}),
      close(){document.removeEventListener('visibilitychange',wake);subs.clear();client.end()}};
  }
  // 部屋番号：まぎらわしい字（0とO、1とIとL）を使わない6文字
  const newCode=()=>[...crypto.getRandomValues(new Uint8Array(6))].map(b=>'ABCDEFGHJKMNPQRSTUVWXYZ23456789'[b%31]).join('');
  return{open,newCode};
})();
