// KK Best Product - shared shop backend for Vercel (api/shop.js)
// Needs an Upstash Redis database (Vercel > Storage > Upstash Redis). It adds
// KV_REST_API_URL and KV_REST_API_TOKEN (or UPSTASH_REDIS_REST_URL / _TOKEN) automatically.
const crypto = require('crypto');
const envKeys = Object.keys(process.env);
const findEnv = (re, not) => { const k = envKeys.find(x => re.test(x) && !(not && not.test(x))); return k ? process.env[k] : undefined; };
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL || findEnv(/REST(_API)?_URL$/);
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN || findEnv(/REST(_API)?_TOKEN$/, /READ_ONLY/);
const HASHES = ['users', 'addrs', 'orders', 'products', 'supplier', 'reviews', 'support', 'LOT', 'LTK', 'rl', 'offers', 'wallets', 'payouts'];
const SHARED = ['products', 'supplier', 'reviews', 'support', 'offers'];
const sha = t => crypto.createHash('sha256').update('kk|' + t).digest('hex');
const scryptP = (t, salt) => new Promise((ok, no) => crypto.scrypt(String(t), salt, 32, { N: 16384, r: 8, p: 1 }, (e, k) => e ? no(e) : ok(k)));
const pwMake = async t => { const sl = crypto.randomBytes(16); return 's1$' + sl.toString('hex') + '$' + (await scryptP(t, sl)).toString('hex'); };
const eqS = (a, b) => { a = Buffer.from(String(a)); b = Buffer.from(String(b)); return a.length === b.length && crypto.timingSafeEqual(a, b); };
const pwOk = async (t, st, pre) => { st = String(st || ''); t = String(t); if (st.startsWith('s1$')) { const p = st.split('$'); if (p.length !== 3) return false; const k = await scryptP(t, Buffer.from(p[1], 'hex')); return eqS(k.toString('hex'), p[2]); } return eqS(sha((pre || '') + t), st); };
const lhash = t => pwMake(String(t));
const ADM_TTL = 12 * 36e5;
const hit = (d, key, max, win, msg) => { const n = Date.now(); let f = d.rl[key]; if (!f || n - f.t > win) f = { n: 0, t: n }; f.n++; d.rl[key] = f; if (f.n > max) fail(msg || 'Too many requests. Please wait a few minutes.', 429); };
const clientIp = req => String((req.headers['x-real-ip'] || (req.headers['x-forwarded-for'] || '').split(',')[0] || 'x')).trim().slice(0, 60);
const cleanObj = o => { const r = {}; if (!o || typeof o !== 'object') return r; Object.keys(o).slice(0, 12).forEach(k => { const v = o[k]; if (typeof v === 'string') r[String(k).slice(0, 30)] = v.slice(0, 400); else if (typeof v === 'number' || typeof v === 'boolean') r[String(k).slice(0, 30)] = v; }); return r; };
const rndT = () => crypto.randomBytes(12).toString('hex');
const lgEv = (u, t) => { u.ev = u.ev || []; u.ev.unshift({ t: Date.now(), e: t }); u.ev = u.ev.slice(0, 40); };
const fail = (m, code) => { const e = new Error(m); e.user = 1; if (code) e.code = code; throw e; };

async function rcmd(cmds) {
  if (!RURL || !RTOK) { const e = new Error('Database not connected. In Vercel open Storage, add Upstash Redis, then Redeploy.'); e.code = 503; e.user = 1; throw e; }
  const r = await fetch(RURL + '/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  const j = await r.json().catch(() => null);
  if (!Array.isArray(j)) throw new Error('Database error');
  return j.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
const parse = s => { try { return JSON.parse(s); } catch (e) { return null; } };

async function loadDB() {
  const cmds = HASHES.map(h => ['HGETALL', 'kk:' + h]).concat([['GET', 'kk:settings'], ['GET', 'kk:seq'], ['GET', 'kk:ver']]);
  const res = await rcmd(cmds);
  const d = { snap: {} };
  HASHES.forEach((h, i) => {
    const flat = res[i] || [], m = {}, sn = {};
    for (let k = 0; k < flat.length; k += 2) { sn[flat[k]] = flat[k + 1]; m[flat[k]] = parse(flat[k + 1]); }
    d.snap[h] = sn; d[h] = m;
  });
  const n = HASHES.length;
  d.settings = parse(res[n]) || {}; d.snap.settings = res[n] || '';
  d.seq = parseInt(res[n + 1]) || 1000; d.snap.seq = d.seq;
  d.ver = parseInt(res[n + 2]) || 0;
  d.orders = Object.values(d.orders).filter(Boolean);
  return d;
}
async function commit(d) {
  const cmds = []; let shared = false;
  const orders = {}; d.orders.forEach(o => orders[String(o.id)] = o);
  for (const h of HASHES) {
    const cur = h === 'orders' ? orders : d[h], sn = d.snap[h], set = [];
    for (const f of Object.keys(cur)) { if (cur[f] == null) continue; const v = JSON.stringify(cur[f]); if (sn[f] !== v) set.push(f, v); }
    const del = Object.keys(sn).filter(f => cur[f] == null);
    for (let i = 0; i < set.length; i += 40) cmds.push(['HSET', 'kk:' + h].concat(set.slice(i, i + 40)));
    if (del.length) cmds.push(['HDEL', 'kk:' + h].concat(del));
    if ((set.length || del.length) && SHARED.includes(h)) shared = true;
  }
  const sj = JSON.stringify(d.settings);
  if (sj !== d.snap.settings) { cmds.push(['SET', 'kk:settings', sj]); shared = true; }
  if (d.seq !== d.snap.seq) cmds.push(['SET', 'kk:seq', String(d.seq)]);
  if (shared) { cmds.push(['INCR', 'kk:ver']); d.ver++; }
  if (cmds.length) await rcmd(cmds);
}
const pubSettings = s => { const { pwh, pass, cbMaxPct, stkTok, pay, ...p } = s; p.payType = pay && pay.type === 'bank' ? 'bank' : 'upi'; return p; };
const sortP = L => L.sort((a, b) => String(a.id).length - String(b.id).length || String(a.id).localeCompare(String(b.id)));
const userView = (d, u) => ({ mobile: u.mobile, name: u.name, gender: u.gender || (u.prof && u.prof.gender) || '', dob: u.dob || (u.prof && u.prof.dob) || '', t: u.t || 0, ll: u.ll || 0, up: u.up || 0, blocked: !!u.blocked, note: u.note || '', prof: u.prof || {}, ev: u.ev || [], addrs: d.addrs[u.mobile] || [] });
const orderView = ({ tk, ...o }) => o;


async function route(u,b,C){const d=C.d,S=d.settings,adm=C.admin,bad=m=>{const e=new Error(m);e.user=1;throw e},sv=()=>{},me=(C.me&&d.users[C.me]&&!d.users[C.me].blocked)?d.users[C.me]:undefined,pOf=id=>d.products[String(id)],fest=()=>{const n=Date.now();return (S.fests||[]).find(f=>f.s<=n&&n<f.e)||null},eff=p=>{if(!p)return p;const f=fest();if(!f||!(+f.d>0))return p;return {...p,price:Math.max(1,Math.round(p.price*(1-f.d/100))),mrp:p.price}},need=()=>{if(!me)bad('Please login first');return me},mob=String(b.mobile||'').replace(/\D/g,''),pw=x=>typeof x=='string'&&x.length>=8&&/[A-Za-z]/.test(x)&&/\d/.test(x);
 const pr=b.purpose=='reset'?'reset':'register',L=()=>d.addrs[me.mobile]||(d.addrs[me.mobile]=[]);
 switch(u){
 case '/api/auth/me':return me?{mobile:me.mobile,name:me.name,gender:me.gender,prof:me.prof||{}}:bad('Not logged in');
 case '/api/auth/otp':bad('This option is turned off. Use mobile number and password.');
 case '/api/auth/verify-otp':bad('This option is turned off. Use mobile number and password.');
 case '/api/auth/register':bad('This option is turned off. Use mobile number and password.');
 case '/api/auth/reset':bad('This option is turned off. Use mobile number and password.');
 case '/api/auth/login':{const x=d.users[mob];if(!/^[6-9]\d{9}$/.test(mob)||!b.password)bad('Enter mobile number and password');if(!x)bad('This number is not registered. Please register first.');if(x.blocked)bad('This account is blocked. Please contact the seller.');
  const k='kkf'+mob,f=d.rl[k]||{n:0,t:0};if(f.n>=8&&Date.now()-f.t<9e5)bad('Too many attempts. Please wait a few minutes.');
  if(!(await pwOk(b.password,x.pw,'pw|'))){(d.rl[k]={n:f.n+1,t:Date.now()});bad('Wrong password')}(d.rl[k]={n:0,t:0});if(!String(x.pw).startsWith('s1$'))x.pw=await pwMake(String(b.password));C.setMe(mob);x.ll=Date.now();sv();return{user:{mobile:x.mobile,name:x.name,gender:x.gender,prof:x.prof||{}}}}
 case '/api/auth/phone-register':{if(!/^[6-9]\d{9}$/.test(mob))bad('Enter a valid 10-digit mobile number');if(String(b.name||'').trim().length<2)bad('Enter your full name');if(!['Male','Female','Other'].includes(b.gender))bad('Select your gender');const dob=String(b.dob||'');if(!/^\d{4}-\d{2}-\d{2}$/.test(dob)||isNaN(Date.parse(dob))||dob<'1900-01-01'||dob>new Date().toISOString().slice(0,10))bad('Enter a valid date of birth');if(!b.password||typeof b.password!='string')bad('Enter a password');if(d.users[mob])bad('This number is already registered. Please login.');d.users[mob]={mobile:mob,name:String(b.name).trim().slice(0,60),gender:b.gender,t:Date.now(),ll:Date.now(),ev:[{t:Date.now(),e:'Registered'}],pw:await lhash(b.password),dob:String(b.dob||''),prof:{dob:String(b.dob||''),gender:b.gender,av:(+mob.split('').reduce((a,c)=>a+(+c),0))%4}};C.setMe(mob);sv();const x=d.users[mob];return{user:{mobile:x.mobile,name:x.name,gender:x.gender}}}
 case '/api/auth/dob-verify':{if(!/^[6-9]\d{9}$/.test(mob))bad('Enter a valid 10-digit mobile number');const k='kkd'+mob,f=d.rl[k]||{n:0,t:0};if(f.n>=5&&Date.now()-f.t<9e5)bad('Too many attempts. Please wait a few minutes or contact us from Help.');
  const x=d.users[mob];if(!x)bad('This number is not registered. Please register first.');if(!x.dob)bad('No date of birth is saved for this account. Please contact us from Help and we will reset it for you.');
  const nz=v=>String(v||'').trim().toLowerCase().replace(/\s+/g,' ');if(nz(b.name)!==nz(x.name)||String(b.dob)!==x.dob){(d.rl[k]={n:f.n+1,t:Date.now()});bad('Details do not match. Check your name and date of birth, or contact us from Help.')}
  (d.rl[k]={n:0,t:0});const t=rndT();d.LTK[t]={m:mob,p:'reset'};return{token:t}}
 case '/api/auth/logout':C.setMe('');sv();return{ok:1};
 case '/api/account/addrs':need();return{list:L()};
 case '/api/account/bank':need();return{bank:null};
 case '/api/account/addr':{need();const l=L(),a={label:String(b.label||'Home').slice(0,20)};for(const k of['name','phone','house','road','pin','city','state'])a[k]=String(b[k]||'').trim();
  if(a.name.length<2||!/^[6-9]\d{9}$/.test(a.phone)||!/^\d{6}$/.test(a.pin)||!a.house)bad('Please fill name, 10-digit phone, house and 6-digit pincode');
  if(b.id){const x=l.find(y=>y.id==b.id);if(!x)bad('Address not found');Object.assign(x,a);if(b.def)l.forEach(y=>y.def=y.id==x.id)}else{if(l.length>=5)bad('You can save up to 5 addresses');const n={id:Date.now(),...a,def:!!b.def||!l.length};l.push(n);if(b.def)l.forEach(y=>y.def=y.id==n.id)}lgEv(me,b.id?'Edited a saved address':'Added a saved address');sv();return{list:l}}
 case '/api/account/addr-def':{need();const l=L();l.forEach(y=>y.def=y.id==b.id);sv();return{list:l}}
 case '/api/account/addr-del':{need();let l=L().filter(y=>y.id!=b.id);if(l.length&&!l.some(y=>y.def))l[0].def=true;d.addrs[me.mobile]=l;lgEv(me,'Deleted a saved address');sv();return{list:l}}
 case '/api/account/profile':{need();const o0={...(me.prof||{}),name:me.name,gender:me.gender};const n=String(b.name||'').trim().slice(0,60);if(n.length<2)bad('Enter a valid name');const pr={...(me.prof||{})};
  if('email' in b){const v=String(b.email||'').trim().slice(0,80);if(v&&!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(v))bad('Enter a valid email address');pr.email=v}
  if('dob' in b){const v=String(b.dob||'');if(v&&(!/^\d{4}-\d{2}-\d{2}$/.test(v)||isNaN(Date.parse(v))||v<'1900-01-01'||v>new Date().toISOString().slice(0,10)))bad('Enter a valid date of birth');pr.dob=v;if(v)me.dob=v}
  if('alt' in b){const v=String(b.alt||'').replace(/\D/g,'');if(v&&!/^[6-9]\d{9}$/.test(v))bad('Enter a valid 10-digit alternate mobile number');pr.alt=v}
  if('city' in b)pr.city=String(b.city||'').trim().slice(0,40);
  if('gender' in b&&['Male','Female','Other'].includes(b.gender)){me.gender=b.gender;pr.gender=b.gender}
  if('av' in b)pr.av=(+b.av||0)%4;
  if('photo' in b){const v=String(b.photo||'');if(v&&(!v.startsWith('data:image/jpeg;base64,')||v.length>400000))bad('Photo is too large');pr.photo=v}
  me.name=n;me.prof=pr;const ch=[],n0={...pr,name:n,gender:me.gender};for(const k of['name','gender','email','dob','alt','city'])if(String(o0[k]||'')!=String(n0[k]||''))ch.push(k=='alt'?'alternate mobile':k=='dob'?'date of birth':k);if(String(o0.photo||'')!=String(pr.photo||''))ch.push(pr.photo?'profile photo':'photo removed');if('av' in b&&o0.av!=pr.av&&!pr.photo)ch.push('character');if(ch.length){lgEv(me,'Updated profile: '+ch.join(', '));me.up=Date.now()}sv();return{name:n,prof:pr}}
  case '/api/account/bank-del':case '/api/account/bank':bad('Refund details are not available yet.');
 case '/api/checkout':{const ON=b.method=='on',pc=S.pay||{},pt=pc.type=='bank'?'bank':'upi';if(ON&&S.onlineOn===false)bad('Online payment is turned off right now. Please choose Cash on Delivery.');if(ON&&(pt=='bank'?!(pc.bank&&pc.bank.holder&&pc.bank.acc&&pc.bank.ifsc):!String(S.upi||'').includes('@')))bad('Online payment is not set up yet. Please choose Cash on Delivery.');const its=(b.items||[]).slice(0,20);if(!its.length)bad('Your cart is empty');const a=b.addr||{};
  if(String(a.name||'').trim().length<2||!/^[6-9]\d{9}$/.test(String(a.phone||''))||!/^\d{6}$/.test(String(a.pin||''))||!a.house)bad('Please fill name, 10-digit phone, house and 6-digit pincode');
  const tk=rndT(),g=its.length>1?'G'+Date.now():undefined,ids=[];its.forEach(i=>{const p=pOf(i.id);if(!p)bad('A product in your order was not found');if(p.avail===false)bad(p.name+' is currently unavailable');const e=eff(p),q=Math.min(20,Math.max(1,parseInt(i.q)||1));
   const o={id:++d.seq,t:Date.now(),pid:p.id,pname:p.name,img:p.img,rpol:p.rpol,size:i.size||'',qty:q,total:e.price*q,pay:ON?(pt=='bank'?'Online (Bank)':'Online (UPI)'):'COD',pst:ON?'Verifying':undefined,status:'New',name:a.name,phone:a.phone,house:a.house,road:a.road||'',pin:a.pin,city:a.city||'',state:a.state||'',loc:b.loc||null,maplink:b.maplink||'',cust:me?me.mobile:'',grp:g,tk};d.orders.push(o);ids.push(o.id)});let upi;if(ON){const os=d.orders.filter(o=>ids.includes(o.id)),sub=os.reduce((t,o)=>t+o.total,0),off=Math.min(+S.onlineOff||0,Math.max(0,sub-1));if(me&&S.cbOnlineOn!==false)os.forEach(o=>{const pp=pOf(o.pid);if(!pp)return;const cb=cbFor(d,pp,o.total,Date.now(),{qty:o.qty,off:sub>0?off*(o.total/sub):0});if(cb){cb.mode='online';o.cb=cb}});os[0].total-=off;upi={pa:S.upi||'',pn:S.upiName||S.shop||'Shop',am:sub-off,tn:'Order '+ids.join(','),type:pt,bank:pt=='bank'?pc.bank:undefined,qr:pc.qr||''}}if(!ON&&me&&S.cbCodOn===true)d.orders.filter(o=>ids.includes(o.id)).forEach(o=>{const pp=pOf(o.pid);if(!pp)return;const cb=cbFor(d,pp,o.total,Date.now(),{qty:o.qty,off:0});if(cb){cb.mode='cod';cb.days=7;o.cb=cb}});const cbSum=d.orders.filter(o=>ids.includes(o.id)).reduce((t,o)=>t+(o.cb?o.cb.amt:0),0);sv();return upi?{ids,token:tk,upi,cb:cbSum}:(cbSum>0?{ids,token:tk,cb:cbSum,cod:1}:{ids,token:tk})}
 case '/api/mine':{const t=b.t||{};return d.orders.filter(o=>(me&&o.cust==me.mobile)||(t[o.id]&&t[o.id]==o.tk)).map(({tk,...o})=>o).sort((x,y)=>y.t-x.t)}
 case '/api/order-patch':{const o=d.orders.find(x=>x.id==b.id);if(!o)bad('Order not found');const ad=!!C.admin;
  if(b.del){if(!ad)bad('Admin login required');d.orders=d.orders.filter(x=>x!==o);sv();return{ok:1}}const p=b.patch||{};
  if(ad){for(const k of['status','pst','dAt','ret','note','utr','trk'])if(k in p)o[k]=p[k]}else{if(!((me&&o.cust==me.mobile)||(b.token&&b.token==o.tk)))bad('Not your order');if(!p.ret||p.ret.status!='Requested'||(o.ret&&o.ret.status!='Requested'))bad('Not allowed');o.ret=cleanObj(p.ret);delete o.ret.cbDed;o.ret.status='Requested';const r=o.ret;if(r.rfm){r.rfm=r.rfm=='bank'?'bank':'upi';r.rfn=String(r.rfn||'').trim().slice(0,60);if(r.rfn.length<2)bad('Enter the name on your refund account');if(r.rfm=='upi'){r.rfu=String(r.rfu||'').trim();if(!/^[a-zA-Z0-9._-]{2,}@[a-zA-Z0-9.-]{2,}$/.test(r.rfu))bad('Enter a valid UPI ID like name@upi');delete r.rfa;delete r.rfi}else{r.rfa=String(r.rfa||'').replace(/\s/g,'');r.rfi=String(r.rfi||'').toUpperCase().trim();if(!/^\d{9,18}$/.test(r.rfa))bad('Enter a valid bank account number');if(!/^[A-Z]{4}0[A-Z0-9]{6}$/.test(r.rfi))bad('Enter a valid IFSC code (like SBIN0001234)');delete r.rfu}}}sv();return{ok:1}}
 case '/api/utr':{const o=d.orders.find(x=>x.id==b.id&&(x.tk==b.token||(me&&x.cust==me.mobile)));if(!o)bad('Order not found');if(!/^\d{12}$/.test(String(b.utr||'').trim()))bad('Enter the 12-digit UTR number from your UPI app');if(!/Online/.test(o.pay||''))bad('This is a Cash on Delivery order');if(o.status=='Cancelled')bad('This order was cancelled');if(o.pst=='Verified')bad('Payment is already confirmed');if(d.orders.some(x=>x.utr&&x.utr==String(b.utr).trim()&&x.id!=o.id&&!(o.grp&&x.grp==o.grp)))bad('This UTR number is already used for another order. Please check it.');d.orders.filter(x=>x.id==o.id||(o.grp&&x.grp==o.grp)).forEach(x=>{x.utr=String(b.utr).trim();x.pst='Verifying'});sv();return{ok:1}}
 case '/api/pay-cancel':{const o=d.orders.find(x=>x.id==b.id&&(x.tk==b.token||(me&&x.cust==me.mobile)));if(!o)bad('Order not found');if(!/Online/.test(o.pay||''))bad('Only unpaid online orders can be cancelled here');const g=d.orders.filter(x=>x.id==o.id||(o.grp&&x.grp==o.grp));if(g.some(x=>x.pst=='Verified'))bad('Payment is already received. Please contact the seller to cancel.');if(g.some(x=>x.utr))bad('You already sent a UTR. Please contact the seller to cancel.');g.forEach(x=>{x.status='Cancelled';x.pst='Cancelled'});sv();return{ok:1}}
 case '/api/failed':return{ok:1};
 }{const e=new Error('Not found');e.code=404;throw e}}

async function extra(u, b, C, req) {
  const d = C.d, S = d.settings, isAdm = !!C.admin, need = () => { if (!isAdm) fail('Admin login required', 401); };
  switch (u) {
    case '/api/data': {
      const cur = d.ver + (isAdm ? 'a' : '') + ':' + (C.me || '');
      if (b.ver && b.ver === cur) return { same: 1, ver: cur };
      const mine = Array.isArray(b.mymsg) ? b.mymsg.map(String) : [];
      let support = Object.values(d.support).filter(Boolean);
      if (!isAdm) support = support.filter(m => mine.includes(String(m.id)) || (C.me && m.cust === C.me));
      const out = { ver: cur, admin: isAdm, products: sortP(Object.values(d.products).filter(Boolean)), reviews: Object.values(d.reviews).filter(Boolean), offers: Object.values(d.offers).filter(Boolean), settings: pubSettings(S), support };
      if (isAdm) { out.supplier = Object.values(d.supplier).filter(Boolean); out.cbMaxPct = S.cbMaxPct == null || S.cbMaxPct === '' ? 50 : +S.cbMaxPct; }
      const cbmap = {}, cbmapCod = {}, off = +S.onlineOff || 0;
      const fillMap = (map, offv) => { for (const p of Object.values(d.products)) { if (!p) continue; const ep = effP(d, p); for (const o of Object.values(d.offers)) { if (!o) continue; const a = cbAmt(d, o, ep, ep.price, { qty: 1, off: offv }); if (a > 0) (map[p.id] = map[p.id] || {})[o.id] = a; } } };
      if (S.onlineOn !== false && S.cbOnlineOn !== false) fillMap(cbmap, off);
      if (S.cbCodOn === true) fillMap(cbmapCod, 0);
      out.cbmap = cbmap; out.cbmapCod = cbmapCod;
      return out;
    }
    case '/api/store': {
      const c = String(b.c || ''), id = String(b.id || ''), op = b.op;
      if (!['products', 'supplier', 'reviews', 'support', 'offers'].includes(c) || !id || id.length > 80) fail('Bad request');
      const col = d[c], ex = col[id];
      if (isAdm) {
        if (op === 'put') { const v = { ...(b.d || {}), id }; col[id] = v; }
        else if (op === 'upd') { if (ex) col[id] = { ...ex, ...(b.d || {}), id }; }
        else if (op === 'del') { delete col[id]; }
        else fail('Bad request');
        return { ok: 1 };
      }
      if (op !== 'put') fail('Admin login required', 401);
      hit(d, 'st' + clientIp(req), 20, 6e5);
      const x = b.d || {};
      if (c === 'reviews') {
        if (!d.orders.find(o => String(o.id) === id)) fail('Order not found');
        col[id] = { id, pid: String(x.pid || '').slice(0, 80), stars: Math.min(5, Math.max(1, +x.stars || 5)), text: String(x.text || '').slice(0, 500), name: String(x.name || '').slice(0, 40), t: Date.now(), hide: ex ? !!ex.hide : false, reply: ex ? ex.reply || '' : '' };
        return { ok: 1 };
      }
      if (c === 'support') {
        if (ex) fail('Not allowed');
        col[id] = { id, t: Date.now(), name: String(x.name || '').slice(0, 60), phone: String(x.phone || '').slice(0, 15), cust: C.me || '', oid: String(x.oid || '').slice(0, 20), text: String(x.text || '').slice(0, 800), status: 'New' };
        return { ok: 1 };
      }
      fail('Admin login required', 401);
    }
    case '/api/admin/login': {
      const ip = String((req.headers['x-forwarded-for'] || '').split(',')[0] || 'x').trim(), k = 'adm' + ip, f = d.rl[k] || { n: 0, t: 0 };
      if (f.n >= 8 && Date.now() - f.t < 9e5) fail('Too many attempts. Please wait a few minutes.', 429);
      hit(d, 'admG', 40, 9e5, 'Too many attempts. Please wait a few minutes.');
      const pw = String(b.password || '').slice(0, 200), ok = S.pwh ? await pwOk(pw, S.pwh, '') : eqS(pw, 'admin123');
      if (!ok) { d.rl[k] = { n: f.n + 1, t: Date.now() }; fail('Wrong password', 401); }
      d.rl[k] = { n: 0, t: 0 }; if (S.pwh && !String(S.pwh).startsWith('s1$')) S.pwh = await pwMake(pw); C.setAdmin(true); return { ok: 1, weak: !S.pwh };
    }
    case '/api/admin/logout': C.setAdmin(false); return { ok: 1 };
    case '/api/admin/me': if (!isAdm) fail('Not admin', 401); return { ok: 1, weak: !S.pwh };
    case '/api/admin/password': {
      need(); const cur = String(b.current || ''), nx = String(b.next || '');
      hit(d, 'admP', 10, 9e5);
      if (!(S.pwh ? await pwOk(cur, S.pwh, '') : eqS(cur, 'admin123'))) fail('Current password is wrong');
      if (nx.length < 8 || !/[A-Za-z]/.test(nx) || !/\d/.test(nx) || nx.toLowerCase() === 'admin123') fail('New password must be at least 8 characters with letters and numbers');
      S.pwh = await pwMake(nx); return { ok: 1 };
    }
    case '/api/admin/settings': {
      need(); const n = { ...(b.settings || {}) }; delete n.pwh; delete n.pass;
      d.settings = { ...n, pwh: S.pwh || '', stkTok: S.stkTok, pay: S.pay, onlineOn: S.onlineOn, upi: S.upi, upiName: S.upiName, cbOnlineOn: S.cbOnlineOn, cbCodOn: S.cbCodOn }; return { ok: 1 };
    }
    case '/api/admin/payconf': {
      need(); const p = S.pay || {};
      return { on: S.onlineOn !== false, type: p.type === 'bank' ? 'bank' : 'upi', upi: S.upi || '', upiName: S.upiName || '', bank: p.bank || {}, qr: p.qr || '' };
    }
    case '/api/admin/payconf-save': {
      need(); hit(d, 'admPay', 40, 6e5);
      const p = { ...(S.pay || {}) };
      if (b.type !== undefined) { if (!['upi', 'bank'].includes(b.type)) fail('Bad request'); p.type = b.type; }
      if (b.upi !== undefined) { const u = cut(b.upi, 60).trim(); if (u && !/^[a-zA-Z0-9._-]{2,}@[a-zA-Z0-9.-]{2,}$/.test(u)) fail('Enter a valid UPI ID like name@upi'); S.upi = u; }
      if (b.upiName !== undefined) S.upiName = cut(b.upiName, 60).trim();
      if (b.bank !== undefined) {
        const k = b.bank || {}, acc = String(k.acc || '').replace(/\s/g, ''), ifsc = String(k.ifsc || '').toUpperCase().trim(), holder = cut(k.holder, 60).trim();
        if (acc || ifsc || holder) {
          if (holder.length < 2) fail('Enter the account holder name');
          if (!/^\d{9,18}$/.test(acc)) fail('Enter a valid bank account number (9 to 18 digits)');
          if (!/^[A-Z]{4}0[A-Z0-9]{6}$/.test(ifsc)) fail('Enter a valid IFSC code (like SBIN0001234)');
        }
        p.bank = { holder, bank: cut(k.bank, 60).trim(), acc, ifsc, branch: cut(k.branch, 60).trim() };
      }
      if (b.qr !== undefined) {
        const q = String(b.qr || '');
        if (q && (!/^data:image\/(png|jpeg|webp);base64,[A-Za-z0-9+\/=]+$/.test(q) || q.length > 300000)) fail('The QR image is not valid or is too large');
        p.qr = q;
      }
      S.pay = p;
      if (b.on !== undefined) S.onlineOn = !!b.on;
      if (b.on === true) {
        const bk = p.bank || {};
        if (p.type === 'bank' ? !(bk.holder && bk.acc && bk.ifsc) : !String(S.upi || '').includes('@')) fail(p.type === 'bank' ? 'Add and save your bank account details first, then turn online payment ON' : 'Add and save your UPI ID first, then turn online payment ON');
      }
      return { ok: 1 };
    }
    case '/api/admin/cbconf': {
      need();
      if (b.cbOnlineOn !== undefined) S.cbOnlineOn = !!b.cbOnlineOn;
      if (b.cbCodOn !== undefined) S.cbCodOn = !!b.cbCodOn;
      return { ok: 1 };
    }
    case '/api/admin/sync': need(); return { ok: 1 };
    case '/api/admin/orders': need(); return d.orders.map(orderView);
    case '/api/admin/bank': need(); return { bank: null };
    case '/api/admin/users': need(); return { list: Object.values(d.users).filter(Boolean).map(x => userView(d, x)) };
    case '/api/admin/user-op': {
      need(); let x = b.value; const m = String(b.mobile || ''), op = b.op, uu = d.users[m];
      if (!uu) fail('Account not found');
      if (op === 'block') { uu.blocked = !uu.blocked; lgEv(uu, uu.blocked ? 'Blocked by seller' : 'Unblocked by seller'); }
      else if (op === 'reset') { if (!x) fail('Enter a password'); uu.pw = await lhash(String(x)); lgEv(uu, 'Password reset by seller'); }
      else if (op === 'note') uu.note = String(x || '').slice(0, 300);
      else if (op === 'edit') {
        x = x || {}; uu.prof = uu.prof || {}; const ch = [];
        const set = (k, v, lab) => { if (String(v || '') != String(k === 'name' || k === 'gender' || k === 'dob' ? (uu[k] || (k === 'gender' ? uu.prof.gender : '') || '') : (uu.prof[k] || ''))) ch.push(lab || k); };
        set('name', x.name, 'name'); set('gender', x.gender, 'gender'); set('dob', x.dob, 'date of birth'); set('email', x.email); set('alt', x.alt, 'alternate mobile'); set('city', x.city);
        uu.name = String(x.name || uu.name).slice(0, 60); uu.gender = x.gender || uu.gender; uu.prof.gender = uu.gender; uu.dob = x.dob || uu.dob; uu.prof.dob = uu.dob; uu.prof.email = x.email; uu.prof.alt = x.alt; uu.prof.city = x.city;
        if (ch.length) { lgEv(uu, 'Details edited by seller: ' + ch.join(', ')); uu.up = Date.now(); }
      }
      else if (op === 'del') { delete d.users[m]; delete d.addrs[m]; }
      else fail('Bad request');
      return { ok: 1 };
    }
    case '/api/admin/bulk': { // one-time move of data saved in the owner's browser to the shared database
      need(); const x = b.data || {}; const moved = {};
      for (const c of ['products', 'supplier', 'reviews', 'support']) {
        if (Array.isArray(x[c]) && !Object.keys(d[c]).length) { x[c].forEach(v => { if (v && v.id != null) d[c][String(v.id)] = v; }); moved[c] = x[c].length; }
      }
      if (x.settings && !Object.keys(S).length) { const n = { ...x.settings }; delete n.pass; d.settings = n; moved.settings = 1; }
      const k = x.kkl;
      if (k && !Object.keys(d.users).length && !d.orders.length) {
        Object.assign(d.users, k.users || {}); Object.assign(d.addrs, k.addrs || {});
        (k.orders || []).forEach(o => d.orders.push(o)); d.seq = Math.max(d.seq, +k.seq || 0); moved.users = Object.keys(k.users || {}).length; moved.orders = (k.orders || []).length;
      }
      return { ok: 1, moved };
    }
    case '/api/account/wallet': {
      if (!C.me || !d.users[C.me] || d.users[C.me].blocked) fail('Please login', 401);
      const w = d.wallets[C.me] || { bal: 0, tx: [] };
      const pl = d.orders.filter(o => o.cust === C.me && o.cb && !o.cbd && !o.cbr && o.status !== 'Cancelled' && (o.cb.mode === 'cod' ? (o.pay === 'COD' && !(o.ret && o.ret.status !== 'Rejected')) : (o.pst !== 'Failed' && /Online/.test(o.pay || '')))), pend = pl.reduce((t, o) => t + o.cb.amt, 0), pendList = pl.slice(-10).map(o => ({ id: o.id, amt: o.cb.amt, nm: o.cb.nm, why: o.cb.mode === 'cod' ? (o.dAt ? 'Added on ' + new Date(o.dAt + 7 * 864e5 + 19800000).toISOString().slice(0, 10) + ' if there is no return or issue' : 'Added 7 days after delivery if there is no return or issue') : (o.utr ? 'We are verifying your payment' : 'Waiting for your payment (enter the UTR after paying)') }));
      const pays = Object.values(d.payouts).filter(x => x && x.mobile === C.me).sort((a, b) => b.t - a.t).slice(0, 20).map(x => ({ id: x.id, t: x.t, amt: x.amt, method: x.method, to: x.method === 'upi' ? x.upi : (x.holder + ' \u00b7 A/c ' + String(x.acc).replace(/.(?=.{4})/g, 'X') + ' \u00b7 ' + x.ifsc), st: x.st, ref: x.ref || '', note: x.note || '' }));
      return { bal: w.bal || 0, pend, pendList, tx: (w.tx || []).slice(0, 25), payouts: pays, min: +S.minPayout || 10 };
    }
    case '/api/account/payout': {
      if (!C.me || !d.users[C.me] || d.users[C.me].blocked) fail('Please login', 401);
      const w = d.wallets[C.me] || { bal: 0, tx: [] }, amt = Math.floor(+b.amt || 0), min = +S.minPayout || 10, method = b.method === 'bank' ? 'bank' : 'upi';
      if (amt < min) fail('Minimum withdrawal is \u20b9' + min);
      if (amt > (w.bal || 0)) fail('You only have \u20b9' + Math.floor(w.bal || 0) + ' available');
      if (Object.values(d.payouts).filter(x => x && x.mobile === C.me && x.st === 'Requested').length >= 3) fail('You already have 3 withdrawals being processed. Please wait for them.');
      const rec = { id: 'W' + Date.now().toString(36).toUpperCase(), t: Date.now(), mobile: C.me, name: d.users[C.me].name || '', amt, method, st: 'Requested', ref: '', note: '' };
      if (method === 'upi') { const upi = String(b.upi || '').trim(); if (!/^[a-zA-Z0-9._-]{2,}@[a-zA-Z0-9.-]{2,}$/.test(upi)) fail('Enter a valid UPI ID like name@upi'); rec.upi = upi; }
      else { const acc = String(b.acc || '').replace(/\s/g, ''), ifsc = String(b.ifsc || '').toUpperCase().trim(), holder = cut(b.holder, 60).trim(); if (holder.length < 2) fail('Enter the account holder name'); if (!/^\d{9,18}$/.test(acc)) fail('Enter a valid bank account number'); if (!/^[A-Z]{4}0[A-Z0-9]{6}$/.test(ifsc)) fail('Enter a valid IFSC code (like SBIN0001234)'); Object.assign(rec, { holder, acc, ifsc }); }
      w.bal -= amt; w.tx = w.tx || []; w.tx.unshift({ t: Date.now(), k: 'withdraw', a: -amt, n: 'Withdrawal requested (' + rec.id + ')' }); w.tx = w.tx.slice(0, 60);
      d.wallets[C.me] = w; d.payouts[rec.id] = rec; return { ok: 1, id: rec.id };
    }
    case '/api/admin/payouts': need(); return { list: Object.values(d.payouts).filter(Boolean).sort((a, b) => b.t - a.t).slice(0, 200) };
    case '/api/admin/payout-op': {
      need(); const x = d.payouts[String(b.id || '')]; if (!x) fail('Request not found'); if (x.st !== 'Requested') fail('This request is already ' + x.st);
      if (b.op === 'paid') { x.st = 'Paid'; x.ref = cut(b.ref, 60); x.tp = Date.now(); }
      else if (b.op === 'reject') { x.st = 'Rejected'; x.note = cut(b.note, 120); x.tp = Date.now(); const w = d.wallets[x.mobile] || (d.wallets[x.mobile] = { bal: 0, tx: [] }); w.bal += x.amt; w.tx.unshift({ t: Date.now(), k: 'refund', a: x.amt, n: 'Withdrawal ' + x.id + ' was not paid' + (x.note ? ': ' + x.note : '') + '. Amount returned to your wallet.' }); w.tx = w.tx.slice(0, 60); }
      else fail('Bad request');
      return { ok: 1 };
    }
    case '/api/admin/ai-desc': need(); return await aiDesc(b, S);
    case '/api/admin/stocktoken': need(); if (!S.stkTok) S.stkTok = rndT() + rndT(); return { tok: S.stkTok };
    case '/api/verify': case '/api/failed': return { ok: 1 };
  }
  return undefined;
}



// ---------- cashback offers, wallet and payouts ----------
function effP(d, p) {
  const n = Date.now(), f = (d.settings.fests || []).find(x => x.s <= n && n < x.e);
  if (!f || !(+f.d > 0)) return p;
  return { ...p, price: Math.max(1, Math.round(p.price * (1 - f.d / 100))), mrp: p.price };
}
// Cashback is always limited by YOUR profit so it can never cause a loss.
// profit = selling price - your cost - online discount; cashback <= (max % of profit, default 50)
function cbAmt(d, o, p, amt, ctx) {
  const sup = d.supplier[p.id], cost = +(sup && sup.cost) || 0, qty = (ctx && ctx.qty) || 1, off = (ctx && ctx.off) || 0;
  if (!(cost > 0)) return 0;
  const profit = amt - cost * qty - off;
  if (profit <= 0) return 0;
  if (o.scope === 'sel' && !(o.pids || []).map(String).includes(String(p.id))) return 0;
  if (+o.min > 0 && amt < +o.min) return 0;
  const mp = d.settings.cbMaxPct == null || d.settings.cbMaxPct === '' ? 50 : Math.min(100, Math.max(0, +d.settings.cbMaxPct));
  let c = o.type === 'prof' ? Math.floor(profit * (+o.val || 0) / 100) : o.type === 'pct' ? Math.floor(amt * (+o.val || 0) / 100) : Math.floor(+o.val || 0);
  if (o.type === 'pct' && +o.cap > 0) c = Math.min(c, Math.floor(+o.cap));
  c = Math.min(c, Math.floor(profit * mp / 100), amt);
  return c > 0 ? c : 0;
}
function cbFor(d, p, amt, now, ctx) {
  let best = null;
  for (const o of Object.values(d.offers)) {
    if (!o || o.on === false) continue;
    if (o.s && now < o.s) continue;
    if (o.e && now > o.e) continue;
    const c = cbAmt(d, o, p, amt, ctx);
    if (c > 0 && (!best || c > best.amt)) best = { amt: c, id: o.id, nm: String(o.name || 'Cashback').slice(0, 60) };
  }
  return best;
}
function settleCashback(d) {
  const now = Date.now();
  for (const o of d.orders) {
    if (!o.cb || !o.cust || !(o.cb.amt > 0)) continue;
    const cod = o.cb.mode === 'cod';
    const ok = cod
      ? (o.pay === 'COD' && o.status === 'Delivered' && +o.dAt > 0 && now - o.dAt >= 7 * 864e5 && !(o.ret && o.ret.status !== 'Rejected'))
      : (/Online/.test(o.pay || '') && o.pst === 'Verified' && o.status !== 'Cancelled' && !(o.ret && o.ret.status === 'Refunded'));
    const gone = o.status === 'Cancelled' || (o.ret && o.ret.status === 'Refunded');
    if (ok && !o.cbd) {
      const w = d.wallets[o.cust] || (d.wallets[o.cust] = { bal: 0, tx: [] });
      o.cbd = now; w.bal += o.cb.amt; w.tx.unshift({ t: now, k: 'credit', a: o.cb.amt, n: 'Cashback: ' + o.cb.nm + ' (Order #' + o.id + ')' + (cod ? ' - 7 days after delivery' : '') }); w.tx = w.tx.slice(0, 60);
    } else if (o.cbd && !o.cbr && gone) {
      const w = d.wallets[o.cust] || (d.wallets[o.cust] = { bal: 0, tx: [] });
      o.cbr = now;
      if (o.ret && o.ret.status === 'Refunded' && +o.ret.cbDed > 0) w.tx.unshift({ t: now, k: 'reverse', a: 0, n: 'Cashback \u20b9' + o.cb.amt + ' was deducted from your refund (Order #' + o.id + ')' });
      else { w.bal -= o.cb.amt; w.tx.unshift({ t: now, k: 'reverse', a: -o.cb.amt, n: 'Cashback reversed: Order #' + o.id + ' was cancelled or returned' }); }
      w.tx = w.tx.slice(0, 60);
    }
  }
}
function templateDesc(o, hint, SS) {
  const on = !SS || SS.cbOnlineOn !== false, cod = !!SS && SS.cbCodOn === true;
  const head = o.type === 'prof' ? 'cashback' : o.type === 'pct' ? (o.val + '% cashback' + (+o.cap > 0 ? ' (up to \u20b9' + o.cap + ')' : '')) : ('\u20b9' + o.val + ' cashback');
  const till = o.e ? new Date(o.e + 19800000).toISOString().slice(0, 10) : '';
  const L = ['How to get ' + head + ' \u2013 ' + (o.name || 'Cashback offer'),
    '1. Login to your account (cashback is added to your account).',
    '2. Choose any product that shows the \ud83c\udf81 cashback tag and add it to cart.'];
  let n = 3;
  if (on) L.push((n++) + '. Online cashback: choose "Pay Online (UPI)", pay, then enter the 12-digit UTR number from your UPI app. After we verify your payment, the cashback is added to your Balance.');
  if (cod) L.push((n++) + '. Cash on Delivery cashback: choose "Cash on Delivery". If you keep the product for 7 days after delivery, with no return and no issue, the cashback is added to your Balance.');
  L.push((n++) + '. Open your Balance page and withdraw it to your bank account or UPI ID. Money reaches you within 24 to 72 hours.');
  L.push((+o.min > 0 ? 'Minimum order: \u20b9' + o.min + '. ' : '') + 'Cashback is for ' + (on && cod ? 'online payments and Cash on Delivery orders' : cod ? 'Cash on Delivery orders only' : 'online payments only') + (till ? '. Offer valid till ' + till + '.' : '.') + ' If a product is returned for any problem, the cashback amount is ' + (on ? 'deducted from your refund' : 'not given') + (on && cod ? ' (online) or not given (Cash on Delivery)' : '') + '.');
  return L.join('\n');
}
async function aiDesc(b, SS) {
  const o = b.offer || {}, hint = cut(b.prompt, 600), base = templateDesc(o, hint, SS), on = !SS || SS.cbOnlineOn !== false, cod = !!SS && SS.cbCodOn === true, key = process.env.ANTHROPIC_API_KEY;
  if (!key) return { text: base, ai: false, note: 'AI key not set on Vercel (add ANTHROPIC_API_KEY), so the built-in writer was used.' };
  const facts = 'Offer name: ' + cut(o.name, 60) + '\nCashback: ' + (o.type === 'prof' ? 'a different amount for every product, shown on the product page' : o.type === 'pct' ? o.val + '% of product price' + (+o.cap > 0 ? ', maximum \u20b9' + o.cap : '') : '\u20b9' + o.val + ' per product') + '\nMinimum order: ' + (+o.min > 0 ? '\u20b9' + o.min : 'none') + '\nValid till: ' + (o.e ? new Date(o.e + 19800000).toISOString().slice(0, 16).replace('T', ' ') + ' India time' : 'no end date') + '\nApplies to: ' + (o.scope === 'sel' ? 'selected products' : 'all products') + '\nRules: customer must be logged in; ' + (on ? 'online cashback: choose Pay Online (UPI), pay, enter the 12-digit UTR, the seller verifies the payment, then the cashback is added to the customer Balance; ' : '') + (cod ? 'Cash on Delivery cashback: added to the Balance 7 days after delivery, only if the product is not returned and there is no issue; ' : '') + (!cod ? 'Cash on Delivery orders get no cashback; ' : '') + (!on ? 'online payments get no cashback; ' : '') + 'the Balance can be withdrawn to a bank account or UPI ID in 24 to 72 hours; if a product is returned for any problem, ' + (on ? 'the cashback amount is deducted from the refund' : 'no cashback is given') + '.';
  try {
    const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' }, body: JSON.stringify({ model: process.env.ANTHROPIC_MODEL || 'claude-haiku-5-5', max_tokens: 800, system: 'You write short, friendly, accurate instructions for customers of a small Indian online shop, explaining how to get a cashback offer. Use ONLY the facts given; never invent amounts, dates or rules. Plain text only (no markdown symbols), a one-line title then numbered steps, at most 8 short lines. Follow the shop owner instruction about language and style.', messages: [{ role: 'user', content: 'Facts:\n' + facts + '\n\nShop owner instruction: ' + (hint || 'Write simple steps in English.') }] }) });
    const j = await r.json(); const t = (j.content || []).map(x => x.text || '').join('').trim();
    if (!t) throw new Error((j.error && j.error.message) || 'empty answer');
    return { text: t.slice(0, 1500), ai: true };
  } catch (e) { return { text: base, ai: false, note: 'AI was not available (' + cut(e.message, 80) + '), so the built-in writer was used.' }; }
}

// ---------- visitor analytics (anonymous id; no raw IP stored) ----------
const dayKey = (t) => new Date((t || Date.now()) + 19800000).toISOString().slice(0, 10); // India time
const cut = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f]/g, ' ').slice(0, n);
const BOT = /bot|crawl|spider|preview|facebookexternalhit|slurp|headless|lighthouse/i;
async function track(req, b) {
  const ua = String(req.headers['user-agent'] || '');
  if (BOT.test(ua)) return { ok: 1 };
  const v = String(b.v || '');
  if (!/^[a-z0-9]{6,32}$/.test(v)) fail('Bad request');
  const evs = Array.isArray(b.ev) ? b.ev.slice(0, 40) : [];
  if (!evs.length) return { ok: 1 };
  const ip = String((req.headers['x-forwarded-for'] || '').split(',')[0] || 'x').trim();
  const minute = Math.floor(Date.now() / 60000);
  const pre = await rcmd([['HGET', 'kk:vis', v], ['INCR', 'kk:rl:' + ip + ':' + minute], ['EXPIRE', 'kk:rl:' + ip + ':' + minute, 120]]);
  if (pre[1] > 90) fail('Too many requests', 429);
  const old = parse(pre[0]);
  const c = b.ctx || {};
  const dec = x => { try { return decodeURIComponent(x || ''); } catch (e) { return x || ''; } };
  const city = cut(dec(req.headers['x-vercel-ip-city']), 40), reg = cut(req.headers['x-vercel-ip-country-region'], 20), cty = cut(req.headers['x-vercel-ip-country'], 4);
  const rec = old || { id: v, first: Date.now(), n: 0, pg: 0, ck: 0, acts: [] };
  const isNew = !old;
  Object.assign(rec, { last: Date.now(), dev: cut(c.dev, 40), os: cut(c.os, 24), br: cut(c.br, 24), lang: cut(c.lang, 12), scr: cut(c.scr, 14), net: cut(c.net, 8), tz: cut(c.tz, 32), city: city || rec.city || '', reg: reg || rec.reg || '', cty: cty || rec.cty || '' });
  if (c.src) rec.src = cut(c.src, 40);
  if (b.name) { rec.name = cut(b.name, 60); rec.mobile = cut(b.mobile, 15); }
  const day = dayKey(), dk = 'kk:d:' + day, cmds = [], zs = new Set(), where = [rec.city, rec.reg].filter(Boolean).join(', ') || 'Unknown';
  const z = (k, m) => { if (m) { cmds.push(['ZINCRBY', 'kk:z:' + k, 1, cut(m, 60)]); zs.add(k); } };
  const feed = [];
  for (const e of evs) {
    const t = Math.min(Date.now(), Math.max(Date.now() - 36e5, +e.t || Date.now())), type = cut(e.e, 12), pg = cut(e.p, 30), d = cut(e.d, 60), f = cut(e.f, 30);
    if (!['visit', 'view', 'click', 'search', 'photo_search'].includes(type)) continue;
    if (type === 'visit') {
      rec.n++; cmds.push(['HINCRBY', dk, 'visits', 1], ['PFADD', 'kk:u:' + day, v], ['HINCRBY', 'kk:tot', 'visits', 1]);
      z('src', rec.src || 'Direct'); z('dev', rec.dev || rec.os || 'Unknown'); z('os', rec.os); z('city', where); z('lang', rec.lang);
    } else if (type === 'view') {
      rec.pg++; rec.lastp = pg + (d ? ' ' + d : ''); cmds.push(['HINCRBY', dk, 'views', 1]); z('page', pg);
      if (pg === 'prod' && d) { z('prod', d); cmds.push(['HINCRBY', 'kk:tot', 'prod_view', 1]); }
      if (pg === 'review') cmds.push(['HINCRBY', 'kk:tot', 'checkout', 1]);
      if (pg === 'done') cmds.push(['HINCRBY', 'kk:tot', 'order', 1]);
    } else if (type === 'click') {
      rec.ck++; cmds.push(['HINCRBY', dk, 'clicks', 1]); z('click', f || d);
      if (/addCart/.test(f)) cmds.push(['HINCRBY', 'kk:tot', 'add_cart', 1]);
    } else if (type === 'search') { z('search', d.toLowerCase()); cmds.push(['HINCRBY', 'kk:tot', 'search', 1]); }
    else if (type === 'photo_search') cmds.push(['HINCRBY', 'kk:tot', 'photo_search', 1]);
    rec.acts.unshift({ t, e: type, p: pg, d: d || f });
    feed.push(JSON.stringify({ t, v: v.slice(0, 6), vf: v, name: rec.name || '', city: rec.city, e: type, p: pg, d: d || f }));
  }
  rec.acts = rec.acts.slice(0, 14);
  if (isNew) cmds.push(['HINCRBY', 'kk:tot', 'visitors', 1]);
  cmds.push(['HSET', 'kk:vis', v, JSON.stringify(rec)], ['EXPIRE', dk, 7776000], ['EXPIRE', 'kk:u:' + day, 7776000]);
  feed.forEach(f => cmds.push(['LPUSH', 'kk:ev', f]));
  cmds.push(['LTRIM', 'kk:ev', 0, 299]);
  zs.forEach(k => cmds.push(['ZREMRANGEBYRANK', 'kk:z:' + k, 0, -501]));
  await rcmd(cmds);
  return { ok: 1 };
}
// KK Smart Pricing: decides YOUR profit in rupees (not a percentage) from the product's cost, category, rating and competition.
// It is a rule-based assistant (price bands + market signals), not a trained AI model. Adjust the limits in the settings.
const KKPrice = (() => {
  const BANDS = [[99, 45], [149, 55], [199, 65], [299, 80], [399, 95], [499, 110], [699, 130], [999, 160], [1499, 200], [1e9, 250]];
  const CAT = { Jewellery: 1.3, Sarees: 1.1, Lehengas: 1.15, Home: 1.1, Lights: 1.1, Watches: 1.15, Bags: 1.1, Dresses: 1.05, Footwear: 1.0, Kurtis: 1.0, Tops: 1.0, Jeans: 1.0, Shirts: 1.0, Toys: 0.95, 'T-Shirts': 0.95, Bottomwear: 0.95, Leggings: 0.9 };
  const BARRIERS = [99, 149, 199, 249, 299, 349, 399, 499, 599, 699, 799, 999, 1299, 1499, 1999];   // prices customers feel are "under X"
  const UNDER = [99, 149, 199, 249, 299, 399, 499, 599, 799, 999, 1499, 1999];
  const TIP = {
    Kurtis: 'Post a 15-second try-on video, add a size chart, and share it on WhatsApp status in the evening (7 to 9 pm).',
    Tops: 'Post a 15-second try-on video, add a size chart, and share it on WhatsApp status in the evening (7 to 9 pm).',
    Dresses: 'Show it worn (short video) and name the occasion: party, office or festival.',
    Sarees: 'Show the draping and the pallu in daylight, and mention the occasion (festival, wedding, daily wear).',
    Lehengas: 'Show the full look and the dupatta, and push it before wedding and festival seasons.',
    Jewellery: 'Take close-up photos on a plain background and sell it as a gift (birthday, anniversary).',
    Home: 'Show before and after photos and the exact size, and sell sets or pairs.',
    Lights: 'Post a short video with the light switched on in a dark room.',
    Footwear: 'Show the sole and the size guide, and offer free size exchange.',
    Bags: 'Show what fits inside (phone, bottle, wallet) in one photo.',
    Toys: 'Show a child playing with it and mention the age group.',
  };
  const bayes = (r, n) => (n * r + 40 * 3.9) / (n + 40);
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const charm = p => { const x = Math.ceil(p); return x + (9 - x % 10); };      // next price ending in 9
  function pick(cost, profit, min, useCharm) {
    const raw = cost + profit;
    if (!useCharm) return Math.round(raw);
    let p = charm(raw);
    for (const b of BARRIERS) if (b < p && p - b <= 10 && b - cost >= min) { p = b; break; }   // 209 -> 199
    return Math.max(p, charm(cost + min));                                                        // never below the minimum profit
  }
  function suggest(o, s) {
    const cost = Math.round(+o.cost || 0);
    if (!(cost > 0)) return null;
    s = Object.assign({ mode: 'smart', style: 'balanced', min: 40, max: 300, fixed: 0, charm: true }, s || {});
    s.min = Math.max(1, +s.min || 40); s.max = Math.max(s.min, +s.max || 300);
    const reasons = [];
    let f = 1; const base = BANDS.find(b => cost <= b[0])[1];
    reasons.push('Price band: products near \u20b9' + cost + ' usually carry about \u20b9' + base + ' profit.');
    const cf = CAT[o.cat]; if (cf && cf !== 1) { f *= cf; reasons.push((o.cat || 'This category') + (cf > 1 ? ' customers accept a little more profit.' : ' is very price-sensitive, so profit is kept lower.')); }
    if (o.rating && o.reviews >= 30) {
      const b = bayes(o.rating, o.reviews);
      if (b >= 4.3) { f *= 1.15; reasons.push('Highly rated product, so a slightly higher profit is fine.'); }
      else if (b >= 4.0) f *= 1.05;
      else if (b < 3.8) { f *= 0.85; reasons.push('Lower rated product: keep the price low and expect more returns.'); }
    }
    const sp = (o.simPrices || []).filter(x => x > 0).sort((a, b) => a - b);
    if (sp.length >= 2) {
      const med = sp[Math.floor(sp.length / 2)];
      if (cost > med * 1.2) { f *= 0.9; reasons.push('Similar products cost less (middle price \u20b9' + med + '), so stay competitive.'); }
      else if (cost < med * 0.8) { f *= 1.1; reasons.push('Cheaper than similar products (middle price \u20b9' + med + '), so there is room for more profit.'); }
    }
    const mk = m => {
      const pr = s.mode === 'fixed' && s.fixed > 0 ? s.fixed : clamp(Math.round(base * f * m), s.min, s.max);
      const price = pick(cost, pr, s.min, s.charm); return { price, profit: price - cost };
    };
    const fast = mk(0.75), best = mk(1), max = mk(1.3);
    if (fast.price > best.price) Object.assign(fast, best);
    if (max.price < best.price) Object.assign(max, best);
    const chosen = s.style === 'fast' ? fast : s.style === 'max' ? max : best;
    return { cost, price: chosen.price, profit: chosen.profit, options: { fast, best, max }, range: [fast.price, max.price], reasons, base };
  }
  function marketing(o, r, shopUrl) {
    const price = r.price, profit = r.profit, tips = [];
    const under = UNDER.find(b => b > price);
    if (under) tips.push('Show it as "Under \u20b9' + under + '" in your posts and category tags.');
    const cb = Math.max(5, Math.round(profit * 0.2 / 5) * 5);
    tips.push('An online-payment cashback of \u20b9' + cb + ' still leaves you \u20b9' + (profit - cb) + ' profit.');
    const bd = Math.max(10, Math.round(profit * 0.3 / 5) * 5);
    tips.push('Offer "Buy 2 for \u20b9' + (2 * price - bd) + '" (\u20b9' + bd + ' off). Your profit on two is still \u20b9' + (2 * profit - bd) + '.');
    tips.push(TIP[o.cat] || 'Post 3 clear photos with the price, and say how many pieces are left.');
    tips.push('Write "Cash on Delivery available" in every post. It removes the biggest worry of new customers.');
    if (r.range[0] < price) tips.push('If it does not sell in a week, drop to \u20b9' + r.range[0] + ' (profit \u20b9' + r.options.fast.profit + ').');
    const caption = '\u2728 ' + (o.name || 'New arrival') + '\nOnly \u20b9' + price + (under ? ' (under \u20b9' + under + ')' : '') + '\n' + (o.sizes ? 'Sizes: ' + o.sizes + '\n' : '') + 'Cash on Delivery available\n' + (shopUrl ? 'Order: ' + shopUrl : 'Message me to order');
    return { tips, caption };
  }
  return { suggest, marketing, bayes };
})();

// ---------- AI assistant: live commentary, ideas, market price, reminders (rule-based; Claude adds ideas when a key is set) ----------
async function assist(d, b) {
  const now = Date.now(), S = d.settings || {}, shop = S.shop || 'our shop', origin = /^https?:\/\/[^\s]{3,80}$/.test(String(b.origin || '')) ? String(b.origin) : '';
  const r = await rcmd([['LRANGE', 'kk:ev', 0, 149], ['ZREVRANGE', 'kk:z:search', 0, 19, 'WITHSCORES'], ['HGETALL', 'kk:vis']]);
  const hh = a => { const o = {}; for (let i = 0; i < (a || []).length; i += 2) o[a[i]] = a[i + 1]; return o; };
  const feed = (r[0] || []).map(parse).filter(Boolean), sa = r[1] || [], searches = [];
  for (let i = 0; i < sa.length; i += 2) searches.push([String(sa[i]), +sa[i + 1]]);
  const vis = Object.values(hh(r[2])).map(parse).filter(Boolean);
  const visBy = id => vis.find(x => x.id === id || (id && String(x.id).startsWith(String(id))));
  const prod = id => d.products[id];
  const money = n => '\u20b9' + Math.round(n);
  const who = e => e.name ? e.name : (e.city ? 'A visitor from ' + e.city : 'A visitor');
  const ago = t => { const m = Math.round((now - t) / 60000); return m < 1 ? 'just now' : m < 60 ? m + ' min ago' : Math.round(m / 60) + ' h ago'; };
  const live = [], tips = [];
  for (const e of feed.slice(0, 80)) {
    if (now - e.t > 40 * 60000 || live.length >= 25) continue;
    let icon = '', text = '', lvl = 'info';
    if (e.e === 'view' && e.p === 'prod') { const p = prod(e.d); if (!p) continue; icon = '\ud83d\udc40'; text = who(e) + ' is looking at ' + p.name + ' (' + money(p.price) + ')'; }
    else if (e.e === 'click' && /addCart/.test(e.d || '')) { const nm = String(e.d).split(':').slice(1).join(':') || 'a product'; icon = '\ud83d\uded2'; lvl = 'hot'; text = who(e) + ' added ' + nm + ' to the cart'; }
    else if (e.e === 'view' && e.p === 'review') { icon = '\u23f3'; lvl = 'hot'; text = who(e) + ' is at checkout'; }
    else if (e.e === 'view' && e.p === 'done') { icon = '\ud83c\udf89'; lvl = 'good'; text = who(e) + ' placed an order'; }
    else if (e.e === 'search' && e.d) { icon = '\ud83d\udd0e'; text = who(e) + ' searched "' + e.d + '"'; }
    else continue;
    live.push({ id: e.t + '-' + e.v + '-' + e.e + '-' + (e.d || e.p), t: e.t, icon, text, lvl });
  }
  const day = dayKey(now);
  // 1) checkout started but no order -> reminder
  const rev = {}, done = {};
  for (const e of feed) {
    if (now - e.t > 6 * 3600000) continue; const k = e.vf || e.v;
    if (e.e === 'view' && e.p === 'review') rev[k] = Math.max(rev[k] || 0, e.t);
    if (e.e === 'view' && e.p === 'done') done[k] = Math.max(done[k] || 0, e.t);
  }
  for (const k of Object.keys(rev)) {
    if (now - rev[k] < 10 * 60000 || (done[k] && done[k] >= rev[k])) continue;
    const rec = visBy(k) || {}, first = String(rec.name || '').split(' ')[0] || 'there', mob = String(rec.mobile || '').replace(/\D/g, '').slice(-10);
    const msg = 'Hi ' + first + ', you did not finish your order at ' + shop + '. Order today and pay on delivery if you like (Cash on Delivery is available). Need any help? Just reply here.';
    tips.push({ id: 'ab-' + k + '-' + Math.floor(rev[k] / 3600000), lvl: 'hot', icon: '\u23f3', text: (rec.name || 'A visitor') + (rec.city ? ' (' + rec.city + ')' : '') + ' reached checkout ' + ago(rev[k]) + ' but did not order.' + (mob.length === 10 ? '' : ' (Not logged in, so no phone number to message.)'), copy: mob.length === 10 ? msg : '', wa: mob.length === 10 ? 'https://wa.me/91' + mob + '?text=' + encodeURIComponent(msg) : '' });
  }
  // 2) products people look at but nobody buys, with a market-based price
  const views = {}; feed.forEach(e => { if (e.e === 'view' && e.p === 'prod' && prod(e.d)) views[e.d] = (views[e.d] || 0) + 1; });
  const sold7 = id => d.orders.filter(o => o.pid == id && o.status !== 'Cancelled' && now - o.t < 7 * 864e5).length;
  Object.keys(views).sort((a, b) => views[b] - views[a]).slice(0, 4).forEach(id => {
    const p = prod(id), sup = d.supplier[id], n = views[id];
    if (n < 2) return;
    const adv = sup && sup.cost > 0 ? KKPrice.suggest({ cost: sup.cost, cat: p.cat }, { min: 40, max: 300 }) : null, none = sold7(id) === 0;
    let txt = '\ud83d\udd25 ' + p.name + ' got ' + n + ' views' + (none ? ' but no order this week.' : '.');
    let copy = '';
    if (adv) {
      const mk = KKPrice.marketing({ cat: p.cat, name: p.name, sizes: p.sizes }, { ...adv, price: Math.min(p.price, adv.range[1]) }, origin);
      txt += ' Market-based price: ' + money(adv.range[0]) + ' to ' + money(adv.range[1]) + ' (best ' + money(adv.options.best.price) + '); you charge ' + money(p.price) + '.';
      if (none && p.price > adv.options.best.price) txt += ' Try ' + money(adv.options.best.price) + ' or a 24-hour flash price of ' + money(adv.options.fast.price) + ' (profit ' + money(adv.options.fast.profit) + ').';
      else if (none) txt += ' Try a 24-hour flash price of ' + money(adv.options.fast.price) + ' (profit ' + money(adv.options.fast.profit) + ') or add cashback.';
      copy = mk.caption;
    }
    tips.push({ id: 'hot-' + id + '-' + day, lvl: none ? 'hot' : 'info', icon: '\ud83d\udcb0', text: txt, copy });
  });
  // 3) best seller
  const cnt = {}; d.orders.forEach(o => { if (o.status !== 'Cancelled' && now - o.t < 14 * 864e5) cnt[o.pid] = (cnt[o.pid] || 0) + 1; });
  const best = Object.keys(cnt).sort((a, b) => cnt[b] - cnt[a])[0];
  if (best && cnt[best] >= 2 && prod(best)) tips.push({ id: 'best-' + best + '-' + day, lvl: 'good', icon: '\u2b50', text: prod(best).name + ' sold ' + cnt[best] + ' times in 14 days. Keep stock ready and post it again today.' });
  // 4) product ideas: what customers search for but you do not sell
  const ideas = [];
  searches.forEach(([term, n]) => {
    const w = term.toLowerCase().split(/\s+/).filter(x => x.length > 2);
    if (!w.length) return;
    if (!Object.values(d.products).some(p => p && w.every(x => (p.name + ' ' + (p.cat || '')).toLowerCase().includes(x)))) ideas.push({ term, n });
  });
  ideas.slice(0, 5).forEach(i => tips.push({ id: 'idea-' + i.term + '-' + day, lvl: 'idea', icon: '\ud83d\udca1', text: 'Product idea: ' + i.n + ' search(es) for "' + i.term + '" but you have no matching product. Find it on Meesho and add it with the extension.' }));
  const five = vis.filter(x => now - x.last < 300000).length;
  return { now, online: five, live, tips: tips.slice(0, 14), ideas: ideas.slice(0, 8) };
}
async function assistAI(d, b) {
  const a = await assist(d, b), key = process.env.ANTHROPIC_API_KEY;
  const facts = a.tips.map(t => '- ' + t.text).join('\n') + '\nVisitors online now: ' + a.online + '\nRecent activity:\n' + a.live.slice(0, 10).map(t => '- ' + t.text).join('\n');
  const base = a.tips.length ? a.tips.map((t, i) => (i + 1) + '. ' + t.text).join('\n') : 'No suggestions yet. They appear when customers visit and click your products.';
  if (!key) return { text: base, ai: false, note: 'AI key not set on Vercel (add ANTHROPIC_API_KEY), so these are the built-in suggestions.' };
  try {
    const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' }, body: JSON.stringify({ model: process.env.ANTHROPIC_MODEL || 'claude-haiku-5-5', max_tokens: 700, system: 'You are a practical sales and marketing advisor for a small Indian online shop. Use ONLY the facts given; never invent numbers, customers or products. Reply with at most 5 short numbered actions the owner can do today (pricing, a WhatsApp or Instagram post, a cashback or flash-sale idea, or a product to add). Plain text, no markdown symbols. Follow the language the owner asks for.', messages: [{ role: 'user', content: 'Shop facts:\n' + facts + '\n\nOwner request: ' + (cut(b.prompt, 300) || 'Give me ideas for today in simple English.') }] }) });
    const j = await r.json(), t = (j.content || []).map(x => x.text || '').join('').trim();
    if (!t) throw new Error((j.error && j.error.message) || 'empty answer');
    return { text: t.slice(0, 1800), ai: true };
  } catch (e) { return { text: base, ai: false, note: 'AI was not available (' + cut(e.message, 80) + '), so these are the built-in suggestions.' }; }
}

// ---------- voice assistant brain + Meesho add-queue ----------
const hashObj = a => { const o = {}; for (let i = 0; i < (a || []).length; i += 2) o[a[i]] = a[i + 1]; return o; };
const mLink = t => { const m = String(t || '').match(/https?:\/\/(?:www\.)?meesho\.com(?:\/[^\s"'<>]*?)?\/p\/([A-Za-z0-9]+)[^\s"'<>]*/i); return m ? { link: m[0].split(/[?#]/)[0], mid: m[1] } : null; };
async function impqList() { const r = await rcmd([['HGETALL', 'kk:impq']]); return Object.values(hashObj(r[0])).map(parse).filter(Boolean).filter(x => Date.now() - x.t < 3 * 864e5).sort((a, b) => b.t - a.t).slice(0, 20); }
async function impqAdd(links, st0) {
  const now = Date.now(), cur = await impqList(), out = [], cmds = [];
  for (const l of (links || []).slice(0, 5)) {
    const m = mLink(l); if (!m) continue;
    if (cur.some(x => x.mid === m.mid && ['preview', 'review', 'queued'].includes(x.st)) || out.some(x => x.mid === m.mid)) { out.push({ ...m, dup: true }); continue; }
    const it = { id: now.toString(36) + Math.random().toString(36).slice(2, 6), link: m.link, mid: m.mid, t: now, st: st0 === 'queued' ? 'queued' : 'preview' };
    cmds.push(['HSET', 'kk:impq', it.id, JSON.stringify(it)]); out.push(it);
  }
  if (cmds.length) { cmds.push(['EXPIRE', 'kk:impq', 604800]); await rcmd(cmds); }
  return out;
}
async function voiceBrain(d, b) {
  const text = cut(b.text, 400).trim(), t = text.toLowerCase(), now = Date.now(), S = d.settings || {};
  const hi = /^hi/i.test(String(b.lang || '')) || /[\u0900-\u097f]/.test(text);
  const L = (en, h) => hi ? h : en, money = n => '\u20b9' + Math.round(n);
  const R = (reply, extra) => ({ reply, ...(extra || {}) });
  const has = re => re.test(t);
  const links = (Array.isArray(b.links) ? b.links : []).concat(mLink(text) ? [text] : []);
  const isAdd = has(/(\badd\b|\bimport\b|\bupload\b|\bsave\b|daal|dalo|\bjod|जोड़|जोड|डाल|एड)/) && has(/(meesho|mishoo|meeso|मीशो|मिशो|product|प्रोडक्ट|link|लिंक)/) && !has(/stock|स्टॉक/);
  if (isAdd || (links.length && !has(/stock|स्टॉक/))) {
    if (!links.length) return R(L('Copy the Meesho product link first: open the product in the Meesho app, tap Share, then Copy link. Then say add Meesho product again, or paste the link below.', 'पहले मीशो प्रोडक्ट का लिंक कॉपी करें: मीशो ऐप में प्रोडक्ट खोलें, शेयर दबाएं, फिर लिंक कॉपी करें। फिर कहें: मीशो प्रोडक्ट जोड़ो। या नीचे लिंक पेस्ट करें।'), { need: 'link' });
    const ask = b.confirm !== false, added = await impqAdd(links, ask ? 'preview' : 'queued'), fresh = added.filter(x => !x.dup);
    if (!fresh.length) return R(added.length ? L('That product is already waiting in the queue.', 'यह प्रोडक्ट पहले से कतार में है।') : L('I could not find a Meesho product link in that. Copy the link from the Meesho app and try again.', 'इसमें मीशो प्रोडक्ट का लिंक नहीं मिला। मीशो ऐप से लिंक कॉपी करके फिर कोशिश करें।'), added.length ? { queued: 0 } : { need: 'link' });
    return R(ask
      ? L('Okay. First I will check ' + (fresh.length > 1 ? 'these products' : 'this product') + ': customer rating, reviews, price and your profit. Keep the Auto-add page of your KK extension open on your laptop. Then I will tell you why it is good or not, and ask you if I should add it.', 'ठीक है। पहले मैं ' + (fresh.length > 1 ? 'इन प्रोडक्ट' : 'इस प्रोडक्ट') + ' को जाँचूँगी: ग्राहकों की रेटिंग, रिव्यू, कीमत और आपका मुनाफा। अपने लैपटॉप पर एक्सटेंशन का ऑटो-ऐड पेज खुला रखिए। फिर मैं बताऊँगी कि यह अच्छा है या नहीं, और आपसे पूछूँगी कि जोड़ दूँ या नहीं।')
      : L(fresh.length + ' product' + (fresh.length > 1 ? 's are' : ' is') + ' in the queue. Keep the Auto-add page of your KK extension open. It will add ' + (fresh.length > 1 ? 'them' : 'it') + ' to your shop by itself.', fresh.length + ' प्रोडक्ट कतार में डाल दिया। एक्सटेंशन का ऑटो-ऐड पेज खुला रखिए, वह अपने आप जोड़ देगा।'), { queued: fresh.length });
  }
  // switches: always asks first
  const tgt = has(/(cod|cash on delivery|कैश ऑन)/) && has(/(cashback|कैशबैक)/) ? 'cbCod' : has(/(online)/) && has(/(cashback|कैशबैक)/) ? 'cbOnline' : has(/(online payment|ऑनलाइन पेमेंट|online pay)/) ? 'online' : '';
  if (tgt && has(/(turn|switch|set|\bon\b|\boff\b|band|chalu|start|stop|बंद|चालू|चालु)/)) {
    const off = has(/(\boff\b|band|stop|disable|बंद)/), name = { cbCod: ['Cash on Delivery cashback', 'कैश ऑन डिलीवरी कैशबैक'], cbOnline: ['online payment cashback', 'ऑनलाइन पेमेंट कैशबैक'], online: ['online payment', 'ऑनलाइन पेमेंट'] }[tgt];
    return R(L('Do you want me to turn ' + name[0] + (off ? ' off' : ' on') + '? Say yes or no.', 'क्या मैं ' + name[1] + (off ? ' बंद' : ' चालू') + ' कर दूँ? हाँ या ना बोलिए।'), { ask: { type: tgt, value: !off } });
  }
  if (has(/(order|ऑर्डर)/)) {
    const today = d.orders.filter(o => dayKey(o.t) === dayKey(now) && o.status !== 'Cancelled'), pend = d.orders.filter(o => !['Delivered', 'Cancelled'].includes(o.status)).length, ret = d.orders.filter(o => o.ret && ['Requested', 'Approved'].includes(o.ret.status)).length;
    return R(L('Today you got ' + today.length + ' order' + (today.length === 1 ? '' : 's') + ' worth ' + money(today.reduce((a, o) => a + (+o.total || 0), 0)) + '. ' + pend + ' still to ship' + (ret ? ', and ' + ret + ' return request' + (ret > 1 ? 's' : '') + ' waiting.' : '.'), 'आज ' + today.length + ' ऑर्डर आए, कुल ' + money(today.reduce((a, o) => a + (+o.total || 0), 0)) + '। ' + pend + ' भेजने बाकी हैं' + (ret ? ', और ' + ret + ' रिटर्न रिक्वेस्ट बाकी हैं।' : '।')));
  }
  if (has(/(profit|sale|sales|revenue|earn|कमाई|मुनाफा|बिक्री)/)) {
    const today = d.orders.filter(o => dayKey(o.t) === dayKey(now) && o.status !== 'Cancelled'), rev = today.reduce((a, o) => a + (+o.total || 0), 0), cost = today.reduce((a, o) => a + ((d.supplier[o.pid] && +d.supplier[o.pid].cost || 0) * (o.qty || 1)), 0);
    return R(L('Today sales are ' + money(rev) + '. After supplier cost your profit is about ' + money(rev - cost) + ', before cashback and returns.', 'आज की बिक्री ' + money(rev) + ' है। सप्लायर की कीमत निकालकर मुनाफा लगभग ' + money(rev - cost) + ' है, कैशबैक और रिटर्न से पहले।'));
  }
  if (has(/(visitor|online|live|who is|customers? (are|now)|ग्राहक|कौन)/)) {
    const a = await assist(d, {}); return R(L(a.online + ' visitor' + (a.online === 1 ? ' is' : 's are') + ' on your shop now. ' + (a.live[0] ? 'Latest: ' + a.live[0].text + '.' : ''), 'अभी ' + a.online + ' ग्राहक आपकी दुकान पर हैं।' + (a.live[0] ? ' ताज़ा: ' + a.live[0].text + '।' : '')));
  }
  if (has(/(idea|suggest|advice|marketing|what should|what to do|सुझाव|आइडिया|क्या करूँ|क्या करू)/)) {
    const a = await assist(d, {}), tips = a.tips.slice(0, 3).map(x => x.text.replace(/^[^\w\u0900-\u097f]+/, ''));
    return R(tips.length ? L('Here are my suggestions. ', 'ये मेरे सुझाव हैं। ') + tips.join(' ') : L('No suggestions yet. They appear when customers visit and click your products.', 'अभी कोई सुझाव नहीं है। ग्राहक आने और प्रोडक्ट देखने पर सुझाव दिखेंगे।'));
  }
  if (has(/(best|top).*(sell|product)|kaunsa.*bik|सबसे ज्यादा/)) {
    const c = {}; d.orders.forEach(o => { if (o.status !== 'Cancelled' && now - o.t < 14 * 864e5) c[o.pid] = (c[o.pid] || 0) + 1; });
    const k = Object.keys(c).sort((a, b) => c[b] - c[a])[0], p = k && d.products[k];
    return R(p ? L(p.name + ' is your best seller with ' + c[k] + ' orders in 14 days.', p.name + ' आपका सबसे ज्यादा बिकने वाला प्रोडक्ट है, 14 दिन में ' + c[k] + ' ऑर्डर।') : L('There are no sales yet to compare.', 'अभी तुलना के लिए कोई बिक्री नहीं है।'));
  }
  if (has(/stock|स्टॉक/)) return R(L('To check all stock, click the KK extension icon on your laptop and choose Check all stock now. It opens each Meesho product, reads it and updates your shop.', 'सारा स्टॉक चेक करने के लिए लैपटॉप पर KK एक्सटेंशन आइकन दबाएं और Check all stock now चुनें। वह हर मीशो प्रोडक्ट खोलकर पढ़ता है और आपकी दुकान अपडेट करता है।'));
  if (has(/(help|what can you|क्या कर सकत|मदद)/)) return R(L('You can say: how many orders today, what are my sales, who is online, give me ideas, which is my best seller, turn on Cash on Delivery cashback, or add Meesho product.', 'आप कह सकते हैं: आज कितने ऑर्डर आए, मेरी बिक्री कितनी है, कौन ऑनलाइन है, आइडिया दो, सबसे ज्यादा क्या बिका, कैश ऑन डिलीवरी कैशबैक चालू करो, या मीशो प्रोडक्ट जोड़ो।'));
  if (has(/^(hello|hi|hey|namaste|namaskar|good (morning|evening|afternoon))|नमस्ते|हेलो/)) return R(L('Hello! I am your shop assistant. Ask me about orders, sales or visitors, ask for ideas, or tell me to add a Meesho product.', 'नमस्ते! मैं आपकी दुकान की सहायक हूँ। ऑर्डर, बिक्री या ग्राहकों के बारे में पूछिए, आइडिया मांगिए, या कहिए: मीशो प्रोडक्ट जोड़ो।'));
  const key = process.env.ANTHROPIC_API_KEY;
  if (key && text) {
    try {
      const a = await assist(d, {}), facts = 'Visitors online: ' + a.online + '\n' + a.tips.slice(0, 6).map(x => '- ' + x.text).join('\n') + '\nOrders today: ' + d.orders.filter(o => dayKey(o.t) === dayKey(now) && o.status !== 'Cancelled').length;
      const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' }, body: JSON.stringify({ model: process.env.ANTHROPIC_MODEL || 'claude-haiku-5-5', max_tokens: 300, system: 'You are a friendly voice assistant for the owner of a small Indian online shop. Answer in at most 3 short spoken sentences, plain text, in the language the owner used. Use ONLY the facts given; if you do not know, say so briefly. You cannot change settings or add products yourself.', messages: [{ role: 'user', content: 'Shop facts:\n' + facts + '\n\nOwner said: ' + text }] }) });
      const j = await r.json(), x = (j.content || []).map(c => c.text || '').join('').trim(); if (x) return R(x.slice(0, 600));
    } catch (e) {}
  }
  return R(L('I did not understand. You can say: orders today, my sales, who is online, give me ideas, or add Meesho product.', 'मुझे समझ नहीं आया। आप कह सकते हैं: आज के ऑर्डर, मेरी बिक्री, कौन ऑनलाइन है, आइडिया दो, या मीशो प्रोडक्ट जोड़ो।'));
}

// ---------- original product descriptions: written from facts only (never copied from Meesho or a seller) ----------
function templateProductDesc(o) {
  const sp = {}; (o.specs || []).forEach(x => { if (Array.isArray(x) && x[0]) sp[String(x[0]).toLowerCase()] = String(x[1] || ''); });
  const pick = (...ks) => { for (const k of ks) for (const key of Object.keys(sp)) if (key.includes(k)) return sp[key]; return ''; };
  const hsh = [...String(o.name || '')].reduce((a, c) => (a * 31 + c.charCodeAt(0)) % 997, 7);
  const who = o.gender === 'Women' ? 'women' : o.gender === 'Men' ? 'men' : o.gender === 'Kids' ? 'kids' : '';
  const cat = String(o.cat && o.cat !== 'General' ? o.cat : '').toLowerCase().replace(/s$/, '');
  const fabric = pick('fabric', 'material'), pattern = pick('pattern', 'print'), sleeve = pick('sleeve'), neck = pick('neck'), fit = pick('fit'), occ = pick('occasion'), color = pick('colour', 'color'), care = pick('wash'), length = (Object.keys(sp).filter(k => k.includes('length') && !k.includes('sleeve')).map(k => sp[k])[0] || ''), pack = pick('pack', 'net quantity');
  const nm = String(o.name || 'This product').trim();
  const L = [[`Meet the ${nm}${who ? ', made for ' + who : ''}.`, `${nm} is a ${cat || 'stylish piece'}${who ? ' for ' + who : ''} that is easy to wear again and again.`, `Looking for something simple and comfortable? Try the ${nm}.`][hsh % 3]];
  if (fabric || pattern) L.push(`It comes in ${fabric ? fabric.toLowerCase() + ' fabric' : 'a simple design'}${pattern ? ' with a ' + pattern.toLowerCase() + ' look' : ''}${color ? ' in ' + color.toLowerCase() : ''}.`);
  const det = [sleeve && 'sleeves: ' + sleeve.toLowerCase(), neck && 'neck: ' + neck.toLowerCase(), fit && 'fit: ' + fit.toLowerCase(), length && 'length: ' + length.toLowerCase(), pack && 'pack of ' + pack.toLowerCase()].filter(Boolean);
  if (det.length) L.push('Details: ' + det.join(', ') + '.');
  if (occ) L.push(`A good pick for ${occ.toLowerCase()}.`);
  if (o.sizes) L.push(`Available in sizes ${o.sizes}.`);
  if (care) L.push(`Care: ${care.toLowerCase()}.`);
  return L.join(' ').slice(0, 900);
}
async function aiProductDesc(o) {
  const base = templateProductDesc(o), key = process.env.ANTHROPIC_API_KEY;
  if (!key) return { text: base, ai: false };
  const SKIPK = /manufactur|packer|importer|address|seller|contact|marketed|brand/i;
  const facts = ['Name: ' + cut(o.name, 120), o.cat && 'Category: ' + cut(o.cat, 40), o.gender && 'For: ' + o.gender, o.sizes && 'Sizes: ' + cut(o.sizes, 100)]
    .concat((o.specs || []).slice(0, 25).filter(x => Array.isArray(x) && x[0] && x[1] && !SKIPK.test(x[0])).map(x => cut(x[0], 40) + ': ' + cut(x[1], 100))).filter(Boolean).join('\n');
  try {
    const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' }, body: JSON.stringify({ model: process.env.ANTHROPIC_MODEL || 'claude-haiku-5-5', max_tokens: 400, system: 'You write product descriptions for a small Indian online shop. Write ONE original description of 60 to 90 words in simple, friendly English, using ONLY the facts given. Do not invent features, materials, sizes or claims. Do not mention Meesho, any supplier, any brand name, or prices. Do not copy wording from any website or catalogue. Plain text only: no markdown, no emoji, no bullet symbols.', messages: [{ role: 'user', content: 'Product facts:\n' + facts }] }) });
    const j = await r.json(), t = (j.content || []).map(x => x.text || '').join('').replace(/[*#_`]/g, '').trim();
    if (!t) throw new Error('empty');
    return { text: t.slice(0, 900), ai: true };
  } catch (e) { return { text: base, ai: false }; }
}

async function stats() {
  const now = Date.now(), days = [];
  for (let i = 13; i >= 0; i--) days.push(dayKey(now - i * 864e5));
  const zk = ['src', 'dev', 'city', 'lang', 'prod', 'search', 'click', 'page', 'os'];
  const cmds = [];
  days.forEach(d => { cmds.push(['HGETALL', 'kk:d:' + d], ['PFCOUNT', 'kk:u:' + d]); });
  cmds.push(['HGETALL', 'kk:tot']);
  zk.forEach(k => cmds.push(['ZREVRANGE', 'kk:z:' + k, 0, 9, 'WITHSCORES']));
  cmds.push(['HGETALL', 'kk:vis'], ['LRANGE', 'kk:ev', 0, 39]);
  const r = await rcmd(cmds);
  const h = a => { const o = {}; for (let i = 0; i < (a || []).length; i += 2) o[a[i]] = a[i + 1]; return o; };
  const out = { days: [], top: {} };
  days.forEach((d, i) => { const x = h(r[i * 2]); out.days.push({ d, visits: +x.visits || 0, views: +x.views || 0, clicks: +x.clicks || 0, uniq: +r[i * 2 + 1] || 0 }); });
  let k = days.length * 2;
  const tot = h(r[k++]); out.tot = {}; Object.keys(tot).forEach(x => out.tot[x] = +tot[x]);
  zk.forEach(z => { const a = r[k++] || [], l = []; for (let i = 0; i < a.length; i += 2) l.push([a[i], +a[i + 1]]); out.top[z] = l; });
  const vis = Object.values(h(r[k++])).map(parse).filter(Boolean).sort((a, b) => b.last - a.last);
  out.visitorsTotal = vis.length; out.now = vis.filter(x => now - x.last < 300000).length;
  out.today = out.days[out.days.length - 1];
  out.vis = vis.slice(0, 60);
  out.feed = (r[k++] || []).map(parse).filter(Boolean);
  return out;
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('X-Content-Type-Options', 'nosniff'); res.setHeader('X-Frame-Options', 'DENY'); res.setHeader('Referrer-Policy', 'same-origin');
  res.setHeader('Strict-Transport-Security', 'max-age=63072000; includeSubDomains; preload'); res.setHeader('Cross-Origin-Resource-Policy', 'same-origin');
  res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=(), payment=(self)');
  const send = (code, o) => { res.statusCode = code; res.setHeader('Content-Type', 'application/json'); res.end(JSON.stringify(o)); };
  try {
    const q = new URL(req.url || '/', 'http://x'); const u = (q.searchParams.get('route') || q.pathname).split('?')[0].replace(/\/+$/, '') || '/';
    let b = req.body; if (typeof b === 'string') b = parse(b); if (!b || typeof b !== 'object') b = {};
    if (u === '/api/stock-report') {
      const gif = Buffer.from('R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7', 'base64');
      const done = code => { res.statusCode = code; res.setHeader('Content-Type', 'image/gif'); res.setHeader('Access-Control-Allow-Origin', '*'); res.end(gif); };
      try {
        const sp = q.searchParams, d0 = await loadDB(), st = sp.get('s');
        if (!d0.settings.stkTok || !eqS(sp.get('k') || '', d0.settings.stkTok) || !['in', 'out'].includes(st)) return done(401);
        const m = String(sp.get('u') || '').match(/\/p\/([A-Za-z0-9]+)/);
        if (!m) return done(404);
        const want = st === 'in'; let hit = 0; const pr = Math.round(+sp.get('p') || 0);
        for (const p of Object.values(d0.products)) {
          const sup = p && d0.supplier[p.id];
          if (!sup || !String(sup.link || '').includes('/p/' + m[1])) continue;
          hit++; sup.chk = Date.now(); if (pr >= 1 && pr <= 500000) { sup.mp = pr; sup.mpt = Date.now(); }
          if ((p.avail === false) === want && !(p.imp && p.imp.needPhoto)) d0.products[p.id] = { ...p, avail: want };
        }
        if (!hit) return done(404);
        await commit(d0);
        return done(200);
      } catch (e) { return done(500); }
    }
    if (u === '/api/ext/stocklist') {
      res.setHeader('Access-Control-Allow-Origin', '*');
      try {
        const d0 = await loadDB(), sp = q.searchParams;
        if (!d0.settings.stkTok || !eqS(sp.get('k') || '', d0.settings.stkTok)) return send(401, { error: 'The key is wrong. Paste the setup code again.' });
        const skip = Math.max(0, Math.min(168, +sp.get('h') || 0)) * 3600e3, now = Date.now(), items = [];
        for (const p of Object.values(d0.products)) {
          const sup = p && d0.supplier[p.id];
          if (!sup || !/\/p\/[A-Za-z0-9]+/.test(String(sup.link || ''))) continue;
          if (skip && now - (+sup.chk || 0) < skip) continue;
          items.push({ id: p.id, name: cut(p.name, 80), link: String(sup.link), chk: +sup.chk || 0, avail: p.avail !== false });
        }
        items.sort((a, b) => a.chk - b.chk);
        return send(200, { items: items.slice(0, 200), total: items.length });
      } catch (e) { return send(500, { error: 'Shop error. Please try again.' }); }
    }
    if (u === '/api/ext/import') {
      res.setHeader('Access-Control-Allow-Origin', '*'); res.setHeader('Access-Control-Allow-Headers', 'Content-Type'); res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
      if (req.method === 'OPTIONS') { res.statusCode = 204; return res.end(); }
      try {
        const d0 = await loadDB();
        if (!d0.settings.stkTok || !eqS(String(b.k || ''), d0.settings.stkTok)) return send(401, { error: 'The key is wrong. Paste the setup code again.' });
        const lm = String(b.link || '').match(/^https:\/\/(?:www\.)?meesho\.com\/[^\s]*?\/p\/([A-Za-z0-9]+)/);
        if (!lm) return send(400, { error: 'This is not a Meesho product link.' });
        const name = cut(b.name, 120).trim(), cost = Math.round(+b.cost || 0);
        if (name.length < 3) return send(400, { error: 'Product name could not be read.' });
        if (!(cost >= 1 && cost <= 500000)) return send(400, { error: 'Product price could not be read.' });
        let price = Math.round(+b.price || 0); if (!(price >= cost && price <= 500000)) price = Math.ceil(cost * 1.25);
        let mrp = Math.round(+b.mrp || 0); if (!(mrp > price && mrp <= 900000)) mrp = price;
        const imgs = (Array.isArray(b.imgs) ? b.imgs : []).map(x => String(x || '')).filter(x => (/^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+\/=]+$/.test(x) && x.length <= 110000) || (/^https:\/\/[^\s'"<>]{8,480}$/.test(x))).slice(0, 4);
        const specs = (Array.isArray(b.specs) ? b.specs : []).slice(0, 20).map(x => Array.isArray(x) ? [cut(x[0], 60).trim(), cut(x[1], 200).trim()] : null).filter(x => x && x[0] && x[1]);
        const cat = cut(b.cat, 40).trim() || 'General', sizes = cut(b.sizes, 200).trim(); let desc = String(b.desc == null ? '' : b.desc).replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, ' ').slice(0, 3000);
        const gender = ['Women', 'Men', 'Kids', 'Unisex'].includes(b.gender) ? b.gender : '';
        const now = Date.now(), replace = !!b.replace;
        let id = '', ex = null;
        for (const p of Object.values(d0.products)) { const sp = p && d0.supplier[p.id]; if (sp && String(sp.link || '').includes('/p/' + lm[1])) { id = p.id; ex = p; break; } }
        if (b.aiDesc && (!ex || replace || !ex.desc)) { const ad = await aiProductDesc({ name, cat, gender: b.gender, sizes, specs }); if (ad.text) desc = ad.text; }
        const changed = [], noPhoto = !imgs.length && b.noPhoto === true;
        const PH = 'data:image/svg+xml;base64,' + Buffer.from('<svg xmlns="http://www.w3.org/2000/svg" width="400" height="400"><rect width="400" height="400" fill="#eceef3"/><text x="200" y="195" font-family="sans-serif" font-size="22" fill="#6b6a75" text-anchor="middle">Photo coming soon</text></svg>').toString('base64');
        if (!ex) {
          if (!imgs.length && !noPhoto) return send(400, { error: 'No photos could be read from this page.' });
          id = now.toString(36);
          d0.products[id] = { id, name, price, mrp, cat, sizes, desc, img: noPhoto ? PH : imgs[0], imgs: noPhoto ? [PH] : imgs, specs, gender, rpol: 'both', sim: [], imp: noPhoto ? { t: now, needPhoto: true } : { t: now, perm: cut(b.perm, 200) }, ...(noPhoto ? { avail: false } : {}) };
          d0.supplier[id] = { id, link: String(b.link).split(/[?#]/)[0], cost, chk: 0, mp: cost, mpt: now };
          changed.push('Name', 'Selling price \u20b9' + price, 'Supplier cost \u20b9' + cost, 'MRP \u20b9' + mrp, 'Category: ' + cat);
          if (sizes) changed.push('Sizes'); if (desc) changed.push('Description'); if (specs.length) changed.push(specs.length + ' product details'); changed.push(noPhoto ? 'No photos copied. Add your own photos (stays Out of stock until then)' : imgs.length + ' photo(s)');
          await commit(d0);
          return send(200, { ok: 1, action: 'added', id, name, price, cost, t: now, changed });
        }
        const p = { ...ex }, sp = { ...d0.supplier[id] };
        if (sp.cost !== cost) changed.push('Supplier cost \u20b9' + (sp.cost || 0) + ' \u2192 \u20b9' + cost);
        sp.cost = cost; sp.mp = cost; sp.mpt = now;
        const setIf = (key, val, label, empty) => { if (!val || (Array.isArray(val) && !val.length)) return; if (replace || empty) { if (JSON.stringify(p[key]) !== JSON.stringify(val)) { p[key] = val; changed.push(label); } } };
        setIf('name', name, 'Name', !p.name); setIf('desc', desc, 'Description', !p.desc); setIf('sizes', sizes, 'Sizes', !p.sizes);
        setIf('specs', specs, 'Product details', !(p.specs || []).length); setIf('cat', cat === 'General' ? '' : cat, 'Category', !p.cat || p.cat === 'General');
        if (imgs.length && (replace || !(p.imgs || []).length || (p.imp && p.imp.needPhoto))) { p.imgs = imgs; p.img = imgs[0]; changed.push(imgs.length + ' photo(s) replaced'); }
        p.imp = { t: now }; d0.products[id] = p; d0.supplier[id] = sp;
        if (!changed.length) changed.push('Nothing new (your own edits were kept)');
        await commit(d0);
        return send(200, { ok: 1, action: 'updated', id, name: p.name, price: p.price, cost, t: now, changed });
      } catch (e) { return send(500, { error: 'Shop error. Please try again.' }); }
    }
    if (u === '/api/track') return send(200, await track(req, b));
    let tok = String(req.headers['x-kk-s'] || ''), sess = null;
    if (/^[a-f0-9]{32}$/.test(tok)) { const r = await rcmd([['GET', 'kk:s:' + tok]]); sess = parse(r[0]); }
    if (u === '/api/admin/stats') { if (!sess || !sess.admin) fail('Admin login required', 401); return send(200, await stats()); }
    if (u === '/api/admin/ai-product-desc') { if (!sess || !sess.admin) fail('Admin login required', 401); return send(200, await aiProductDesc({ name: cut(b.name, 120), cat: cut(b.cat, 40), gender: cut(b.gender, 12), sizes: cut(b.sizes, 100), specs: Array.isArray(b.specs) ? b.specs.slice(0, 25) : [] })); }
    if (u === '/api/admin/voice' || u === '/api/admin/impq' || u === '/api/admin/impq-add' || u === '/api/admin/impq-decide') {
      if (!sess || !sess.admin) fail('Admin login required', 401);
      if (u === '/api/admin/impq') return send(200, { items: await impqList() });
      if (u === '/api/admin/impq-add') return send(200, { added: await impqAdd(Array.isArray(b.links) ? b.links.map(x => String(x)) : [String(b.link || '')], b.confirm === false ? 'queued' : 'preview') });
      if (u === '/api/admin/impq-decide') {
        const it = (await impqList()).find(x => x.id === String(b.id));
        if (!it || it.st !== 'review') return send(200, { ok: 0, error: 'This product is not waiting for your answer.' });
        await rcmd([['HSET', 'kk:impq', it.id, JSON.stringify({ ...it, st: b.yes ? 'queued' : 'rejected', t3: Date.now() })]]);
        return send(200, { ok: 1, st: b.yes ? 'queued' : 'rejected' });
      }
      return send(200, await voiceBrain(await loadDB(), b));
    }
    if (u === '/api/ext/impqueue' || u === '/api/ext/impdone' || u === '/api/ext/impreview') {
      res.setHeader('Access-Control-Allow-Origin', '*'); res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
      if (req.method === 'OPTIONS') { res.statusCode = 204; return res.end(); }
      const d0 = await loadDB(), kk = q.searchParams.get('k') || b.k || '';
      if (!d0.settings.stkTok || !eqS(String(kk), d0.settings.stkTok)) return send(401, { error: 'The key is wrong. Paste the setup code again.' });
      if (u === '/api/ext/impqueue') return send(200, { items: (await impqList()).filter(x => x.st === 'queued' || x.st === 'preview').slice(0, 6).map(x => ({ id: x.id, link: x.link, st: x.st })) });
      if (u === '/api/ext/impreview') {
        const it = (await impqList()).find(x => x.id === String(b.id));
        if (!it || it.st !== 'preview') return send(200, { ok: 0 });
        const rv = b.rv || {}, nn = (x, mx) => Math.max(0, Math.min(mx, Math.round(+x || 0)));
        const exists = Object.values(d0.supplier).some(sp => sp && String(sp.link || '').includes('/p/' + it.mid));
        const clean = { name: cut(rv.name, 100), rating: Math.round((+rv.rating || 0) * 10) / 10, reviews: nn(rv.reviews, 1e7), cost: nn(rv.cost, 1e6), price: nn(rv.price, 1e6), profit: nn(rv.profit, 1e6), fastPrice: nn(rv.fastPrice, 1e6), maxPrice: nn(rv.maxPrice, 1e6), med: nn(rv.med, 1e6), tier: cut(rv.tier, 10), verdict: ['yes', 'maybe', 'no'].includes(rv.verdict) ? rv.verdict : 'maybe', happy: Math.max(-1, Math.min(100, Math.round(+rv.happy) || -1)), betterN: nn(rv.betterN, 50), exists, alt: rv.alt && rv.alt.name ? { name: cut(rv.alt.name, 80), rating: Math.round((+rv.alt.rating || 0) * 10) / 10, price: nn(rv.alt.price, 1e6) } : null, lines: (Array.isArray(rv.lines) ? rv.lines : []).slice(0, 8).map(x => cut(x, 220)) };
        if (exists) clean.lines.unshift('This product is already in your shop, so adding it only refreshes its cost.');
        await rcmd([['HSET', 'kk:impq', it.id, JSON.stringify({ ...it, st: 'review', name: clean.name, rv: clean, t2: Date.now() })]]);
        return send(200, { ok: 1 });
      }
      const cur = await impqList(), cmds = [];
      for (const r of (Array.isArray(b.done) ? b.done : []).slice(0, 10)) {
        const it = cur.find(x => x.id === String(r.id)); if (!it) continue;
        cmds.push(['HSET', 'kk:impq', it.id, JSON.stringify({ ...it, st: r.ok ? 'done' : 'failed', name: cut(r.name, 80), note: cut(r.note, 120), action: cut(r.action, 10), t2: Date.now() })]);
      }
      if (cmds.length) await rcmd(cmds);
      return send(200, { ok: 1 });
    }
    if (u === '/api/admin/assist' || u === '/api/admin/assist-ai') { if (!sess || !sess.admin) fail('Admin login required', 401); const dd = await loadDB(); return send(200, u === '/api/admin/assist' ? await assist(dd, b) : await assistAI(dd, b)); }
    const d = await loadDB();
    if (!sess) { tok = crypto.randomBytes(16).toString('hex'); sess = { me: '', admin: false }; }
    const before = JSON.stringify(sess);
    const admOn = !!sess.admin && Date.now() - (sess.at || 0) < ADM_TTL;
    if (sess.admin && !admOn) sess.admin = false;
    const C = { d, me: sess.me || '', admin: admOn, setMe(m) { sess.me = m; this.me = m; }, setAdmin(v) { sess.admin = v; sess.at = v ? Date.now() : 0; this.admin = v; } };
    const oldTok = tok; if (admOn && u !== '/api/data' && Date.now() - (sess.at || 0) > 3e5) sess.at = Date.now();
    if (['/api/checkout', '/api/auth/phone-register', '/api/utr', '/api/pay-cancel'].includes(u)) hit(d, 'w' + clientIp(req), 30, 6e5);
    let out = await extra(u, b, C, req);
    if (out === undefined) out = await route(u, b, C);
    settleCashback(d);
    await commit(d);
    const cmds = [];
    if (['/api/admin/login', '/api/auth/login', '/api/auth/phone-register'].includes(u)) { cmds.push(['DEL', 'kk:s:' + oldTok]); tok = crypto.randomBytes(16).toString('hex'); }
    if (JSON.stringify(sess) !== before || tok !== oldTok) cmds.push(['SET', 'kk:s:' + tok, JSON.stringify(sess), 'EX', 2592000]);
    if (cmds.length) await rcmd(cmds);
    res.setHeader('x-kk-s', tok);
    return send(200, out === undefined ? { ok: 1 } : out);
  } catch (e) {
    const code = e.code && Number.isInteger(e.code) ? e.code : (e.user ? 400 : 500);
    if (code === 500) console.error(e);
    return send(code, { error: e.user || code === 404 ? e.message : 'Server error. Please try again.' });
  }
};
