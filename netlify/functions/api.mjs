import {getStore} from "@netlify/blobs";
import {createHmac,timingSafeEqual} from "node:crypto";
import engine from "../../engine.js";
// Bot rules. arm/keep = trailing profit, trend = trades per side per pair, max = open trades per account, pause = minimum equity.
export const K={arm:2,keep:.7,trend:5,max:10,pause:100,size:100,fee:.00055,pairs:15};
export const TF={"1m":60,"5m":300,"15m":900,"30m":1800,"1H":3600,"4H":14400,"1D":86400,"1W":604800};
const INTERVAL={60:"1",300:"5",900:"15",1800:"30",3600:"60",14400:"240",86400:"D",604800:"W"};
// Paper account used by manual trading.
const fresh=()=>({bal:200,hist:[],man:[]});
const book=()=>({open:[],hist:[],rounds:{}});
// Bybit bot settings, with separate trades and history for paper, demo and live.
const sim=()=>({...book(),bal:200});
export const freshBot=()=>({mode:"paper",paper:sim(),on:false,tf:"1m",size:K.size,note:"Press Start to begin",demo:book(),live:book()});
const store=()=>getStore({name:"gold-bot",consistency:"strong"});
export function candles(g,count,sym="frxXAUUSD"){return new Promise((ok,no)=>{const ws=new WebSocket("wss://api.derivws.com/trading/v1/options/ws/public");
 const end=(f,v)=>{clearTimeout(timer);ws.close();f(v)},timer=setTimeout(()=>end(no,Error("Price feed timed out")),8000);
 ws.onopen=()=>ws.send(JSON.stringify({ticks_history:sym,style:"candles",granularity:Math.min(g,86400),count:g==604800?2000:count,end:"latest"}));
 ws.onmessage=e=>{const m=JSON.parse(e.data);if(m.candles)end(ok,engine.agg(engine.parse(m.candles),g));else if(m.error)end(no,Error(m.error.message))};
 ws.onerror=()=>end(no,Error("Price feed unavailable"))})}
// Saves only if nobody else changed the data meanwhile, so devices and the bot never overwrite each other.
export async function update(key,change,init){const s=store();
 for(let i=0;i<5;i++){const cur=await s.getWithMetadata(key,{type:"json"}),u=change(cur?cur.data:init());
  const r=await s.setJSON(key,u,cur?{onlyIfMatch:cur.etag}:{onlyIfNew:true});if(r.modified)return u}
 throw Error("Busy, try again")}
export const read=async(key,init)=>await store().get(key,{type:"json"})||init();
const paper=n=>"user"+n,botKey=n=>"bybit"+n;
export const readPaper=n=>read(paper(n),fresh),updatePaper=(n,f)=>update(paper(n),f,fresh);
const norm=u=>u.paper?u:{...u,paper:sim()};
export const readBot=async n=>norm(await read(botKey(n),freshBot)),updateBot=(n,f)=>update(botKey(n),u=>f(norm(u)),freshBot);
const editBook=(n,mode,f)=>updateBot(n,u=>({...u,[mode]:f(u[mode])}));
// ---- Bybit V5 ----
const HOST={demo:"https://api-demo.bybit.com",live:"https://api.bybit.com"};
export function keys(n,mode){const s=n==1?"":"_"+n,p="BYBIT_"+mode.toUpperCase()+"_",key=process.env[p+"KEY"+s],secret=process.env[p+"SECRET"+s];
 return key&&secret?{key:key.trim(),secret:secret.trim(),host:HOST[mode]}:null}
export async function bybit(path,{params,body,auth}={}){
 const query=params?new URLSearchParams(params).toString():"",json=body?JSON.stringify(body):"",headers={"Content-Type":"application/json"};
 if(auth){const ts=String(Date.now()),win="5000";Object.assign(headers,{"X-BAPI-API-KEY":auth.key,"X-BAPI-TIMESTAMP":ts,"X-BAPI-RECV-WINDOW":win,
  "X-BAPI-SIGN":createHmac("sha256",auth.secret).update(ts+auth.key+win+(body?json:query)).digest("hex")})}
 const r=await fetch((auth?auth.host:HOST.live)+path+(query?"?"+query:""),{method:body?"POST":"GET",headers,body:body?json:undefined,signal:AbortSignal.timeout(8000)});
 if(r.status==403)throw Error("Bybit refused the server (403). Run the Netlify functions in Frankfurt, not the US");
 const j=await r.json().catch(()=>null);if(!j)throw Error("Bybit did not answer (HTTP "+r.status+")");
 if(j.retCode)throw Object.assign(Error("Bybit: "+j.retMsg+" ("+j.retCode+")"),{code:j.retCode,rejected:j.retCode!=10016});
 return j.result}
export const klines=async(s,g,limit)=>(await bybit("/v5/market/kline",{params:{category:"linear",symbol:s,interval:INTERVAL[g],limit}}))
 .list.map(c=>({t:c[0]/1000,o:+c[1],h:+c[2],l:+c[3],c:+c[4]})).reverse();
export const tickers=async()=>Object.fromEntries((await bybit("/v5/market/tickers",{params:{category:"linear"}})).list.map(t=>[t.symbol,{p:+t.lastPrice,turnover:+t.turnover24h}]));
// XAUUSDT plus the 14 busiest crypto USDT perpetuals by 24h turnover, refreshed hourly.
export async function getPairs(){const s=store(),old=await s.get("pairs",{type:"json"});
 if(old&&Date.now()-old.at<36e5)return old.list;
 try{const all=[];let cursor="";
  do{const r=await bybit("/v5/market/instruments-info",{params:{category:"linear",limit:1000,...(cursor&&{cursor})}});all.push(...r.list);cursor=r.nextPageCursor}while(cursor);
  const t=await tickers(),skip=["stock","ETF","etf","commodity","forex","xstocks"],stable=["USDC","USDE","USD1"];
  const ok=all.filter(i=>i.contractType=="LinearPerpetual"&&i.quoteCoin=="USDT"&&i.status=="Trading"&&!i.isPreListing&&t[i.symbol]);
  const top=ok.filter(i=>i.symbol!="XAUUSDT"&&!skip.includes(i.symbolType)&&!stable.includes(i.baseCoin)).sort((a,b)=>t[b.symbol].turnover-t[a.symbol].turnover);
  const list=[...ok.filter(i=>i.symbol=="XAUUSDT"),...top].slice(0,K.pairs).map(i=>({s:i.symbol,step:i.lotSizeFilter.qtyStep,min:+i.lotSizeFilter.minOrderQty,minValue:+i.lotSizeFilter.minNotionalValue||0}));
  await s.setJSON("pairs",{at:Date.now(),list});return list}
 catch(e){if(old)return old.list;throw e}}
export async function wallet(auth){const a=(await bybit("/v5/account/wallet-balance",{params:{accountType:"UNIFIED"},auth})).list[0];
 return{equity:+a.totalEquity,wallet:+a.totalWalletBalance,available:+a.totalAvailableBalance}}
export const pnl=(t,p)=>(t.d=="BUY"?p-t.e:t.e-p)*t.q-(t.e+p)*t.q*K.fee;
const side=d=>d=="BUY"?"Buy":"Sell",idx=d=>d=="BUY"?1:2;
const order=(auth,s,d,q,link,close)=>bybit("/v5/order/create",{auth,body:{category:"linear",symbol:s,side:side(close?(d=="BUY"?"SELL":"BUY"):d),orderType:"Market",qty:String(q),positionIdx:idx(d),reduceOnly:close,orderLinkId:link}});
// Looks up what an order really filled at.
export async function filled(auth,s,link,tries=4){
 for(let i=0;i<tries;i++){for(const path of ["/v5/order/realtime","/v5/order/history"]){
   const o=(await bybit(path,{auth,params:{category:"linear",symbol:s,orderLinkId:link}})).list[0];
   if(o&&+o.cumExecQty>0&&+o.avgPrice>0)return{e:+o.avgPrice,q:+o.cumExecQty};
   if(o&&["Rejected","Cancelled","Deactivated"].includes(o.orderStatus))return{none:true}}
  if(i<tries-1)await new Promise(r=>setTimeout(r,300))}
 return null}
let lastId=0;
// Opens one trade. It is saved as pending first, so a timeout can never leave an untracked position.
export async function openLot(n,mode,auth,pair,d,price,size){
 const step=+pair.step,dp=(pair.step.split(".")[1]||"").length,q=+(Math.floor(size/price/step+1e-9)*step).toFixed(dp);
 if(q<pair.min||q*price<pair.minValue)throw Error(`$${size} is below Bybit's minimum order for ${pair.s}`);
 // Paper trades fill at the latest Bybit price and are never sent to Bybit.
 if(mode=="paper"){const id=lastId=Math.max(Date.now(),lastId+1);return editBook(n,mode,b=>({...b,open:[...b.open,{id,s:pair.s,d,q,e:price,peak:0}]}))}
 // Hedge mode lets BUY and SELL trades on one pair stay open together.
 await bybit("/v5/position/switch-mode",{auth,body:{category:"linear",symbol:pair.s,mode:3}}).catch(e=>{if(e.code!=110025)throw e});
 const id=lastId=Math.max(Date.now(),lastId+1),link=`gb${n}-${pair.s.slice(0,14)}-${id}`,lot={id,link,s:pair.s,d,q,e:price,peak:0,pending:true};
 await editBook(n,mode,b=>({...b,open:[...b.open,lot]}));
 try{await order(auth,pair.s,d,q,link,false)}
 catch(e){if(e.rejected)await editBook(n,mode,b=>({...b,open:b.open.filter(x=>x.id!=id)}));throw e}
 const f=await filled(auth,pair.s,link).catch(()=>null);
 if(f?.none){await editBook(n,mode,b=>({...b,open:b.open.filter(x=>x.id!=id)}));throw Error("Bybit cancelled the "+pair.s+" order")}
 if(f)await editBook(n,mode,b=>({...b,open:b.open.map(x=>x.id==id?{...x,...f,pending:false}:x)}))}
export const retire=(b,t,x,extra)=>({...b,...(b.bal!==undefined&&{bal:b.bal+pnl(t,x)}),open:b.open.filter(o=>o.id!=t.id),hist:[{id:t.id,s:t.s,d:t.d,q:t.q,e:t.e,x,v:pnl(t,x),at:Date.now(),...extra},...b.hist].slice(0,500)});
// Closes one trade. It is claimed first, so the Close button and the bot cannot both sell it.
export async function closeLot(n,mode,auth,id,price){
 if(mode=="paper"){await editBook(n,mode,b=>{const t=b.open.find(x=>x.id==id);return t?retire(b,t,price):b});return true}
 let t;await editBook(n,mode,b=>{t=b.open.find(x=>x.id==id&&!x.pending&&!(Date.now()-x.closing<60000));return t?{...b,open:b.open.map(x=>x.id==id?{...x,closing:Date.now()}:x)}:b});
 if(!t)return false;
 const link=`gc${n}-${t.s.slice(0,14)}-${Date.now()}`;
 try{await order(auth,t.s,t.d,t.q,link,true)}
 catch(e){if(e.rejected)await editBook(n,mode,b=>e.code==110017?retire(b,t,price,{external:true}):{...b,open:b.open.map(x=>x.id==id?{...x,closing:0}:x)});if(e.code==110017)return true;throw e}
 const f=await filled(auth,t.s,link).catch(()=>null);
 await editBook(n,mode,b=>retire(b,t,f?.e||price));return true}
// Manual trades. units = 0.01 lot.
const PAIR={frxXAUUSD:[1,.3],frxEURUSD:[1000,.00012],frxGBPUSD:[1000,.00018],frxAUDUSD:[1000,.00015],frxUSDJPY:[1000,.015]};
const mpnl=(t,p)=>((t.d=="BUY"?p-t.e:t.e-p)-PAIR[t.s][1])*PAIR[t.s][0]/(t.s=="frxUSDJPY"?p:1);
const mclose=(u,t,p)=>{const v=mpnl(t,p);return{...u,bal:u.bal+v,man:u.man.filter(x=>x.id!=t.id),hist:[{...t,x:p,v,at:Date.now()},...u.hist].slice(0,500)}};
export function manual(u,data,now=Date.now()){let n=u,mf=0;
 for(const o of u.man||[]){const m=data[o.s];if(!m)continue;const last=m[m.length-1];if(now/1000-last.t>180){continue}
  let t={...o},exit;const buy=t.d=="BUY";
  const bars=[...m.slice(0,-1).filter(c=>c.t>t.seen),{t:t.seen,o:last.c,h:last.c,l:last.c}];
  for(const c of bars){
   if(t.e==null){if(t.up?c.h>=t.entry:c.l<=t.entry)t.e=t.up?Math.max(t.entry,c.o):Math.min(t.entry,c.o)}
   else if(t.sl&&(buy?c.l<=t.sl:c.h>=t.sl))exit=buy?Math.min(t.sl,c.o):Math.max(t.sl,c.o);
   else if(t.tp&&(buy?c.h>=t.tp:c.l<=t.tp))exit=t.tp;
   t.seen=c.t;if(exit)break}
  n={...n,man:n.man.map(x=>x.id==t.id?t:x)};
  if(exit)n=mclose(n,t,exit);else if(t.e!=null)mf+=mpnl(t,last.c)}
 return{...n,mf}}
async function openManual(n,b){
 if(!PAIR[b.s]||!["BUY","SELL"].includes(b.d))throw Error("Choose a pair and direction");
 const m=await candles(60,2,b.s),c=m[m.length-1];
 if(Date.now()/1000-c.t>180)throw Error("Market is closed");
 const entry=+b.entry||0,tp=+b.tp||0,sl=+b.sl||0,ref=entry||c.c,k=b.d=="BUY"?1:-1;
 if([entry,tp,sl].some(v=>v<0)||(tp&&(tp-ref)*k<=0)||(sl&&(ref-sl)*k<=0))throw Error("Take profit or stop loss is on the wrong side of the entry");
 return updatePaper(n,u=>{if((u.man||[]).length>=10)throw Error("10 manual trades already");
  return{...u,man:[...(u.man||[]),{id:Date.now(),s:b.s,d:b.d,e:entry?null:c.c,entry,up:entry>c.c,tp,sl,seen:Math.floor(Date.now()/60000)*60}]}})}
const users=()=>[1,2].map(n=>({n,name:process.env["USER"+n],pass:process.env["PASS"+n]})).filter(x=>x.name&&x.pass);
const sign=x=>x.n+"."+createHmac("sha256",x.pass).update("session:"+x.n+x.name).digest("hex");
const same=(a,b)=>{const x=Buffer.from(String(a)),y=Buffer.from(String(b));return x.length==y.length&&timingSafeEqual(x,y)};
export default async req=>{try{
 const b=await req.json();
 if(b.action=="login"){const x=users().find(x=>same(x.name,b.name)&&same(x.pass,b.pass));
  if(!x){await new Promise(r=>setTimeout(r,1500));return Response.json({error:"Wrong username or password"},{status:401})}
  return Response.json({token:sign(x)})}
 const x=users().find(x=>same(sign(x),b.token));
 if(!x)return Response.json({error:"Please log in again"},{status:401});
 const n=x.n;
 if(b.action=="candles"){if(!/^[A-Z0-9]{2,20}USDT$/.test(b.s)||!TF[b.tf])throw Error("Unknown pair or timeframe");
  return Response.json({candles:await klines(b.s,TF[b.tf],1000)})}
 if(b.action=="start"){const cur=await readBot(n),auth=keys(n,cur.mode),size=+b.size;
  if(!auth&&cur.mode!="paper")throw Error(`Add your Bybit ${cur.mode} API key and secret in Netlify first`);
  if(!(size>=5&&size<=100000))throw Error("Trade size must be between 5 and 100000 USDT");
  if(b.mode!=cur.mode)throw Error("Account changed on another device, check it and press Start again");
  if(auth)await wallet(auth);
  await updateBot(n,u=>{if(u.mode!=b.mode)throw Error("Account changed, press Start again");return{...u,on:true,size,tf:b.tf=="5m"?"5m":"1m",note:"Started. First check within a minute"}})}
 else if(b.action=="stop")await updateBot(n,u=>({...u,on:false,note:"Stopped. Open trades still trail"}));
 else if(b.action=="mode"){if(!["paper","demo","live"].includes(b.mode))throw Error("Unknown account");
  await updateBot(n,u=>{if(u.on)throw Error("Stop the bot before switching accounts");return{...u,mode:b.mode,note:"Press Start to begin"}})}
 else if(b.action=="reset"){const cur=await readBot(n);if(!cur.on){await editBook(n,cur.mode,k=>cur.mode=="paper"?sim():{...k,hist:[],rounds:{}});await updatePaper(n,fresh)}}
 else if(b.action=="closeBot"){const cur=await readBot(n),auth=keys(n,cur.mode);if(!auth&&cur.mode!="paper")throw Error("Bybit API key missing");
  const lot=cur[cur.mode].open.find(t=>t.id==b.id);if(lot)await closeLot(n,cur.mode,auth,lot.id,(await tickers())[lot.s].p)}
 else if(b.action=="open")await openManual(n,b);
 else if(b.action=="close"){const o=(await readPaper(n)).man?.find(t=>t.id==b.id);if(o){let p;
  if(o.e!=null){const m=await candles(60,2,o.s),c=m[m.length-1];if(Date.now()/1000-c.t>180)throw Error("Market is closed");p=c.c}
  await updatePaper(n,u=>{const t=u.man.find(t=>t.id==b.id);if(!t)return u;if(t.e==null)return{...u,man:u.man.filter(x=>x!==t)};if(!p)throw Error("Order just filled, press Close again");return mclose(u,t,p)})}}
 return Response.json({user:x.name,bot:await readPaper(n),bx:await view(n)});
}catch(e){return Response.json({error:e.message},{status:500})}};
// What the screen shows for the selected Bybit account.
async function view(n){const u=await readBot(n),{open,hist}=u[u.mode],auth=keys(n,u.mode);
 const out={mode:u.mode,on:u.on,tf:u.tf,size:u.size,note:u.note,open,hist,pairs:["XAUUSDT"],account:null,error:""};
 try{out.pairs=(await getPairs()).map(p=>p.s);const t=await tickers();out.open=open.map(o=>({...o,now:t[o.s]?.p,v:t[o.s]?pnl(o,t[o.s].p):0}));
  if(u.mode=="paper")out.account={wallet:u.paper.bal,equity:u.paper.bal+out.open.reduce((a,o)=>a+o.v,0)};
  else if(auth)out.account=await wallet(auth);else out.error=`No Bybit ${u.mode} API key set in Netlify`}
 catch(e){out.error=e.message}
 return out}
