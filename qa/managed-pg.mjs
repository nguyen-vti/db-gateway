// Integration against an explicitly disposable password-protected PostgreSQL.
// Never provide an existing/shared DB address: this script creates fixture roles/databases.
import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {mkdtemp,rm,readFile} from 'node:fs/promises';
import {randomBytes} from 'node:crypto';
import os from 'node:os';
import net from 'node:net';
import path from 'node:path';
import assert from 'node:assert/strict';
if(process.env.DBGW_MANAGED_PG_REAL!=='1')throw new Error('disposable PG fixture opt-in required');
const require=createRequire(process.env.DBGW_PG_NODE_MODULES?path.join(process.env.DBGW_PG_NODE_MODULES,'package.json'):import.meta.url);
const drivers=[['pg87',require('pg87')],['pg811',require('pg811')]];
const versions=drivers.map(([n])=>require(n+'/package.json').version);
const endpoint=process.env.DBGW_MANAGED_PG_ADDR;assert(endpoint.startsWith('127.0.0.1:'));
const pgPort=Number(endpoint.split(':')[1]), fixturePassword=process.env.DBGW_MANAGED_PG_ADMIN_PASSWORD;
assert(fixturePassword);
const backendPassword={stg:randomBytes(24).toString('hex'),pre:randomBytes(24).toString('hex')};
const serviceUser='fixture_service',servicePassword=randomBytes(24).toString('hex'),token=randomBytes(24).toString('hex');
const temp=await mkdtemp(path.join(os.tmpdir(),'dbgw-pg-'));
const authHeaders={Authorization:'Bearer '+token,'Content-Type':'application/json'};
const port=async()=>{const s=net.createServer();await new Promise(resolve=>s.listen(0,'127.0.0.1',resolve));const p=s.address().port;await new Promise(resolve=>s.close(resolve));return p};
const gatewayPort=await port(),routePort=await port(),base='http://127.0.0.1:'+gatewayPort;
const request=async(method,url,body)=>{let r=await fetch(base+url,{method,headers:authHeaders,body:body===undefined?undefined:JSON.stringify(body)});let raw=await r.text();assert.equal(r.status,200,raw);for(const s of [servicePassword,...Object.values(backendPassword)])assert(!raw.includes(s),'secret in response');return JSON.parse(raw)};
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const admin=new drivers[1][1].Client({host:'127.0.0.1',port:pgPort,user:'fixture',password:fixturePassword,database:'postgres'});
let gateway;
try {
 await admin.connect();
 for(const env of ['stg','pre']){
  await admin.query(`CREATE ROLE backend_${env} LOGIN PASSWORD '${backendPassword[env]}'`);
  await admin.query(`CREATE DATABASE app_${env}_users OWNER backend_${env}`);
 }
 const roPassword=randomBytes(24).toString('hex');
 await admin.query("CREATE ROLE backend_stg_readonly LOGIN PASSWORD '"+roPassword+"'");
 await admin.end();
 // Seed the fixture table through the writable *disposable* backend account.
 const owner=new drivers[1][1].Client({host:'127.0.0.1',port:pgPort,user:'backend_stg',password:backendPassword.stg,database:'app_stg_users'});
 await owner.connect();try{await owner.query('CREATE TABLE fixture_probe(id integer primary key,v text)');await owner.query('GRANT SELECT ON fixture_probe TO backend_stg_readonly')}finally{await owner.end()}
 const tlsCert=process.env.DBGW_PG_FRONT_TLS_CERT,tlsKey=process.env.DBGW_PG_FRONT_TLS_KEY;
 const env={...process.env,DB_GATEWAY_ADMIN_TOKEN:token,DB_GATEWAY_SECRET_KEY:randomBytes(32).toString('base64'),DB_GATEWAY_EXPERIMENTAL_MANAGED:'1'};
 if(tlsCert){env.DB_GATEWAY_MANAGED_TLS_CERT=tlsCert;env.DB_GATEWAY_MANAGED_TLS_KEY=tlsKey}
 gateway=spawn(process.env.DBGW_BINARY||'./bin/db-gateway',['-listen','127.0.0.1:'+gatewayPort,'-db',path.join(temp,'config.db')],{env,stdio:['ignore','ignore','inherit']});
 for(let i=0;i<80;i++){try{if((await fetch(base+'/healthz')).ok)break}catch{}await sleep(100)}
 for(const env of ['stg','pre'])await request('PUT','/api/upstreams',{id:env,name:env,kind:'postgresql',environment:env,address:endpoint,probe:'protocol',user:'backend_'+env,database:'app_'+env+'_users',password:backendPassword[env]});
 await request('PUT','/api/routes',{id:'pg',name:'PG managed',kind:'postgresql',group:'fixture',listen:'127.0.0.1:'+routePort,active:'stg',targets:{stg:'stg',pre:'pre'},max_connections:1,mode:'managed',managed:{gateway_user:serviceUser,mappings:{stg:{logical_prefix:'app_prod_',physical_prefix:'app_stg_',overrides:{app_prod_exception:'app_stg_users'}},pre:{logical_prefix:'app_prod_',physical_prefix:'app_pre_',overrides:{app_prod_exception:'app_pre_users'}}}},managed_password:servicePassword});
 const state=await request('GET','/api/state');assert.equal(state.routes[0].managed.password_stored,true);
 const ssl=tlsCert?{ca:await readFile(tlsCert,'utf8'),rejectUnauthorized:true}:false;
 const options={host:'127.0.0.1',port:routePort,database:'app_prod_users',user:serviceUser,password:servicePassword,ssl,connectionTimeoutMillis:5000,application_name:'node-managed-fixture'};
 if(!tlsCert){
  // SSLRequest negotiation explicitly declines TLS on loopback (no certificate configured).
  const result=await new Promise((ok,err)=>{const c=net.createConnection({host:'127.0.0.1',port:routePort},()=>{let b=Buffer.alloc(8);b.writeInt32BE(8,0);b.writeInt32BE(80877103,4);c.write(b)});c.once('data',b=>{ok(b.toString());c.destroy()});c.once('error',err)});assert.equal(result,'N');
  // Closing the raw probe socket is asynchronous; do not race its counted startup slot.
  await idle();
 }
 async function cancel(client,wrong=false){
  // PostgreSQL v3.0 cancellation keys received from the gateway, never upstream.
  await new Promise((ok,err)=>{const c=net.createConnection({host:'127.0.0.1',port:routePort},()=>{const b=Buffer.alloc(16);b.writeUInt32BE(16,0);b.writeUInt32BE(80877102,4);b.writeUInt32BE(client.processID>>>0,8);b.writeUInt32BE((client.secretKey^(wrong?1:0))>>>0,12);c.end(b)});c.on('end',ok);c.on('close',ok);c.on('error',err)});
 }
 async function idle(){for(let i=0;i<50;i++){const v=(await request('GET','/api/state')).routes[0];if(v.connections===0&&v.pending===0)return;await sleep(20)}throw new Error('gateway connection did not release')}
 async function bad(driver,opts,code){
  const c=new driver.Client({...options,...opts});try{await assert.rejects(c.connect(),e=>e.code===code)}finally{await c.end().catch(()=>{});await idle()}
 }
 const policyURL='/api/routes/pg/write-policy';
 function policy(allow,confirmation=''){return request('POST',policyURL,{environment:'stg',allow_write:allow,confirmation})}
 assert.equal((await request('GET','/api/state')).routes[0].read_only.stg,true);
 for(const [name,driver] of drivers){
  const c=new driver.Client(options);await c.connect();
  try{
   assert.equal((await c.query('show default_transaction_read_only')).rows[0].default_transaction_read_only,'on');
   assert.equal((await c.query('select count(*)::int n from fixture_probe')).rows[0].n,0);
   await assert.rejects(c.query("insert into fixture_probe values(99,'denied')"),e=>e.code==='25006');
   await assert.rejects(c.query('create table guard_denied(id int)'),e=>e.code==='25006');
   const denied=await fetch(base+policyURL,{method:'POST',headers:authHeaders,body:JSON.stringify({environment:'stg',allow_write:true,confirmation:'ENABLE WRITE pg stg'})});assert.equal(denied.status,400,'active socket policy change accepted');
  }finally{await c.end();await idle()}
  console.log('PASS',name,'STG default read-only rejected writes/DDL with actual writable backend');
 }
 const unconfirmed=await fetch(base+policyURL,{method:'POST',headers:authHeaders,body:JSON.stringify({environment:'stg',allow_write:true,confirmation:'wrong'})});assert.equal(unconfirmed.status,400);
 await policy(true,'ENABLE WRITE pg stg');
 const opened=await request('GET','/api/state');assert.equal(opened.routes[0].read_only.stg,false);assert(opened.audit.some(a=>a.action==='managed.write_policy'&&a.detail.includes('stg')&&a.detail.includes('read-write')));
 for(const [i,[name,driver]] of drivers.entries()){
  await bad(driver,{password:'bad-password'},'28P01');
  await bad(driver,{user:'different'},'28P01');
  await bad(driver,{database:'unmapped_database'},'3D000');
  const c=new driver.Client(options);await c.connect();
  try {
   if(tlsCert)assert.equal(c.connection.stream.encrypted,true);
   assert.equal((await c.query('show default_transaction_read_only')).rows[0].default_transaction_read_only,'off');
   const who=await c.query('select current_database() db,current_user usr');
   assert.deepEqual(who.rows[0],{db:'app_stg_users',usr:'backend_stg'});
   assert.equal((await c.query('select $1::integer + $2::integer n',[19,23])).rows[0].n,42);
   await c.query('CREATE TABLE IF NOT EXISTS fixture_probe(id integer primary key, v text)');
   await c.query('BEGIN');
   await c.query('INSERT INTO fixture_probe VALUES($1,$2)',[i+1,'fixture']);
   await c.query('ROLLBACK');
   assert.equal((await c.query('SELECT count(*)::integer n FROM fixture_probe')).rows[0].n,0);
   {
    const harmless=c.query('SELECT pg_sleep(0.5)');await sleep(100);await cancel(c,true);await harmless;
    const running=c.query('SELECT pg_sleep(10)');const rejection=assert.rejects(running,e=>e.code==='57014');await sleep(150);await cancel(c);await rejection;
    assert.equal((await c.query('select 1 n')).rows[0].n,1);
   }
  }finally{await c.end();await idle()}
  const except=new driver.Client({...options,database:'app_prod_exception'});await except.connect();assert.equal((await except.query('select current_database() db')).rows[0].db,'app_stg_users');await except.end();await idle();
  console.log('PASS',name,versions[i],tlsCert?'TLS':'plain',': SCRAM wrong/valid, DB denial, mapping/exception, extended query, transaction','and CancelRequest');
 }
 // Cancel while the group is paused and the managed connection cap is full.
 const active=new drivers[1][1].Client(options);active.on('error',()=>{});await active.connect();
 const longQuery=active.query('SELECT pg_sleep(10)');const canceled=assert.rejects(longQuery,e=>e.code==='57014');
 await sleep(100);
 const switching=request('POST','/api/switch',{group:'fixture',environment:'pre',timeout_ms:5000,force:false});
 for(let i=0;i<50;i++){if((await request('GET','/api/state')).routes[0].paused)break;await sleep(20)}
 assert.equal((await request('GET','/api/state')).routes[0].paused,true);
 await cancel(active);await canceled;await active.end();await switching;await idle();
 console.log('PASS CancelRequest while route is paused and normal connection cap is full');
 for(const [name,driver] of drivers){
  const c=new driver.Client(options);await c.connect();try{assert.deepEqual((await c.query('select current_database() db, current_user usr')).rows[0],{db:'app_pre_users',usr:'backend_pre'});}finally{await c.end();await idle()}
 }
 console.log('PASS same logical database and gateway account, unchanged DSN after STG -> PRE switch (clients reconnected; service process remains)');
 // Keep the same pool object and DSN across a switch. Idle sockets
 // must close automatically, while an open transaction stays on its old DB.
 async function switchingTo(environment,timeout_ms=3000){
  return fetch(base+'/api/switch',{method:'POST',headers:authHeaders,body:JSON.stringify({group:'fixture',environment,timeout_ms,force:false})});
 }
 async function waitPaused(){for(let i=0;i<100;i++){if((await request('GET','/api/state')).routes[0].paused)return;await sleep(10)}throw new Error('not paused')}
 for(const [name,driver] of drivers){
  const pool=new driver.Pool({...options,max:1});pool.on('error',()=>{});
  try{
   assert.equal((await pool.query('select current_database() db')).rows[0].db,'app_pre_users');
   const result=await switchingTo('stg',1000);assert.equal(result.status,200,await result.text());
   await sleep(100);
   const tx=await pool.connect();tx.on('error',()=>{});
   try{
    await tx.query('BEGIN');await tx.query('INSERT INTO fixture_probe VALUES(500,$1)',['drain-test']);
    const timed=await switchingTo('pre',150);assert.equal(timed.status,400);assert.equal((await request('GET','/api/state')).routes[0].active,'stg');
    assert.equal((await tx.query('select current_database() db')).rows[0].db,'app_stg_users');
    await tx.query('ROLLBACK');await tx.query('BEGIN');await tx.query('INSERT INTO fixture_probe VALUES(501,$1)',['committed-old']);
    const sw=switchingTo('pre');await waitPaused();await tx.query('SELECT 1');await tx.query('COMMIT');
    const done=await sw;assert.equal(done.status,200,await done.text());
   }finally{tx.release()}
   await sleep(100);assert.equal((await pool.query('select current_database() db')).rows[0].db,'app_pre_users');
   const verify=new driver.Client({host:'127.0.0.1',port:pgPort,user:'backend_stg',password:backendPassword.stg,database:'app_stg_users'});
   await verify.connect();try{assert.equal((await verify.query('SELECT count(*)::int n FROM fixture_probe WHERE id=501')).rows[0].n,1);await verify.query('DELETE FROM fixture_probe WHERE id=501')}finally{await verify.end()}

  }finally{await pool.end();await idle()}
  console.log('PASS',name,'same pool idle switch, transaction drain, timeout rollback, reconnect');
 }
 // A severed session with an outstanding operation has an unknown
 // outcome. Do not claim a subsequent non-forced switch is safe.
 const interrupted=new drivers[1][1].Client(options);interrupted.on('error',()=>{});await interrupted.connect();
 const interruptedQuery=interrupted.query('select pg_sleep(3)').catch(()=>{});
 await sleep(100);interrupted.connection.stream.destroy();await interruptedQuery;await idle();
 const unsafe=await switchingTo('stg',150);assert.equal(unsafe.status,400,'unknown prior query outcome was treated as idle');
 assert.equal((await request('GET','/api/state')).routes[0].active,'pre');assert.equal((await request('GET','/api/state')).routes[0].uncertain_outcome,true);
 await request('POST','/api/switch',{group:'fixture',environment:'stg',timeout_ms:5000,force:true});
 await request('POST','/api/switch',{group:'fixture',environment:'pre',timeout_ms:5000,force:false});
 console.log('PASS unknown PostgreSQL query outcome blocks safe switch until explicit force');
 // A backend least-privilege role remains read-only even if a client turns off the PG session default.
 await policy(false);
 await request('PUT','/api/upstreams',{id:'stg',name:'stg',kind:'postgresql',environment:'stg',address:endpoint,probe:'protocol',user:'backend_stg_readonly',database:'app_stg_users',password:roPassword});
 await request('POST','/api/switch',{group:'fixture',environment:'stg',timeout_ms:5000,force:false});
 for(const [name,driver] of drivers){
  const c=new driver.Client(options);await c.connect();try{
   assert.equal((await c.query('select current_user usr')).rows[0].usr,'backend_stg_readonly');
   assert.equal((await c.query('show default_transaction_read_only')).rows[0].default_transaction_read_only,'on');
   await c.query('SET default_transaction_read_only=off');
   await assert.rejects(c.query("INSERT INTO fixture_probe VALUES(101,'forbidden')"),e=>e.code==='42501');
   assert.equal((await c.query('SELECT count(*)::int n FROM fixture_probe')).rows[0].n,0);
  }finally{await c.end();await idle()}
  console.log('PASS',name,'restricted backend role blocks writes even when session read-only default is disabled');
 }
 assert((await request('GET','/api/state')).audit.some(a=>a.action==='managed.write_policy'&&a.detail.includes('read-only')));
}finally{await admin.end().catch(()=>{});if(gateway&&gateway.exitCode===null&&gateway.signalCode===null){gateway.kill('SIGTERM');await new Promise(ok=>gateway.once('exit',ok));}await rm(temp,{recursive:true,force:true})}
