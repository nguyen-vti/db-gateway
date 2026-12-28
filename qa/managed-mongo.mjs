// Creates users, collections and a replica set in a disposable authenticated MongoDB.
// Never run with a shared or project MongoDB endpoint.
import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {mkdtemp,rm} from 'node:fs/promises';
import {randomBytes} from 'node:crypto';
import os from 'node:os';
import net from 'node:net';
import path from 'node:path';
import assert from 'node:assert/strict';
if(process.env.DBGW_MANAGED_MONGO_REAL!=='1')throw new Error('disposable Mongo fixture opt-in required');
const require=createRequire(process.env.DBGW_MONGO_NODE_MODULES?path.join(process.env.DBGW_MONGO_NODE_MODULES,'package.json'):import.meta.url);
const drivers=['mongo41','mongo59','mongo6'].map(n=>[n,require(n),require(n+'/package.json').version]);
const endpoint=process.env.DBGW_MANAGED_MONGO_ADDR;assert(endpoint?.startsWith('127.0.0.1:'));
const fixtureAdmin='fixture_admin',bootstrapped=process.env.DBGW_MANAGED_MONGO_BOOTSTRAPPED==='1',fixturePassword=bootstrapped?process.env.DBGW_MANAGED_MONGO_ADMIN_PASSWORD:randomBytes(24).toString('hex');assert(fixturePassword);
const backendPassword={stg:randomBytes(24).toString('hex'),pre:randomBytes(24).toString('hex')};
const serviceUser='fixture_service',servicePassword=randomBytes(24).toString('hex'),token=randomBytes(24).toString('hex');
const temp=await mkdtemp(path.join(os.tmpdir(),'dbgw-mongo-'));
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const port=async()=>{const s=net.createServer();await new Promise(resolve=>s.listen(0,'127.0.0.1',resolve));const p=s.address().port;await new Promise(resolve=>s.close(resolve));return p};
const adminPort=await port(),routePort=await port(),base='http://127.0.0.1:'+adminPort;
const headers={Authorization:'Bearer '+token,'Content-Type':'application/json'};
async function request(method,url,body){const res=await fetch(base+url,{method,headers,body:body===undefined?undefined:JSON.stringify(body)});const raw=await res.text();assert.equal(res.status,200,raw);for(const p of [servicePassword,...Object.values(backendPassword)])assert(!raw.includes(p),'secret returned');return JSON.parse(raw)}
let gateway,setup,admin;
try{
 const C=drivers[2][1].MongoClient,localUri='mongodb://'+endpoint+'/?directConnection=true';
 if(!bootstrapped){
 setup=new C(localUri,{serverSelectionTimeoutMS:3000,connectTimeoutMS:2000});await setup.connect();
 const adb=setup.db('admin');
 // The fixture is fresh and the localhost exception permits replica set initiation and first user only.
 await adb.command({replSetInitiate:{_id:'fixtureRS',members:[{_id:0,host:endpoint}]}});
 let primary=false;for(let i=0;i<80;i++){try{primary=(await adb.command({hello:1})).isWritablePrimary;if(primary)break}catch{}await sleep(250)}assert(primary,'replica did not elect primary');
 await adb.command({createUser:fixtureAdmin,pwd:fixturePassword,roles:[{role:'root',db:'admin'}],mechanisms:['SCRAM-SHA-256']});await setup.close();setup=null;
 }
 admin=new C('mongodb://'+fixtureAdmin+':'+fixturePassword+'@'+endpoint+'/admin?directConnection=true&authMechanism=SCRAM-SHA-256',{serverSelectionTimeoutMS:5000});await admin.connect();
 for(const env of ['stg','pre']){
  await admin.db('admin').command({createUser:'backend_'+env,pwd:backendPassword[env],roles:[{role:'readWriteAnyDatabase',db:'admin'}],mechanisms:['SCRAM-SHA-256']});
  await admin.db('app_'+env+'_users').collection('fixture_items').insertOne({marker:env});
  await admin.db('legacy_'+env).collection('fixture_items').insertOne({marker:'legacy-'+env});
 }
 await admin.db('unmapped_hidden_fixture').collection('fixture_items').insertOne({marker:'hidden'});
 const env={...process.env,DB_GATEWAY_ADMIN_TOKEN:token,DB_GATEWAY_SECRET_KEY:randomBytes(32).toString('base64'),DB_GATEWAY_EXPERIMENTAL_MANAGED:'1'};
 const tlsCert=process.env.DBGW_MONGO_FRONT_TLS_CERT;if(tlsCert){env.DB_GATEWAY_MANAGED_TLS_CERT=tlsCert;env.DB_GATEWAY_MANAGED_TLS_KEY=process.env.DBGW_MONGO_FRONT_TLS_KEY}
 gateway=spawn(process.env.DBGW_BINARY||'./bin/db-gateway',['-listen','127.0.0.1:'+adminPort,'-db',path.join(temp,'config.db')],{env,stdio:['ignore','ignore','inherit']});
 for(let i=0;i<80;i++){try{if((await fetch(base+'/healthz')).ok)break}catch{}await sleep(100)}
 for(const env of ['stg','pre'])await request('PUT','/api/upstreams',{id:env,name:env,kind:'mongodb',environment:env,address:endpoint,probe:'protocol',user:'backend_'+env,database:'admin',password:backendPassword[env]});
 await request('PUT','/api/routes',{id:'mongo',name:'Managed Mongo',kind:'mongodb',group:'fixture',listen:'127.0.0.1:'+routePort,active:'stg',targets:{stg:'stg',pre:'pre'},mode:'managed',managed:{gateway_user:serviceUser,mappings:{stg:{logical_prefix:'app_prod_',physical_prefix:'app_stg_',overrides:{app_prod_exception:'legacy_stg'}},pre:{logical_prefix:'app_prod_',physical_prefix:'app_pre_',overrides:{app_prod_exception:'legacy_pre'}}}},managed_password:servicePassword});
 const uri=(pw=servicePassword,user=serviceUser,auth='admin')=>'mongodb://'+user+':'+pw+'@127.0.0.1:'+routePort+'/app_prod_users?directConnection=true&authSource='+auth;
 const opts={serverSelectionTimeoutMS:5000,connectTimeoutMS:3000,maxPoolSize:1,retryWrites:false,compressors:["zlib"], ...(tlsCert?{tls:true,tlsCAFile:tlsCert}:{})};
 async function idle(){for(let i=0;i<80;i++){const r=(await request('GET','/api/state')).routes[0];if(r.connections===0&&r.pending===0)return;await sleep(20)}throw new Error('gateway connections did not close')}
 const policyURL='/api/routes/mongo/write-policy';
 function policy(allow,confirmation=''){return request('POST',policyURL,{environment:'stg',allow_write:allow,confirmation})}
 assert.equal((await request('GET','/api/state')).routes[0].read_only.stg,true);
 for(const [name,driver,version] of drivers){
  const c=new driver.MongoClient(uri(),opts);await c.connect();
  try{
   const col=c.db('app_prod_users').collection('fixture_items');
   assert.equal((await col.findOne({marker:'stg'})).marker,'stg');
   for(const op of [
    ()=>col.insertOne({guard:'denied'}),()=>col.updateOne({marker:'stg'},{$set:{guard:'denied'}}),()=>col.deleteOne({marker:'stg'}),()=>col.findOneAndUpdate({marker:'stg'},{$set:{guard:'denied'}}),()=>col.createIndex({guard:1}),
    ()=>col.aggregate([{$out:'guard_denied'}]).toArray(),()=>col.aggregate([{$facet:{nested:[{$merge:'guard_denied'}]}}]).toArray()
   ])await assert.rejects(op(),e=>e.code===13);
   const session=c.startSession();try{session.startTransaction();assert.equal((await col.findOne({marker:'stg'},{session})).marker,'stg');await session.commitTransaction()}finally{await session.endSession()}
   const denied=await fetch(base+policyURL,{method:'POST',headers,body:JSON.stringify({environment:'stg',allow_write:true,confirmation:'ENABLE WRITE mongo stg'})});assert.equal(denied.status,400);
  }finally{await c.close();await idle()}
  console.log('PASS',name,version,'default STG read-only, read transaction, strict write/DDL/nested $out/$merge denied');
 }
 assert.equal(await admin.db('app_stg_users').collection('fixture_items').countDocuments(),1);
 assert.equal((await admin.db('app_stg_users').listCollections({name:'guard_denied'}).toArray()).length,0);
 const unconfirmed=await fetch(base+policyURL,{method:'POST',headers,body:JSON.stringify({environment:'stg',allow_write:true})});assert.equal(unconfirmed.status,400);
 await policy(true,'ENABLE WRITE mongo stg');
 const opened=await request('GET','/api/state');assert.equal(opened.routes[0].read_only.stg,false);assert(opened.audit.some(a=>a.action==='managed.write_policy'&&a.detail.includes('read-write')));
 for(const [name,driver,version] of drivers){
  for(const [pw,user] of [['incorrect-password',serviceUser],[servicePassword,'wrong_user']]){
   const bad=new driver.MongoClient(uri(pw,user),opts);
   try{await assert.rejects(async()=>{await bad.connect();await bad.db('app_prod_users').command({ping:1})},e=>e.code===18||/auth/i.test(e.message))}finally{await bad.close().catch(()=>{});await idle()}
  }
  const c=new driver.MongoClient(uri(servicePassword,serviceUser,name==='mongo41'?'app_prod_users':'admin'),opts);
  await c.connect();
  try{
   const db=c.db('app_prod_users'),col=db.collection('fixture_items');
   assert.equal((await col.findOne({marker:'stg'})).marker,'stg');
   assert.equal((await c.db('app_prod_exception').collection('fixture_items').findOne()).marker,'legacy-stg');
   await assert.rejects(c.db('unmapped_hidden_fixture').collection('fixture_items').findOne(),e=>e.code===13);
   const identity=name;await col.insertMany(Array.from({length:9},(_,i)=>({test:identity,n:i,ns:'user field unchanged',bin:new driver.Binary(Buffer.from([0,1,2]))})));
   const cursor=col.find({test:identity},{batchSize:2}).sort({n:1});const rows=await cursor.toArray();assert.equal(rows.length,9);assert.deepEqual(rows.map(x=>x.n),[0,1,2,3,4,5,6,7,8]);assert.equal(rows[0].ns,'user field unchanged');
   const dbs=await c.db('admin').admin().listDatabases();assert(dbs.databases.some(d=>d.name==='app_prod_users'));assert(dbs.databases.some(d=>d.name==='app_prod_exception'));assert(!dbs.databases.some(d=>d.name.includes('app_stg_')||d.name.includes('app_pre_')||d.name.includes('hidden')||d.name==='admin'));
   const session=c.startSession();try{
    session.startTransaction();await col.insertOne({txn:identity,commit:false},{session});await session.abortTransaction();assert.equal(await col.countDocuments({txn:identity,commit:false}),0);
    session.startTransaction();await col.insertOne({txn:identity,commit:true},{session});await session.commitTransaction();assert.equal(await col.countDocuments({txn:identity,commit:true}),1);
   }finally{await session.endSession()}
   await col.updateOne({test:identity,n:0},{$set:{updated:true}});assert.equal((await col.findOne({test:identity,n:0})).updated,true);
   assert.equal((await col.deleteOne({test:identity,n:8})).deletedCount,1);
   console.log('PASS',name,version,tlsCert?'TLS':'plain',': SCRAM, mapping/exception, denied DB, insert/update/delete, BSON, 9-doc cursor getMore, listDatabases, commit/abort');
  }finally{await c.close();await idle()}
 }
 // The backend credential is independently required, not merely gateway auth.
 const upstreamStg={id:'stg',name:'stg',kind:'mongodb',environment:'stg',address:endpoint,probe:'protocol',user:'backend_stg',database:'admin'};
 await request('PUT','/api/upstreams',{...upstreamStg,password:'wrong-backend-password'});
 const backendBad=new drivers[2][1].MongoClient(uri(),opts);
 try{await assert.rejects(async()=>{await backendBad.connect();await backendBad.db('app_prod_users').command({ping:1})},e=>e.code===18||/auth/i.test(e.message))}finally{await backendBad.close().catch(()=>{});await idle()}
 await request('PUT','/api/upstreams',{...upstreamStg,password:backendPassword.stg});
 console.log('PASS independent upstream password required after successful service SCRAM');
 await request('POST','/api/switch',{group:'fixture',environment:'pre',timeout_ms:5000,force:false});
 for(const [name,driver] of drivers){const c=new driver.MongoClient(uri(),opts);await c.connect();try{assert.equal((await c.db('app_prod_users').collection('fixture_items').findOne()).marker,'pre');assert.equal((await c.db('app_prod_exception').collection('fixture_items').findOne()).marker,'legacy-pre');assert.equal(await c.db('app_prod_users').collection('fixture_items').countDocuments({test:name}),0)}finally{await c.close();await idle()}}
 console.log('PASS unchanged logical DB and service account after STG -> PRE switch, environment isolation');
 // Preserve pooled client, existing cursor and transaction across drain.
 async function switchingTo(environment,timeout_ms=3000){return fetch(base+'/api/switch',{method:'POST',headers,body:JSON.stringify({group:'fixture',environment,timeout_ms,force:false})})}
 async function waitPaused(){for(let i=0;i<100;i++){if((await request('GET','/api/state')).routes[0].paused)return;await sleep(10)}throw new Error('not paused')}
 for(const [name,driver] of drivers){
  const c=new driver.MongoClient(uri(),opts);await c.connect();
  try{
   const col=c.db('app_prod_users').collection('fixture_items');
   assert.equal((await col.findOne()).marker,'pre');
   const idleSwitch=await switchingTo('stg',1000);assert.equal(idleSwitch.status,200,await idleSwitch.text());await sleep(100);
   // Drivers may need a fresh read after stale pooled sockets close;
   // no writes are replayed by the gateway.
   async function current(){for(let i=0;i<5;i++){try{return await col.findOne({marker:{$exists:true}})}catch(e){if(i===4)throw e;await sleep(100)}}}
   assert.equal((await current()).marker,'stg');
   const cursor=col.find({test:name},{batchSize:2}).sort({n:1});assert.equal((await cursor.next()).n,0);
   const timeout=await switchingTo('pre',150);assert.equal(timeout.status,400);assert.equal((await request('GET','/api/state')).routes[0].active,'stg');
   const sw=switchingTo('pre');await waitPaused();await assert.rejects(col.findOne({marker:'stg'}),e=>e.code===13);const rest=await cursor.toArray();assert.equal(rest.length,7);
   const done=await sw;assert.equal(done.status,200,await done.text());await sleep(100);assert.equal((await current()).marker,'pre');
   const session=c.startSession();try{
    session.startTransaction();assert.equal((await col.findOne({marker:'pre'},{session})).marker,'pre');await col.insertOne({drainCommit:name},{session});
    const timeout=await switchingTo('stg',150);assert.equal(timeout.status,400);
    const sw=switchingTo('stg');await waitPaused();assert.equal((await col.findOne({marker:'pre'},{session})).marker,'pre');await session.commitTransaction();
    const done=await sw;assert.equal(done.status,200,await done.text());
   }finally{await session.endSession()}
   await sleep(100);assert.equal((await current()).marker,'stg');
   assert.equal(await admin.db('app_pre_users').collection('fixture_items').countDocuments({drainCommit:name}),1);
   assert.equal(await admin.db('app_stg_users').collection('fixture_items').countDocuments({drainCommit:name}),0);
   await admin.db('app_pre_users').collection('fixture_items').deleteOne({drainCommit:name});
   const killed=col.find({test:name},{batchSize:2});await killed.next();
   const lastSwitch=switchingTo('pre');await waitPaused();await killed.close();const last=await lastSwitch;assert.equal(last.status,200,await last.text());

  }finally{await c.close();await idle()}
  console.log('PASS',name,'same client idle switch, cursor drain, transaction drain, timeout keeps old environment');
 }
 // The fixture backend can additionally enforce a real read-only role.
 const roPassword=randomBytes(24).toString('hex');await admin.db('admin').command({createUser:'backend_stg_readonly',pwd:roPassword,roles:[{role:'read',db:'app_stg_users'},{role:'read',db:'legacy_stg'}],mechanisms:['SCRAM-SHA-256']});
 await request('PUT','/api/upstreams',{...upstreamStg,user:'backend_stg_readonly',password:roPassword});
 await request('POST','/api/switch',{group:'fixture',environment:'stg',timeout_ms:5000,force:false});
 const roClient=new drivers[2][1].MongoClient(uri(),opts);await roClient.connect();try{
  const col=roClient.db('app_prod_users').collection('fixture_items');
  assert.equal((await col.findOne({marker:'stg'})).marker,'stg');
  await assert.rejects(col.insertOne({guard:'backend-denied'}),e=>e.code===13);
 }finally{await roClient.close();await idle()}
 await policy(false);
 assert.equal(await admin.db('app_stg_users').collection('fixture_items').countDocuments({guard:{$exists:true}}),0);
 assert((await request('GET','/api/state')).audit.some(a=>a.action==='managed.write_policy'&&a.detail.includes('read-only')));
 console.log('PASS backend read-only role denies writes even with explicit gateway write override; restored STG read-only');
}finally{await setup?.close().catch(()=>{});await admin?.close().catch(()=>{});if(gateway&&gateway.exitCode===null&&gateway.signalCode===null){gateway.kill('SIGTERM');await new Promise(ok=>gateway.once('exit',ok))}await rm(temp,{recursive:true,force:true})}
