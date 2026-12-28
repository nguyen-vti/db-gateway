import {createRequire} from 'node:module';
import {spawn} from 'node:child_process';
import {mkdtemp,rm} from 'node:fs/promises';
import {randomBytes} from 'node:crypto';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import assert from 'node:assert/strict';
const require=createRequire(process.env.DBGW_BROWSER_NODE_MODULES?path.join(process.env.DBGW_BROWSER_NODE_MODULES,'package.json'):import.meta.url);
const {chromium:pw}=require('playwright-core');const cm=require('@sparticuz/chromium');const chromium=cm.default||cm;
const kind=process.env.DBGW_UI_MANAGED_KIND||'postgresql';assert(['postgresql','mongodb'].includes(kind));
const tmp=await mkdtemp(path.join(os.tmpdir(),'dbgw-managed-ui-')),token=randomBytes(24).toString('hex'),password='synthetic-gateway-service-password';
const port=async()=>{const s=net.createServer();await new Promise(resolve=>s.listen(0,'127.0.0.1',resolve));const p=s.address().port;await new Promise(resolve=>s.close(resolve));return p};
const admin=await port(),routePort=await port(),base='http://127.0.0.1:'+admin;
const headers={Authorization:'Bearer '+token,'Content-Type':'application/json'};
const call=async(method,p,body)=>{const res=await fetch(base+p,{method,headers,body:body===undefined?undefined:JSON.stringify(body)});let raw=await res.text();assert.equal(res.status,200,raw);assert(!raw.includes(password));return JSON.parse(raw)};
let browser,child;
try {
 child=spawn(process.env.DBGW_BINARY||'./bin/db-gateway',['-listen','127.0.0.1:'+admin,'-db',path.join(tmp,'config.db')],{env:{...process.env,DB_GATEWAY_ADMIN_TOKEN:token,DB_GATEWAY_SECRET_KEY:randomBytes(32).toString('base64'),DB_GATEWAY_EXPERIMENTAL_MANAGED:'1'},stdio:['ignore','ignore','inherit']});
 for(let i=0;i<80;i++){try{if((await fetch(base+'/healthz')).ok)break}catch{}await new Promise(r=>setTimeout(r,50))}
 for(const env of ['stg','pre'])await call('PUT','/api/upstreams',{id:'pg-'+env,name:'PG '+env,kind,environment:env,address:'127.0.0.1:15432',user:'fixture',database:'postgres',probe:'protocol',password:'fixture-only-upstream-password'});
 browser=await pw.launch({executablePath:await chromium.executablePath(),args:chromium.args,headless:true});const page=await browser.newPage({viewport:{width:1280,height:900}});const errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(base);await page.getByLabel('Admin token').fill(token);await page.getByRole('button',{name:'Unlock gateway'}).click();await page.getByRole('heading',{name:'Unified routing'}).waitFor();
 await page.getByRole('button',{name:'+ New route'}).click();let d=page.getByRole('dialog');
 await d.getByLabel('ID',{exact:true}).fill('managed');await d.getByLabel('Name',{exact:true}).fill('Managed PG');await d.getByLabel('Group',{exact:true}).fill('pilot');await d.getByLabel('Protocol',{exact:true}).selectOption(kind);await d.getByLabel('Listen IP:port').fill('127.0.0.1:'+routePort);
 await d.getByLabel('Route mode').selectOption('managed');await d.getByLabel('Active environment').selectOption('stg');await d.getByLabel('stg upstream').selectOption('pg-stg');await d.getByLabel('pre upstream').selectOption('pg-pre');await d.getByLabel('Gateway user').fill('service_fixture');await d.getByLabel('Gateway password').fill(password);
 const mappings={stg:{logical_prefix:'app_prod_',physical_prefix:'app_stg_'},pre:{logical_prefix:'app_prod_',physical_prefix:'app_pre_'}};
 await d.getByLabel('Database mappings (JSON)',{exact:true}).fill(JSON.stringify(mappings));await d.getByRole('button',{name:'Save',exact:true}).click();await d.waitFor({state:'detached'});
 const route=(await call('GET','/api/state')).routes[0];assert.equal(route.mode,'managed');assert.equal(route.kind,kind);assert.equal(route.managed.gateway_user,'service_fixture');assert.equal(route.managed.password_stored,true);assert.equal(route.managed.mappings.stg.logical_prefix,'app_prod_');
 await page.getByRole('row').filter({hasText:'Managed PG'}).getByRole('button',{name:'Edit'}).click();d=page.getByRole('dialog');assert.equal(await d.getByLabel('Gateway password').inputValue(),'');assert.equal(await d.getByLabel('Route mode').isDisabled(),true);await d.getByRole('button',{name:'Save',exact:true}).click();await d.waitFor({state:'detached'});assert.equal((await call('GET','/api/state')).routes[0].managed.password_stored,true);assert.deepEqual(errors,[]);
 console.log('PASS Chromium managed route form: mode, credentials, mapping, redaction and blank edit preserve');
}finally{await browser?.close();if(child&&child.exitCode===null&&child.signalCode===null){child.kill('SIGTERM');await new Promise(ok=>child.once('exit',ok))}await rm(tmp,{recursive:true,force:true})}
