import { createRequire } from 'node:module';
import { mkdtemp, rm } from 'node:fs/promises';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import assert from 'node:assert/strict';
const require=createRequire(process.env.DBGW_BROWSER_NODE_MODULES ? path.join(process.env.DBGW_BROWSER_NODE_MODULES,'package.json') : import.meta.url);
const { chromium: pw }=require('playwright-core');const module=require('@sparticuz/chromium');const chromium=module.default||module;
const tmp=await mkdtemp(path.join(os.tmpdir(),'dbgw-credential-ui-'));
const port=await new Promise(resolve=>{const s=net.createServer();s.listen(0,'127.0.0.1',()=>{const p=s.address().port;s.close(()=>resolve(p))})});
const base='http://127.0.0.1:'+port,token=randomBytes(24).toString('hex'),key=randomBytes(32).toString('base64'),password='synthetic-UI-credential-!123';
let browser,child;
const headers={Authorization:'Bearer '+token};
const getState=async()=>{const res=await fetch(base+'/api/state',{headers});assert.equal(res.status,200);const raw=await res.text();assert(!raw.includes(password));assert(!raw.includes(key));return JSON.parse(raw)};
try {
 child=spawn(process.env.DBGW_BINARY||'./bin/db-gateway',['-listen','127.0.0.1:'+port,'-db',path.join(tmp,'config.db')],{env:{...process.env,DB_GATEWAY_ADMIN_TOKEN:token,DB_GATEWAY_SECRET_KEY:key},stdio:['ignore','ignore','inherit']});
 for(let i=0;i<80;i++){try{if((await fetch(base+'/healthz')).ok)break}catch{}await new Promise(r=>setTimeout(r,50))}
 browser=await pw.launch({executablePath:await chromium.executablePath(),args:chromium.args,headless:true});
 const page=await browser.newPage({viewport:{width:1280,height:900}});const errors=[];page.on('pageerror',e=>errors.push(e.message));
 await page.goto(base);await page.getByLabel('Admin token').fill(token);await page.getByRole('button',{name:'Unlock gateway'}).click();await page.getByRole('heading',{name:'Unified routing'}).waitFor();await page.getByRole('button',{name:'Upstreams',exact:true}).click();
 await page.getByRole('button',{name:'+ New upstream'}).click();
 let d=page.getByRole('dialog');await d.getByLabel('ID',{exact:true}).fill('fixture');await d.getByLabel('Display name').fill('Encrypted fixture');await d.getByLabel('Protocol',{exact:true}).selectOption('postgresql');await d.getByLabel('Environment',{exact:true}).fill('stg');await d.getByLabel('Host:port').fill('127.0.0.1:15432');await d.getByLabel('Stored password',{exact:true}).fill(password);
 await d.getByRole('button',{name:'Save',exact:true}).click();await d.waitFor({state:'detached'});
 let s=await getState();assert.equal(s.upstreams[0].password_stored,true);
 const row=page.getByRole('row').filter({hasText:'Encrypted fixture'});await row.getByText('Encrypted password',{exact:true}).waitFor();await row.getByRole('button',{name:'Edit',exact:true}).click();
 d=page.getByRole('dialog');assert.equal(await d.getByLabel('Stored password (configured)',{exact:true}).inputValue(),'');
 await d.getByLabel('Display name').fill('Updated fixture');await d.getByRole('button',{name:'Save',exact:true}).click();await d.waitFor({state:'detached'});
 s=await getState();assert.equal(s.upstreams[0].password_stored,true);assert.equal(s.upstreams[0].name,'Updated fixture');
 await page.getByRole('row').filter({hasText:'Updated fixture'}).getByRole('button',{name:'Edit',exact:true}).click();d=page.getByRole('dialog');await d.getByLabel('Remove stored password').check();await d.getByLabel('Password env variable').fill('FIXTURE_ENV');await d.getByRole('button',{name:'Save',exact:true}).click();await d.waitFor({state:'detached'});
 s=await getState();assert(!s.upstreams[0].password_stored);assert.equal(s.upstreams[0].password_env,'FIXTURE_ENV');assert.deepEqual(errors,[]);
 assert.equal(await page.evaluate(()=>JSON.stringify(sessionStorage).includes('synthetic-UI-credential')),false);
 console.log('PASS Chromium credential UI: create, API redaction, blank edit preserves, explicit remove and switch to env, no browser storage of password');
}finally{await browser?.close();child?.kill('SIGTERM');await rm(tmp,{recursive:true,force:true})}
