import {readFile} from 'node:fs/promises';
import assert from 'node:assert/strict';
const source=await readFile(new URL('../v4app/static/api.js',import.meta.url),'utf8');
const {createApi}=await import('data:text/javascript;base64,'+Buffer.from(source).toString('base64'));
let calls=0, clock=0, release, fail=false;
const api=createApi(async()=>{calls++;if(release)await new Promise(resolve=>release=resolve);return {ok:!fail,json:async()=>fail?{detail:'retry'}:{value:calls}}},()=>clock);
await api('/catalog/pools');await api('/catalog/pools');assert.equal(calls,1);
clock=9000;await api('/catalog/pools');assert.equal(calls,2);
await api('/catalog/jobs');await api('/catalog/jobs');assert.equal(calls,4);
await api('/catalog/conversations/id');await api('/catalog/conversations/id');assert.equal(calls,6);
await api('/catalog/pools/id/archive',{});await api('/catalog/pools');assert.equal(calls,8);
api.invalidate();release=true;const a=api('/pools/id/fields'),b=api('/pools/id/fields');release();release=null;assert.deepEqual(await a,await b);assert.equal(calls,9);
api.invalidate();fail=true;await assert.rejects(api('/pools/id/fields'),/retry/);fail=false;await api('/pools/id/fields');assert.equal(calls,11);
// A response started before a mutation must never repopulate the cache.
api.invalidate();release=true;const old=api('/pools/id/fields');api.invalidate();release();release=null;await old;await api('/pools/id/fields');assert.equal(calls,13);
console.log('PASS: TTL, deduplication, live jobs/chat, mutation invalidation, failed-request retry, stale-response exclusion');
// A hung read releases the in-flight entry so polling can recover.
let stalled=true;
const timed=createApi(async(path,{signal})=>{
 if(stalled)await new Promise((resolve,reject)=>signal.addEventListener('abort',()=>reject(Error('aborted')),{once:true}));
 return {ok:true,json:async()=>({recovered:true})};
},Date.now,10);
await assert.rejects(timed('/catalog/pools'),/逾時/);
stalled=false;assert.deepEqual(await timed('/catalog/pools'),{recovered:true});
console.log('PASS: hung reads time out and recover on retry');
