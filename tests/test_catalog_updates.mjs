import {readFile} from 'node:fs/promises';
import assert from 'node:assert/strict';
import test from 'node:test';
const source=await readFile(new URL('../v4app/static/catalog-updates.js',import.meta.url),'utf8');
const {createCatalogUpdates,catalogKinds}=await import('data:text/javascript;base64,'+Buffer.from(source).toString('base64'));
const deferred=()=>{let resolve,reject;const promise=new Promise((a,b)=>{resolve=a;reject=b;});return {promise,resolve,reject};};
const tick=()=>new Promise(r=>setImmediate(r));
function fixture(){
 const requests=[],state={},errors=[];let invalidations=0;
 const api=path=>{const request={kind:path.split('/').at(-1),...deferred()};requests.push(request);return request.promise;};
 api.invalidate=()=>invalidations++;
 const updates=createCatalogUpdates({api,onData:batch=>Object.assign(state,batch),onError:kinds=>errors.push(kinds)});
 return {updates,requests,state,errors,invalidations:()=>invalidations};
}
async function initial(f){
 f.updates.observe({});const promise=f.updates.flush();f.requests.forEach(r=>r.resolve([r.kind+' original']));await promise;
}
test('initial snapshot loads seven catalogs; unchanged polls and job progress do not reload',async()=>{
 const f=fixture();await initial(f);assert.equal(f.requests.length,7);
 for(let i=1;i<=10;i++){f.updates.observe({jobs:i});await f.updates.flush();}
 assert.equal(f.requests.length,7);assert.equal(f.invalidations(),1);
 assert.deepEqual(Object.keys(f.state).sort(),[...catalogKinds].sort());
});
test('pool and dataset publication refresh only changed catalogs as one batch',async()=>{
 const f=fixture();await initial(f);f.updates.observe({pools:1,datasets:1,splits:1});const promise=f.updates.flush();
 assert.deepEqual(f.requests.slice(7).map(r=>r.kind),['pools','datasets','splits']);
 f.requests.slice(7).forEach(r=>r.resolve([r.kind+' new']));await promise;
 assert.deepEqual(f.state.pools,['pools new']);assert.deepEqual(f.state.factors,['factors original']);
});
test('concurrent refreshes share requests',async()=>{
 const f=fixture();await initial(f);f.updates.observe({runs:1});
 const a=f.updates.flush(),b=f.updates.flush();assert.equal(a,b);
 f.requests.at(-1).resolve(['run']);await a;assert.equal(f.requests.length,8);
});
test('late response is discarded when another revision arrives during request',async()=>{
 const f=fixture();await initial(f);f.updates.observe({runs:1});
 const promise=f.updates.flush();f.updates.observe({runs:2,pools:1});
 f.requests[7].resolve(['stale']);await tick();
 assert.deepEqual(f.state.runs,['runs original']);
 assert.deepEqual(f.requests.slice(8).map(r=>r.kind),['pools','runs']);
 f.requests.slice(8).forEach(r=>r.resolve(['current']));await promise;
 assert.deepEqual(f.state.runs,['current']);assert.deepEqual(f.state.pools,['current']);
});
test('partial failure preserves prior catalog, applies successful changes, and retries next poll',async()=>{
 const f=fixture();await initial(f);f.updates.observe({factors:1,studies:1});
 const promise=f.updates.flush();f.requests[7].reject(Error('offline'));f.requests[8].resolve(['new study']);await promise;
 assert.deepEqual(f.state.factors,['factors original']);assert.deepEqual(f.state.studies,['new study']);
 assert.deepEqual(f.errors.at(-1),['factors']);
 const retry=f.updates.flush();assert.equal(f.requests.at(-1).kind,'factors');
 f.requests.at(-1).resolve(['new factor']);await retry;assert.deepEqual(f.errors.at(-1),[]);
});
test('delete then recreate same id is visible, even when revision decreases after restore',async()=>{
 const f=fixture();await initial(f);
 for(const [revision,rows] of [[8,[]],[9,['same id']],[1,['restored backup']]]){
  f.updates.observe({pools:revision});const promise=f.updates.flush();f.requests.at(-1).resolve(rows);await promise;
  assert.deepEqual(f.state.pools,rows);
 }
});
test('initial failure is retried without a new revision',async()=>{
 const f=fixture();f.updates.observe({});const promise=f.updates.flush();
 f.requests.forEach(r=>r.kind==='conversations'?r.reject(Error('offline')):r.resolve([]));await promise;
 const retry=f.updates.flush();assert.equal(f.requests.length,8);f.requests.at(-1).resolve(['chat']);await retry;
 assert.deepEqual(f.state.conversations,['chat']);
});
