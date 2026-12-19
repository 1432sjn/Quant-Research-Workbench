import {readFile} from 'node:fs/promises';
import assert from 'node:assert/strict';
import test from 'node:test';
const source=await readFile(new URL('../v4app/static/run-updates.js',import.meta.url),'utf8');
const {createRunUpdates}=await import('data:text/javascript;base64,'+Buffer.from(source).toString('base64'));
const deferred=()=>{let resolve,reject;const promise=new Promise((a,b)=>{resolve=a;reject=b;});return {promise,resolve,reject};};
function fixture(){
 const requests=[],applied=[],errors=[];let invalidations=0;
 const api=path=>{assert.equal(path,'/catalog/runs');const request=deferred();requests.push(request);return request.promise;};
 api.invalidate=()=>invalidations++;
 const updates=createRunUpdates({api,onData:rows=>applied.push(rows),onError:error=>errors.push(error)});
 return {updates,requests,applied,errors,invalidations:()=>invalidations};
}
test('idle job polls do not request results; completion refreshes once',async()=>{
 const f=fixture();await f.updates.flush();assert.equal(f.requests.length,0);
 f.updates.request();const pending=f.updates.flush();
 assert.equal(f.invalidations(),1);f.requests[0].resolve(['new result']);await pending;
 await f.updates.flush();assert.deepEqual(f.applied,[['new result']]);assert.equal(f.requests.length,1);
});
test('simultaneous completion observers share one in-flight refresh',async()=>{
 const f=fixture();f.updates.request();const a=f.updates.flush(),b=f.updates.flush();
 assert.equal(a,b);assert.equal(f.requests.length,1);f.requests[0].resolve(['a']);await Promise.all([a,b]);
});
test('a catalog read started before completion cannot restore stale results',async()=>{
 const f=fixture();const old=f.updates.read();f.updates.request();const fresh=f.updates.flush();
 f.requests[1].resolve(['new']);await fresh;f.requests[0].resolve(['old']);await old;
 assert.deepEqual(f.applied,[['new']]);
});
test('another completion during a refresh requires the newer catalog',async()=>{
 const f=fixture();f.updates.request();const pending=f.updates.flush();f.updates.request();
 f.requests[0].resolve(['only first']);await Promise.resolve();await Promise.resolve();
 assert.equal(f.requests.length,2);f.requests[1].resolve(['second','first']);await pending;
 assert.deepEqual(f.applied,[['second','first']]);
});
test('failed refresh preserves the old view and retries on the next poll',async()=>{
 const f=fixture();const initial=f.updates.read();f.requests[0].resolve(['old']);await initial;
 f.updates.request();const pending=f.updates.flush();f.requests[1].reject(Error('offline'));await pending;
 assert.deepEqual(f.applied,[['old']]);assert.equal(f.errors.length,1);
 const retry=f.updates.flush();f.requests[2].resolve(['new','old']);await retry;
 assert.deepEqual(f.applied,[['old'],['new','old']]);
});
test('newer navigation or mutation read wins over a late background read',async()=>{
 const f=fixture();f.updates.request();const pending=f.updates.flush();const navigation=f.updates.read();
 f.requests[1].resolve(['current study']);await navigation;f.requests[0].resolve(['previous study']);await pending;
 assert.deepEqual(f.applied,[['current study']]);
});
