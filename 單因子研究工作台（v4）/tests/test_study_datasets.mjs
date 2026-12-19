import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
const source=await readFile(new URL('../v4app/static/study-datasets.js',import.meta.url),'utf8');
const {availableStudySplits,replacementSplit}=await import('data:text/javascript;base64,'+Buffer.from(source).toString('base64'));
test('exclude archived datasets and follow multiple field edits',()=>{
 const splits=[{id:'a',dataset_id:'old'},{id:'b',dataset_id:'middle',parent_split_id:'a'},{id:'c',dataset_id:'latest',parent_split_id:'b'},{id:'d',dataset_id:'other'}];
 const datasets=[{id:'latest'},{id:'other'}];
 assert.deepEqual(availableStudySplits(splits,datasets).map(s=>s.id),['c','d']);
 assert.equal(replacementSplit('a',splits,datasets).id,'c');
 assert.equal(replacementSplit('c',splits,datasets),undefined);
});
