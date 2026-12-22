import assert from 'node:assert/strict';
import { cleanupLegacy } from '../src/cleanup.ts';
import { sha256 } from '../src/artifact-store.ts';
const enc=new TextEncoder(),h=(s:string)=>sha256(enc.encode(s));
const key='data/a/b/meta/repo.json',sum='a'.repeat(64),name='obj-'+await h(key+'\0main')+'-0';
const records=new Map<string,string>(),heads=new Map<string,any>(),deleted:string[]=[],jobs:any[]=[];
heads.set(`state/artifact-objects/${await h(key)}/main.json`,{customMetadata:{layout:'trees-v2',backend:'artifacts'}});
heads.set(`state/artifacts-export-migrated/${await h(key)}.json`,{customMetadata:{layout:'trees-v2',backend:'artifacts',sha256:sum,commit:'b'.repeat(40)}});
records.set('state/artifacts-export-migration.json',JSON.stringify({complete:true}));
let parents:string[]=[];
const env:any={EXPORT_LAYOUT:'trees-v2',BUCKET:{get:async(k:string)=>records.has(k)?{json:async()=>JSON.parse(records.get(k)!)}:null,head:async(k:string)=>heads.get(k),put:async(k:string,v:string)=>{records.set(k,v);},delete:async(k:string)=>{records.delete(k);}},QUEUE:{send:async(j:any)=>{jobs.push(j);}},ARTIFACTS:{list:async()=>({repos:[{name,description:'GitHub export main: '+key}]}),get:async()=>({[Symbol.dispose](){},log:async()=>[{hash:'c'.repeat(40),parents,message:key+'\nsha256 '+sum}]}),delete:async(n:string)=>{assert.ok(records.has('state/artifacts-legacy-cleanup/'+n+'.json'));deleted.push(n);return true;}}};
await cleanupLegacy(env);
assert.deepEqual(deleted,[name]);assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup.json')!).complete,true);
assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup/'+name+'.json')!).status,'deleted');
records.delete('state/artifacts-legacy-cleanup.json');deleted.length=0;parents=['d'.repeat(40)];
await cleanupLegacy(env);assert.equal(deleted.length,0);assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup.json')!).needsReview,true);
records.delete('state/artifacts-legacy-cleanup.json');parents=[];heads.delete(`state/artifacts-export-migrated/${await h(key)}.json`);
await cleanupLegacy(env);assert.equal(deleted.length,0);assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup.json')!).errors.length,1);
assert.equal(jobs.length,1);
console.log('ok cleanup deletes only fully proved histories, preserves restore maps, and stops on missing proofs');

// An identical historical payload reuses the current native commit; no native r2-history index exists.
records.delete('state/artifacts-legacy-cleanup.json');heads.set(`state/artifacts-export-migrated/${await h(key)}.json`,{customMetadata:{layout:'trees-v2',backend:'artifacts',sha256:sum,commit:'b'.repeat(40)}});
const historicalName='obj-'+await h(key+'\0r2-history')+'-0';
env.ARTIFACTS.list=async()=>({repos:[{name:historicalName,description:'GitHub export r2-history: '+key}]});
await cleanupLegacy(env);assert.equal(deleted.at(-1),historicalName);
// An oversized current version in R2 does not erase verified, native older versions.
records.delete('state/artifacts-legacy-cleanup.json');heads.set(`state/artifact-objects/${await h(key)}/main.json`,{customMetadata:{layout:'trees-v2',backend:'r2',size:'33000000'}});
await cleanupLegacy(env);assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup.json')!).complete,true);
console.log('ok equivalent-history pointers and oversized-current exceptions');
// Preserve versions that never existed in the R2 inventory, including the current legacy index.
const first=new TextEncoder().encode('[1]'),older=new TextEncoder().encode('[]');
const firstSum=await sha256(first),oldSum=await sha256(older),writes:any[]=[];
records.delete('state/artifacts-legacy-cleanup.json');
records.set(`state/artifact-objects/${await h(key)}/main.json`,JSON.stringify({backend:'artifacts',name,commit:'c'.repeat(40),sha256:firstSum}));
heads.delete(`state/artifacts-export-migrated/${await h(key)}.json`);
env.ARTIFACTS.list=async()=>({repos:[{name,description:'GitHub export main: '+key}]});
env.ARTIFACTS.get=async()=>({[Symbol.dispose](){},log:async()=>[{hash:'c'.repeat(40),parents:['d'.repeat(40)],message:key+'\nsha256 '+firstSum},{hash:'d'.repeat(40),parents:[],message:key+'\nsha256 '+oldSum}],readFile:async({ref}:any)=>new Blob([ref==='c'.repeat(40)?first:older])});
const save:any=async(_:any,files:any[])=>{for(const f of files){writes.push(f);heads.set(`state/artifacts-export-migrated/${await h(f.sourceKey)}.json`,{customMetadata:{layout:'trees-v2',backend:'artifacts',sha256:await sha256(f.bytes),commit:'e'.repeat(40)}});}};
await cleanupLegacy(env,save);
assert.equal(writes.length,2);assert.equal(writes[0].ref,undefined);assert.equal(writes[1].ref,'r2-history');
assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup/'+name+'.json')!).copies.length,2);
// Corrupt legacy content never reaches the writer or deletion.
records.delete('state/artifacts-legacy-cleanup.json');writes.length=0;deleted.length=0;
env.ARTIFACTS.get=async()=>({[Symbol.dispose](){},log:async()=>[{hash:'c'.repeat(40),parents:[],message:key+'\nsha256 '+firstSum}],readFile:async()=>new Blob([older])});
await cleanupLegacy(env,save);assert.equal(writes.length,0);assert.equal(deleted.length,0);assert.equal(JSON.parse(records.get('state/artifacts-legacy-cleanup.json')!).errors.length,1);
// Runtime Git-import records stay privately in R2, with every old payload retained.
const runtimeKey='history/artifacts/a/b/old.bundle.json',runtimeName='obj-'+await h(runtimeKey+'\0main')+'-0';
const runtimeBytes=new TextEncoder().encode(JSON.stringify({snapshot:'repos/a/b/old.bundle',refs:[]})),runtimeSum=await sha256(runtimeBytes);
records.delete('state/artifacts-legacy-cleanup.json');writes.length=0;
env.ARTIFACTS.list=async()=>({repos:[{name:runtimeName,description:'GitHub export main: '+runtimeKey}]});
env.ARTIFACTS.get=async()=>({[Symbol.dispose](){},log:async()=>[{hash:'f'.repeat(40),parents:[],message:runtimeKey+'\nsha256 '+runtimeSum}],readFile:async()=>new Blob([runtimeBytes])});
await cleanupLegacy(env,save);assert.equal(writes.length,0);assert.ok(records.has(runtimeKey));assert.ok(records.has(`state/artifacts-legacy-runtime/${runtimeName}/${runtimeSum}.json`));assert.equal(deleted.at(-1),runtimeName);
const {storageEnv}=await import('../src/artifact-store.ts');
const rawReads:string[]=[];const runtimeEnv:any={...env,BUCKET:{get:async(k:string)=>{rawReads.push(k);return {text:async()=>'runtime'};},put:async(k:string)=>{rawReads.push(k);}},ARTIFACTS:{get:async()=>{throw new Error('runtime record must stay in R2');}}};
await storageEnv(runtimeEnv).BUCKET.get(runtimeKey);await storageEnv(runtimeEnv).BUCKET.put(runtimeKey,'runtime');assert.deepEqual(rawReads,[runtimeKey,runtimeKey]);
console.log('ok legacy-only current/history conversion, corruption rejection, runtime R2 retention and bypass');
