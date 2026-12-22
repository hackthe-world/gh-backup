// Authorized removal of obsolete per-file repositories, only after every observed version has a native copy.
import type { Env } from './index.ts';
import { sha256 } from './artifact-store.ts';
import { writeExportTrees } from './export-trees.ts';
const enc = new TextEncoder(), STATE = 'state/artifacts-legacy-cleanup.json';
const hash = (s: string) => sha256(enc.encode(s));
export async function cleanupLegacy(env: Env, write = writeExportTrees) {
  if (!env.ARTIFACTS || env.EXPORT_LAYOUT !== 'trees-v2') throw new Error('Native Artifacts layout is required for cleanup');
  const old = await (await env.BUCKET.get(STATE))?.json<any>();
  if (old?.complete || old?.needsReview) return;
  const page = await env.ARTIFACTS.list({limit:25,cursor:old?.cursor});
  let deleted=old?.deleted??0, skipped=old?.skipped??0;
  const errors: {name:string;error:string}[]=[];
  const process = async (info: Omit<ArtifactsRepoInfo,'remote'>) => {
    if (!/^obj-[a-f0-9]{64}-\d+$/.test(info.name)) return;
    const skip = async (reason:string) => { skipped++; await env.BUCKET.put(`state/artifacts-legacy-cleanup-skipped/${info.name}.json`,JSON.stringify({name:info.name,reason,at:new Date().toISOString()})); };
    const identity=info.description?.match(/^GitHub export (main|r2-history): (.+)$/);
    if(!identity) return skip('ownership');
    const [,ref,key]=identity;
    if(!info.name.startsWith('obj-'+await hash(key+'\0'+ref)+'-')) return skip('identity');
    const currentKey=`state/artifact-objects/${await hash(key)}/main.json`;
    const current=await (await env.BUCKET.get(currentKey))?.json<any>();
    const runtime=key.startsWith('history/artifacts/');
    using repo=await env.ARTIFACTS!.get(info.name);
    const commits=await repo.log({limit:1000}), hashes=new Set(commits.map(c=>c.hash));
    if(!commits.length||commits.some(c=>c.parents.some(p=>!hashes.has(p)))) return skip('incomplete ancestry');
    const read = async (commit: string) => {
      const blob=await repo.readFile({ref:commit,path:'content'});
      if(!blob)throw new Error(`Missing legacy payload: ${info.name}@${commit}`);
      return new Uint8Array(await blob.arrayBuffer());
    };
    // Some exports were first collected after writes moved away from R2. They are absent
    // from the R2 migration inventory; migrate the live index before removing its repo.
    if(!runtime&&current?.backend==='artifacts'&&current.name===info.name&&current.layout!=='trees-v2') {
      const bytes=await read(current.commit);
      if(await sha256(bytes)!==current.sha256)throw new Error(`Legacy current checksum mismatch: ${key}`);
      await write(env,[{key,bytes,sourceKey:key,options:current.options}]);
    }
    const copies=[];
    for(const c of commits) {
      const sum=c.message.match(/\nsha256 ([a-f0-9]{64})(?:\n|$)/)?.[1];
      if(!sum)return skip('unknown checksum');
      if(runtime) {
        const bytes=await read(c.hash);
        if(await sha256(bytes)!==sum)throw new Error(`Runtime import checksum mismatch: ${key}`);
        const payload=JSON.parse(new TextDecoder().decode(bytes));
        if(Object.keys(payload).some(k=>!['snapshot','refs'].includes(k))||typeof payload.snapshot!=='string'||!payload.snapshot.startsWith('repos/')||!Array.isArray(payload.refs))throw new Error('Invalid Git import bookkeeping');
        const objectKey=`state/artifacts-legacy-runtime/${info.name}/${sum}.json`;
        await env.BUCKET.put(objectKey,bytes,{customMetadata:{sha256:sum}});
        if(!(await env.BUCKET.head(key)))await env.BUCKET.put(key,bytes,{customMetadata:{sha256:sum}});
        copies.push({oldCommit:c.hash,sha256:sum,backend:'r2',objectKey});
        continue;
      }
      let proofKey=`state/artifacts-export-migrated/${await hash(key)}.json`, proof=await env.BUCKET.head(proofKey);
      const valid=()=>proof?.customMetadata?.layout==='trees-v2'&&proof.customMetadata.backend==='artifacts'&&proof.customMetadata.sha256===sum&&!!proof.customMetadata.commit;
      if(!valid()){proofKey=`state/artifacts-export-migrated/${await hash(`history/${key}/${sum}.json`)}.json`;proof=await env.BUCKET.head(proofKey);}
      if(!valid()) {
        const bytes=await read(c.hash);
        if(await sha256(bytes)!==sum)throw new Error(`Legacy version checksum mismatch: ${key}`);
        const sourceKey=`history/${key}/${sum}.json`;
        await write(env,[{key,bytes,ref:'r2-history',sourceKey,options:current?.options}]);
        proofKey=`state/artifacts-export-migrated/${await hash(sourceKey)}.json`;proof=await env.BUCKET.head(proofKey);
        if(!valid())throw new Error(`Legacy version has no verified native proof: ${key}`);
      }
      copies.push({oldCommit:c.hash,sha256:sum,proofKey,nativeCommit:proof!.customMetadata!.commit});
    }
    const record={name:info.name,key,description:info.description,copies,at:new Date().toISOString()};
    const recordKey=`state/artifacts-legacy-cleanup/${info.name}.json`;
    await env.BUCKET.put(recordKey,JSON.stringify({...record,status:'verified-before-delete'}));
    if(await env.ARTIFACTS!.delete(info.name)) deleted++;
    await env.BUCKET.put(recordKey,JSON.stringify({...record,status:'deleted'}));
    await env.BUCKET.delete(`state/artifacts-legacy-cleanup-skipped/${info.name}.json`);
  };
  for(let n=0;n<page.repos.length;n+=4) {
    const batch=page.repos.slice(n,n+4), results=await Promise.allSettled(batch.map(process));
    results.forEach((r,i)=>{if(r.status==='rejected')errors.push({name:batch[i].name,error:String(r.reason)});});
  }
  const migration=await (await env.BUCKET.get('state/artifacts-export-migration.json'))?.json<any>();
  const complete=!page.cursor&&skipped===0&&errors.length===0;
  const needsReview=!page.cursor&&skipped>0&&migration?.complete===true;
  const state={cursor:errors.length?old?.cursor:page.cursor,deleted,skipped:page.cursor||needsReview?skipped:0,complete,needsReview,errors,at:new Date().toISOString()};
  await env.BUCKET.put(STATE,JSON.stringify(state),{customMetadata:{deleted:String(deleted),skipped:String(skipped),complete:String(complete),needsReview:String(needsReview),at:state.at}});
  if(!complete&&!needsReview)await env.QUEUE.send({cleanupLegacyArtifacts:true},{delaySeconds:errors.length?60:page.cursor?0:600});
}
