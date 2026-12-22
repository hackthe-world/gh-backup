import assert from 'node:assert/strict';
import { verifyExportFile } from '../src/export-trees.ts';
import { oid, sha256 } from '../src/artifact-store.ts';
import { createHash } from 'node:crypto';
(crypto as any).DigestStream = class extends WritableStream {
  digest: Promise<ArrayBuffer>;
  constructor(alg: string) {
    const h = createHash(alg.replace('-', '').toLowerCase()); let done!: (b:ArrayBuffer)=>void;
    super({write:c=>void h.update(c),close:()=>done(new Uint8Array(h.digest()).buffer)});
    this.digest = new Promise(r=>done=r);
  }
};
const bytes = new TextEncoder().encode('verified binary payload\u0000'), checksum = await sha256(bytes);
let blobs = 0;
const repo = {readFile:async()=>{throw Object.assign(new Error('internal'),{code:'INTERNAL_ERROR'});},readBlob:async(hash:string)=>{blobs++;assert.equal(hash,await oid('blob',bytes));return new Blob([bytes]);}};
await verifyExportFile(repo,'a'.repeat(40),'actions/test.zip',bytes,checksum);
assert.equal(blobs,1);
await assert.rejects(verifyExportFile({...repo,readBlob:async()=>new Blob(['wrong'])},'a'.repeat(40),'actions/test.zip',bytes,checksum),/mismatch/);
await assert.rejects(verifyExportFile({...repo,readFile:async()=>{throw Object.assign(new Error('invalid'),{code:'INVALID_INPUT'});}},'a'.repeat(40),'actions/test.zip',bytes,checksum),/invalid/);
assert.equal(blobs,1);
console.log('ok export read-back fallback and corruption rejection');

const { verifyBlobPack } = await import('../src/verify-blob.ts');
const { gitPack } = await import('../src/artifact-store.ts');
await verifyBlobPack(gitPack([{type:3,bytes}]),bytes.length,checksum,await oid('blob',bytes));
await assert.rejects(verifyBlobPack(gitPack([{type:3,bytes}]),bytes.length,'0'.repeat(64),await oid('blob',bytes)),/checksum/);
let gitVerified=false;
await verifyExportFile({...repo,readBlob:async()=>{throw Object.assign(new Error('internal blob'),{code:'INTERNAL_ERROR'});}},'a'.repeat(40),'actions/test.zip',bytes,checksum,async hash=>{await verifyBlobPack(gitPack([{type:3,bytes}]),bytes.length,checksum,hash);gitVerified=true;});
assert.equal(gitVerified,true);
console.log('ok streamed native Git verification fallback');
const { randomFillSync } = await import('node:crypto');
const large=randomFillSync(new Uint8Array(26_850_041));
await verifyBlobPack(gitPack([{type:3,bytes:large}]),large.length,await sha256(large),await oid('blob',large));
console.log('ok 26.85 MB native Git blob stream');

const { fetchPack, remote } = await import('../src/git.ts');
const packParts:Uint8Array[]=[];for await(const p of gitPack([{type:3,bytes}]))packParts.push(p);
const { concat } = await import('../src/artifact-store.ts');
const packet=concat(new TextEncoder().encode('0008NAK\n'),...packParts,new TextEncoder().encode('0000'));
const originalFetch=globalThis.fetch;
try {
 globalThis.fetch=(async()=>new Response(packet)) as typeof fetch;
 await verifyBlobPack(await fetchPack(remote('https://example.invalid'),[await oid('blob',bytes)],[],undefined,true),bytes.length,checksum,await oid('blob',bytes));
 const corrupt=packet.slice();corrupt[corrupt.length-5]^=1;
 globalThis.fetch=(async()=>new Response(corrupt)) as typeof fetch;
 await assert.rejects(verifyBlobPack(await fetchPack(remote('https://example.invalid'),[await oid('blob',bytes)],[],undefined,true),bytes.length,checksum,await oid('blob',bytes)),/pack truncated or corrupt/);
} finally {globalThis.fetch=originalFetch;}
console.log('ok Artifacts trailing flush framing and corrupt checksum rejection');

let largeViaGit=false;
await verifyExportFile({readFile:async()=>{throw new Error('large read must stream through Git');},readBlob:async()=>{throw new Error('large read must stream through Git');}},'a'.repeat(40),'actions/large.zip',large,await sha256(large),async hash=>{assert.equal(hash,await oid('blob',large));largeViaGit=true;});
assert.equal(largeViaGit,true);
console.log('ok large files bypass buffered API reads');
