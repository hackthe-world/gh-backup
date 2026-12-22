// Verify a single Git blob through the native data plane, with bounded inflate memory.
// @ts-ignore pako internal zlib API has no declarations
import { inflate, inflateInit } from 'pako/lib/zlib/inflate.js';
// @ts-ignore
import ZStream from 'pako/lib/zlib/zstream.js';
import { hex } from './git.ts';
export async function verifyBlobPack(chunks: AsyncIterable<Uint8Array>, size: number, sha256: string, oid: string) {
  const it = chunks[Symbol.asyncIterator](); let buf: Uint8Array = new Uint8Array(0), pos = 0;
  const more = async () => { const p = await it.next(); if (p.done) throw new Error('Blob pack truncated'); buf = p.value; pos = 0; };
  const byte = async () => { while(pos === buf.length) await more(); return buf[pos++]; };
  const header = new Uint8Array(12); for(let n=0;n<12;n++) header[n]=await byte();
  const view = new DataView(header.buffer);
  if (new TextDecoder().decode(header.subarray(0,4)) !== 'PACK' || view.getUint32(4)!==2 || view.getUint32(8)!==1) throw new Error('Expected one complete Git blob');
  let c = await byte(), length = c & 15; const type=(c>>4)&7;
  for(let shift=4;c&128;shift+=7) length += ((c=await byte())&127)*2**shift;
  if(type!==3 || length!==size) throw new Error('Blob pack type or size mismatch');
  const digest = new crypto.DigestStream('SHA-256'), sha = new crypto.DigestStream('SHA-1');
  const writer=digest.getWriter(), sw=sha.getWriter(); await sw.write(new TextEncoder().encode(`blob ${size}\0`));
  const z = new ZStream(); inflateInit(z); let total=0;
  for(;;) {
    if(pos===buf.length) await more();
    z.input=buf;z.next_in=pos;z.avail_in=buf.length-pos;
    const out=new Uint8Array(65536);z.output=out;z.next_out=0;z.avail_out=out.length;
    const status=inflate(z,0);pos=z.next_in;total+=z.next_out;
    if(total>size) throw new Error('Blob pack inflated beyond expected size');
    if(z.next_out) {const data=out.subarray(0,z.next_out);await writer.write(data);await sw.write(data);}
    if(status===1) break;
    if(status<0 && status!==-5) throw new Error('Blob pack corrupt zlib stream');
  }
  // Exhaust the upstream verifiedPack generator: it verifies the complete pack SHA-1.
  let remaining=buf.length-pos;
  for(;;){const p=await it.next();if(p.done)break;remaining+=p.value.length;}
  await writer.close();await sw.close();
  if(remaining!==20 || total!==size || hex(await digest.digest)!==sha256 || hex(await sha.digest)!==oid) throw new Error('Blob pack checksum mismatch');
}
