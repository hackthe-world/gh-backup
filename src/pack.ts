// Git LFS pointers anywhere in a pack: every commit of every ref, any path, no .gitattributes needed.
// Pointers are small blobs in a fixed format, so the pack is fetched with `filter blob:limit=1024` and every
// object is inflated just far enough to find where it ends. Small blobs are kept so deltas against them
// resolve. Pure JS: Workers' DecompressionStream can't say where a zlib stream ends; pako's zlib port can.

// @ts-ignore pako's zlib port ships no types
import { inflate, inflateInit, inflateReset } from 'pako/lib/zlib/inflate.js';
// @ts-ignore
import ZStream from 'pako/lib/zlib/zstream.js';

export type Pointer = { oid: string; size: number };
export const POINTER_MAX = 1024;
const KEEP_MAX = 64 << 20; // bytes of small blobs kept for delta resolution
const POINTER = /^version https:\/\/(?:git-lfs|hawser)\.github\.com\/spec\/v1\noid sha256:([0-9a-f]{64})\nsize (\d+)\n/;
const dec = new TextDecoder();

/** partial: some small objects couldn't be resolved (memory cap, or REF_DELTA), so pointers may be missing. */
export async function scanPack(chunks: AsyncIterable<Uint8Array>): Promise<{ pointers: Pointer[]; objects: number; partial: boolean }> {
  const it = chunks[Symbol.asyncIterator]();
  let buf = new Uint8Array(0), pos = 0, base = 0; // base: pack offset of buf[0]
  const more = async () => {
    const { value, done } = await it.next();
    if (done) throw new Error('pack ended early');
    const next = new Uint8Array(buf.length - pos + value.length);
    next.set(buf.subarray(pos));
    next.set(value, buf.length - pos);
    base += pos;
    buf = next;
    pos = 0;
  };
  const byte = async () => {
    if (pos >= buf.length) await more();
    return buf[pos++];
  };

  const strm = new ZStream();
  inflateInit(strm);
  const scratch = new Uint8Array(64 << 10);
  // Inflates the zlib stream at the read position; returns the output when `keep`, else discards it.
  const inflateObject = async (size: number, keep: boolean) => {
    inflateReset(strm);
    const out = keep ? new Uint8Array(size + 1) : scratch; // + 1: a longer object fails instead of fitting
    strm.output = out;
    strm.next_out = 0;
    strm.avail_out = out.length;
    for (;;) {
      if (pos >= buf.length) await more();
      strm.input = buf;
      strm.next_in = pos;
      strm.avail_in = buf.length - pos;
      const status = inflate(strm, 0);
      pos = strm.next_in;
      if (status === 1) return keep ? out.subarray(0, strm.next_out) : null; // Z_STREAM_END
      if (status < 0 && status !== -5) throw new Error(`pack: corrupt zlib stream (${status} ${strm.msg})`);
      if (strm.avail_out === 0) {
        if (keep) throw new Error('pack: object larger than its header says');
        strm.next_out = 0;
        strm.avail_out = out.length;
      }
    }
  };

  while (buf.length - pos < 12) await more();
  if (dec.decode(buf.subarray(0, 4)) !== 'PACK') throw new Error('not a pack');
  const count = new DataView(buf.buffer, buf.byteOffset + 8, 4).getUint32(0);
  pos = 12;

  const kept = new Map<number, Uint8Array>(); // pack offset -> small blob
  let keptBytes = 0, partial = false;
  const pointers = new Map<string, number>();
  const found = (offset: number, blob: Uint8Array) => {
    if (keptBytes + blob.length > KEEP_MAX) partial = true;
    else { kept.set(offset, blob); keptBytes += blob.length; }
    const m = dec.decode(blob).match(POINTER);
    if (m) pointers.set(m[1], Number(m[2]));
  };

  for (let n = 0; n < count; n++) {
    const offset = base + pos;
    let c = await byte();
    const type = (c >> 4) & 7;
    let size = c & 15;
    for (let shift = 4; c & 0x80; shift += 7) size += ((c = await byte()) & 0x7f) * 2 ** shift;

    if (type === 6) { // OFS_DELTA
      c = await byte();
      let back = c & 0x7f;
      while (c & 0x80) back = (back + 1) * 128 + ((c = await byte()) & 0x7f);
      const src = kept.get(offset - back);
      // Deltas are kept only against small blobs we have; anything else is a tree, commit or big blob.
      const delta = await inflateObject(size, !!src && size <= 1 << 20);
      if (src && delta) {
        const blob = applyDelta(src, delta);
        if (blob) found(offset, blob);
      }
    } else if (type === 7) { // REF_DELTA: not sent for non-thin packs with ofs-delta; counted, not resolved
      for (let i = 0; i < 20; i++) await byte();
      await inflateObject(size, false);
      partial = true;
    } else {
      const blob = await inflateObject(size, type === 3 && size <= POINTER_MAX);
      if (blob) found(offset, blob);
    }
  }
  while (!(await it.next()).done); // the rest is the trailer: reading it verifies the pack's checksum
  return { pointers: [...pointers].map(([oid, size]) => ({ oid, size })), objects: count, partial };
}

/** Git delta -> target, or null when it's not a small blob (or not well-formed). */
export function applyDelta(src: Uint8Array, delta: Uint8Array): Uint8Array | null {
  let p = 0;
  const varint = () => {
    let v = 0, s = 0, c;
    do { c = delta[p++]; v += (c & 0x7f) * 2 ** s; s += 7; } while (c & 0x80);
    return v;
  };
  if (varint() !== src.length) return null;
  const size = varint();
  if (size > POINTER_MAX) return null;
  const out = new Uint8Array(size);
  let o = 0;
  while (p < delta.length) {
    const op = delta[p++];
    let from = 0, len = 0;
    if (op & 0x80) {
      for (let i = 0; i < 4; i++) if (op & (1 << i)) from += delta[p++] * 2 ** (8 * i);
      for (let i = 0; i < 3; i++) if (op & (16 << i)) len += delta[p++] * 2 ** (8 * i);
      len ||= 0x10000;
      if (from + len > src.length || o + len > size) return null;
      out.set(src.subarray(from, from + len), o);
    } else if (op) {
      len = op;
      if (o + len > size) return null;
      out.set(delta.subarray(p, p + len), o);
      p += len;
    } else return null;
    o += len;
  }
  return o === size ? out : null;
}
