import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  NdjsonLineTooLongError,
  createNdjsonParseStream,
  createNdjsonStringifyStream,
  parseNdjson,
  parseNdjsonStream,
  stringifyNdjson,
  stringifyNdjsonStream,
} from '../src/index.js';

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

describe('ndjson-kit partition invariance & property fuzzing', () => {
  it('enforces exact maxLineBytes across 1-byte splits of BOM + CRLF', async () => {
    const line = '{"k":"123"}'; // 11 UTF-8 bytes
    const bom = new Uint8Array([0xef, 0xbb, 0xbf]);
    const body = new TextEncoder().encode(`${line}\r\n${line}\r\n`);
    const all = new Uint8Array(bom.length + body.length);
    all.set(bom, 0);
    all.set(body, 3);
    const singleBytes = Array.from(all, (b) => new Uint8Array([b]));

    const got: unknown[] = [];
    for await (const rec of parseNdjsonStream(singleBytes, { maxLineBytes: 11 })) {
      got.push(rec);
    }
    assert.deepEqual(got, [{ k: '123' }, { k: '123' }]);

    await assert.rejects(async () => {
      for await (const _ of parseNdjsonStream(singleBytes, { maxLineBytes: 10 })) {
        // must fail
      }
    }, NdjsonLineTooLongError);
  });

  it('satisfies partition invariance across 150 seeded random chunk splits (UTF-8 emoji, BOM, CRLF, null)', async () => {
    const rng = mulberry32(0x20270102);
    const alphabet = ['a', '🚀', 'é', 'Ａ', '日', '👨‍👩‍👧', 'null', '0', ''];

    for (let trial = 0; trial < 150; trial += 1) {
      const recCount = 1 + Math.floor(rng() * 8);
      const records: unknown[] = [];
      for (let r = 0; r < recCount; r += 1) {
        const pick = Math.floor(rng() * 5);
        if (pick === 0) records.push(null);
        else if (pick === 1) records.push(rng() < 0.5);
        else if (pick === 2) records.push(Math.floor(rng() * 1000));
        else if (pick === 3) records.push([alphabet[Math.floor(rng() * alphabet.length)]]);
        else records.push({ s: alphabet[Math.floor(rng() * alphabet.length)], i: r });
      }

      const useCrlf = rng() < 0.5;
      const useBom = rng() < 0.4;
      let serialized = stringifyNdjson(records);
      if (useCrlf) serialized = serialized.replace(/\n/g, '\r\n');
      const rawBytes = new TextEncoder().encode((useBom ? '\ufeff' : '') + serialized);

      // Compute exact max line byte length to test tight maxLineBytes boundary!
      const maxLine = Math.max(
        1,
        ...records.map((rec) => new TextEncoder().encode(JSON.stringify(rec)).byteLength),
      );

      const chunks: Uint8Array[] = [];
      let pos = 0;
      while (pos < rawBytes.byteLength) {
        const step = 1 + Math.floor(rng() * 7);
        chunks.push(rawBytes.subarray(pos, Math.min(rawBytes.byteLength, pos + step)));
        pos += step;
      }

      const streamed: unknown[] = [];
      for await (const item of parseNdjsonStream(chunks, { maxLineBytes: maxLine })) {
        streamed.push(item);
      }
      assert.deepEqual(streamed, records);
      assert.deepEqual(parseNdjson((useBom ? '\ufeff' : '') + serialized, { maxLineBytes: maxLine }), records);
    }
  });

  it('round-trips through createNdjsonStringifyStream, stringifyNdjsonStream, and createNdjsonParseStream', async () => {
    const input = [{ x: 1 }, null, false, 'Ａ', [1, 2]];
    const parts: string[] = [];
    for await (const p of stringifyNdjsonStream(input)) {
      parts.push(p);
    }
    assert.equal(parts.join(''), stringifyNdjson(input));

    const rs = new ReadableStream({
      start(c) {
        for (const item of input) c.enqueue(item);
        c.close();
      },
    });
    const reader = rs.pipeThrough(createNdjsonStringifyStream()).pipeThrough(createNdjsonParseStream()).getReader();
    const out: unknown[] = [];
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      out.push(value);
    }
    assert.deepEqual(out, input);
  });
});
