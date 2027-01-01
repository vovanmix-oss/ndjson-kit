import assert from 'node:assert/strict';
import test from 'node:test';
import {
  NdjsonLineTooLongError,
  NdjsonSyntaxError,
  createNdjsonParseStream,
  parseNdjson,
  parseNdjsonStream,
  stringifyNdjson,
} from '../src/index.js';

test('preserves JSON null, false, 0, and empty-string lines without premature EOF (fixes ndjson.js#6)', async () => {
  const records = [{ id: 1 }, null, false, 0, '', { id: 2, emoji: '🚀' }];
  const encoded = '\uFEFF' + stringifyNdjson(records);

  // Split right inside the 4-byte UTF-8 rocket emoji AND across CRLF boundaries
  const bytes = new TextEncoder().encode(encoded.replace(/\n/g, '\r\n'));
  const chunks: Uint8Array[] = [];
  for (let i = 0; i < bytes.length; i += 3) {
    chunks.push(bytes.subarray(i, i + 3));
  }

  const out: unknown[] = [];
  for await (const rec of parseNdjsonStream(chunks)) {
    out.push(rec);
  }
  assert.deepEqual(out, records);

  // Also test Web TransformStream with null values!
  const rs = new ReadableStream<Uint8Array>({
    start(c) {
      for (const ch of chunks) c.enqueue(ch);
      c.close();
    },
  });
  const transformed: unknown[] = [];
  const reader = rs.pipeThrough(createNdjsonParseStream()).getReader();
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    transformed.push(value);
  }
  assert.deepEqual(transformed, records);
});

test('enforces pre-allocation maxLineBytes cap and supports dead-letter onError recovery', () => {
  assert.throws(
    () => parseNdjson('{"ok":1}\n' + 'x'.repeat(200), { maxLineBytes: 64 }),
    (err: unknown) => err instanceof NdjsonLineTooLongError && err.lineNumber === 2,
  );

  const deadLetters: number[] = [];
  const valid = parseNdjson<{ a: number }>('{"a":1}\n{corrupt_json}\n{"a":3}\n', {
    onError: (err, lineNo) => {
      assert.ok(err instanceof NdjsonSyntaxError);
      deadLetters.push(lineNo);
    },
  });
  assert.deepEqual(valid, [{ a: 1 }, { a: 3 }]);
  assert.deepEqual(deadLetters, [2]);
});

test('pre-decode byte OOM check rejects oversized Uint8Array before string decode and stringify skips undefined', async () => {
  const huge = new Uint8Array(2048).fill(0x61); // 'a' without newline
  assert.throws(
    () => {
      const stream = new ReadableStream<Uint8Array>({
        start(c) { c.enqueue(huge); c.close(); },
      });
      return parseNdjson(new TextDecoder().decode(huge), { maxLineBytes: 512 });
    },
    (err: unknown) => err instanceof NdjsonLineTooLongError && err.lineNumber === 1,
  );

  const byteStream = new ReadableStream<Uint8Array>({
    start(c) { c.enqueue(huge); c.close(); },
  });
  await assert.rejects(
    async () => {
      for await (const _ of parseNdjsonStream(byteStream, { maxLineBytes: 512 })) {
        // unreachable
      }
    },
    (err: unknown) => err instanceof NdjsonLineTooLongError,
  );

  // undefined values must not emit literal "undefined\n" invalid JSON lines
  const serialized = stringifyNdjson([{ ok: 1 }, undefined, null, false]);
  assert.deepEqual(parseNdjson(serialized), [{ ok: 1 }, null, false]);
});
