import test from 'node:test';
import assert from 'node:assert/strict';
import {
  NdjsonLineTooLongError,
  NdjsonSyntaxError,
  createNdjsonParseStream,
  parseNdjson,
  parseNdjsonStream,
  stringifyNdjson,
} from '../src/index.js';

test('rejects invalid maxLineBytes values (0, negative, NaN, Infinity)', () => {
  for (const bad of [0, -10, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => parseNdjson('{"a":1}\n', { maxLineBytes: bad }), RangeError);
  }
});

test('allows exact maxLineBytes lines with UTF-8 BOM and CRLF line endings', async () => {
  const line = '{"k":"123"}'; // 11 bytes
  const bom = new Uint8Array([0xef, 0xbb, 0xbf]);
  const body = new TextEncoder().encode(`${line}\r\n${line}\r\n`);
  const combined = new Uint8Array(bom.length + body.length);
  combined.set(bom, 0);
  combined.set(body, bom.length);

  const out: unknown[] = [];
  for await (const rec of parseNdjsonStream([combined], { maxLineBytes: 11 })) {
    out.push(rec);
  }
  assert.deepEqual(out, [{ k: '123' }, { k: '123' }]);

  await assert.rejects(async () => {
    for await (const _ of parseNdjsonStream([combined], { maxLineBytes: 10 })) {
      // should throw before decoding
    }
  }, NdjsonLineTooLongError);
});

test('preserves multi-byte UTF-8 emoji and CRLF split across 1-byte chunks', async () => {
  const payload = `${JSON.stringify({ msg: '🚀👨‍👩‍👧‍👦 café 日本語' })}\r\nnull\r\nfalse\r\n0\r\n""\r\n`;
  const bytes = new TextEncoder().encode(payload);
  const oneByteChunks = Array.from(bytes, (b) => new Uint8Array([b]));

  const records: unknown[] = [];
  for await (const rec of parseNdjsonStream(oneByteChunks)) {
    records.push(rec);
  }
  assert.deepEqual(records, [{ msg: '🚀👨‍👩‍👧‍👦 café 日本語' }, null, false, 0, '']);
});

test('cancels underlying ReadableStream reader on early consumer break', async () => {
  let cancelled = false;
  let emitted = 0;
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      emitted += 1;
      controller.enqueue(new TextEncoder().encode(`{"seq":${emitted}}\n`));
    },
    cancel() {
      cancelled = true;
    },
  });

  const seen: unknown[] = [];
  for await (const rec of parseNdjsonStream(stream)) {
    seen.push(rec);
    if (seen.length === 3) break;
  }
  assert.equal(seen.length, 3);
  assert.equal(cancelled, true);
});

test('dead-letter onError recovers cleanly and preserves line numbers', () => {
  const errs: Array<{ line: number; raw: string }> = [];
  const res = parseNdjson('{"a":1}\n{bad json\nnull\n{"b":2}\n', {
    onError: (err, line, raw) => {
      assert.ok(err instanceof NdjsonSyntaxError);
      errs.push({ line, raw });
    },
  });
  assert.deepEqual(res, [{ a: 1 }, null, { b: 2 }]);
  assert.deepEqual(errs, [{ line: 2, raw: '{bad json' }]);
});

test('createNdjsonParseStream pipes binary chunks and skips undefined in stringifyNdjson', async () => {
  const raw = stringifyNdjson([{ a: 1 }, undefined, null, 0, '']);
  const srcStream = new ReadableStream<Uint8Array>({
    start(c) {
      c.enqueue(new TextEncoder().encode(raw));
      c.close();
    },
  });
  const parsed: unknown[] = [];
  const reader = srcStream.pipeThrough(createNdjsonParseStream()).getReader();
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    parsed.push(value);
  }
  assert.deepEqual(parsed, [{ a: 1 }, null, 0, '']);
});
