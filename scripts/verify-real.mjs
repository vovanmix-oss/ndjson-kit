import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { parseNdjsonStream, createNdjsonParseStream, NdjsonLineTooLongError } from '../dist/index.js';

const TOTAL = 50_000;
const enc = new TextEncoder();

// Build a ~4.5 MB realistic mixed telemetry + null-sentinel CRLF NDJSON payload with UTF-8 BOM
const parts = [new Uint8Array([0xef, 0xbb, 0xbf])];
for (let i = 0; i < TOTAL; i++) {
  const line = i % 10 === 0
    ? 'null\r\n'
    : `{"id":${i},"service":"otel-gateway","msg":"req-${i}-🚀","ok":${i % 2 === 0}}\r\n`;
  parts.push(enc.encode(line));
}
const totalBytes = parts.reduce((acc, p) => acc + p.byteLength, 0);
const buf = new Uint8Array(totalBytes);
let off = 0;
for (const p of parts) {
  buf.set(p, off);
  off += p.byteLength;
}

function makeChunkedStream(chunkSize) {
  let pos = 0;
  return new ReadableStream({
    pull(controller) {
      if (pos >= buf.byteLength) {
        controller.close();
        return;
      }
      controller.enqueue(buf.subarray(pos, Math.min(buf.byteLength, pos + chunkSize)));
      pos += chunkSize;
    },
  });
}

const t0 = performance.now();
let count = 0;
let nullCount = 0;
for await (const rec of parseNdjsonStream(makeChunkedStream(1024))) {
  count += 1;
  if (rec === null) nullCount += 1;
}
const ms = performance.now() - t0;
assert.equal(count, TOTAL);
assert.equal(nullCount, TOTAL / 10);

// Also verify TransformStream pipeThrough + pre-decode OOM guard
let piped = 0;
const reader = makeChunkedStream(4096).pipeThrough(createNdjsonParseStream()).getReader();
while (true) {
  const { done, value } = await reader.read();
  if (done) break;
  void value;
  piped += 1;
}
assert.equal(piped, TOTAL);

let oomCaught = false;
try {
  for await (const _ of parseNdjsonStream([new Uint8Array(1024).fill(0x61)], { maxLineBytes: 512 })) {
    // unreachable
  }
} catch (err) {
  oomCaught = err instanceof NdjsonLineTooLongError;
}
assert.equal(oomCaught, true);

console.log(
  `ndjson-kit verify:real OK — ${TOTAL.toLocaleString()} records (${(totalBytes / 1024 / 1024).toFixed(2)} MiB, ${nullCount.toLocaleString()} nulls, 1 KiB chunked) in ${ms.toFixed(2)} ms`,
);
