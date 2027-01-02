import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  NdjsonLineTooLongError,
  NdjsonSyntaxError,
  createNdjsonParseStream,
  createNdjsonStringifyStream,
  parseNdjson,
  parseNdjsonStream,
  stringifyNdjson,
  stringifyNdjsonStream,
} from '../dist/index.js';

let passed = 0;

// 1-20: Diverse NDJSON record types & line endings
const corpus = [
  ['empty', '', []],
  ['whitespace-only', '   \n\t\r\n  ', []],
  ['single-object', '{"a":1}', [{ a: 1 }]],
  ['single-object-lf', '{"a":1}\n', [{ a: 1 }]],
  ['single-object-crlf', '{"a":1}\r\n', [{ a: 1 }]],
  ['null-sentinel-middle', '{"a":1}\nnull\n{"b":2}\n', [{ a: 1 }, null, { b: 2 }]],
  ['all-falsy-primitives', 'null\nfalse\n0\n""\n', [null, false, 0, '']],
  ['arrays', '[1,2,3]\n[]\n[["nested"]]\n', [[1, 2, 3], [], [['nested']]]],
  ['numbers', '-0\n1e10\n-42.5\n', [-0, 1e10, -42.5]],
  ['unicode-emoji', '{"e":"🚀👨‍👩‍👧‍👦"}\n{"jp":"日本語"}\n', [{ e: '🚀👨‍👩‍👧‍👦' }, { jp: '日本語' }]],
  ['utf8-bom-string', '\ufeff{"bom":true}\n{"next":2}\n', [{ bom: true }, { next: 2 }]],
  ['escaped-newlines', '{"text":"line1\\nline2\\r\\nline3"}\n', [{ text: 'line1\nline2\r\nline3' }]],
  ['mixed-lf-crlf', '{"a":1}\r\n\r\n{"b":2}\n\n{"c":3}', [{ a: 1 }, { b: 2 }, { c: 3 }]],
  ['deep-mcp-jsonrpc', '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search"}}\n', [{ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'search' } }]],
  ['otel-log-line', '{"timeUnixNano":"1700000000","body":{"stringValue":"ok"}}\n', [{ timeUnixNano: '1700000000', body: { stringValue: 'ok' } }]],
  ['boolean-lines', 'true\nfalse\ntrue\n', [true, false, true]],
  ['string-lines', '"hello"\n"world"\n', ['hello', 'world']],
  ['trailing-cr-eof', '{"eof":1}\r', [{ eof: 1 }]],
  ['leading-blank-lines', '\n\r\n{"first":1}\n', [{ first: 1 }]],
  ['trailing-blank-lines', '{"first":1}\n\n\r\n', [{ first: 1 }]],
];

for (const [name, input, expected] of corpus) {
  assert.deepEqual(parseNdjson(input), expected, `Failed ${name}`);
  passed += 1;
}

// 21-24: 1-byte split BOM + CRLF at exact maxLineBytes
const line11 = '{"k":"123"}';
const bom = new Uint8Array([0xef, 0xbb, 0xbf]);
const bodyBytes = new TextEncoder().encode(`${line11}\r\n${line11}\r\n`);
const fullBytes = new Uint8Array(bom.length + bodyBytes.length);
fullBytes.set(bom, 0);
fullBytes.set(bodyBytes, 3);
const oneByteChunks = Array.from(fullBytes, (b) => new Uint8Array([b]));

const out1 = [];
for await (const r of parseNdjsonStream(oneByteChunks, { maxLineBytes: 11 })) out1.push(r);
assert.deepEqual(out1, [{ k: '123' }, { k: '123' }]);
passed += 1;

// 22: 1-byte split rejects maxLineBytes: 10
await assert.rejects(async () => {
  for await (const _ of parseNdjsonStream(oneByteChunks, { maxLineBytes: 10 })) {
    // must reject
  }
}, NdjsonLineTooLongError);
passed += 1;

// 23: String chunk split right between \r and \n at exact maxLineBytes
const outStrSplit = [];
for await (const r of parseNdjsonStream([`${line11}\r`, `\n${line11}\r`, '\n'], { maxLineBytes: 11 })) {
  outStrSplit.push(r);
}
assert.deepEqual(outStrSplit, [{ k: '123' }, { k: '123' }]);
passed += 1;

// 24: Partial non-BOM 0xEF prefix (e.g. 3-byte CJK UTF-8 starting with 0xEF)
const fullwidthA = JSON.stringify('Ａ'); // U+FF21 encodes to EF BC A1 in UTF-8!
const fwBytes = new TextEncoder().encode(`${fullwidthA}\n`);
const fwOneByte = Array.from(fwBytes, (b) => new Uint8Array([b]));
const fwOut = [];
for await (const r of parseNdjsonStream(fwOneByte, { maxLineBytes: fwBytes.length - 1 })) fwOut.push(r);
assert.deepEqual(fwOut, ['Ａ']);
passed += 1;

// 25-28: TransformStreams & stringifyNdjsonStream
const items = [{ a: 1 }, null, false, 0, '', ['x']];
let streamedText = '';
for await (const chunk of stringifyNdjsonStream(items)) streamedText += chunk;
assert.equal(streamedText, stringifyNdjson(items));
passed += 1;

const rs = new ReadableStream({
  start(c) {
    for (const it of items) c.enqueue(it);
    c.close();
  },
});
const roundTripped = [];
const reader = rs.pipeThrough(createNdjsonStringifyStream()).pipeThrough(createNdjsonParseStream()).getReader();
while (true) {
  const { done, value } = await reader.read();
  if (done) break;
  roundTripped.push(value);
}
assert.deepEqual(roundTripped, items);
passed += 1;

// 27: skipEmptyLines: false throws NdjsonSyntaxError on blank line
assert.throws(() => parseNdjson('{"a":1}\n\n{"b":2}\n', { skipEmptyLines: false }), NdjsonSyntaxError);
passed += 1;

// 28: reviver maps records with 1-based line numbers
const mapped = parseNdjson('{"v":10}\n{"v":20}\n', {
  reviver: (rec, line) => ({ ...rec, line }),
});
assert.deepEqual(mapped, [{ v: 10, line: 1 }, { v: 20, line: 2 }]);
passed += 1;

// 29-34: Dead-letter onError + CLI check/stats --json
const deadLetters = [];
const partial = parseNdjson('1\nbad1\n2\nbad2\n3', { onError: (_e, ln) => deadLetters.push(ln) });
assert.deepEqual(partial, [1, 2, 3]);
assert.deepEqual(deadLetters, [2, 4]);
passed += 1;

const cpStats = spawnSync(process.execPath, ['dist/cli.js', 'stats', '--json'], {
  input: '{"a":1}\nnull\n[1,2]\n42\n',
  encoding: 'utf8',
});
assert.equal(cpStats.status, 0);
const statsJson = JSON.parse(cpStats.stdout);
assert.equal(statsJson.records, 4);
assert.equal(statsJson.nullCount, 1);
passed += 1;

const cpCheckOk = spawnSync(process.execPath, ['dist/cli.js', 'check', '--json'], {
  input: '{"ok":true}\n',
  encoding: 'utf8',
});
assert.equal(cpCheckOk.status, 0);
assert.equal(JSON.parse(cpCheckOk.stdout).valid, true);
passed += 1;

const cpCheckSyntax = spawnSync(process.execPath, ['dist/cli.js', 'check', '--json'], {
  input: '{"ok":true}\n{broken\n',
  encoding: 'utf8',
});
assert.equal(cpCheckSyntax.status, 1);
assert.equal(JSON.parse(cpCheckSyntax.stdout).errorType, 'NdjsonSyntaxError');
passed += 1;

const cpCheckLong = spawnSync(process.execPath, ['dist/cli.js', 'check', '--max-line-bytes', '5', '--json'], {
  input: '{"toolong":true}\n',
  encoding: 'utf8',
});
assert.equal(cpCheckLong.status, 1);
assert.equal(JSON.parse(cpCheckLong.stdout).errorType, 'NdjsonLineTooLongError');
passed += 1;

const cpBadCmd = spawnSync(process.execPath, ['dist/cli.js', 'unknown-cmd', '--json'], { encoding: 'utf8' });
assert.equal(cpBadCmd.status, 2);
assert.equal(JSON.parse(cpBadCmd.stdout).exitCode, 2);
passed += 1;

// 35-38: CommonJS require() interop + bare \r inside line + non-newline EOF + undefined filtering
const { createRequire } = await import('node:module');
const req = createRequire(import.meta.url);
const cjs = req('../dist/index.cjs');
assert.deepEqual(cjs.parseNdjson('{"cjs":1}\nnull\n'), [{ cjs: 1 }, null]);
passed += 1;

assert.equal(stringifyNdjson([undefined, () => {}, Symbol('x')]), '');
passed += 1;

const bareCrInString = '{"a":1}\r {"b":2}'; // bare \r (not followed by \n) makes invalid single line of 16 bytes
assert.throws(() => parseNdjson(bareCrInString), NdjsonSyntaxError);
passed += 1;

await assert.rejects(async () => {
  for await (const _ of parseNdjsonStream(['{"a":1}\r', '{"b":2}\n'], { maxLineBytes: 10 })) {
    // bare \r followed by '{' is 14 bytes > 10
  }
}, NdjsonLineTooLongError);
passed += 1;

console.log(JSON.stringify({ corpus: 'ndjson-kit', scenarios: 38, passed }, null, 2));
