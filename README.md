# ndjson-kit

Zero-dependency **NDJSON / JSON Lines (`.jsonl`)** streaming parser and serializer built on standard Web `TransformStream` and `AsyncGenerator` primitives for Node.js, Bun, Deno, Cloudflare Workers, and browsers.

## Why Replace Legacy `ndjson` (`2.0.0`, 2020)?

- **Eliminates `null`-Record Silent Data Loss ([`ndjson/ndjson.js#6`](https://github.com/ndjson/ndjson.js/issues/6))**: Legacy `ndjson` uses Node `Transform` object-mode streams where pushing a parsed JSON `null` line signals stream `EOF`, **silently dropping every subsequent record in the stream**. `ndjson-kit` yields `null`, `false`, `0`, `""`, Arrays, and Objects losslessly.
- **Pre-Allocation `maxLineBytes` OOM Defense**: Enforces a configurable byte ceiling (`default: 16 MiB`) *before* concatenating unbounded newline-free chunks into V8 strings.
- **UTF-8 Multi-Byte Chunk & BOM Safety**: Uses streaming `TextDecoder` state across arbitrary TCP/HTTP byte splits and strips leading `U+FEFF` BOMs automatically.

## Quick Start

```ts
import { parseNdjsonStream, createNdjsonParseStream, parseNdjson, stringifyNdjson } from 'ndjson-kit';

const res = await fetch('https://example.com/events.jsonl');
for await (const record of parseNdjsonStream(res.body!)) {
  console.log(record); // `null` lines preserved cleanly!
}
```

## Real-World Verification

Run `npm run verify:real` to stream 50,000 mixed CRLF + UTF-8 BOM + emoji + `null`-sentinel NDJSON records across 1 KiB TCP-style byte boundaries through both `parseNdjsonStream` and `createNdjsonParseStream`, plus pre-decode `maxLineBytes` OOM defense.

## License

MIT
