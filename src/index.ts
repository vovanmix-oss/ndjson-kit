export class NdjsonLineTooLongError extends Error {
  readonly lineNumber: number;
  readonly maxLineBytes: number;

  constructor(lineNumber: number, maxLineBytes: number) {
    super(`NDJSON line ${lineNumber} exceeded maxLineBytes (${maxLineBytes} bytes)`);
    this.name = 'NdjsonLineTooLongError';
    this.lineNumber = lineNumber;
    this.maxLineBytes = maxLineBytes;
  }
}

export class NdjsonSyntaxError extends Error {
  readonly lineNumber: number;
  readonly rawLine: string;

  constructor(lineNumber: number, rawLine: string, causeMessage: string) {
    super(`Invalid JSON on NDJSON line ${lineNumber}: ${causeMessage}`);
    this.name = 'NdjsonSyntaxError';
    this.lineNumber = lineNumber;
    this.rawLine = rawLine;
  }
}

export interface NdjsonParseOptions<T = unknown> {
  /** Maximum byte/char length of a single line before throwing `NdjsonLineTooLongError` (default: 16 MiB). */
  maxLineBytes?: number;
  /** Skip empty or whitespace-only lines (default: `true`). */
  skipEmptyLines?: boolean;
  /** Optional dead-letter error handler; when provided, malformed lines invoke `onError` instead of aborting the stream. */
  onError?: (error: NdjsonSyntaxError, lineNumber: number, rawLine: string) => void;
  /** Optional per-record validator/mapper (compatible with Zod `.parse` or custom guards). */
  reviver?: (parsed: unknown, lineNumber: number) => T;
}

const DEFAULT_MAX_LINE_BYTES = 16 * 1024 * 1024;

class IncrementalNdjsonDecoder<T> {
  private readonly decoder = new TextDecoder('utf-8');
  private readonly encoder = new TextEncoder();
  private readonly maxLineBytes: number;
  private readonly skipEmpty: boolean;
  private readonly onError?: (error: NdjsonSyntaxError, lineNumber: number, rawLine: string) => void;
  private readonly reviver?: (parsed: unknown, lineNumber: number) => T;

  private pending = '';
  private pendingBytes = 0;
  private lineNumber = 0;
  private firstChunk = true;

  constructor(options: NdjsonParseOptions<T> = {}) {
    this.maxLineBytes = options.maxLineBytes ?? DEFAULT_MAX_LINE_BYTES;
    this.skipEmpty = options.skipEmptyLines ?? true;
    this.onError = options.onError;
    this.reviver = options.reviver;
  }

  push(chunk: Uint8Array | string, emit: (record: T) => void): void {
    let text = typeof chunk === 'string' ? chunk : this.decoder.decode(chunk, { stream: true });
    if (this.firstChunk && text.length > 0) {
      this.firstChunk = false;
      if (text.charCodeAt(0) === 0xfeff) {
        text = text.slice(1);
      }
    }

    let cursor = 0;
    while (cursor < text.length) {
      const nlIdx = text.indexOf('\n', cursor);
      if (nlIdx === -1) {
        const tail = text.slice(cursor);
        const tailBytes = this.encoder.encode(tail).byteLength;
        if (this.pendingBytes + tailBytes > this.maxLineBytes) {
          throw new NdjsonLineTooLongError(this.lineNumber + 1, this.maxLineBytes);
        }
        this.pending += tail;
        this.pendingBytes += tailBytes;
        break;
      }

      const piece = text.slice(cursor, nlIdx);
      const pieceBytes = this.encoder.encode(piece).byteLength;
      if (this.pendingBytes + pieceBytes > this.maxLineBytes) {
        throw new NdjsonLineTooLongError(this.lineNumber + 1, this.maxLineBytes);
      }
      const fullLine = this.pending + piece;
      this.pending = '';
      this.pendingBytes = 0;
      cursor = nlIdx + 1;
      this.parseSingleLine(fullLine, emit);
    }
  }

  finish(emit: (record: T) => void): void {
    const rest = this.decoder.decode();
    if (rest) this.push(rest, emit);
    if (this.pending.length > 0) {
      const last = this.pending;
      this.pending = '';
      this.pendingBytes = 0;
      this.parseSingleLine(last, emit);
    }
  }

  private parseSingleLine(rawLine: string, emit: (record: T) => void): void {
    this.lineNumber += 1;
    const line = rawLine.endsWith('\r') ? rawLine.slice(0, -1) : rawLine;
    if (this.skipEmpty && line.trim().length === 0) {
      return;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch (err) {
      const syntaxErr = new NdjsonSyntaxError(
        this.lineNumber,
        line,
        err instanceof Error ? err.message : String(err),
      );
      if (this.onError) {
        this.onError(syntaxErr, this.lineNumber, line);
        return;
      }
      throw syntaxErr;
    }
    emit(this.reviver ? this.reviver(parsed, this.lineNumber) : (parsed as T));
  }
}

/**
 * Parses an async/sync iterable or Web `ReadableStream` of bytes/strings into typed records,
 * preserving `null`, `false`, `0`, and `""` JSON lines without premature stream termination.
 */
export async function* parseNdjsonStream<T = unknown>(
  source: ReadableStream<Uint8Array | string> | AsyncIterable<Uint8Array | string> | Iterable<Uint8Array | string>,
  options: NdjsonParseOptions<T> = {},
): AsyncGenerator<T, void, void> {
  const dec = new IncrementalNdjsonDecoder<T>(options);
  const queue: T[] = [];
  const emit = (val: T): void => {
    queue.push(val);
  };

  if ('getReader' in source && typeof source.getReader === 'function') {
    const reader = source.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value !== undefined) {
          dec.push(value, emit);
          while (queue.length > 0) {
            yield queue.shift()!;
          }
        }
      }
      dec.finish(emit);
      while (queue.length > 0) {
        yield queue.shift()!;
      }
    } finally {
      await reader.cancel().catch(() => {});
    }
    return;
  }

  for await (const chunk of source as AsyncIterable<Uint8Array | string>) {
    dec.push(chunk, emit);
    while (queue.length > 0) {
      yield queue.shift()!;
    }
  }
  dec.finish(emit);
  while (queue.length > 0) {
    yield queue.shift()!;
  }
}

/**
 * Standard WHATWG `TransformStream<Uint8Array | string, T>` — noting Web Streams enqueue `null`
 * directly without triggering Node stream `push(null)` EOF!
 */
export function createNdjsonParseStream<T = unknown>(
  options: NdjsonParseOptions<T> = {},
): TransformStream<Uint8Array | string, T> {
  const dec = new IncrementalNdjsonDecoder<T>(options);
  return new TransformStream<Uint8Array | string, T>({
    transform(chunk, controller) {
      dec.push(chunk, (rec) => controller.enqueue(rec));
    },
    flush(controller) {
      dec.finish((rec) => controller.enqueue(rec));
    },
  });
}

export function createNdjsonStringifyStream<T = unknown>(): TransformStream<T, string> {
  return new TransformStream<T, string>({
    transform(record, controller) {
      controller.enqueue(JSON.stringify(record) + '\n');
    },
  });
}

export async function* stringifyNdjsonStream<T = unknown>(
  records: Iterable<T> | AsyncIterable<T>,
): AsyncGenerator<string, void, void> {
  for await (const rec of records) {
    yield JSON.stringify(rec) + '\n';
  }
}

export function parseNdjson<T = unknown>(text: string, options: NdjsonParseOptions<T> = {}): T[] {
  const dec = new IncrementalNdjsonDecoder<T>(options);
  const out: T[] = [];
  const emit = (r: T): void => {
    out.push(r);
  };
  dec.push(text, emit);
  dec.finish(emit);
  return out;
}

export function stringifyNdjson(records: readonly unknown[]): string {
  if (records.length === 0) return '';
  return records.map((r) => JSON.stringify(r)).join('\n') + '\n';
}
