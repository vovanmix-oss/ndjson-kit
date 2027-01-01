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
  /** Maximum UTF-8 byte length of a single line before throwing `NdjsonLineTooLongError` (default: 16 MiB). */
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
    const maxBytes = options.maxLineBytes ?? DEFAULT_MAX_LINE_BYTES;
    if (!Number.isFinite(maxBytes) || maxBytes <= 0) {
      throw new RangeError(`maxLineBytes must be a positive finite number, got ${maxBytes}`);
    }
    this.maxLineBytes = Math.floor(maxBytes);
    this.skipEmpty = options.skipEmptyLines ?? true;
    this.onError = options.onError;
    this.reviver = options.reviver;
  }

  push(chunk: Uint8Array | string, emit: (record: T) => void): void {
    // OOM guard BEFORE decoding a huge newline-free byte chunk into V8 heap
    if (typeof chunk !== 'string') {
      let scanStart = 0;
      let runningBytes = this.pendingBytes;
      let lineOffset = 0;
      // Ignore leading UTF-8 BOM (EF BB BF) on first chunk so valid maxLineBytes lines are not falsely rejected
      if (
        this.firstChunk &&
        this.pendingBytes === 0 &&
        chunk.byteLength >= 3 &&
        chunk[0] === 0xef &&
        chunk[1] === 0xbb &&
        chunk[2] === 0xbf
      ) {
        scanStart = 3;
      }
      while (scanStart < chunk.byteLength) {
        const nlByteIdx = chunk.indexOf(0x0a, scanStart);
        const endIdx = nlByteIdx === -1 ? chunk.byteLength : nlByteIdx;
        let segLen = endIdx - scanStart;
        if (nlByteIdx !== -1 && segLen > 0 && chunk[endIdx - 1] === 0x0d) {
          segLen -= 1;
        }
        if (runningBytes + segLen > this.maxLineBytes) {
          throw new NdjsonLineTooLongError(this.lineNumber + lineOffset + 1, this.maxLineBytes);
        }
        if (nlByteIdx === -1) break;
        scanStart = nlByteIdx + 1;
        runningBytes = 0;
        lineOffset += 1;
      }
    }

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
      const trimmedPiece = piece.endsWith('\r') ? piece.slice(0, -1) : piece;
      const pieceBytes = this.encoder.encode(trimmedPiece).byteLength;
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
    let streamDone = false;
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) {
          streamDone = true;
          break;
        }
        if (value !== undefined) {
          dec.push(value, emit);
          for (let i = 0; i < queue.length; i += 1) {
            yield queue[i]!;
          }
          queue.length = 0;
        }
      }
      dec.finish(emit);
      for (let i = 0; i < queue.length; i += 1) {
        yield queue[i]!;
      }
      queue.length = 0;
    } finally {
      if (!streamDone) {
        await reader.cancel().catch(() => {});
      } else {
        reader.releaseLock();
      }
    }
    return;
  }

  for await (const chunk of source as AsyncIterable<Uint8Array | string>) {
    dec.push(chunk, emit);
    for (let i = 0; i < queue.length; i += 1) {
      yield queue[i]!;
    }
    queue.length = 0;
  }
  dec.finish(emit);
  for (let i = 0; i < queue.length; i += 1) {
    yield queue[i]!;
  }
  queue.length = 0;
}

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

function serializeRecord(record: unknown): string | null {
  const s = JSON.stringify(record);
  return s === undefined ? null : s + '\n';
}

export function createNdjsonStringifyStream<T = unknown>(): TransformStream<T, string> {
  return new TransformStream<T, string>({
    transform(record, controller) {
      const line = serializeRecord(record);
      if (line !== null) controller.enqueue(line);
    },
  });
}

export async function* stringifyNdjsonStream<T = unknown>(
  records: Iterable<T> | AsyncIterable<T>,
): AsyncGenerator<string, void, void> {
  for await (const rec of records) {
    const line = serializeRecord(rec);
    if (line !== null) yield line;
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
  let out = '';
  for (const r of records) {
    const line = serializeRecord(r);
    if (line !== null) out += line;
  }
  return out;
}
