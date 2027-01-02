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
const UTF8_BOM = [0xef, 0xbb, 0xbf] as const;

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
  private firstTextChar = true;
  private textTrailingCr = false;

  // Pre-decode byte-level state (partition-invariant across 1-byte BOM and CRLF splits)
  private bomResolved = false;
  private bomBuf: number[] = [];
  private rawLineBytes = 0;
  private rawTrailingCr = false;
  private rawLineNumber = 1;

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

  private scanRawByte(b: number): void {
    if (this.rawTrailingCr) {
      this.rawTrailingCr = false;
      if (b === 0x0a) {
        this.rawLineBytes = 0;
        this.rawLineNumber += 1;
        return;
      }
      this.rawLineBytes += 1;
      if (this.rawLineBytes > this.maxLineBytes) {
        throw new NdjsonLineTooLongError(this.rawLineNumber, this.maxLineBytes);
      }
    }
    if (b === 0x0a) {
      this.rawLineBytes = 0;
      this.rawLineNumber += 1;
    } else if (b === 0x0d) {
      this.rawTrailingCr = true;
    } else {
      this.rawLineBytes += 1;
      if (this.rawLineBytes > this.maxLineBytes) {
        throw new NdjsonLineTooLongError(this.rawLineNumber, this.maxLineBytes);
      }
    }
  }

  private preScanBytes(chunk: Uint8Array): void {
    let idx = 0;
    if (!this.bomResolved) {
      while (idx < chunk.byteLength && this.bomBuf.length < 3) {
        const b = chunk[idx]!;
        if (b === UTF8_BOM[this.bomBuf.length]) {
          this.bomBuf.push(b);
          idx += 1;
          if (this.bomBuf.length === 3) {
            this.bomResolved = true;
            this.bomBuf = [];
            break;
          }
        } else {
          this.bomResolved = true;
          for (const prev of this.bomBuf) {
            this.scanRawByte(prev);
          }
          this.bomBuf = [];
          break;
        }
      }
      if (!this.bomResolved) return;
    }

    // Fast scan between 0x0a and 0x0d boundaries
    while (idx < chunk.byteLength) {
      if (this.rawTrailingCr) {
        this.scanRawByte(chunk[idx]!);
        idx += 1;
        continue;
      }
      let nextSpecial = -1;
      for (let j = idx; j < chunk.byteLength; j += 1) {
        const c = chunk[j]!;
        if (c === 0x0a || c === 0x0d) {
          nextSpecial = j;
          break;
        }
      }
      if (nextSpecial === -1) {
        this.rawLineBytes += chunk.byteLength - idx;
        if (this.rawLineBytes > this.maxLineBytes) {
          throw new NdjsonLineTooLongError(this.rawLineNumber, this.maxLineBytes);
        }
        break;
      }
      if (nextSpecial > idx) {
        this.rawLineBytes += nextSpecial - idx;
        if (this.rawLineBytes > this.maxLineBytes) {
          throw new NdjsonLineTooLongError(this.rawLineNumber, this.maxLineBytes);
        }
      }
      this.scanRawByte(chunk[nextSpecial]!);
      idx = nextSpecial + 1;
    }
  }

  push(chunk: Uint8Array | string, emit: (record: T) => void): void {
    if (typeof chunk !== 'string') {
      this.preScanBytes(chunk);
      const decoded = this.decoder.decode(chunk, { stream: true });
      this.pushText(decoded, emit);
    } else {
      if (!this.bomResolved) {
        this.bomResolved = true;
      }
      this.pushText(chunk, emit);
    }
  }

  private pushText(rawText: string, emit: (record: T) => void): void {
    if (rawText.length === 0) return;
    let text = rawText;

    if (this.firstTextChar) {
      this.firstTextChar = false;
      if (text.charCodeAt(0) === 0xfeff) {
        text = text.slice(1);
        if (text.length === 0) return;
      }
    }

    if (this.textTrailingCr) {
      this.textTrailingCr = false;
      if (text.charCodeAt(0) === 0x0a) {
        const fullLine = this.pending;
        this.pending = '';
        this.pendingBytes = 0;
        this.parseSingleLine(fullLine, emit);
        text = text.slice(1);
        if (text.length === 0) return;
      } else {
        this.pendingBytes += 1;
        if (this.pendingBytes > this.maxLineBytes) {
          throw new NdjsonLineTooLongError(this.lineNumber + 1, this.maxLineBytes);
        }
        this.pending += '\r';
      }
    }

    let cursor = 0;
    while (cursor < text.length) {
      const nlIdx = text.indexOf('\n', cursor);
      if (nlIdx === -1) {
        let tail = text.slice(cursor);
        if (tail.endsWith('\r')) {
          this.textTrailingCr = true;
          tail = tail.slice(0, -1);
        }
        if (tail.length > 0) {
          const tailBytes = this.encoder.encode(tail).byteLength;
          if (this.pendingBytes + tailBytes > this.maxLineBytes) {
            throw new NdjsonLineTooLongError(this.lineNumber + 1, this.maxLineBytes);
          }
          this.pending += tail;
          this.pendingBytes += tailBytes;
        }
        break;
      }

      const piece = text.slice(cursor, nlIdx);
      const trimmedPiece = piece.endsWith('\r') ? piece.slice(0, -1) : piece;
      const pieceBytes = this.encoder.encode(trimmedPiece).byteLength;
      if (this.pendingBytes + pieceBytes > this.maxLineBytes) {
        throw new NdjsonLineTooLongError(this.lineNumber + 1, this.maxLineBytes);
      }
      const fullLine = this.pending + trimmedPiece;
      this.pending = '';
      this.pendingBytes = 0;
      cursor = nlIdx + 1;
      this.parseSingleLine(fullLine, emit);
    }
  }

  finish(emit: (record: T) => void): void {
    if (!this.bomResolved && this.bomBuf.length > 0) {
      this.bomResolved = true;
      for (const prev of this.bomBuf) {
        this.scanRawByte(prev);
      }
      this.bomBuf = [];
    }
    const rest = this.decoder.decode();
    if (rest) this.pushText(rest, emit);
    if (this.pending.length > 0 || this.textTrailingCr) {
      const last = this.pending;
      this.pending = '';
      this.pendingBytes = 0;
      this.textTrailingCr = false;
      this.parseSingleLine(last, emit);
    }
  }

  private parseSingleLine(line: string, emit: (record: T) => void): void {
    this.lineNumber += 1;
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
