#!/usr/bin/env node
import { createReadStream } from 'node:fs';
import { NdjsonLineTooLongError, NdjsonSyntaxError, parseNdjsonStream } from './index.js';

function printHelp(): void {
  process.stdout.write(
    [
      'ndjson-kit — Zero-dependency NDJSON / JSONL validator & stats CLI',
      '',
      'Usage:',
      '  ndjson-kit check [file] [--max-line-bytes <n>] [--json]',
      '  ndjson-kit stats [file] [--max-line-bytes <n>] [--json]',
      '',
      'Reads from [file] or stdin when omitted or "-".',
      'Exit codes: 0 = valid, 1 = invalid NDJSON / line too long, 2 = usage or I/O error.',
    ].join('\n') + '\n',
  );
}

function emitError(msg: string, jsonMode: boolean, exitCode = 2): never {
  if (jsonMode) {
    process.stdout.write(JSON.stringify({ valid: false, error: msg, exitCode }, null, 2) + '\n');
  } else {
    process.stderr.write(`ndjson-kit error: ${msg}\n`);
  }
  process.exit(exitCode);
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  if (args.length === 0 || args.includes('-h') || args.includes('--help')) {
    printHelp();
    process.exit(0);
  }

  const jsonMode = args.includes('--json');
  const cmd = args[0]!;
  if (cmd !== 'check' && cmd !== 'stats') {
    emitError(`unknown command '${cmd}'`, jsonMode, 2);
  }

  let fileArg: string | undefined;
  let maxLineBytes: number | undefined;

  for (let i = 1; i < args.length; i += 1) {
    const a = args[i]!;
    if (a === '--json') continue;
    if (a === '--max-line-bytes') {
      const val = args[i + 1];
      if (!val) emitError('missing value for --max-line-bytes', jsonMode, 2);
      i += 1;
      const num = Number(val);
      if (!Number.isFinite(num) || num <= 0) {
        emitError(`invalid --max-line-bytes '${val}'`, jsonMode, 2);
      }
      maxLineBytes = num;
    } else if (!a.startsWith('-') || a === '-') {
      fileArg = a;
    } else {
      emitError(`unknown option '${a}'`, jsonMode, 2);
    }
  }

  const stream = fileArg && fileArg !== '-' ? createReadStream(fileArg) : process.stdin;
  let records = 0;
  let nullCount = 0;
  let objectCount = 0;
  let arrayCount = 0;
  let primitiveCount = 0;

  try {
    for await (const rec of parseNdjsonStream(stream as AsyncIterable<Uint8Array>, {
      ...(maxLineBytes !== undefined ? { maxLineBytes } : {}),
    })) {
      records += 1;
      if (rec === null) nullCount += 1;
      else if (Array.isArray(rec)) arrayCount += 1;
      else if (typeof rec === 'object') objectCount += 1;
      else primitiveCount += 1;
    }
  } catch (err) {
    if (err instanceof NdjsonSyntaxError || err instanceof NdjsonLineTooLongError) {
      if (jsonMode) {
        process.stdout.write(
          JSON.stringify(
            {
              valid: false,
              errorType: err.name,
              lineNumber: err.lineNumber,
              error: err.message,
              exitCode: 1,
            },
            null,
            2,
          ) + '\n',
        );
      } else {
        process.stderr.write(`${err.name}: ${err.message}\n`);
      }
      process.exit(1);
    }
    emitError(err instanceof Error ? err.message : String(err), jsonMode, 2);
  }

  const summary = {
    valid: true,
    records,
    nullCount,
    objectCount,
    arrayCount,
    primitiveCount,
  };

  if (jsonMode) {
    process.stdout.write(JSON.stringify(summary, null, 2) + '\n');
  } else if (cmd === 'check') {
    process.stdout.write(`ok: ${records} valid NDJSON records\n`);
  } else {
    process.stdout.write(
      `records=${records} objects=${objectCount} arrays=${arrayCount} primitives=${primitiveCount} nulls=${nullCount}\n`,
    );
  }
}

main().catch((err) => {
  const jsonMode = process.argv.includes('--json');
  emitError(err instanceof Error ? err.message : String(err), jsonMode, 2);
});
