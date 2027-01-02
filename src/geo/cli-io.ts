import { createWriteStream } from 'node:fs';
import {
  link,
  lstat,
  mkdtemp,
  open,
  readFile,
  rename,
  rm,
  stat,
} from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { buffer } from 'node:stream/consumers';
import { pipeline } from 'node:stream/promises';
import { ParquetError } from '../errors.js';
import type { ParquetInput } from '../public-read.js';
import { checkCrs } from './metadata-crs.js';

export async function withParquetInput<T>(
  path: string,
  consume: (source: ParquetInput) => Promise<T>,
): Promise<T> {
  if (path === '-') {
    return consume(await buffer(process.stdin));
  }
  const file = await open(path, 'r');
  try {
    const info = await file.stat();
    if (!info.isFile()) {
      throw new ParquetError(
        'IO_FAILURE',
        `Expected a regular file at ${path}. Use - for stdin.`,
      );
    }
    const size = info.size;
    return await consume({
      size,
      async readRange(offset: number, length: number, signal?: AbortSignal) {
        if (
          !Number.isSafeInteger(offset) ||
          !Number.isSafeInteger(length) ||
          offset < 0 ||
          length < 0 ||
          length > size - offset
        ) {
          throw new RangeError(
            `Invalid byte range in ${path}: offset ${offset}, length ${length}`,
          );
        }
        signal?.throwIfAborted();
        const data = Buffer.allocUnsafe(length);
        let position = 0;
        while (position < length) {
          signal?.throwIfAborted();
          const { bytesRead } = await file.read(
            data,
            position,
            length - position,
            offset + position,
          );
          if (!bytesRead) {
            throw new ParquetError(
              'IO_FAILURE',
              `Unexpected end of ${path} at byte ${offset + position}`,
            );
          }
          position += bytesRead;
        }
        return data;
      },
    });
  } finally {
    await file.close();
  }
}

export async function loadCrs(path: string) {
  if (path === 'null') {
    return null;
  }
  const bytes = await readFile(path);
  let crs: unknown;
  try {
    crs = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  } catch (cause) {
    throw new ParquetError(
      'INVALID_METADATA',
      `Invalid PROJJSON in ${path}`,
      {
        cause,
      },
    );
  }
  if (crs === null) {
    return null;
  }
  checkCrs(crs, path);
  return crs;
}

export async function loadGeoJSON(path: string) {
  const bytes =
    path === '-' ? await buffer(process.stdin) : await readFile(path);
  try {
    const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    const value = JSON.parse(text);
    if (
      value?.type !== 'FeatureCollection' ||
      !Array.isArray(value.features)
    ) {
      throw new TypeError(
        'Expected a GeoJSON FeatureCollection with a features array',
      );
    }
    return value;
  } catch (error) {
    const location = path === '-' ? 'stdin' : path;
    const reason = error instanceof Error ? error.message : String(error);
    throw new ParquetError(
      'INVALID_ARGUMENT',
      `Invalid GeoJSON in ${location}: ${reason}`,
    );
  }
}

type Chunks =
  AsyncIterable<Uint8Array | string> | Iterable<Uint8Array | string>;

export async function save(
  input: string,
  output: string,
  force: boolean,
  chunks: Chunks,
  crsPath?: string,
): Promise<void> {
  if (output === '-') {
    await pipeline(chunks, process.stdout, { end: false });
    return;
  }
  const existing = await lstat(output).catch(
    (error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') {
        throw error;
      }
      return undefined;
    },
  );
  if (existing) {
    if (!force) {
      throw new ParquetError(
        'IO_FAILURE',
        `Output already exists: ${output}. Use --force to replace it.`,
      );
    }
    if (!existing.isFile()) {
      throw new ParquetError(
        'IO_FAILURE',
        `Expected a regular output file at ${output}`,
      );
    }
    const paths = input === '-' ? [] : [input];
    if (crsPath && crsPath !== 'null') {
      paths.push(crsPath);
    }
    for (const path of paths) {
      const source = await stat(path);
      if (source.dev === existing.dev && source.ino === existing.ino) {
        throw new ParquetError(
          'IO_FAILURE',
          'Input and output refer to the same file. Choose another path.',
        );
      }
    }
  }

  // Stage on the same filesystem for atomic rename or exclusive linking.
  const directory = await mkdtemp(join(dirname(output), '.geoparquet-'));
  const staged = join(directory, 'output');
  try {
    await pipeline(
      chunks,
      createWriteStream(staged, {
        flags: 'wx',
        mode: existing ? existing.mode & 0o777 : undefined,
      }),
    );
    if (force) {
      await rename(staged, output);
    } else {
      await link(staged, output);
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}
