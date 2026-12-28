import { IcebergError } from '../../errors.js';
import { decodeHadoopLz4, lz4Block } from '../../compression/lz4.js';
import { decodeParquetLzo } from '../../compression/lzo.js';
import { decompressSnappy } from '../../compression/snappy.js';
import {
  brotliDecompressSync,
  gunzipSync,
  zstdDecompressSync,
} from 'node:zlib';
import type { Compressors } from '../types.js';

function legacyLz4(value: Uint8Array, length: number): Buffer {
  const bytes = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  // Early writers tagged raw LZ4 blocks as LZ4. A nonempty raw block starts
  // with literals. Preserve Hadoop framing whenever its size can fit the page.
  if ((bytes.length === 1 && bytes[0] === 0 && length === 0) ||
      ((bytes[0] ?? 0) >= 0x10 &&
        (bytes.length < 4 || bytes.readUInt32BE(0) > length))) {
    return lz4Block(bytes, length);
  }
  return decodeHadoopLz4(bytes, length);
}

export const parquetCompressors: Compressors = {
  SNAPPY: (value, length) => decompressSnappy(value, length),
  GZIP: (value, length) =>
    gunzipSync(value, { maxOutputLength: Math.max(1, length) }),
  BROTLI: (value, length) =>
    brotliDecompressSync(value, { maxOutputLength: Math.max(1, length) }),
  ZSTD: (value, length) => {
    if (typeof zstdDecompressSync !== 'function') {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Zstandard Parquet requires Node.js 22.15 or later',
      );
    }
    return zstdDecompressSync(value, { maxOutputLength: Math.max(1, length) });
  },
  LZ4: legacyLz4,
  LZO: decodeParquetLzo,
  LZ4_RAW: (value, length) =>
    lz4Block(
      Buffer.from(value.buffer, value.byteOffset, value.byteLength),
      length,
    ),
};
