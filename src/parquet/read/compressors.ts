import { IcebergError } from '../../errors.js';
import { decodeHadoopLz4, lz4Block } from '../../compression/lz4.js';
import { lzoBlock } from '../../compression/lzo.js';
import { decompressSnappy } from '../../compression/snappy.js';
import {
  brotliDecompressSync,
  gunzipSync,
  zstdDecompressSync,
} from 'node:zlib';
import type { Compressors } from '../types.js';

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
  LZ4: decodeHadoopLz4,
  LZO: (value, length) => lzoBlock(
    Buffer.from(value.buffer, value.byteOffset, value.byteLength), length,
  ),
  LZ4_RAW: (value, length) =>
    lz4Block(
      Buffer.from(value.buffer, value.byteOffset, value.byteLength),
      length,
    ),
};
