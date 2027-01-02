// Released Delta and Hudi builds import these namespace names. Keep the
// aliases limited to the supported integration APIs while they migrate.
export * as parquetFormat from './api/format.js';
export * as parquetSchema from './api/format.js';
export type * as parquetTypes from './api/format.js';
export * as parquetThrift from './api/format.js';
export * as parquetThriftFields from './api/format.js';
export * as parquetFooter from './api/read.js';
export * as parquetReadLayout from './api/read.js';
export * as parquetReadChunks from './api/read.js';
export * as parquetReadBuffer from './api/read.js';
export * as parquetReadValues from './api/read.js';
export * as parquetWrite from './api/write.js';
export * as parquetWriteByte from './api/write.js';
export * as parquetWriteFile from './api/write.js';
export * as parquetWriteFragments from './api/write.js';
export * as parquetWriteCompression from './api/write.js';
export * as variantDecode from './api/variant.js';
export * as variantEncode from './api/variant.js';
export * as variantScalar from './api/variant.js';
export * as variantShredded from './api/variant.js';
export * as variantShredding from './api/variant.js';
export * as variantValue from './api/variant.js';
