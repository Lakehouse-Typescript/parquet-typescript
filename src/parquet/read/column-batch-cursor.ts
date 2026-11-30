import { parquetPointReader } from './column-page-values.js';
import { nativeParquetAppender } from './native-column-appender.js';
import type { ParquetColumnAppender } from './native-column-appender.js';
import type { ParquetReadColumn } from './row-materialization.js';

export class ParquetColumnCursor {
  next: number;
  canSelectStrings: boolean | undefined;
  private appenders: (ParquetColumnAppender | undefined)[] | undefined;
  private readers: ((row: number) => unknown)[] | undefined;

  constructor(
    readonly columns: readonly ParquetReadColumn[],
    readonly start: number,
    readonly end: number,
  ) {
    this.next = start;
  }

  columnAppenders(): readonly (ParquetColumnAppender | undefined)[] {
    const { columns, start, end } = this;
    return (this.appenders ??= columns.map(({ field, pages, firstPage }) =>
      pages
        ? nativeParquetAppender(field.type, pages, start, end, firstPage)
        : undefined,
    ));
  }

  pointReaders(): readonly ((row: number) => unknown)[] {
    const { columns, start, end } = this;
    return (this.readers ??= columns.map(
      ({ field, read, pages, firstPage }) =>
        parquetPointReader(field, read, pages, firstPage, start, end),
    ));
  }
}
