import { lowerBound } from '../../values/binary-search.js';
import { IcebergError } from '../../errors.js';
import type { StringSelection } from '../../rows/batches.js';
import type { ParquetColumnCursor } from './column-batch-cursor.js';
import { firstParquetPage, parquetPageAt } from './column-page-values.js';
import {
  checkedTextSelectionColumn,
  sparseStringPage,
} from './text-columns.js';

function appendStringMatches(
  cursor: ParquetColumnCursor,
  outputs: readonly number[],
  targets: readonly unknown[][],
  positions: readonly number[] | undefined,
): void {
  if (!positions?.length) {
    return;
  }
  const readers = cursor.pointReaders();
  for (const [output, target] of targets.entries()) {
    const index = outputs[output];
    const read = index === undefined ? undefined : readers[index];
    if (!read) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        `Missing Parquet column reader for output ${output}`,
      );
    }
    for (const row of positions) {
      target.push(read(row));
    }
  }
}

export function selectParquetStrings(
  cursor: ParquetColumnCursor,
  selection: StringSelection,
  targets: readonly unknown[][],
  count: number,
  excluded: Uint8Array | undefined,
  maxMatches: number,
): number | undefined {
  const { columns, start, end, next } = cursor;
  const filter = columns[selection.index];
  if (
    !filter?.pages ||
    !(cursor.canSelectStrings ??= columns.every((column) =>
      checkedTextSelectionColumn(column, start, end),
    ))
  ) {
    return;
  }
  const limit = next + count;
  const positions: number[] | undefined = targets.length
    ? []
    : undefined;
  let matched = 0;
  let pageIndex = firstParquetPage(filter.pages, next);
  for (let row = next; row < limit && matched < maxMatches;) {
    const { rowStart, rowEnd, columnData } = parquetPageAt(
      filter.pages,
      pageIndex++,
    );
    if (!Array.isArray(columnData)) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Expected Parquet strings',
      );
    }
    const stop = Math.min(rowEnd, limit);
    const sparse = sparseStringPage(columnData, selection);
    if (sparse) {
      for (
        let index = lowerBound(
          sparse.length,
          (i) => (sparse[i] ?? 0) - (row - rowStart),
        );
        index < sparse.length && matched < maxMatches;
        index++
      ) {
        const selected = rowStart + (sparse[index] ?? 0);
        if (selected >= stop) {
          break;
        }
        if (excluded?.[selected - next]) {
          continue;
        }
        positions?.push(selected);
        matched++;
      }
    } else {
      for (
        let selected = row;
        selected < stop && matched < maxMatches;
        selected++
      ) {
        const value = columnData[selected - rowStart];
        if (
          excluded?.[selected - next] ||
          typeof value !== 'string' ||
          !selection.members.has(value)
        ) {
          continue;
        }
        positions?.push(selected);
        matched++;
      }
    }
    row = stop;
  }
  appendStringMatches(cursor, selection.outputs, targets, positions);
  cursor.next = limit;
  return matched;
}
