import type { ParquetMembership } from '../pruning/types.js';
import type { CachedParquetRead } from './projection-cache.js';

export function valueDictionaryCache(
  cachedFile: CachedParquetRead,
): ParquetMembership['valueDictionaries'] {
  return {
    get(type, group, column) {
      const entry = cachedFile.cache.get(
        `${cachedFile.key}:dictionary:${type}:${group}:${column}`,
      );
      return entry?.kind === 'valueDictionary' ? entry.values : undefined;
    },
    remember(type, group, column, values) {
      cachedFile.cache.rememberValueDictionary(
        `${cachedFile.key}:dictionary:${type}:${group}:${column}`,
        values,
      );
    },
  };
}
