export interface RangeFile<Bytes extends Uint8Array = Uint8Array> {
  readonly size: number;
  read(offset: number, length: number, signal?: AbortSignal): Promise<Bytes>;
}
