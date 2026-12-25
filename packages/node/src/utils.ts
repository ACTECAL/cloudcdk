import { DriverDependencyError, ValidationError } from './errors.ts';
import type {
  GetObjectResult,
  NoSqlItem,
  QueryCondition,
  QueueMessage,
} from './types.ts';

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export function toUint8Array(input: string | Uint8Array): Uint8Array {
  if (typeof input === 'string') {
    return textEncoder.encode(input);
  }
  return input;
}

export function uint8ArrayToText(bytes: Uint8Array): string {
  return textDecoder.decode(bytes);
}

export function makeGetObjectResult(
  base: Omit<GetObjectResult, 'text' | 'json'>,
): GetObjectResult {
  return {
    ...base,
    text(): string {
      return textDecoder.decode(base.body);
    },
    json<T = unknown>(): T {
      const raw = textDecoder.decode(base.body);
      try {
        return JSON.parse(raw) as T;
      } catch (err) {
        throw new ValidationError(
          `Object "${base.bucket}/${base.key}" is not valid JSON`,
          { operation: 'storage.getObject.json', cause: err },
        );
      }
    },
  };
}

export function makeQueueMessage(base: Omit<QueueMessage, 'json'>): QueueMessage {
  return {
    ...base,
    json<T = unknown>(): T {
      try {
        return JSON.parse(base.body) as T;
      } catch (err) {
        throw new ValidationError(
          `Queue message "${base.messageId}" body is not valid JSON`,
          { operation: 'queue.message.json', cause: err },
        );
      }
    },
  };
}

export function serializeQueueBody(body: string | Record<string, unknown>): string {
  return typeof body === 'string' ? body : JSON.stringify(body);
}

export function extractItemKey(
  key: string | Record<string, unknown>,
  keyField = 'id',
): { field: string; id: string; keyObj: Record<string, unknown> } {
  if (typeof key === 'string') {
    return { field: keyField, id: key, keyObj: { [keyField]: key } };
  }
  const entries = Object.entries(key);
  if (entries.length === 0) {
    throw new ValidationError('Item key object cannot be empty', {
      operation: 'nosql.key',
    });
  }
  const field = keyField in key ? keyField : entries[0][0];
  const rawVal = key[field];
  if (rawVal === undefined || rawVal === null) {
    throw new ValidationError(`Item key field "${field}" cannot be null or undefined`, {
      operation: 'nosql.key',
    });
  }
  return { field, id: String(rawVal), keyObj: key };
}

export function matchesConditions(
  item: NoSqlItem,
  conditions?: QueryCondition[],
): boolean {
  if (!conditions || conditions.length === 0) {
    return true;
  }
  for (const cond of conditions) {
    const actual = item[cond.field];
    const target = cond.value;
    switch (cond.op) {
      case 'eq':
        if (actual !== target) return false;
        break;
      case 'ne':
        if (actual === target) return false;
        break;
      case 'gt':
        if (typeof actual !== 'number' && typeof actual !== 'string') return false;
        if (!(actual > (target as number | string))) return false;
        break;
      case 'gte':
        if (typeof actual !== 'number' && typeof actual !== 'string') return false;
        if (!(actual >= (target as number | string))) return false;
        break;
      case 'lt':
        if (typeof actual !== 'number' && typeof actual !== 'string') return false;
        if (!(actual < (target as number | string))) return false;
        break;
      case 'lte':
        if (typeof actual !== 'number' && typeof actual !== 'string') return false;
        if (!(actual <= (target as number | string))) return false;
        break;
      case 'contains':
        if (typeof actual === 'string' && typeof target === 'string') {
          if (!actual.includes(target)) return false;
        } else if (Array.isArray(actual)) {
          if (!actual.includes(target)) return false;
        } else {
          return false;
        }
        break;
      default:
        throw new ValidationError(`Unsupported query operator: ${String(cond.op)}`, {
          operation: 'nosql.query',
        });
    }
  }
  return true;
}

export async function streamToUint8Array(body: unknown): Promise<Uint8Array> {
  if (body instanceof Uint8Array) {
    return body;
  }
  if (typeof body === 'string') {
    return textEncoder.encode(body);
  }
  if (body && typeof (body as { transformToByteArray?: () => Promise<Uint8Array> }).transformToByteArray === 'function') {
    return (body as { transformToByteArray: () => Promise<Uint8Array> }).transformToByteArray();
  }
  if (body && Symbol.asyncIterator in (body as object)) {
    const chunks: Uint8Array[] = [];
    for await (const chunk of body as AsyncIterable<Uint8Array | string>) {
      chunks.push(typeof chunk === 'string' ? textEncoder.encode(chunk) : new Uint8Array(chunk));
    }
    const total = chunks.reduce((sum, c) => sum + c.byteLength, 0);
    const out = new Uint8Array(total);
    let offset = 0;
    for (const c of chunks) {
      out.set(c, offset);
      offset += c.byteLength;
    }
    return out;
  }
  if (body && typeof (body as ReadableStream<Uint8Array>).getReader === 'function') {
    const reader = (body as ReadableStream<Uint8Array>).getReader();
    const chunks: Uint8Array[] = [];
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) chunks.push(value);
    }
    const total = chunks.reduce((sum, c) => sum + c.byteLength, 0);
    const out = new Uint8Array(total);
    let offset = 0;
    for (const c of chunks) {
      out.set(c, offset);
      offset += c.byteLength;
    }
    return out;
  }
  return new Uint8Array(0);
}

export async function loadOptionalModule<T = Record<string, unknown>>(
  packageName: string,
  provider: string,
  operation: string,
): Promise<T> {
  try {
    return (await import(packageName)) as T;
  } catch (err) {
    throw new DriverDependencyError(packageName, provider, operation, err);
  }
}
