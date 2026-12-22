function isDecimalInteger(value: string) {
  return /^\d+$/.test(value) && Number.isSafeInteger(Number(value));
}

// The chats and projects stores use decimal offsets as their continuation cursors.
export function parseListPagination(params: URLSearchParams) {
  const limit = params.get('limit');
  const cursor = params.get('cursor');
  if (limit !== null && (!isDecimalInteger(limit) || Number(limit) === 0)) {
    return { error: 'limit must be a positive integer' };
  }
  if (cursor !== null && !isDecimalInteger(cursor)) {
    return { error: 'cursor must be a non-negative integer' };
  }
  return { cursor, limit: limit === null ? undefined : Number(limit) };
}
