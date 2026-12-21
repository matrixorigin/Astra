// The same consumer must work with the Node16 import condition.
import { StdioClient } from '@astra/sdk/stdio';
import { inspect } from './stdio-consumer.cjs';

export const inspectModule = (client: StdioClient) => inspect(client);
