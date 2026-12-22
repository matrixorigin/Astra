// Compile against the built package, including the Node16 require condition.
import { StdioClient } from '@astra/sdk/stdio';

export async function inspect(client: Pick<StdioClient, 'run'>) {
  const receipt = await client.run({ request: { input: [{ type: 'text', text: 'hello' }] } });
  if ('pending' in receipt) return receipt.reason;
  const confirmed: boolean = receipt.toolOutcomesConfirmed;
  const refresh: boolean = receipt.refreshThread;
  const usage: number | undefined = receipt.usage?.inputTokens;
  const error: string | undefined = receipt.error?.code;
  const handles = receipt.artifacts?.map(item => item.status === 'published' ? item.handle : item.reason_code);
  return { confirmed, refresh, usage, error, handles };
}
