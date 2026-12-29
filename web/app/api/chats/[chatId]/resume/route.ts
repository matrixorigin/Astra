import { postChatRunAction } from "@/lib/api/chat-run-action";

export async function POST(request: Request, context: { params: Promise<{ chatId: string }> }) {
  const { chatId } = await context.params;
  return postChatRunAction(request, chatId, "resume");
}
