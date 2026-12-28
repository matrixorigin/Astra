import { notFound } from "next/navigation";
import { ChatView } from "@/components/app/chat-view";
import { currentUserContext } from "@/lib/auth/current-user";
import { getChat, getChatHydrated } from "@/lib/api/web-store";

export default async function ProjectChatPage({
  params,
}: {
  params: Promise<{ projectId: string; chatId: string }>;
}) {
  const auth = await currentUserContext();
  if (!auth) {
    notFound();
  }
  const { projectId, chatId } = await params;
  const detail = getChat(auth.user.user_id, chatId) ??
    await getChatHydrated(auth.user.user_id, chatId, auth.client);
  if (!detail || detail.chat.projectId !== projectId) {
    notFound();
  }
  return <ChatView initial={detail} ownerId={auth.user.user_id} />;
}
