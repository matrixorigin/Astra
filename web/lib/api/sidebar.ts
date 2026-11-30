import { requestJson } from '@/lib/api/request';
import type { SidebarData } from '@/lib/api/types';

export function getSidebarData(init?: Pick<RequestInit, 'signal'>) {
  return requestJson<SidebarData>('/api/sidebar', init);
}
