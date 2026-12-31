import type { ModelCatalogResponse } from '../lib/api/models';
import { expect, test, type Page } from '@playwright/test';

function canonicalTaskGraph() {
  return {
    schema_version: 2,
    scope: 'declared_work',
    basis: {
      work_id: 'work-1', work_revision: 1, goal_revision: 1,
      goal: 'Investigate transport routing',
      branch_id: 'branch-1', branch_revision: 1, branch_goal_revision: 1, branch_basis_graph_revision: 1,
      graph_revision: 1, graph_item_count: 1, graph_edge_count: 0,
      graph_manifest_hash: `sha256:${'b'.repeat(64)}`,
    },
    cursor: { graph_revision: 1, item_offset: 0, dependency_offset: 0 },
    next_cursor: null,
    items: {
      offset: 0, limit: 8, total: 1,
      entries: [{
        item_id: 'root', revision: 1, kind: 'milestone',
        objective: 'Investigate transport routing',
        expected_result: 'A reviewable transport diagnosis',
        declaration_state: 'active',
        execution: {
          status: 'running',
          terminal: false,
          run: {
            run_id: 'run-e2e', attempt_id: 'run-e2e', graph_revision: 1,
            run_generation: 1, last_event_idx: 1,
            updated_at: '2026-06-07T00:00:00.000Z',
          },
        },
        delivery: { status: 'unreported', summary: null, blocker_kind: null, unavailable_capabilities: [] },
      }],
    },
    dependencies: { offset: 0, limit: 128, total: 0, entries: [] },
  };
}

async function mockChatApis(page: Page, options: {
  queueDelayMs?: number;
  stopDelayMs?: number;
  streamDelayMs?: number;
  workSurface?: Record<string, unknown>;
  agentRunProjection?: Record<string, unknown>;
  activeRunStatus?: string | null;
} = {}) {
  await page.route('**/api/models', async (route) => {
    await route.fulfill({
      json: {
        items: [
          {
            id: 'sonnet-4.6-adaptive',
            name: 'Sonnet 4.6',
            subtitle: 'Responsive everyday work',
            tier: 'included',
            accessLabel: 'Test access',
            executionPlacement: 'server',
          },
        ],
        accesses: [],
        defaultOfferingId: 'sonnet-4.6-adaptive',
        catalogRevision: 'test',
        observedAt: '2026-06-07T00:00:00.000Z',
        source: 'astra',
      } satisfies ModelCatalogResponse,
    });
  });
  await page.route('**/api/skills**', async (route) => {
    await route.fulfill({ json: { skills: [], next_cursor: null } });
  });
  await page.route('**/api/edges/status', async (route) => {
    await route.fulfill({ json: { edges: [] } });
  });
  await page.route('**/api/chats/chat-e2e/work-surface', async (route) => {
    await route.fulfill({
      json: {
        pendingApprovalsComplete: true,
        pendingApprovals: [],
        sessionId: 'chat-e2e',
        runId: 'run-e2e',
        taskGraph: null,
        events: [],
        generatedAt: '2026-06-07T00:00:00.000Z',
        ...options.workSurface,
      },
    });
  });
  await page.route('**/api/chats/chat-e2e/work-surface/runs/**', async (route) => {
    await route.fulfill({
      json: options.agentRunProjection ?? {
        runId: 'child-run-e2e',
        sessionId: 'chat-e2e',
        status: 'completed',
        events: [],
        generatedAt: '2026-06-07T00:00:00.000Z',
      },
    });
  });
  await page.route('**/api/chats/chat-e2e/input', async (route) => {
    if (options.queueDelayMs) {
      await new Promise((resolve) => {
        setTimeout(resolve, options.queueDelayMs);
      });
    }
    await route.fulfill({
      json: {
        userMessage: {
          id: 'queued-user-e2e',
          role: 'user',
          content: 'queued follow-up',
          createdAt: '2026-06-07T00:00:01.000Z',
          status: 'complete',
        },
        assistantMessage: {
          id: 'queued-assistant-e2e',
          role: 'assistant',
          content: '',
          createdAt: '2026-06-07T00:00:01.001Z',
          status: 'streaming',
          reasoning: '',
          reasoningStatus: 'streaming',
        },
        activeRun: {
          runId: 'run-e2e',
          status: 'input-queued',
          waitingFor: 'user_input',
          assistantMessageId: 'queued-assistant-e2e',
        },
      },
    });
  });
  await page.route('**/api/chats/chat-e2e/stop', async (route) => {
    if (options.stopDelayMs) {
      await new Promise((resolve) => {
        setTimeout(resolve, options.stopDelayMs);
      });
    }
    await route.fulfill({
      json: {},
    });
  });
  await page.route('**/api/chats/chat-e2e/resume', async (route) => {
    await route.fulfill({
      json: {
        activeRun: {
          runId: 'run-e2e',
          status: 'running',
          waitingFor: null,
        },
      },
    });
  });
  await page.route('**/api/chats/chat-e2e/stream**', async (route) => {
    if (options.streamDelayMs) {
      await new Promise((resolve) => {
        setTimeout(resolve, options.streamDelayMs);
      });
    }
    await route.fulfill({
      contentType: 'text/event-stream',
      body: 'data: {"type":"text_done","full_text":"streamed fallback"}\n\n',
    });
  });
  await page.route('**/api/chats/chat-e2e', async (route) => {
    const activeRun = options.activeRunStatus && options.activeRunStatus !== 'idle'
      ? {
          runId: 'run-e2e',
          status: options.activeRunStatus,
          waitingFor: options.activeRunStatus === 'paused' ? 'user_resume' : null,
        }
      : undefined;
    await route.fulfill({
      json: {
        chat: {
          id: 'chat-e2e',
          title: 'E2E Chat',
          projectId: null,
          createdAt: '2026-06-07T00:00:00.000Z',
          updatedAt: '2026-06-07T00:00:00.000Z',
          archivedAt: null,
          model: 'sonnet-4.6-adaptive',
        },
        session: { chatId: 'chat-e2e', backendSessionId: 'chat-e2e', persisted: true, messageCount: 0 },
        messages: [],
        activeRun,
      },
    });
  });
}

async function typeComposerMessage(page: Page, text: string) {
  const composer = page.locator('[data-composer-input="true"]');
  await composer.click();
  await page.keyboard.type(text);
}

function transcriptMessage(page: Page, text: string) {
  return page.getByTestId('chat-scroll-container').getByText(text);
}

function workSurfacePanel(page: Page) {
  return page.getByRole('complementary').last();
}

async function openWorkSurfaceIfNeeded(page: Page) {
  const surface = workSurfacePanel(page);
  const expandButton = page.getByRole('button', { name: 'Expand run workspace' }).first();
  if (await expandButton.isVisible().catch(() => false)) {
    await expandButton.click();
  }
  const workButton = page.getByRole('button', { name: /^Activity$/ }).first();
  if (await workButton.isVisible().catch(() => false)) {
    await workButton.click();
    await expect(surface.getByRole('heading', { name: 'Astra Workbench' })).toBeVisible();
  }
  return surface;
}

async function closeMobileWorkSurfaceIfOpen(page: Page) {
  const closeButton = page.getByRole('button', { name: 'Close activity' }).last();
  if (await closeButton.isVisible().catch(() => false)) {
    await closeButton.click();
    await expect(closeButton).not.toBeVisible();
  }
}

test('retrying slash commands restores the caret and keyboard selection', async ({ page, isMobile }) => {
  await mockChatApis(page);
  await page.route('**/api/skills**', route => route.fulfill({
    json: { skills: [{ skill_id: 's1', skill_name: 'review', version: '1' }], next_cursor: null },
  }));
  await page.route('**/api/skills**', route => route.fulfill({
    status: 503, json: { error: 'Catalog unavailable' },
  }), { times: 1 });
  await page.goto('/e2e/chat-view?status=idle');
  const editor = page.locator('[data-composer-input="true"]');
  await editor.click();
  await page.keyboard.type('later');
  await page.keyboard.press('Home');
  await page.keyboard.type('/rev');
  const retry = page.getByRole('button', { name: 'Retry', exact: true });
  await expect(retry).toBeVisible();
  if (isMobile) {
    await retry.tap();
  } else {
    await page.keyboard.press('Tab');
    await expect(retry).toBeFocused();
    await page.keyboard.press('Enter');
  }
  await expect(page.getByRole('button', { name: /review/i })).toBeVisible();
  await expect(editor).toBeFocused();
  await page.keyboard.press('Enter');
  await expect(editor.locator('[data-composer-skill-token]')).toHaveText('/review');
  await expect(editor).toContainText('later');
});

test('IME confirmation and a non-text paste leave the selected draft intact', async ({ page }) => {
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=idle');
  const editor = page.locator('[data-composer-input="true"]');
  await editor.fill('保留这段文字');
  await expect(page.getByRole('button', { name: 'Send message' })).toBeEnabled();
  await editor.evaluate(element => {
    const range = document.createRange();
    range.selectNodeContents(element);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);
    const data = new DataTransfer();
    data.setData('text/html', '<b>ignored</b>');
    element.dispatchEvent(new ClipboardEvent('paste', { bubbles: true, cancelable: true, clipboardData: data }));
    element.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', isComposing: true, bubbles: true, cancelable: true }));
  });
  await expect(editor).toHaveText('保留这段文字');
  await expect(page.getByRole('button', { name: 'Send message' })).toBeEnabled();
});

test('a failed archive check keeps the draft through retry and unarchive', async ({ page }) => {
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=idle');
  const editor = page.locator('[data-composer-input="true"]');
  await editor.fill('Unsent note');
  await expect(page.getByRole('button', { name: 'Send message' })).toBeEnabled();
  let reads = 0;
  await page.route('**/api/chats/chat-e2e', route => {
    if (route.request().method() !== 'GET') return route.fallback();
    if (++reads === 1) return route.fulfill({ status: 503, json: { error: 'Temporarily offline' } });
    return route.fulfill({ json: { chat: { id: 'chat-e2e', archivedAt: '2026-06-07T01:00:00Z' } } });
  });
  await page.evaluate(() => window.dispatchEvent(new CustomEvent('astra:chat-lifecycle', {
    detail: { action: 'archive', chatId: 'chat-e2e' },
  })));
  await expect(page.getByRole('main').getByRole('alert')).toContainText('Temporarily offline');
  await expect(editor).not.toBeEditable();
  await page.getByRole('button', { name: 'Retry archive check' }).click();
  await expect(editor).toBeHidden();
  await page.getByRole('button', { name: 'Unarchive' }).click();
  await expect(editor).toBeEditable();
  await expect(editor).toHaveText('Unsent note');
  await expect(transcriptMessage(page, 'Existing message')).toBeVisible();
  expect(reads).toBe(2);
});

async function holdQueueRefresh(page: Page) {
  await page.route('**/api/chats/chat-e2e/input', route =>
    route.fulfill({ status: 409, json: { error: 'No active run' } }));
  const read = Promise.withResolvers<void>();
  const reply = Promise.withResolvers<void>();
  await page.route('**/api/chats/chat-e2e', async route => {
    if (route.request().method() !== 'GET') return route.fallback();
    read.resolve();
    await reply.promise;
    await route.fulfill({ json: {
      chat: { id: 'chat-e2e', archivedAt: null, model: 'sonnet-4.6-adaptive' },
      workspaceSelection: { kind: 'server_sandbox' }, workspaceSelectionExplicit: true,
      messages: [{ id: 'reply', role: 'assistant', content: 'Final answer', status: 'complete',
        createdAt: '2026-06-07T00:00:00Z' }],
    } });
  });
  await page.goto('/e2e/chat-view?status=running');
  await typeComposerMessage(page, 'Keep this follow-up');
  await page.getByRole('button', { name: 'Send message' }).click();
  await read.promise;
  return reply.resolve;
}

async function mockLaptop(page: Page) {
  await mockChatApis(page);
  const workspace = { kind: 'edge_workspace', edgeAgentId: 'edge-1', displayName: 'Laptop', cwd: '/work/project' };
  await page.route('**/api/edges/status', route => route.fulfill({ json: { edges: [{
    edge_agent_id: workspace.edgeAgentId, hostname: workspace.displayName, workspace_dir: workspace.cwd,
  }] } }));
  return workspace;
}

test('switching back to Web takes effect before either preference save returns', async ({ page }) => {
  const laptop = await mockLaptop(page);
  const saving = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const writes: unknown[] = [];
  await page.route('**/api/chats/chat-e2e', async route => {
    if (route.request().method() !== 'PATCH') return route.fallback();
    const { workspaceSelection } = route.request().postDataJSON();
    writes.push(workspaceSelection);
    saving.resolve();
    await release.promise;
    await route.fulfill({ json: {
      chat: { id: 'chat-e2e' }, workspaceSelection, workspaceSelectionExplicit: Boolean(workspaceSelection),
    } });
  });
  await page.goto('/e2e/chat-view?status=idle');
  await page.getByRole('button', { name: 'Environment: Web' }).click();
  await page.getByRole('button', { name: /Laptop/ }).click();
  await saving.promise;
  await page.getByRole('button', { name: 'Environment: Laptop' }).click();
  await page.getByRole('button', { name: /Web Chat, web, memory/ }).click();
  await typeComposerMessage(page, 'Summarize our conversation');
  const sent = page.waitForRequest(req => req.method() === 'POST' && req.url().endsWith('/chats/chat-e2e/stream'));
  await page.getByRole('button', { name: 'Send message' }).click();
  expect((await sent).postDataJSON().workspace).toBeNull();
  expect(writes).toEqual([laptop]);
  release.resolve();
  await expect.poll(() => writes).toEqual([laptop, null]);
  await expect(page.getByRole('button', { name: 'Environment: Web' })).toBeVisible();
});

test('the next message uses the workspace confirmed during a queue refresh', async ({ page }) => {
  const workspace = await mockLaptop(page);
  await page.route('**/api/chats/chat-e2e', route => {
    if (route.request().method() !== 'PATCH') return route.fallback();
    expect(route.request().postDataJSON()).toEqual({ workspaceSelection: workspace });
    return route.fulfill({ json: {
      chat: { id: 'chat-e2e' }, workspaceSelection: workspace, workspaceSelectionExplicit: true,
    } });
  });
  const release = await holdQueueRefresh(page);
  await page.getByRole('button', { name: 'Environment: Web' }).click();
  await page.getByRole('button', { name: /Laptop/ }).click();
  const stored = () => page.evaluate(() => localStorage.getItem('astra.web.workspaceSelection.chat-e2e'));
  await expect.poll(stored).toBe(JSON.stringify(workspace));
  release();
  await expect(transcriptMessage(page, 'Final answer')).toBeVisible();
  await expect(page.getByRole('button', { name: 'Environment: Laptop' })).toBeVisible();
  const sent = page.waitForRequest(req => req.method() === 'POST' && req.url().endsWith('/chats/chat-e2e/stream'));
  await page.getByRole('button', { name: 'Send message' }).click();
  expect((await sent).postDataJSON().workspace).toEqual(workspace);
});

test('a late queue refresh keeps the archive read-only and the rejected draft recoverable', async ({ page }) => {
  await mockChatApis(page);
  const release = await holdQueueRefresh(page);
  await page.evaluate(() => window.dispatchEvent(new CustomEvent('astra:chat-lifecycle', {
    detail: { action: 'archive', chatId: 'chat-e2e', archivedAt: '2026-06-07T01:00:00Z' },
  })));
  const editor = page.locator('[data-composer-input="true"]');
  await expect(editor).toBeHidden();
  release();
  await expect(transcriptMessage(page, 'Final answer')).toBeVisible();
  await expect(editor).toBeHidden();
  await page.getByRole('button', { name: 'Unarchive' }).click();
  await expect(editor).toBeEditable();
  await expect(editor).toHaveText('Keep this follow-up');
});

test('moving a chat keeps its draft and transcript while changing the link', async ({ page }) => {
  await mockChatApis(page);
  const project = { id: 'destination', name: 'Destination' };
  await page.route('**/api/projects?**', route => route.fulfill({
    json: { items: [project], nextCursor: null },
  }));
  await page.route('**/api/chats/chat-e2e', route => {
    if (route.request().method() !== 'PATCH') return route.fallback();
    expect(route.request().postDataJSON()).toEqual({ projectId: project.id });
    return route.fulfill({
      json: { chat: { id: 'chat-e2e', projectId: project.id }, project, messages: [] },
    });
  });
  await page.goto('/e2e/chat-view?status=idle#draft');
  const editor = page.locator('[data-composer-input="true"]');
  await editor.fill('Unsent note');
  await page.getByRole('button', { name: 'Chat menu' }).click();
  await page.getByText('Move to another project').click();
  await page.getByRole('dialog').getByText('Destination').click();
  await expect(page).toHaveURL('/projects/destination/chats/chat-e2e?status=idle#draft');
  await expect(editor).toHaveText('Unsent note');
  await expect(transcriptMessage(page, 'Existing message')).toBeVisible();
});

test('run-control buttons are mutexed while queueing deferred input', async ({ page }) => {
  await mockChatApis(page, {
    activeRunStatus: 'running',
    queueDelayMs: 400,
    streamDelayMs: 20_000,
  });
  await page.goto('/e2e/chat-view?status=running');

  await typeComposerMessage(page, 'queued follow-up');
  await page.getByRole('button', { name: 'Send message' }).click();

  await expect(page.getByRole('button', { name: 'Stop' })).toBeDisabled();
  await expect(transcriptMessage(page, 'queued follow-up')).toBeVisible();
});

test('unknown active-run statuses block composer instead of enabling queue mode', async ({ page }) => {
  await mockChatApis(page, { activeRunStatus: 'initializing-provider' });
  await page.goto('/e2e/chat-view?status=initializing-provider');

  const composer = page.locator('[data-composer-input="true"]');
  await expect(composer).toHaveAttribute(
    'data-placeholder',
    'Astra is busy...',
  );
  await expect(composer).toHaveAttribute(
    'aria-label',
    'Astra is busy. Stop it or wait to continue.',
  );
  await expect(composer).toHaveAttribute('contenteditable', 'false');
});

test('empty streaming assistant shows main-chat typing feedback', async ({ page }) => {
  await mockChatApis(page, { streamDelayMs: 1000 });
  await page.goto('/e2e/chat-view?status=running&assistant=empty-streaming');

  await expect(page.getByRole('status', { name: 'Astra is responding' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Stop run' })).toBeVisible();
});

test('reasoning segment completion stays in thinking state while streaming', async ({ page }) => {
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=idle&reasoning=segmentdone');

  await expect(page.getByText(/Thinking \d+s/).first()).toBeVisible();
  await expect(page.getByText(/^Thought/)).not.toBeVisible();
});

test('thinking transcript allows manual scrollback while streaming', async ({ page }) => {
  await mockChatApis(page, {
    activeRunStatus: 'running',
    streamDelayMs: 20_000,
  });
  await page.goto('/e2e/chat-view?status=running&long=1&reasoning=segmentdone');

  const scroller = page.getByTestId('chat-scroll-container');
  await expect(page.getByText(/Thinking \d+s/).first()).toBeVisible();
  await scroller.evaluate((element) => {
    element.scrollTop = element.scrollHeight;
  });
  const bottomScrollTop = await scroller.evaluate((element) => element.scrollTop);

  await scroller.hover();
  await page.mouse.wheel(0, -700);

  await expect.poll(async () => scroller.evaluate((element) => element.scrollTop)).toBeLessThan(
    bottomScrollTop,
  );
});

test('keyboard focus follows the desktop Workbench controls', async ({ page, isMobile }) => {
  test.skip(isMobile, 'Only desktop has a collapsed Workbench rail');
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=idle');

  const surface = workSurfacePanel(page);
  const expand = surface.getByRole('button', { name: 'Expand run workspace' });
  const collapse = surface.getByRole('button', { name: 'Collapse activity panel' });
  await expand.press('Enter');
  await expect(collapse).toBeFocused();
  await page.keyboard.press('Space');
  await expect(expand).toBeFocused();

  for (const name of ['Tools', 'Tasks']) {
    const shortcut = surface.getByRole('button', { name: `Open ${name.toLowerCase()} workspace` });
    await shortcut.press('Enter');
    const selected = surface.getByRole('button', { name, exact: true });
    await expect(selected).toBeFocused();
    await expect(selected).toHaveAttribute('aria-pressed', 'true');
    await collapse.press('Space');
    await expect(expand).toBeFocused();
  }
});

test('conversation activity opens live task, agent, and tool details', async ({ page }) => {
  await mockChatApis(page, {
    activeRunStatus: 'running',
    streamDelayMs: 20_000,
    workSurface: {
      sessionId: 'chat-e2e',
      runId: 'run-e2e',
      taskGraph: canonicalTaskGraph(),
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'tool_call_start',
          call_id: 'call-bash-1',
          tool: 'bash',
          arguments: { command: 'git status --short' },
          timestamp: 1_771_000_000_000,
        },
        {
          type: 'agent_spawned',
          agent_id: 'code-review_123@child-run-e2e',
          run_id: 'child-run-e2e',
          parent_run_id: 'run-e2e',
          agent_type: 'code-review',
          description: 'Review transport routing',
          timestamp: 1_771_000_001_000,
        },
      ],
    },
  });
  await page.goto('/e2e/chat-view?status=running&assistant=empty-streaming');
  const activity = page.getByRole('region', { name: 'Background work' });

  await activity.getByRole('button', { name: /Open tasks activity/i }).click();
  await expect(
    workSurfacePanel(page).getByText('Investigate transport routing'),
  ).toBeVisible();
  await closeMobileWorkSurfaceIfOpen(page);

  await activity.getByRole('button', { name: /Open agents activity/i }).click();
  await expect(
    workSurfacePanel(page).getByText('Review transport routing').first(),
  ).toBeVisible();
  await closeMobileWorkSurfaceIfOpen(page);

  await activity.getByRole('button', { name: /Open tools activity/i }).click();
  await expect(workSurfacePanel(page).getByText('git status --short')).toBeVisible();
});

test('stop immediately clears the visible run while cancellation is slow', async ({ page }) => {
  await mockChatApis(page, { stopDelayMs: 1500, streamDelayMs: 3000 });
  await page.goto('/e2e/chat-view?status=running&assistant=empty-streaming');

  await page.getByRole('button', { name: 'Stop run' }).click();

  await expect(transcriptMessage(page, 'Stopped.')).toBeVisible({ timeout: 500 });
  await expect(page.getByText('Thinking', { exact: true })).not.toBeVisible();
  await expect(page.getByRole('button', { name: 'Stop run' })).not.toBeVisible();
});

test('activity panel hides environment internals before work runs', async ({ page }) => {
  await mockChatApis(page, {
    workSurface: {
      sessionId: 'chat-e2e',
      runId: 'run-e2e',
      taskGraph: null,
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'workspace_bound',
          workspace: {
            kind: 'server_sandbox',
            display_name: 'Server sandbox',
            cwd: '/tmp/astra-workspaces/chat-e2e',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
        },
        {
          type: 'executor_bound',
          executor: {
            kind: 'server_local',
            executor_id: 'server-local',
            display_name: 'Server sandbox',
            transport: 'server_local',
            status: 'online',
          },
        },
      ],
    },
  });
  await page.goto('/e2e/chat-view?status=running');
  const surface = await openWorkSurfaceIfNeeded(page);

  await expect(surface.getByRole('heading', { name: 'Astra Workbench' })).toBeVisible();
  await expect(surface.getByText('Workspace', { exact: true })).toHaveCount(0);
  await expect(surface.getByText('Executor', { exact: true })).toHaveCount(0);
  await expect(surface.getByText('Server sandbox')).toHaveCount(0);
});

test('activity tool cards show runtime files and connection', async ({ page }) => {
  await mockChatApis(page, {
    workSurface: {
      sessionId: 'chat-e2e',
      runId: 'run-e2e',
      taskGraph: null,
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'workspace_bound',
          workspace: {
            kind: 'edge_workspace',
            display_name: 'MacBook Pro',
            cwd: '/workspace/astra',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
        },
        {
          type: 'executor_bound',
          executor: {
            kind: 'edge_agent',
            executor_id: 'edge-1',
            display_name: 'MacBook Pro',
            transport: 'edge_ws',
            status: 'online',
          },
        },
        {
          type: 'tool_transport_completed',
          call_id: 'call-bash',
          tool: 'bash',
          success: true,
          duration_ms: 42,
          result: 'ok',
          transport: 'edge_ledger',
          fallback_policy: 'disabled',
          workspace: {
            kind: 'edge_workspace',
            display_name: 'MacBook Pro',
            cwd: '/workspace/astra',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
          executor: {
            kind: 'edge_agent',
            executor_id: 'edge-1',
            display_name: 'MacBook Pro',
            transport: 'edge_ledger',
            status: 'online',
          },
        },
      ],
    },
  });
  await page.goto('/e2e/chat-view?status=idle');
  const surface = await openWorkSurfaceIfNeeded(page);

  await surface.getByRole('button', { name: /Tools/ }).click();

  await surface.getByRole('button', { name: 'Expand bash details' }).click();
  await expect(surface.getByRole('button', { name: 'Collapse bash details' })).toBeVisible();
  await expect(surface.getByText('MacBook Pro').first()).toBeVisible();
  await expect(surface.getByText('/workspace/astra').first()).toBeVisible();
  await expect(surface.getByText('Connection', { exact: true })).toBeVisible();
  await expect(surface.getByText('edge ledger', { exact: true })).toBeVisible();
  await expect(surface.getByText('Policy', { exact: true })).toBeVisible();
  await expect(surface.getByText('disabled', { exact: true })).toBeVisible();
});

test('activity shows actionable execution-environment blocked state', async ({ page }) => {
  await mockChatApis(page, {
    workSurface: {
      sessionId: 'chat-e2e',
      runId: 'run-e2e',
      taskGraph: null,
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'workspace_bound',
          workspace: {
            kind: 'edge_workspace',
            display_name: 'MacBook Pro',
            cwd: '/workspace/astra',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
        },
        {
          type: 'executor_bound',
          executor: {
            kind: 'edge_agent',
            executor_id: 'edge-1',
            display_name: 'MacBook Pro',
            transport: 'edge_ws',
            status: 'online',
          },
        },
        {
          type: 'run_blocked',
          call_id: 'call-bash',
          tool: 'bash',
          reason: 'executor_offline',
          message:
            "Error: executor 'MacBook Pro' is offline. No alternate execution provider is available for this file environment.",
          transport: 'edge_ws',
          fallback_policy: 'disabled',
          workspace: {
            kind: 'edge_workspace',
            display_name: 'MacBook Pro',
            cwd: '/workspace/astra',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
          executor: {
            kind: 'edge_agent',
            executor_id: 'edge-1',
            display_name: 'MacBook Pro',
            transport: 'edge_ws',
            status: 'offline',
          },
        },
      ],
    },
  });
  await page.goto('/e2e/chat-view?status=running');
  const surface = await openWorkSurfaceIfNeeded(page);

  await expect(surface.getByText('Run blocked')).toBeVisible();
  await expect(
    surface.getByText('Execution environment is offline. Reconnect it or choose another environment.'),
  ).toBeVisible();
  await expect(surface.getByText('/workspace/astra').first()).toBeVisible();
  await expect(surface.getByText('policy disabled')).toBeVisible();
});

test('activity distinguishes transport disconnect from executor offline', async ({ page }) => {
  await mockChatApis(page, {
    workSurface: {
      sessionId: 'chat-e2e',
      runId: 'run-e2e',
      taskGraph: null,
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'workspace_bound',
          workspace: {
            kind: 'edge_workspace',
            display_name: 'MacBook Pro',
            cwd: '/workspace/astra',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
        },
        {
          type: 'executor_bound',
          executor: {
            kind: 'edge_agent',
            executor_id: 'edge-1',
            display_name: 'MacBook Pro',
            transport: 'edge_ws',
            status: 'online',
          },
        },
        {
          type: 'run_blocked',
          call_id: 'call-bash',
          tool: 'bash',
          reason: 'transport_disconnected',
          message:
            "Error: transport 'edge_ws' disconnected or timed out while executing tool 'bash' on executor 'MacBook Pro'.",
          transport: 'edge_ws',
          fallback_policy: 'disabled',
          workspace: {
            kind: 'edge_workspace',
            display_name: 'MacBook Pro',
            cwd: '/workspace/astra',
            authority: 'read_write',
            fallback_policy: 'disabled',
          },
          executor: {
            kind: 'edge_agent',
            executor_id: 'edge-1',
            display_name: 'MacBook Pro',
            transport: 'edge_ws',
            status: 'degraded',
          },
        },
      ],
    },
  });
  await page.goto('/e2e/chat-view?status=running');
  const surface = await openWorkSurfaceIfNeeded(page);

  await expect(surface.getByText('Run blocked')).toBeVisible();
  await expect(
    surface.getByText('Execution connection disconnected. Reconnect it or retry after it recovers.'),
  ).toBeVisible();
  await expect(surface.getByText('connection edge ws')).toBeVisible();
  await expect(surface.getByText('policy disabled')).toBeVisible();
});

test('agent cards expand into live child run details with runtime metadata', async ({ page }) => {
  const workspace = {
    kind: 'edge_workspace',
    display_name: 'MacBook Pro',
    cwd: '/workspace/astra',
    authority: 'read_write',
    fallback_policy: 'disabled',
  };
  const executor = {
    kind: 'edge_agent',
    executor_id: 'edge-1',
    display_name: 'MacBook Pro',
    transport: 'edge_ws',
    status: 'online',
  };
  await mockChatApis(page, {
    workSurface: {
      sessionId: 'chat-e2e',
      runId: 'run-e2e',
      taskGraph: null,
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'workspace_bound',
          workspace,
        },
        {
          type: 'executor_bound',
          executor,
        },
        {
          type: 'agent_spawned',
          agent_id: 'code-review_123@child-run-e2e',
          run_id: 'child-run-e2e',
          parent_run_id: 'run-e2e',
          agent_type: 'code-review',
          description: 'Review the branch for regressions',
          workspace,
          executor,
          transport: 'edge_ws',
          fallback_policy: 'disabled',
          timestamp: 1_771_000_000_000,
        },
        {
          type: 'agent_progress',
          agent_id: 'code-review_123@child-run-e2e',
          status: 'tool_executing',
          tool_name: 'bash',
          workspace,
          executor,
          transport: 'edge_ws',
          fallback_policy: 'disabled',
          timestamp: 1_771_000_001_000,
        },
      ],
    },
    agentRunProjection: {
      runId: 'child-run-e2e',
      sessionId: 'chat-e2e',
      status: 'running',
      workspace,
      executor,
      transport: 'edge_ws',
      fallbackPolicy: 'disabled',
      generatedAt: '2026-06-07T00:00:00.000Z',
      events: [
        {
          type: 'tool_call_end',
          call_id: 'child-call-1',
          tool: 'bash',
          success: true,
          result: 'child bash output: inspected src/lib.rs',
        },
        {
          type: 'text_delta',
          content: 'live child review finding',
        },
      ],
    },
  });
  await page.goto('/e2e/chat-view?status=running');
  const surface = await openWorkSurfaceIfNeeded(page);

  await surface.getByRole('button', { name: /Agents/ }).click();
  const agent = surface.getByRole('button', { name: /Child of Main conversation code review/ });
  await expect(agent).toHaveAttribute('aria-expanded', 'true');
  await expect(surface.getByText('Child run events')).toBeVisible();
  await agent.click();
  await expect(agent).toHaveAttribute('aria-expanded', 'false');
  await expect(surface.getByText('Child run events')).not.toBeVisible();
  await agent.click();
  await expect(agent).toHaveAttribute('aria-expanded', 'true');

  await expect(surface.getByText('Live activity')).toBeVisible();
  await expect(surface.getByText('Child run events')).toBeVisible();
  await expect(surface.getByText('Spawned')).toBeVisible();
  await expect(surface.getByText('Running bash').first()).toBeVisible();
  await expect(surface.getByText('child bash output: inspected src/lib.rs')).toBeVisible();
  await expect(surface.getByText('live child review finding')).toBeVisible();
  await expect(surface.getByText('/workspace/astra').first()).toBeVisible();
  await expect(surface.getByText('MacBook Pro').first()).toBeVisible();
  await expect(surface.getByText('Connection', { exact: true }).first()).toBeVisible();
  await expect(surface.getByText('edge ws').first()).toBeVisible();
  await expect(surface.getByText('Policy', { exact: true }).first()).toBeVisible();
  await expect(surface.getByText('disabled').first()).toBeVisible();
});

async function initiallyPinnedTranscript(page: Page) {
  const scroller = page.getByTestId('chat-scroll-container');
  // The server-rendered container exists before the initial scroll effect runs.
  await expect.poll(() => scroller.evaluate(element =>
    element.scrollTop > 0 && element.scrollHeight - element.scrollTop - element.clientHeight < 4,
  )).toBe(true);
  return scroller;
}

test('keyboard focus reveals the destination of each chat navigation dot', async ({ page, isMobile }) => {
  test.skip(isMobile, 'Message navigation is hidden on small screens');
  await page.setViewportSize({ width: 1600, height: 900 });
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=idle&long=1');
  await initiallyPinnedTranscript(page);

  const nav = page.getByRole('navigation', { name: 'Message navigation' });
  const first = nav.getByRole('button', { name: /^Jump to Msg 1:/ });
  const second = nav.getByRole('button', { name: /^Jump to Msg 6:/ });
  const firstTip = first.getByText(/^Msg 1:/);
  const secondTip = second.getByText(/^Msg 6:/);
  // Park the pointer in the navigator's padding, beside the first button.
  await nav.hover({ position: { x: 5, y: 24 } });
  await expect(nav.locator('button:hover')).toHaveCount(0);
  await first.focus();
  await page.keyboard.press('Tab');
  await expect(second).toBeFocused();
  await expect(secondTip).toHaveCSS('opacity', '1');

  await first.hover();
  await expect(firstTip).toHaveCSS('opacity', '1');
  await expect(secondTip).toHaveCSS('opacity', '0');
  await page.mouse.move(0, 0);
  await expect(secondTip).toHaveCSS('opacity', '1');

  await page.keyboard.press('Shift+Tab');
  await expect(firstTip).toHaveCSS('opacity', '1');
  await expect(secondTip).toHaveCSS('opacity', '0');
});

test('manual scrollback is preserved when a deferred message is appended', async ({ page }) => {
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=running&long=1');

  const scroller = await initiallyPinnedTranscript(page);
  await scroller.evaluate(element => { element.scrollTop = 120; });
  await expect.poll(() => scroller.evaluate(element => element.scrollTop)).toBe(120);

  await typeComposerMessage(page, 'queued follow-up');
  await page.getByRole('button', { name: 'Send message' }).click();
  await expect(transcriptMessage(page, 'queued follow-up')).toBeVisible();

  const after = await scroller.evaluate((element) => element.scrollTop);
  expect(after).toBe(120);
});

test('pinned chat scrolls to the newest deferred message', async ({ page }) => {
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=running&long=1');

  const scroller = await initiallyPinnedTranscript(page);

  await typeComposerMessage(page, 'queued follow-up');
  await page.getByRole('button', { name: 'Send message' }).click();
  await expect(transcriptMessage(page, 'queued follow-up')).toBeVisible();

  const distanceFromBottom = await scroller.evaluate((element) => (
    element.scrollHeight - element.scrollTop - element.clientHeight
  ));
  expect(distanceFromBottom).toBeLessThan(4);
});

test('mobile running composer placeholder is compact and visible', async ({ page }, testInfo) => {
  test.skip(testInfo.project.name !== 'mobile-chromium', 'mobile-only placeholder assertion');
  await mockChatApis(page);
  await page.goto('/e2e/chat-view?status=running');

  await expect(page.locator('[data-composer-input="true"]')).toHaveAttribute(
    'data-placeholder',
    'Message Astra...',
  );
});
