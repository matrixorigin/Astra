import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { AstraProcess, turnParams } from '../src/main/astra-process.ts'

const execute = promisify(execFile)
const executable = process.env.ASTRA_DESKTOP_BIN || 'astra'
const model = process.env.ASTRA_DESKTOP_TEST_MODEL
if (!model) throw new Error('Set ASTRA_DESKTOP_TEST_MODEL before running this live check.')
const state = await mkdtemp(path.join(os.tmpdir(), 'astra-context-probe-state-'))
const workspace = await mkdtemp(path.join(os.tmpdir(), 'astra-context-probe-workspace-'))
process.env.ASTRA_LOCAL_STATE_ROOT = state
const current = new AstraProcess(executable, workspace, model)
let threadId = ''

async function runTurn(text) {
  let feedback = null
  let assistantText = ''
  const completed = new Promise((resolve) => {
    const listener = (method, params) => {
      if (method === 'turn/runtimeFeedback') feedback = params.runtimeFeedback
      if (method === 'item/agentMessage/delta') assistantText += String(params.delta || '')
      if (method !== 'turn/completed') return
      current.events.off('notification', listener)
      resolve()
    }
    current.events.on('notification', listener)
  })
  await current.request('turn/start', turnParams(threadId, text, {
    model,
    permissionMode: 'prompt',
    workspaceInstructions: '每次回答都必须以“QA_CONTEXT_RULE_只读验证”开头，再用一句话说明当前任务。不要调用任何工具。\n',
  }))
  await completed
  return { feedback, assistantText }
}

try {
  await mkdir(path.join(workspace, '.astra'), { recursive: true })
  await writeFile(path.join(workspace, '.astra', 'instructions.md'), '每次回答都必须以“QA_CONTEXT_RULE_只读验证”开头，再用一句话说明当前任务。不要调用任何工具。\n')
  process.env.ASTRA_TRACE_LEVEL = 'trace'
  process.env.ASTRA_TRACE_CATS = 'llm_exchanges'
  await current.start()
  threadId = (await current.request('thread/start', {})).thread.id
  await runTurn('请只回复第一轮 OK，不要调用任何工具。')
  const firstTurn = await runTurn('开始测试')
  console.log(JSON.stringify({ firstTurn }, null, 2))
  if (!firstTurn.assistantText.includes('QA_CONTEXT_RULE_只读验证')) {
    throw new Error(`Workspace instructions were not applied: ${firstTurn.assistantText}`)
  }
  await runTurn('请只回复第二轮 OK，不要调用任何工具。')
  const saveContinuation = await execute(executable, ['session', 'save-continuation', threadId], {
    cwd: workspace,
    env: process.env,
    timeout: 120_000,
  })
  console.log(JSON.stringify({ threadId, saveContinuation }, null, 2))
  const resumed = await current.request('thread/resume', { threadId })
  console.log(JSON.stringify({ resumed }, null, 2))
  const thirdTurnFeedback = await runTurn('请只回复第三轮 OK，不要调用任何工具。')
  console.log(JSON.stringify({ thirdTurnFeedback }, null, 2))
} finally {
  if (threadId) {
    await execute(executable, ['session', 'delete', threadId], {
      cwd: workspace,
      env: process.env,
    }).catch(() => undefined)
  }
  await current.stop()
  await rm(state, { recursive: true, force: true })
  await rm(workspace, { recursive: true, force: true })
}
