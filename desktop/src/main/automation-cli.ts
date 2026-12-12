import { readFile } from 'node:fs/promises'
import net from 'node:net'
import { AUTOMATION_TOOLS } from '@shared/automation'

type RuntimeFile = { socketPath: string }
type BridgeResponse = { ok?: boolean; result?: unknown; error?: string }

async function main(): Promise<void> {
  const [action, rawArgs] = process.argv.slice(2)
  if (!action || action === '--help' || action === 'help') {
    console.log(AUTOMATION_TOOLS.map((tool) => `${tool.name}: ${tool.description}`).join('\n'))
    return
  }
  if (action === '--list') {
    console.log(JSON.stringify(AUTOMATION_TOOLS.map(({ name, description }) => ({ name, description })), null, 2))
    return
  }
  const definition = AUTOMATION_TOOLS.find((tool) => tool.name === action)
  if (!definition) throw new Error(`未知自动化动作：${action}`)
  const args = rawArgs ? JSON.parse(rawArgs) as Record<string, unknown> : {}
  if (!args || typeof args !== 'object' || Array.isArray(args)) throw new Error('自动化动作参数必须是 JSON 对象。')
  const runtimePath = process.env.ASTRA_DESKTOP_AUTOMATION_RUNTIME
  if (!runtimePath) throw new Error('自动化驱动未初始化，请打开 Astra Desktop。')
  const runtime = JSON.parse(await readFile(runtimePath, 'utf8')) as RuntimeFile
  const conversationId = process.env.ASTRA_DESKTOP_AUTOMATION_CONVERSATION || ''
  const token = process.env.ASTRA_DESKTOP_AUTOMATION_TOKEN || ''
  if (!conversationId) throw new Error('自动化动作必须从 Astra Desktop 会话中调用。')
  if (!token) throw new Error('自动化会话凭证缺失。')
  const result = await request(runtime, { method: 'execute', params: { action, args, conversationId, token } })
  console.log(JSON.stringify(result.ok ? result.result : { error: result.error || '自动化动作失败。' }, null, 2))
  if (!result.ok) process.exitCode = 1
}

function request(runtime: RuntimeFile, payload: Record<string, unknown>): Promise<BridgeResponse> {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(runtime.socketPath)
    let buffer = ''
    const timer = setTimeout(() => {
      socket.destroy()
      reject(new Error('自动化动作超时。'))
    }, 45_000)
    socket.setEncoding('utf8')
    socket.on('connect', () => socket.write(`${JSON.stringify(payload)}\n`))
    socket.on('data', (chunk: string) => {
      buffer += chunk
      const newline = buffer.indexOf('\n')
      if (newline < 0) return
      try {
        const response = JSON.parse(buffer.slice(0, newline)) as BridgeResponse
        clearTimeout(timer)
        socket.end()
        resolve(response)
      } catch (error) {
        clearTimeout(timer)
        socket.destroy()
        reject(error)
      }
    })
    socket.on('error', (error) => {
      clearTimeout(timer)
      reject(error)
    })
    socket.on('end', () => {
      clearTimeout(timer)
      reject(new Error('自动化桥接连接已关闭。'))
    })
  })
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : String(error))
  process.exitCode = 1
})
