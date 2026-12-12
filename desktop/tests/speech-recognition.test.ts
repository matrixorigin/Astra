import { EventEmitter } from 'node:events'
import { existsSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { PassThrough } from 'node:stream'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  FAKE_SPEECH_TRANSCRIPT,
  MAX_RECORDING_MS,
  VoiceInputService,
  normalizeSpeechError,
  openVoicePrivacySettings,
  parseSpeechHelperEvent,
  resolveSpeechHelperPath,
  SPEECH_ERROR_CODES,
} from '../src/main/speech-recognition'
import type { SpeechHelperProcess, VoiceInputState } from '../src/main/speech-recognition'

class FakeSpeechProcess extends EventEmitter implements SpeechHelperProcess {
  stdout = new PassThrough()
  stderr = new PassThrough()
  stdin = new PassThrough()
  commands: object[] = []
  killed = false

  constructor() {
    super()
    this.stdin.on('data', (chunk: Buffer) => {
      for (const line of chunk.toString().trim().split('\n')) this.commands.push(JSON.parse(line))
    })
    this.stdout.setEncoding('utf8')
  }

  event(event: object): void {
    this.stdout.emit('data', `${JSON.stringify(event)}\n`)
  }

  kill(): boolean {
    this.killed = true
    return true
  }
}

const roots: string[] = []

function temporaryRoot(): string {
  const root = mkdtempSync(path.join(tmpdir(), 'astra-speech-test-'))
  roots.push(root)
  return root
}

function helperFixture(): { root: string; helperPath: string; processes: FakeSpeechProcess[] } {
  const root = temporaryRoot()
  const helperPath = path.join(root, 'astra-speech')
  writeFileSync(helperPath, 'fixture')
  const processes: FakeSpeechProcess[] = []
  return {
    root,
    helperPath,
    processes,
    spawnProcess: () => {
      const child = new FakeSpeechProcess()
      processes.push(child)
      return child
    },
  }
}

function withRealHelper() {
  const fixture = helperFixture()
  const service = new VoiceInputService({ ...fixture, env: {} })
  return { ...fixture, service }
}

function fakeService(error?: string) {
  const root = temporaryRoot()
  const service = new VoiceInputService({
    env: { ASTRA_DESKTOP_FAKE_SPEECH: '1', ASTRA_DESKTOP_FAKE_SPEECH_ERROR: error },
    tempRoot: root,
  })
  return { root, service }
}

afterEach(() => {
  vi.useRealTimers()
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true })
})

describe('speech helper protocol', () => {
  it('parses state, result and error events, including split protocol lines', () => {
    expect(parseSpeechHelperEvent('{"type":"recording","locale":"zh-CN","elapsedMs":42}')).toEqual({
      type: 'recording', locale: 'zh-CN', elapsedMs: 42,
    })
    expect(parseSpeechHelperEvent('{"type":"state","status":"transcribing","locale":"en-US","elapsedMs":1234}')).toEqual({
      type: 'state', status: 'transcribing', locale: 'en-US', elapsedMs: 1234,
    })
    expect(parseSpeechHelperEvent('{"type":"result","text":"hello","durationMs":987}')).toEqual({
      type: 'result', text: 'hello', durationMs: 987,
    })
    expect(parseSpeechHelperEvent('{"type":"error","code":"speech_denied","message":"Denied"}')).toMatchObject({
      type: 'error', code: 'speech_denied', message: 'Denied',
    })
    expect(parseSpeechHelperEvent('{"type":"permissions","microphone":"granted","speech":"notDetermined"}')).toEqual({
      type: 'permissions', microphone: 'granted', speech: 'notDetermined',
    })
    expect(parseSpeechHelperEvent('{"type":"permissions","microphone":"yes","speech":"granted"}')).toBeNull()
    expect(parseSpeechHelperEvent('not json')).toBeNull()
    expect(parseSpeechHelperEvent('{"type":"result","text":4}')).toBeNull()
    expect(parseSpeechHelperEvent('{"type":"state","status":"idle","locale":"en-US"}')).toBeNull()
  })

  it('normalizes known errors and maps unknown helper failures to audio_failed', () => {
    for (const code of SPEECH_ERROR_CODES) expect(normalizeSpeechError(code)).toMatchObject({ code })
    expect(normalizeSpeechError('unexpected', 'Helper broke')).toMatchObject({ code: 'audio_failed', message: 'Helper broke' })
    expect(normalizeSpeechError(undefined).message).toBe('audio_failed')
  })

  it('resolves development and packaged helper locations', () => {
    expect(resolveSpeechHelperPath({ platform: 'darwin', mainDirectory: '/app/out/main' })).toBe('/app/out/main/astra-speech.app/Contents/MacOS/astra-speech')
    expect(resolveSpeechHelperPath({ packaged: true, resourcesPath: '/Astra.app/Contents/Resources' })).toBe(
      '/Astra.app/Contents/Resources/app.asar.unpacked/out/main/astra-speech.app/Contents/MacOS/astra-speech',
    )
    expect(resolveSpeechHelperPath({ helperPath: '/tmp/custom-helper' })).toBe('/tmp/custom-helper')
    expect(resolveSpeechHelperPath({ platform: 'linux' })).toBe('')
  })
})

describe('VoiceInputService native protocol', () => {
  it('runs requesting -> recording -> transcribing -> idle and subscribes without live partials', async () => {
    const { service, processes } = withRealHelper()
    const states: VoiceInputState[] = []
    const unsubscribe = service.subscribe(state => states.push(state))
    const starting = service.start('en-US')
    expect(service.snapshot()).toMatchObject({ status: 'requesting', locale: 'en-US', elapsedMs: 0 })
    const child = processes[0]!
    expect(child.commands).toEqual([{ type: 'start', locale: 'en-US' }])
    child.stdout.write('{"type":"state","status":"recording","locale":"en-US","elapsedMs":0}\n')
    await expect(starting).resolves.toMatchObject({ status: 'recording' })
    const stopping = service.stop()
    expect(child.commands[1]).toEqual({ type: 'stop' })
    expect(service.snapshot()).toMatchObject({ status: 'transcribing', locale: 'en-US' })
    child.stdout.write('{"type":"result","text":"final transcript","durationMs":765}\n')
    await expect(stopping).resolves.toEqual({ text: 'final transcript', durationMs: 765 })
    expect(service.snapshot()).toEqual({ status: 'idle', locale: 'en-US', elapsedMs: 0 })
    expect(states.map(state => state.status)).toEqual(['requesting', 'recording', 'transcribing', 'idle'])
    expect(child.killed).toBe(true)
    unsubscribe()
    service.dispose()
  })

  it('rejects a second start and stop without recording without disrupting the session', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    await expect(service.start('en-US')).rejects.toThrow('already active')
    await expect(service.stop()).rejects.toThrow('No recording')
    processes[0]!.event({ type: 'recording', locale: 'zh-CN', elapsedMs: 0 })
    await starting
    expect(service.snapshot().status).toBe('recording')
    service.dispose()
  })

  it.each(SPEECH_ERROR_CODES.filter(code => code !== 'cancelled'))('maps helper %s failures', async code => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    const rejection = expect(starting).rejects.toMatchObject({ code, message: code })
    processes[0]!.event({ type: 'error', code, message: code })
    await rejection
    expect(service.snapshot()).toMatchObject({ status: 'error', code, error: code })
    expect(processes[0]!.killed).toBe(true)
    service.dispose()
  })

  it('reports a missing helper and a premature process exit', async () => {
    const missing = new VoiceInputService({ helperPath: '/does/not/exist', env: {} })
    await expect(missing.start()).rejects.toMatchObject({ code: 'helper_missing' })
    expect(missing.snapshot()).toMatchObject({ status: 'error', code: 'helper_missing' })
    missing.dispose()

    const { service, processes } = withRealHelper()
    const starting = service.start()
    processes[0]!.emit('close')
    await expect(starting).rejects.toMatchObject({ code: 'audio_failed' })
    service.dispose()
  })

  it('includes the helper exit signal and last stderr line in premature failures', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    processes[0]!.stderr.write('TCC denied speech recognition\n')
    processes[0]!.emit('close', null, 'SIGABRT')
    await expect(starting).rejects.toMatchObject({
      code: 'audio_failed',
      message: expect.stringContaining('SIGABRT'),
    })
    await expect(starting).rejects.toThrow('TCC denied speech recognition')
    service.dispose()
  })

  it('cancels while the system helper is still launching without sending a late start', async () => {
    const fixture = helperFixture()
    let resolveProcess!: (process: FakeSpeechProcess) => void
    const pendingProcess = new Promise<FakeSpeechProcess>(resolve => { resolveProcess = resolve })
    const service = new VoiceInputService({
      ...fixture,
      env: {},
      spawnProcess: () => pendingProcess,
    })
    const starting = service.start()
    const rejection = expect(starting).rejects.toMatchObject({ code: 'cancelled' })
    await service.cancel()
    const child = new FakeSpeechProcess()
    resolveProcess(child)
    await rejection
    expect(child.commands).toEqual([])
    expect(child.killed).toBe(true)
    expect(service.snapshot()).toEqual({ status: 'idle', locale: 'zh-CN', elapsedMs: 0 })
    service.dispose()
  })

  it('checks and requests macOS voice permissions without starting a recording', async () => {
    const { service, processes } = withRealHelper()
    const checking = service.checkPermissions()
    expect(processes[0]!.commands).toEqual([{ type: 'permissions' }])
    processes[0]!.event({ type: 'permissions', microphone: 'granted', speech: 'denied' })
    await expect(checking).resolves.toEqual({
      supported: true,
      microphone: 'granted',
      speech: 'denied',
      dictation: 'unknown',
      ready: false,
    })

    const requesting = service.requestPermissions()
    expect(processes[1]!.commands).toEqual([{ type: 'requestPermissions' }])
    processes[1]!.event({ type: 'permissions', microphone: 'granted', speech: 'granted' })
    await expect(requesting).resolves.toMatchObject({ ready: true, microphone: 'granted', speech: 'granted' })
    await vi.waitFor(() => expect(processes.every(child => child.killed)).toBe(true))
    service.dispose()
  })

  it('keeps dictation disabled visible after a recognition failure', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    processes[0]!.event({ type: 'recording', locale: 'zh-CN', elapsedMs: 0 })
    await starting
    const stopping = service.stop()
    const rejection = expect(stopping).rejects.toMatchObject({ code: 'dictation_disabled' })
    processes[0]!.event({ type: 'error', code: 'dictation_disabled', message: 'Siri and Dictation are disabled' })
    await rejection
    expect(service.snapshot()).toMatchObject({ code: 'dictation_disabled' })

    const checking = service.checkPermissions()
    processes[1]!.event({ type: 'permissions', microphone: 'granted', speech: 'granted' })
    await expect(checking).resolves.toMatchObject({ dictation: 'disabled', ready: false })
    service.dispose()
  })

  it('maps empty helper results to empty_transcript', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    processes[0]!.event({ type: 'recording', locale: 'zh-CN', elapsedMs: 0 })
    await starting
    const stopping = service.stop()
    const rejection = expect(stopping).rejects.toMatchObject({ code: 'empty_transcript' })
    processes[0]!.event({ type: 'result', text: '   ', durationMs: 10 })
    await rejection
    service.dispose()
  })

  it('sends cancellation and disposal, and rejects pending stop deterministically', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    processes[0]!.event({ type: 'recording', locale: 'zh-CN', elapsedMs: 0 })
    await starting
    const stopping = service.stop()
    const rejection = expect(stopping).rejects.toMatchObject({ code: 'cancelled' })
    await service.cancel()
    await rejection
    expect(processes[0]!.commands).toEqual([{ type: 'start', locale: 'zh-CN' }, { type: 'stop' }, { type: 'cancel' }])
    expect(processes[0]!.killed).toBe(true)
    expect(service.snapshot()).toEqual({ status: 'idle', locale: 'zh-CN', elapsedMs: 0 })
    service.dispose()
  })

  it('cancels while permissions are pending and ignores late recording events', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    const rejection = expect(starting).rejects.toMatchObject({ code: 'cancelled' })
    await service.cancel()
    await rejection
    processes[0]!.event({ type: 'recording', locale: 'zh-CN', elapsedMs: 0 })
    expect(service.snapshot()).toEqual({ status: 'idle', locale: 'zh-CN', elapsedMs: 0 })
    expect(processes[0]!.killed).toBe(true)
    service.dispose()
  })

  it('surfaces a timeout while recording and allows a clean retry', async () => {
    const { service, processes } = withRealHelper()
    const starting = service.start()
    processes[0]!.event({ type: 'recording', locale: 'zh-CN', elapsedMs: 600_000 })
    await starting
    processes[0]!.event({ type: 'error', code: 'timeout', message: 'Recording limit reached.' })
    expect(service.snapshot()).toMatchObject({ status: 'error', code: 'timeout', elapsedMs: 600_000 })
    const retry = service.start('en-US')
    processes[1]!.event({ type: 'recording', locale: 'en-US', elapsedMs: 0 })
    await expect(retry).resolves.toMatchObject({ status: 'recording', locale: 'en-US' })
    service.dispose()
  })

  it('enforces the 10-minute recording constant', () => {
    expect(MAX_RECORDING_MS).toBe(600_000)
  })
})

describe('VoiceInputService fake mode', () => {
  it('returns a deterministic long Chinese transcript and removes temporary audio', async () => {
    const { service, root } = fakeService()
    await service.start()
    expect(existsSync(path.join(root, readdirSync(root)[0]!, 'recording.wav'))).toBe(true)
    await expect(service.stop()).resolves.toEqual({ text: FAKE_SPEECH_TRANSCRIPT, durationMs: 4_321 })
    expect(readdirSync(root)).toEqual([])
    expect(service.snapshot()).toEqual({ status: 'idle', locale: 'zh-CN', elapsedMs: 0 })
    service.dispose()
  })

  it.each(['microphone_denied', 'speech_denied', 'offline_unavailable', 'recognizer_unavailable', 'helper_missing', 'timeout'])('simulates %s without spawning a helper', async code => {
    const { service, root } = fakeService(code)
    await expect(service.start()).rejects.toMatchObject({ code })
    expect(service.snapshot()).toMatchObject({ status: 'error', code })
    expect(readdirSync(root)).toEqual([])
    service.dispose()
  })

  it.each(['empty_transcript', 'audio_failed'])('simulates %s on stop and cleans audio', async code => {
    const { service, root } = fakeService(code)
    await service.start()
    await expect(service.stop()).rejects.toMatchObject({ code })
    expect(readdirSync(root)).toEqual([])
    service.dispose()
  })

  it('keeps fake voice idle after cancelling an active recording', async () => {
    const { service } = fakeService()
    await service.start()
    await service.cancel()
    await new Promise((resolve) => setTimeout(resolve, 300))
    expect(service.snapshot()).toEqual({ status: 'idle', locale: 'zh-CN', elapsedMs: 0 })
    service.dispose()
  })

  it('cleans fake audio on recording cancel, transcription cancel and dispose', async () => {
    const recording = fakeService()
    await recording.service.start()
    await recording.service.cancel()
    expect(readdirSync(recording.root)).toEqual([])

    const transcribing = fakeService()
    await transcribing.service.start()
    const stopping = transcribing.service.stop()
    await transcribing.service.cancel()
    await expect(stopping).rejects.toMatchObject({ code: 'cancelled' })
    expect(readdirSync(transcribing.root)).toEqual([])

    const disposing = fakeService()
    await disposing.service.start()
    disposing.service.dispose()
    expect(readdirSync(disposing.root)).toEqual([])
  })
})

describe('privacy settings', () => {
  it('opens the matching macOS privacy panes', async () => {
    const opener = vi.fn(async () => {})
    await openVoicePrivacySettings('microphone', opener)
    await openVoicePrivacySettings('speech', opener)
    await openVoicePrivacySettings('dictation', opener)
    expect(opener.mock.calls[0]?.[0]).toContain('Privacy_Microphone')
    expect(opener.mock.calls[1]?.[0]).toContain('Privacy_SpeechRecognition')
    expect(opener.mock.calls[2]?.[0]).toContain('Keyboard-Settings.extension')
  })
})
