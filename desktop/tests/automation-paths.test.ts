import { describe, expect, it, vi } from 'vitest'

const state = vi.hoisted(() => ({ userData: '' }))
vi.mock('electron', () => ({
  app: { getPath: (name: string) => name === 'userData' ? state.userData : '/tmp' },
}))

import { automationRoot, automationRuntimePath, automationSocketPath, automationWrapperPath } from '../src/main/automation-paths'

describe('automation paths', () => {
  it('uses the documented command name and keeps long user-data socket paths short', () => {
    state.userData = '/Users/example/Library/Application Support/astra-desktop'.padEnd(180, 'x')
    expect(automationWrapperPath()).toBe(`${state.userData}/bin/astra-desktop-automate`)
    expect(automationSocketPath().length).toBeLessThan(104)
    expect(automationSocketPath()).not.toContain(state.userData)
    expect(automationRuntimePath()).toBe(`${automationRoot()}/runtime.json`)
  })

  it('isolates sockets by user-data directory', () => {
    state.userData = '/tmp/astra-one'
    const first = automationSocketPath()
    state.userData = '/tmp/astra-two'
    expect(automationSocketPath()).not.toBe(first)
  })
})
