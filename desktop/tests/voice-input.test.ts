import { describe, expect, it } from 'vitest'
import { insertVoiceTranscript } from '../src/renderer/voice-input'

describe('voice transcript insertion', () => {
  it('appends a long transcript without replacing the existing draft', () => {
    const draft = '请先检查登录模块'
    const transcript = '然后补充回归测试，并说明每一步的验证结果。'.repeat(80)
    expect(insertVoiceTranscript(draft, transcript)).toBe(`${draft}\n${transcript}`)
  })

  it('inserts at the cursor and keeps one separating newline', () => {
    expect(insertVoiceTranscript('开头结尾', '语音内容', 2, 2)).toBe('开头\n语音内容\n结尾')
  })

  it('does not add blank lines around an empty draft', () => {
    expect(insertVoiceTranscript('', '语音内容')).toBe('语音内容')
  })

  it('preserves the draft when the transcript is empty', () => {
    expect(insertVoiceTranscript('保留原文', '   ')).toBe('保留原文')
  })
})
