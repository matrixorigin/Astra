import { describe, expect, it } from 'vitest'
import { diffLineKind } from '../src/renderer/code-block-utils'

describe('diffLineKind', () => {
  it('distinguishes edits from patch metadata and hunk markers', () => {
    expect(diffLineKind('+added')).toBe('addition')
    expect(diffLineKind('-removed')).toBe('deletion')
    expect(diffLineKind('+++ b/src/app.ts')).toBe('meta')
    expect(diffLineKind('--- a/src/app.ts')).toBe('meta')
    expect(diffLineKind('@@ -1,2 +1,2 @@')).toBe('hunk')
    expect(diffLineKind('diff --git a/a b/a')).toBe('meta')
    expect(diffLineKind(' unchanged')).toBe('context')
  })
})
