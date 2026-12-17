import { normalizeSkillMentionNames, splitSkillMentions } from '@/lib/composer/skill-mentions';

describe('skill mention rendering helpers', () => {
  it('normalizes selected skills without retaining slash prefixes', () => {
    expect(normalizeSkillMentionNames(['/skill-creator', ' canvas-design ', 'skill-creator'])).toEqual([
      'skill-creator',
      'canvas-design',
    ]);
  });

  it('splits only the selected skill mentions in user text', () => {
    expect(splitSkillMentions('/skill-creator ask /canvas-design next', [
      'skill-creator',
      'canvas-design',
    ])).toEqual([
      { kind: 'skill', text: '/skill-creator', skillName: 'skill-creator' },
      { kind: 'text', text: ' ask ' },
      { kind: 'skill', text: '/canvas-design', skillName: 'canvas-design' },
      { kind: 'text', text: ' next' },
    ]);
  });

  it('does not style partial skill-name prefixes', () => {
    expect(splitSkillMentions('/skill-creator-extra', ['skill-creator'])).toEqual([
      { kind: 'text', text: '/skill-creator-extra' },
    ]);
  });
});

it('preserves mention positions after a character whose lowercase expands', () => {
  expect(splitSkillMentions('İstanbul: /CANVAS-design then /canvas-design!', ['canvas-design'])).toEqual([
    { kind: 'text', text: 'İstanbul: ' },
    { kind: 'skill', text: '/CANVAS-design', skillName: 'canvas-design' },
    { kind: 'text', text: ' then ' },
    { kind: 'skill', text: '/canvas-design', skillName: 'canvas-design' },
    { kind: 'text', text: '!' },
  ]);
});

it.each([
  ['İstanbul', 'i\u0307stanbul'],
  ['i\u0307stanbul', 'İstanbul'],
  ['İİ', 'i\u0307i\u0307'],
])('keeps original spans when %s is written as %s', (name, spelling) => {
  const prefix = `/${spelling}-extra İ: `;
  expect(splitSkillMentions(`${prefix}/${spelling}! /NEXT`, [name, 'next'])).toEqual([
    { kind: 'text', text: prefix },
    { kind: 'skill', text: `/${spelling}`, skillName: name },
    { kind: 'text', text: '! ' },
    { kind: 'skill', text: '/NEXT', skillName: 'next' },
  ]);
});

it('rejects partial folds and preserves context-sensitive lowercase', () => {
  expect(splitSkillMentions('/İ /δοΣ!', ['i', 'δοΣ'])).toEqual([
    { kind: 'text', text: '/İ ' },
    { kind: 'skill', text: '/δοΣ', skillName: 'δοΣ' },
    { kind: 'text', text: '!' },
  ]);
});

it('keeps lowercase context local to the selected name', () => {
  expect(splitSkillMentions('/δοΣα', ['δοΣ'])).toEqual([
    { kind: 'skill', text: '/δοΣ', skillName: 'δοΣ' },
    { kind: 'text', text: 'α' },
  ]);
});

it.each([
  ['i\u0307stanbul', 'İstanbul版'],
  ['İstanbul版', 'i\u0307stanbul'],
])('prefers the longer folded name with %s before %s', (first, second) => {
  expect(splitSkillMentions('/İstanbul版!', [first, second])).toEqual([
    { kind: 'skill', text: '/İstanbul版', skillName: 'İstanbul版' },
    { kind: 'text', text: '!' },
  ]);
});

it.each([
  ['İstanbul', 'i\u0307stanbul'],
  ['i\u0307stanbul', 'İstanbul'],
])('keeps legacy raw-length priority for identical folded names: %s, %s', (first, second) => {
  expect(splitSkillMentions('/İstanbul!', [first, second])).toEqual([
    { kind: 'skill', text: '/İstanbul', skillName: 'i\u0307stanbul' },
    { kind: 'text', text: '!' },
  ]);
});
