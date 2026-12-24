import { render } from '@testing-library/react';
import { Avatar } from '@/components/ui/avatar';

describe('Avatar initials', () => {
  it.each([
    ['𠮷野 太郎', '𠮷太'],
    ['Jose\u0301 E\u0301lodie', 'JE\u0301'],
    ['👩🏽‍💻 Chen', '👩🏽‍💻C'],
    ['Astra User', 'AU'],
    ['  王 小明  ', '王小'],
    ['  ', 'A'],
  ])('renders complete initials for %s', (name, expected) => {
    const { container } = render(<Avatar name={name} />);
    expect(container.textContent?.normalize('NFC')).toBe(expected.normalize('NFC'));
  });
});
