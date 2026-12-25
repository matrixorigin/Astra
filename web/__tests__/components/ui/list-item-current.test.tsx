import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { ListItem } from '@/components/ui/list-item';

describe('ListItem current item semantics', () => {
  it('identifies the currently associated project and updates it when the association changes', () => {
    const view = (currentProjectId: string) => (
      <>
        <ListItem title="Alpha" active={currentProjectId === 'alpha'} aria-current={currentProjectId === 'alpha' || undefined} />
        <ListItem title="Beta" active={currentProjectId === 'beta'} aria-current={currentProjectId === 'beta' || undefined} />
      </>
    );
    const { rerender } = render(view('alpha'));

    expect(screen.getByRole('button', { name: 'Alpha' })).toHaveClass('bg-accent-soft');
    expect(screen.getByRole('button', { name: 'Beta' })).not.toHaveAttribute('aria-current');
    expect(screen.getByRole('button', { name: 'Alpha', current: true })).toBeInTheDocument();

    rerender(view('beta'));
    expect(screen.getByRole('button', { name: 'Alpha' })).not.toHaveAttribute('aria-current');
    expect(screen.getByRole('button', { name: 'Beta', current: true })).toBeInTheDocument();
  });

  it('keeps unrelated active styling separate from current status and preserves keyboard interaction', async () => {
    const user = userEvent.setup();
    const onClick = vi.fn();
    render(
      <>
        <ListItem title="Visually highlighted" active onClick={onClick} />
        <ListItem title="Ordinary" />
      </>,
    );
    const highlighted = screen.getByRole('button', { name: 'Visually highlighted' });
    const ordinary = screen.getByRole('button', { name: 'Ordinary' });
    expect(highlighted).toHaveClass('bg-accent-soft');
    expect(highlighted).not.toHaveAttribute('aria-current');
    expect(ordinary).not.toHaveAttribute('aria-current');
    await user.tab();
    expect(highlighted).toHaveFocus();
    await user.keyboard('{Enter}');
    expect(onClick).toHaveBeenCalledTimes(1);
    await user.tab();
    expect(ordinary).toHaveFocus();
  });

  it('preserves the link target and explicit current item semantics for link variants', () => {
    render(
      <>
        <ListItem title="Current" href="/projects/current" active aria-current />
        <ListItem title="Other" href="/projects/other" active />
      </>,
    );
    expect(screen.getByRole('link', { name: 'Other' })).not.toHaveAttribute('aria-current');
    expect(screen.getByRole('link', { name: 'Current', current: true })).toHaveAttribute('href', '/projects/current');
  });
});
