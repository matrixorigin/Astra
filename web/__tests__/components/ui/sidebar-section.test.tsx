import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { SidebarSection } from '@/components/ui/sidebar-section';

describe('SidebarSection', () => {
  it('exposes the expanded state of recent conversations and updates it with keyboard toggles', async () => {
    const user = userEvent.setup();
    render(<SidebarSection label="Recents"><p>Recent conversation</p></SidebarSection>);
    const toggle = screen.getByRole('button', { name: 'Recents' });
    expect(screen.getByText('Recent conversation')).toBeVisible();
    expect(toggle).toHaveAttribute('aria-expanded', 'true');

    await user.tab();
    expect(toggle).toHaveFocus();
    await user.keyboard('{Enter}');
    expect(screen.queryByText('Recent conversation')).not.toBeInTheDocument();
    expect(toggle).toHaveAttribute('aria-expanded', 'false');
    expect(toggle).toHaveFocus();

    await user.keyboard(' ');
    expect(screen.getByText('Recent conversation')).toBeVisible();
    expect(toggle).toHaveAttribute('aria-expanded', 'true');
  });

  it('reports a default-collapsed section as collapsed until the user expands it', async () => {
    const user = userEvent.setup();
    render(<SidebarSection label="Archived chats" defaultCollapsed><p>Older conversation</p></SidebarSection>);
    const toggle = screen.getByRole('button', { name: 'Archived chats' });
    expect(screen.queryByText('Older conversation')).not.toBeInTheDocument();
    expect(toggle).toHaveAttribute('aria-expanded', 'false');

    await user.tab();
    expect(toggle).toHaveFocus();
    await user.keyboard('{Enter}');
    expect(screen.getByText('Older conversation')).toBeVisible();
    expect(toggle).toHaveAttribute('aria-expanded', 'true');
  });
});
