import { act, fireEvent, render, screen } from '@testing-library/react';
import NewProjectPage from '@/app/(workspace)/projects/new/page';
import { CreateProjectForm } from '@/components/app/create-project-form';
import { createProject } from '@/lib/api/projects';

const router = vi.hoisted(() => ({ back: vi.fn(), replace: vi.fn() }));
vi.mock('next/navigation', () => ({ useRouter: () => router }));
vi.mock('@/lib/api/projects', () => ({ createProject: vi.fn() }));

const created = {
  project: {
    id: 'p1', name: 'Notes', description: null, updatedAt: '2026-01-01T00:00:00Z',
    starred: false, visibility: 'private' as const,
  },
};

function submit() {
  const view = render(<CreateProjectForm />);
  fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Notes' } });
  fireEvent.click(screen.getByRole('button', { name: 'Create project' }));
  return view;
}

beforeEach(() => {
  vi.resetAllMocks();
  vi.spyOn(window.history, 'length', 'get').mockReturnValue(2);
});

afterEach(() => vi.restoreAllMocks());

it('leaves a directly opened New project page when there is no previous entry', () => {
  vi.spyOn(window.history, 'length', 'get').mockReturnValue(1);
  render(<NewProjectPage />);
  fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
  expect(router.replace).toHaveBeenCalledWith('/projects');
  expect(router.back).not.toHaveBeenCalled();
  expect(createProject).not.toHaveBeenCalled();
});

it.each(['cancel', 'unmount'])('does not redirect after leaving via %s', async (action) => {
  const pending = Promise.withResolvers<typeof created>();
  vi.mocked(createProject).mockReturnValueOnce(pending.promise);
  const view = submit();
  if (action === 'cancel') {
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(router.back).toHaveBeenCalledOnce();
  } else {
    view.unmount();
  }
  await act(async () => { pending.resolve(created); });
  expect(createProject).toHaveBeenCalledOnce();
  expect(router.replace).not.toHaveBeenCalled();
  if (action === 'cancel') {
    expect(screen.getByRole('link', { name: /Open Notes/ })).toHaveAttribute('href', '/projects/p1');
    expect(screen.getByLabelText('Name')).toBeEnabled();
    expect(screen.getByLabelText('Name')).not.toHaveAttribute('readonly');
    expect(screen.getByLabelText('Name')).toHaveValue('');
    expect(screen.queryByText('Creating...')).not.toBeInTheDocument();
  }
});

it('ignores a late rejection after cancel and allows a manual retry if still mounted', async () => {
  const pending = Promise.withResolvers<typeof created>();
  vi.mocked(createProject).mockReturnValueOnce(pending.promise).mockResolvedValueOnce(created);
  submit();
  fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
  await act(async () => { pending.reject(new Error('Stale error')); });

  expect(screen.queryByText('Stale error')).not.toBeInTheDocument();
  expect(screen.getByLabelText('Name')).toHaveValue('Notes');
  expect(createProject).toHaveBeenCalledOnce();
  expect(router.replace).not.toHaveBeenCalled();
  const retry = screen.getByRole('button', { name: 'Create project' });
  expect(retry).toBeEnabled();
  await act(async () => { fireEvent.click(retry); });
  expect(screen.getByRole('button', { name: 'Create project' })).toBeDisabled();
  expect(screen.getByRole('link', { name: /Open Notes/ })).toHaveAttribute('href', '/projects/p1');
  fireEvent.click(retry);
  expect(createProject).toHaveBeenCalledTimes(2);
  expect(router.replace).toHaveBeenCalledOnce();
  expect(router.replace).toHaveBeenCalledWith('/projects/p1');
});

it('announces a creation failure, keeps the draft, and clears the alert after a successful retry', async () => {
  vi.mocked(createProject).mockRejectedValueOnce(new Error('Try again')).mockResolvedValueOnce(created);
  submit();
  expect(await screen.findByRole('alert')).toHaveTextContent('Try again');
  expect(screen.getByLabelText('Name')).toHaveValue('Notes');
  await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Create project' })); });
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  expect(createProject).toHaveBeenCalledTimes(2);
  expect(router.replace).toHaveBeenCalledOnce();
  expect(router.replace).toHaveBeenCalledWith('/projects/p1');
});

it('keeps a multiline description draft after a failed submission and trims only the submitted value', async () => {
  const pending = Promise.withResolvers<typeof created>();
  const create = vi.mocked(createProject);
  create.mockReturnValueOnce(pending.promise).mockResolvedValueOnce(created);

  render(<CreateProjectForm />);
  const name = screen.getByLabelText('Name');
  const description = screen.getByLabelText('Description');
  const rawName = '  Notes  ';
  const rawDescription = '  季度计划\n  Milestones 📅  ';
  fireEvent.change(name, { target: { value: rawName } });
  fireEvent.change(description, { target: { value: rawDescription } });
  fireEvent.click(screen.getByRole('button', { name: 'Create project' }));

  expect(create).toHaveBeenCalledOnce();
  expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
    name: 'Notes',
    description: '季度计划\n  Milestones 📅',
  }));
  expect(description).toHaveAttribute('readonly');
  expect(description).toHaveValue(rawDescription);
  await act(async () => { pending.reject(new Error('Try again')); });

  expect(screen.getByText('Try again')).toBeVisible();
  expect(name).toHaveValue(rawName);
  expect(description).toHaveValue(rawDescription);
  expect(description).not.toHaveAttribute('readonly');
  expect(router.replace).not.toHaveBeenCalled();

  await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Create project' })); });
  expect(create).toHaveBeenCalledTimes(2);
  expect(create).toHaveBeenLastCalledWith(expect.objectContaining({
    name: 'Notes',
    description: '季度计划\n  Milestones 📅',
  }));
  expect(description).toHaveValue('');
  expect(screen.queryByText('Try again')).not.toBeInTheDocument();
  expect(router.replace).toHaveBeenCalledOnce();
});
