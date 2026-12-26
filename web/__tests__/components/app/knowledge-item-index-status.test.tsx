import { render, screen } from '@testing-library/react';
import { KnowledgeItem } from '@/components/app/knowledge-item';
import type { KnowledgeFile } from '@/lib/api/types';

const file: KnowledgeFile = {
  id: 'file-1',
  filename: 'report.txt',
  mimeType: 'text/plain',
  sizeBytes: 1024,
  sourceType: 'upload',
  indexStatus: 'indexed',
  indexedAt: '2026-12-20T00:00:00Z',
  createdAt: '2026-12-20T00:00:00Z',
};

describe('KnowledgeItem indexing status', () => {
  it('exposes the successful indexing indicator and clears it when the row is refreshed', () => {
    const { rerender } = render(<KnowledgeItem file={file} />);
    expect(screen.getByText('report.txt')).toBeVisible();
    expect(screen.getByText('1.0 KB')).toBeVisible();
    expect(screen.getByRole('img', { name: 'Indexed' })).toBeVisible();
    rerender(<KnowledgeItem file={{ ...file, indexStatus: 'pending', indexedAt: null }} />);
    expect(screen.queryByRole('img', { name: 'Indexed' })).not.toBeInTheDocument();
  });

  it('clears the indicator when a refresh omits the status but retains the old timestamp', () => {
    const { rerender } = render(<KnowledgeItem file={file} />);
    expect(screen.getByRole('img', { name: 'Indexed' })).toBeVisible();

    // Simulate a partial response without weakening the KnowledgeFile contract.
    const partial = { ...file };
    Reflect.deleteProperty(partial, 'indexStatus');
    rerender(<KnowledgeItem file={partial} />);
    expect(screen.queryByRole('img', { name: 'Indexed' })).not.toBeInTheDocument();
    expect(screen.getByText('report.txt')).toBeVisible();
  });

  it.each(['extracting', 'chunking', 'embedding'] as const)(
    'does not announce an old indexing result while %s',
    (indexStatus) => {
      render(<KnowledgeItem file={{ ...file, indexStatus }} />);
      expect(screen.queryByRole('img', { name: 'Indexed' })).not.toBeInTheDocument();
    },
  );

  it('does not report an unindexed file as successfully indexed', () => {
    const { rerender } = render(
      <KnowledgeItem file={{ ...file, indexStatus: 'pending', indexedAt: null }} />,
    );
    expect(screen.queryByRole('img', { name: 'Indexed' })).not.toBeInTheDocument();
    expect(screen.getByText('report.txt')).toBeVisible();
    expect(screen.getByText('1.0 KB')).toBeVisible();
    rerender(<KnowledgeItem file={{ ...file, indexStatus: 'failed', indexedAt: null }} />);
    expect(screen.queryByRole('img', { name: 'Indexed' })).not.toBeInTheDocument();
  });
});
