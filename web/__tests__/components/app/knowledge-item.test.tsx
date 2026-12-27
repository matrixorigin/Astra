import { render, screen } from '@testing-library/react';
import { KnowledgeItem } from '@/components/app/knowledge-item';
import type { KnowledgeFile } from '@/lib/api/types';

function file(sizeBytes: number, filename = 'report.txt'): KnowledgeFile {
  return {
    id: 'file-1',
    filename,
    mimeType: 'text/plain',
    sizeBytes,
    sourceType: 'upload',
    indexStatus: 'indexed',
    indexedAt: '2026-07-01T00:00:00Z',
    createdAt: '2026-07-01T00:00:00Z',
  };
}

describe('KnowledgeItem file size display', () => {
  it.each([
    [0, '0 B'],
    [1, '1 B'],
    [1000, '1000 B'],
    [1023, '1023 B'],
    [1024, '1.0 KB'],
    [1536, '1.5 KB'],
    [1_000_000, '976.6 KB'],
    [1_048_576, '1.0 MB'],
    [1_572_864, '1.5 MB'],
  ] as const)('renders %d bytes with the existing binary size units', (bytes, expected) => {
    render(<KnowledgeItem file={file(bytes)} />);
    expect(screen.getByText('report.txt')).toBeVisible();
    expect(screen.getByText(expected, { exact: true })).toBeVisible();
  });

  it('updates the filename and size when the same file row is refreshed', () => {
    const { rerender } = render(<KnowledgeItem file={file(1024, 'draft.txt')} />);
    expect(screen.getByText('draft.txt')).toBeVisible();
    expect(screen.getByText('1.0 KB')).toBeVisible();

    rerender(<KnowledgeItem file={file(1_572_864, 'report-final.txt')} />);
    expect(screen.getByText('report-final.txt')).toBeVisible();
    expect(screen.getByText('1.5 MB')).toBeVisible();
    expect(screen.queryByText('draft.txt')).not.toBeInTheDocument();
    expect(screen.queryByText('1.0 KB')).not.toBeInTheDocument();
  });
});

it('only announces the current indexing status when a file is refreshed', () => {
  const indexed = file(1024);
  const { rerender } = render(<KnowledgeItem file={indexed} />);
  expect(screen.getByRole('img', { name: 'Indexed' })).toBeVisible();
  for (const indexStatus of ['pending', 'extracting', 'chunking', 'embedding', 'failed'] as const) {
    rerender(<KnowledgeItem file={{ ...indexed, indexStatus }} />);
    expect(screen.queryByRole('img', { name: 'Indexed' })).toBeNull();
  }
});
