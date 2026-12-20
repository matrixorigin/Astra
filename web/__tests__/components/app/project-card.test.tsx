import { act, fireEvent, render, screen } from "@testing-library/react";
import { ProjectCard } from "@/components/app/project-card";
import type { ProjectSummary } from "@/lib/api/types";

const project: ProjectSummary = {
  id: "p1",
  name: "Release",
  description: null,
  updatedAt: "2026-01-02T00:00:00Z",
  visibility: "private",
  starred: false,
};

afterEach(() => {
  vi.unstubAllGlobals();
});

it("keeps a project star consistent when repeated clicks encounter a failed write", async () => {
  const first = Promise.withResolvers<Response>();
  const second = Promise.withResolvers<Response>();
  const fetch = vi.fn().mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
  vi.stubGlobal("fetch", fetch);
  render(<ProjectCard project={project} />);

  const star = screen.getByRole("button", { name: "Star project" });
  fireEvent.click(star);
  fireEvent.click(star);
  await act(async () => first.resolve(Response.json({ error: "failed" }, { status: 503 })));
  await act(async () => second.resolve(Response.json({ error: "failed" }, { status: 503 })));

  expect(star).toHaveAccessibleName("Star project");
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch).toHaveBeenCalledWith("/api/projects/p1/star", expect.objectContaining({ method: "POST" }));
  expect(screen.getByRole("alert")).toHaveTextContent(/try again/i);
  expect(star).toBeEnabled();

  fetch.mockReset().mockResolvedValueOnce(Response.json({ starred: true }));
  await act(async () => { fireEvent.click(star); });
  expect(star).toHaveAccessibleName("Unstar project");
  expect(screen.queryByRole("alert")).not.toBeInTheDocument();
});

it("blocks just the pending star control and allows a later change", async () => {
  const pending = Promise.withResolvers<Response>();
  const fetch = vi.fn().mockReturnValueOnce(pending.promise);
  vi.stubGlobal("fetch", fetch);
  render(<ProjectCard project={{ ...project, starred: true }} />);

  const star = screen.getByRole("button", { name: "Unstar project" });
  fireEvent.click(star);
  expect(star).toBeDisabled();
  expect(fetch).toHaveBeenCalledWith("/api/projects/p1/star", expect.objectContaining({ method: "DELETE" }));
  const link = screen.getByRole("link", { name: /Release/ });
  expect(link).toHaveAttribute("href", "/projects/p1");
  expect(link).not.toContainElement(star);

  await act(async () => pending.resolve(Response.json({ starred: false })));
  expect(star).toBeEnabled();
  expect(star).toHaveAccessibleName("Star project");
  fetch.mockResolvedValueOnce(Response.json({ starred: true }));
  await act(async () => { fireEvent.click(star); });
  expect(star).toHaveAccessibleName("Unstar project");
  expect(fetch).toHaveBeenCalledTimes(2);
});
