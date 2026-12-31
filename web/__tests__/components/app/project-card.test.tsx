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

it("describes each star control with its own project name across updates", () => {
  const cards = (name: string, starred: boolean) => (
    <>
      <ProjectCard project={project} />
      <ProjectCard project={{ ...project, id: "p2", name, starred }} />
    </>
  );
  const { rerender } = render(cards("Planning", false));
  const [first, second] = screen.getAllByRole("button", { name: "Star project" });
  expect(first).toHaveAccessibleDescription("Release");
  expect(second).toHaveAccessibleDescription("Planning");

  rerender(cards("Launch plan", true));
  expect(screen.getByRole("button", { name: "Star project" })).toHaveAccessibleDescription("Release");
  expect(screen.getByRole("button", { name: "Unstar project" })).toHaveAccessibleDescription("Launch plan");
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
  expect(star).toHaveAccessibleDescription(project.name);
  expect(fetch).toHaveBeenCalledTimes(1);
  expect(fetch).toHaveBeenCalledWith("/api/projects/p1/star", expect.objectContaining({ method: "POST" }));
  expect(screen.getByRole("alert")).toHaveTextContent(/try again/i);
  expect(star).toBeEnabled();

  fetch.mockReset().mockResolvedValueOnce(Response.json({ starred: true, updatedAt: "2026-01-04T00:00:00Z" }));
  await act(async () => { fireEvent.click(star); });
  expect(star).toHaveAccessibleName("Unstar project");
  expect(star).toHaveAccessibleDescription(project.name);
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

  await act(async () => pending.resolve(Response.json({ starred: false, updatedAt: "2026-01-03T00:00:00Z" })));
  expect(star).toBeEnabled();
  expect(star).toHaveAccessibleName("Star project");
  fetch.mockResolvedValueOnce(Response.json({ starred: true, updatedAt: "2026-01-04T00:00:00Z" }));
  await act(async () => { fireEvent.click(star); });
  expect(star).toHaveAccessibleName("Unstar project");
  expect(fetch).toHaveBeenCalledTimes(2);
});

it("keeps a pending star locked and respects newer rows on success and failure", async () => {
  const first = Promise.withResolvers<Response>();
  const second = Promise.withResolvers<Response>();
  vi.stubGlobal("fetch", vi.fn().mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise));
  const { rerender } = render(<ProjectCard project={project} />);
  const star = screen.getByRole("button", { name: "Star project" });
  fireEvent.click(star);
  const newer = { ...project, updatedAt: "2026-01-05T00:00:00Z" };
  rerender(<ProjectCard project={newer} />);
  expect(star).toBeDisabled();
  await act(async () => first.resolve(Response.json({ starred: true, updatedAt: "2026-01-04T00:00:00Z" })));
  expect(star).toHaveAccessibleName("Star project");
  fireEvent.click(star);
  rerender(<ProjectCard project={{ ...newer, starred: true, updatedAt: "2026-01-06T00:00:00Z" }} />);
  await act(async () => second.reject(new Error("offline")));
  expect(star).toHaveAccessibleName("Unstar project");
  expect(star).toBeEnabled();
});

it("preserves the acknowledged star across stale list refreshes until a newer row arrives", async () => {
  const fetch = vi.fn().mockResolvedValueOnce(
    Response.json({ starred: true, updatedAt: "2026-01-04T00:00:00Z" }),
  );
  vi.stubGlobal("fetch", fetch);
  const { rerender } = render(<ProjectCard project={project} />);
  const star = screen.getByRole("button", { name: "Star project" });

  await act(async () => { fireEvent.click(star); });
  expect(star).toHaveAccessibleName("Unstar project");
  expect(star).toBeEnabled();

  // A delayed list refresh may still contain a row older than the write acknowledgement.
  rerender(<ProjectCard project={{ ...project, updatedAt: "2026-01-03T00:00:00Z" }} />);
  expect(star).toHaveAccessibleName("Unstar project");

  // A truly newer row is authoritative, even when its value differs from the acknowledgement.
  rerender(<ProjectCard project={{ ...project, updatedAt: "2026-01-05T00:00:00Z" }} />);
  expect(star).toHaveAccessibleName("Star project");

  // Prop refreshes are observations only; no additional star writes should occur.
  expect(fetch).toHaveBeenCalledTimes(1);
});
