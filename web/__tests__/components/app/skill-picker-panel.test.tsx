import { StrictMode, useState } from "react";
import { act, render, renderHook, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useSkillCatalog } from "@/hooks/use-skill-catalog";
import { ComposerPlusMenu } from "@/components/app/composer-plus-menu";

function openMenu() {
  function Menu() {
    const [skills, setSkills] = useState<string[]>([]);
    return (
      <ComposerPlusMenu
        webSearch={false}
        webAccess={{ available: false, description: "Unavailable" }}
        onWebSearchChange={vi.fn()}
        activeSkills={skills}
        onActiveSkillsChange={setSkills}
      />
    );
  }
  render(<StrictMode><Menu /></StrictMode>);
  const user = userEvent.setup();
  return (name: string | RegExp) => user.click(screen.getByRole("button", { name }));
}

const charts = { skill_id: "1", skill_name: "charts", version: "1" };

afterEach(() => {
  vi.unstubAllGlobals();
});

it("keeps skill toggles and selected chips in sync through the add menu", async () => {
  const skills = [charts, { skill_id: "2", skill_name: "reports", version: "1" }];
  vi.stubGlobal("fetch", vi.fn().mockResolvedValueOnce(Response.json({ skills, next_cursor: null })));
  const click = openMenu();
  await click("Open add menu");
  await click("Skills");
  expect(screen.getByRole("textbox", { name: "Search loaded skills" })).toBeVisible();
  const chartsButton = await screen.findByRole("button", { name: /charts/, pressed: false });
  await click(/charts/);
  await click(/reports/);
  expect(chartsButton).toHaveAttribute("aria-pressed", "true");
  await click("Remove charts");
  expect(chartsButton).toHaveAttribute("aria-pressed", "false");
  expect(screen.getByRole("button", { name: /reports/, pressed: true })).toBeVisible();
});

it.each(["retry", "reopen"])("waits for the user to %s after an initial failure", async (action) => {
  const initial = Promise.withResolvers<Response>();
  const request = vi.fn().mockReturnValueOnce(initial.promise)
    .mockResolvedValueOnce(Response.json({ skills: [charts], next_cursor: null }));
  vi.stubGlobal("fetch", request);
  const click = openMenu();
  await click("Open add menu");
  await click("Skills");
  expect(screen.getByText("Loading skills...")).toBeInTheDocument();

  await act(async () => initial.resolve(Response.json({ error: "Catalog unavailable" }, { status: 503 })));
  expect(request).toHaveBeenCalledTimes(1);
  expect(screen.getByText("Catalog unavailable")).toBeInTheDocument();

  expect(screen.queryByText("No skills are available.")).toBeNull();
  if (action === "retry") {
    await click("Retry");
  } else {
    await click("Back to add menu");
    await click("Skills");
  }
  expect(await screen.findByRole("button", { name: /charts/ })).toBeInTheDocument();
  expect(request).toHaveBeenCalledTimes(2);
  expect(screen.queryByText("Catalog unavailable")).toBeNull();
});

it("keeps the loaded skills and retries a failed next page with the same cursor", async () => {
  const request = vi.fn()
    .mockResolvedValueOnce(Response.json({ skills: [charts], next_cursor: charts }))
    .mockResolvedValueOnce(Response.json({ error: "Next page unavailable" }, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ skills: [{ skill_name: "reports" }], next_cursor: null }));
  vi.stubGlobal("fetch", request);
  const click = openMenu();
  await click("Open add menu");
  await click("Skills");
  await click("Load more skills");
  expect(screen.getByText("Next page unavailable")).toBeInTheDocument();
  expect(screen.getByRole("button", { name: /charts/ })).toBeInTheDocument();
  expect(request).toHaveBeenCalledTimes(2);

  await click("Load more skills");
  expect(screen.getByRole("button", { name: /reports/ })).toBeInTheDocument();
  expect(screen.queryByText("Next page unavailable")).toBeNull();
  expect(request).toHaveBeenCalledTimes(3);
  expect(request.mock.calls[1][0]).toContain("after_skill_name=charts");
  expect(request.mock.calls[2][0]).toEqual(request.mock.calls[1][0]);
});

it("rejects a cursor cycle across manual pages and retries from the last good page", async () => {
  const reports = { skill_id: "2", skill_name: "reports", version: "1" };
  const graphs = { skill_id: "3", skill_name: "graphs", version: "1" };
  const request = vi.fn()
    .mockResolvedValueOnce(Response.json({ skills: [charts], next_cursor: charts }))
    .mockResolvedValueOnce(Response.json({ skills: [reports], next_cursor: reports }))
    .mockResolvedValueOnce(Response.json({ skills: [graphs], next_cursor: charts }))
    .mockResolvedValueOnce(Response.json({ skills: [graphs], next_cursor: null }));
  vi.stubGlobal("fetch", request);
  const click = openMenu();
  await click("Open add menu");
  await click("Skills");
  await click("Load more skills");
  await click("Load more skills");
  expect(screen.getByRole("alert")).toHaveTextContent(/repeated page/i);
  expect(screen.getByRole("button", { name: /reports/ })).toBeVisible();
  expect(screen.queryByRole("button", { name: /graphs/ })).toBeNull();
  expect(request).toHaveBeenCalledTimes(3);

  await click("Load more skills");
  expect(request.mock.calls[3][0]).toEqual(request.mock.calls[2][0]);
  expect(screen.getByRole("button", { name: /graphs/ })).toBeVisible();
  expect(screen.queryByRole("alert")).toBeNull();
  expect(screen.queryByRole("button", { name: "Load more skills" })).toBeNull();
});

it("bounds automatic pagination even when every page returns another version of one skill", async () => {
  const page = (version: string) => {
    const item = { ...charts, version };
    return Response.json({ skills: [item], next_cursor: item });
  };
  const request = vi.fn().mockResolvedValueOnce(page("1")).mockResolvedValueOnce(page("2"));
  vi.stubGlobal("fetch", request);
  const { result } = renderHook(() => useSkillCatalog({ pageSize: 1, maxItems: 2 }));
  await act(() => result.current.loadAll());
  expect(request).toHaveBeenCalledTimes(2);
  expect(result.current.items).toMatchObject([{ name: "charts", version: "2" }]);
  expect(result.current.loadedAll).toBe(true);
});

it("stops a repeated continuation and allows an explicit retry", async () => {
  const page = { skills: [charts], next_cursor: charts };
  const request = vi.fn()
    .mockResolvedValueOnce(Response.json(page))
    .mockResolvedValueOnce(Response.json(page))
    .mockResolvedValueOnce(Response.json({ ...page, next_cursor: null }));
  vi.stubGlobal("fetch", request);
  const { result } = renderHook(() => useSkillCatalog());
  await act(() => result.current.loadAll());
  expect(request).toHaveBeenCalledTimes(2);
  expect(result.current.error).toMatch(/repeated page/i);
  await act(() => result.current.loadAll());
  expect(result.current.error).toBeNull();
  expect(result.current.items).toMatchObject([{ name: "charts" }]);
});
