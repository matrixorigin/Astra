import { act, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { ComposerPlusMenu } from "@/components/app/composer-plus-menu";

function openMenu() {
  render(
    <ComposerPlusMenu
      webSearch={false}
      webAccess={{ available: false, description: "Unavailable" }}
      onWebSearchChange={vi.fn()}
      activeSkills={[]}
      onActiveSkillsChange={vi.fn()}
    />,
  );
  const user = userEvent.setup();
  return (name: string | RegExp) => user.click(screen.getByRole("button", { name }));
}

const charts = { skill_id: "1", skill_name: "charts", version: "1" };

afterEach(() => {
  vi.unstubAllGlobals();
});

it("keeps an initial catalog failure visible until the user reopens Skills", async () => {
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

  await click("Back to add menu");
  await click("Skills");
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
