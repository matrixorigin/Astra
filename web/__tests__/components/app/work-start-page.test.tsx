vi.mock("@/app/(workspace)/works/actions", () => ({
  startWorkAction: vi.fn(),
}));

const push = vi.fn();
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push }),
}));

import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Activity, StrictMode } from "react";
import { startWorkAction } from "@/app/(workspace)/works/actions";
import { WorkStartPage } from "@/components/app/work-start-page";
import { ToastProvider } from "@/components/ui/toast";

const startWork = vi.mocked(startWorkAction);

beforeEach(() => {
  vi.clearAllMocks();
  Object.defineProperty(globalThis.crypto, "randomUUID", {
    configurable: true,
    value: vi.fn()
      .mockReturnValueOnce("00000000-0000-4000-8000-000000000021")
      .mockReturnValue("00000000-0000-4000-8000-000000000022"),
  });
});

test("starts Work from a user goal and navigates by canonical work_id", async () => {
  startWork.mockResolvedValue({ ok: true, workId: "work-1", branchId: "branch-1" });
  render(<WorkStartPage />);

  fireEvent.change(screen.getByRole("textbox", { name: "Work goal" }), {
    target: { value: "  Ship a reliable change  " },
  });
  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));

  await waitFor(() => expect(startWork).toHaveBeenCalledTimes(1));
  expect(startWork).toHaveBeenCalledWith({
    goal: "Ship a reliable change",
    requestId: "web-start-work:00000000-0000-4000-8000-000000000021",
  });
  expect(push).toHaveBeenCalledWith("/works/work-1");
});

test.each([
  ["Ctrl", { ctrlKey: true }, { isComposing: true, keyCode: 13 }],
  ["Meta", { metaKey: true }, { isComposing: false, keyCode: 229 }],
] as const)("starts Work with %s+Enter only after IME confirmation", async (_, modifier, ime) => {
  startWork.mockResolvedValue({ ok: true, workId: "work-1", branchId: "branch-1" });
  render(<WorkStartPage />);
  const field = screen.getByRole("textbox", { name: "Work goal" });
  fireEvent.change(field, { target: { value: "更新" } });

  const accepted = fireEvent.keyDown(field, { key: "Enter", ...modifier, ...ime });
  expect(startWork).not.toHaveBeenCalled();
  expect(accepted).toBe(true);
  expect(field).toHaveValue("更新");

  fireEvent.change(field, { target: { value: "更新文档" } });
  expect(fireEvent.keyDown(field, { key: "Enter", ...modifier, keyCode: 13 })).toBe(false);
  expect(startWork).toHaveBeenCalledTimes(1);
  expect(startWork).toHaveBeenCalledWith(expect.objectContaining({ goal: "更新文档" }));
  await waitFor(() => expect(push).toHaveBeenCalledWith("/works/work-1"));
});

test.each([
  { ok: true, workId: "old-work", branchId: "old-branch" },
  { ok: false, status: 401, code: "unauthorized", retryable: false },
] as const)("does not redirect a later visit when an old start settles (ok=$ok)", async (result) => {
  const first = Promise.withResolvers<Awaited<ReturnType<typeof startWork>>>();
  startWork.mockReturnValueOnce(first.promise);
  const view = render(<StrictMode><WorkStartPage /></StrictMode>);
  fireEvent.change(screen.getByLabelText("Work goal"), { target: { value: "First goal" } });
  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));
  expect(startWork).toHaveBeenCalledTimes(1);
  view.unmount();

  render(<StrictMode><WorkStartPage /></StrictMode>);
  const goal = screen.getByLabelText("Work goal");
  fireEvent.change(goal, { target: { value: "New goal" } });
  await act(async () => { first.resolve(result); });
  expect(push).not.toHaveBeenCalled();
  expect(goal).toHaveValue("New goal");

  startWork.mockResolvedValueOnce({ ok: true, workId: "new-work", branchId: "new-branch" });
  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));
  await waitFor(() => expect(push).toHaveBeenCalledWith("/works/new-work"));
  expect(push).toHaveBeenCalledTimes(1);
});

test("links to a completed Work without redirecting a returning visitor or repeating the start", async () => {
  const result = Promise.withResolvers<Awaited<ReturnType<typeof startWork>>>();
  startWork.mockReturnValueOnce(result.promise);
  const view = (mode: "visible" | "hidden") =>
    <ToastProvider><Activity mode={mode}><WorkStartPage /></Activity></ToastProvider>;
  const page = render(view("visible"));
  fireEvent.change(screen.getByLabelText("Work goal"), { target: { value: "First goal" } });
  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));
  page.rerender(view("hidden"));
  page.rerender(view("visible"));
  await act(async () => { result.resolve({ ok: true, workId: "work-1", branchId: "branch-1" }); });
  expect(push).not.toHaveBeenCalled();
  expect(screen.getByRole("link", { name: "Open the new Work" })).toHaveAttribute("href", "/works/work-1");
  expect(screen.getByRole("button", { name: "Start Work" })).toBeDisabled();
  expect(startWork).toHaveBeenCalledOnce();
});

test("redirects to login for a 401 while the start page is still active", async () => {
  startWork.mockResolvedValueOnce({ ok: false, status: 401, code: "unauthorized", retryable: false });
  render(<WorkStartPage />);
  fireEvent.change(screen.getByLabelText("Work goal"), { target: { value: "Continue work" } });
  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));
  await waitFor(() => expect(push).toHaveBeenCalledWith("/login?next=/works"));
});

test("retries an uncertain Start Work response with the same action identity", async () => {
  startWork
    .mockResolvedValueOnce({
      ok: false,
      status: 503,
      code: "work_write_unavailable",
      retryable: true,
    })
    .mockResolvedValueOnce({ ok: true, workId: "work-1", branchId: "branch-1" });
  render(<WorkStartPage />);
  fireEvent.change(screen.getByRole("textbox", { name: "Work goal" }), {
    target: { value: "Ship a reliable change" },
  });

  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));
  expect(await screen.findByText(/safely try again/i)).toBeInTheDocument();
  fireEvent.click(screen.getByRole("button", { name: "Start Work" }));

  await waitFor(() => expect(startWork).toHaveBeenCalledTimes(2));
  expect(startWork.mock.calls[0]?.[0].requestId).toBe(
    startWork.mock.calls[1]?.[0].requestId,
  );
});

test.each(["button", "shortcut"])("ignores a repeated %s submission while navigating to the new Work", async (via) => {
  startWork.mockResolvedValue({ ok: true, workId: "work-1", branchId: "branch-1" });
  render(<WorkStartPage />);
  const goal = screen.getByRole("textbox", { name: "Work goal" });
  const submit = screen.getByRole("button", { name: "Start Work" });
  fireEvent.change(goal, { target: { value: "Ship a reliable change" } });
  fireEvent.click(submit);

  // The router has accepted the navigation, but this page is still mounted.
  await waitFor(() => {
    expect(push).toHaveBeenCalledWith("/works/work-1");
    expect(goal).toBeEnabled();
  });
  if (via === "button") {
    fireEvent.click(submit);
  } else {
    fireEvent.keyDown(goal, { key: "Enter", ctrlKey: true });
  }

  expect(startWork).toHaveBeenCalledTimes(1);
  expect(goal).toBeEnabled();
  expect(goal).toHaveValue("");
  expect(submit).toBeDisabled();
});
