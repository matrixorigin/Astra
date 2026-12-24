import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { useEffect, useState } from "react";
import { ToastProvider, useToast } from "@/components/ui/toast";

function ToastHarness() {
  const [renders, setRenders] = useState(0);
  const { addToast } = useToast();

  useEffect(() => {
    addToast("Saved", "info", 1000);
  }, [addToast]);

  useEffect(() => {
    const timer = window.setInterval(() => {
      setRenders((value) => value + 1);
    }, 16);
    return () => window.clearInterval(timer);
  }, []);

  return <div>renders {renders}</div>;
}

describe("ToastProvider", () => {
  it("auto-dismisses toasts even while children re-render frequently", () => {
    vi.useFakeTimers();
    try {
      render(
        <ToastProvider>
          <ToastHarness />
        </ToastProvider>,
      );

      expect(screen.getByText("Saved")).toBeInTheDocument();
      act(() => {
        vi.advanceTimersByTime(1300);
      });

      expect(screen.queryByText("Saved")).not.toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });
});

function ConcurrentToastHarness() {
  const { addToast } = useToast();

  return (
    <button onClick={() => {
      addToast("First notification", "info", 1000);
      addToast("Second notification", "warning", 4000);
    }}>
      Show notifications
    </button>
  );
}

describe("concurrent toasts", () => {
  it("keeps same-millisecond notifications independent as they expire", () => {
    vi.useFakeTimers();
    try {
      render(<ToastProvider><ConcurrentToastHarness /></ToastProvider>);

      fireEvent.click(screen.getByRole("button", { name: "Show notifications" }));
      expect(screen.getByText("First notification")).toBeInTheDocument();
      expect(screen.getByText("Second notification")).toBeInTheDocument();

      act(() => { vi.advanceTimersByTime(1300); });
      expect(screen.queryByText("First notification")).not.toBeInTheDocument();
      expect(screen.getByText("Second notification")).toBeInTheDocument();

      act(() => { vi.advanceTimersByTime(3000); });
      expect(screen.queryByText("Second notification")).not.toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });

  it("dismisses only the selected notification when they were created together", () => {
    vi.useFakeTimers();
    try {
      render(<ToastProvider><ConcurrentToastHarness /></ToastProvider>);

      fireEvent.click(screen.getByRole("button", { name: "Show notifications" }));
      const second = screen.getByText("Second notification").closest('[role="alert"]')!;
      fireEvent.click(within(second as HTMLElement).getByRole("button", { name: "Dismiss" }));

      act(() => { vi.advanceTimersByTime(300); });
      expect(screen.queryByText("Second notification")).not.toBeInTheDocument();
      expect(screen.getByText("First notification")).toBeInTheDocument();

      act(() => { vi.advanceTimersByTime(1000); });
      expect(screen.queryByText("First notification")).not.toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });
});
