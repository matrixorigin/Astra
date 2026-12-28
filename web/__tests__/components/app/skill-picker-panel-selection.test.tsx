import { fireEvent, render, screen } from "@testing-library/react";
import { useState } from "react";
import { SkillPickerPanel } from "@/components/app/skill-picker-panel";

vi.mock("@/hooks/use-skill-catalog", () => ({
  useSkillCatalog: () => ({
    items: [{ name: "Lark" }, { name: "Reed" }],
    loadedInitial: true,
    nextCursor: null,
    loading: false,
    error: null,
    loadInitial: vi.fn(),
    loadNextPage: vi.fn(),
  }),
}));

it("exposes each skill's pressed state when selecting and deselecting it", () => {
  function Picker() {
    const [selected, setSelected] = useState(["Reed"]);
    return (
      <SkillPickerPanel selected={selected} onChange={setSelected} onBack={vi.fn()} />
    );
  }

  render(<Picker />);
  const lark = screen.getByRole("button", { name: "Lark", pressed: false });
  expect(screen.getByRole("button", { name: "Reed", pressed: true })).toBeInTheDocument();

  fireEvent.click(lark);
  expect(screen.getByRole("button", { name: "Lark", pressed: true })).toBe(lark);
  expect(screen.getByRole("button", { name: "Reed", pressed: true })).toBeInTheDocument();

  fireEvent.click(lark);
  expect(screen.getByRole("button", { name: "Lark", pressed: false })).toBeInTheDocument();
  expect(screen.getByRole("button", { name: "Reed", pressed: true })).toBeInTheDocument();
});
