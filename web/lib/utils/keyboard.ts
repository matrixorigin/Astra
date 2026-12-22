// Some IMEs clear isComposing before dispatching the confirmation keydown.
export function isImeConfirmation(event: KeyboardEvent) {
  return event.isComposing || event.keyCode === 229;
}
