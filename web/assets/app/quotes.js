// Quotes stay in the current composer's draft; sent quotes are ordinary message text.
export function quotedMessage(text, quotes) {
  return [...quotes.map((quote) => "“" + quote.text + "”"),
    text.trim()].filter(Boolean).join("\n\n");
}

export function createQuoteComposer({ thread, tray, button, input, getConversation }) {
  let owner = "";
  let pending = [];
  let selectionText = "";

  function hideButton() {
    button.hidden = true;
    selectionText = "";
  }

  function render() {
    tray.replaceChildren();
    tray.hidden = pending.length === 0;
    for (const quote of pending) {
      const chip = document.createElement("div");
      chip.className = "quote-chip";
      const preview = document.createElement("span");
      preview.className = "quote-preview";
      preview.textContent = quote.text;
      preview.title = quote.text;
      const label = document.createElement("span");
      label.className = "quote-label";
      label.textContent = "❝ Quote";
      const remove = document.createElement("button");
      remove.type = "button";
      remove.className = "quote-remove icon-btn";
      remove.textContent = "×";
      remove.setAttribute("aria-label", "Remove quote");
      remove.addEventListener("click", () => {
        pending = pending.filter((item) => item !== quote);
        render();
      });
      chip.append(preview, label, remove);
      tray.append(chip);
    }
  }

  function sync(conversation) {
    if (owner === conversation) return;
    owner = conversation;
    pending = [];
    hideButton();
    render();
  }

  function messageBody(node) {
    return (node?.nodeType === Node.ELEMENT_NODE ? node : node?.parentElement)?.closest(".msg-body");
  }

  function updateSelection() {
    const selection = window.getSelection();
    const body = selection?.rangeCount ? messageBody(selection.anchorNode) : null;
    if (!getConversation() || !body || !thread.contains(body) ||
        messageBody(selection.focusNode) !== body || selection.isCollapsed) {
      hideButton();
      return;
    }
    const text = selection.toString().trim();
    if (!text) { hideButton(); return; }
    const rect = selection.getRangeAt(0).getBoundingClientRect();
    if (rect.bottom < 0 || rect.top > innerHeight) { hideButton(); return; }
    selectionText = text;
    button.hidden = false;
    const box = button.getBoundingClientRect();
    button.style.left = Math.max(8, Math.min(rect.left, innerWidth - box.width - 8)) + "px";
    button.style.top = Math.max(8, Math.min(
      !matchMedia("(pointer: coarse)").matches && rect.top > box.height + 16
        ? rect.top - box.height - 8 : rect.bottom + 8,
      innerHeight - box.height - 8)) + "px";
  }

  document.addEventListener("selectionchange", updateSelection);
  thread.addEventListener("pointerup", () => requestAnimationFrame(updateSelection));
  document.addEventListener("pointerdown", (event) => {
    if (!thread.contains(event.target) && !button.contains(event.target)) hideButton();
  });
  // Retain the selection when activating the floating button, including on touch.
  button.addEventListener("pointerdown", (event) => event.preventDefault());
  button.addEventListener("click", () => {
    const conversation = getConversation();
    if (!conversation || !selectionText) return;
    const text = selectionText;
    sync(conversation);
    pending.push({ text });
    render();
    hideButton();
    window.getSelection()?.removeAllRanges();
    input.focus({ preventScroll: true });
  });
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape") hideButton();
  });
  thread.addEventListener("scroll", hideButton);
  window.addEventListener("resize", hideButton);
  window.addEventListener("blur", hideButton);

  return {
    sync,
    snapshot: () => pending.slice(),
    consume(quotes) {
      pending = pending.filter((quote) => !quotes.includes(quote));
      render();
    },
  };
}
