let lastTypingAt = 0;

export function noteUserTyping(): void {
  lastTypingAt = Date.now();
}

export function isUserTyping(windowMs = 160): boolean {
  return Date.now() - lastTypingAt < windowMs;
}
