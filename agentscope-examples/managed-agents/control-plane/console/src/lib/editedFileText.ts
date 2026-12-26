// Copyright 2024-2026 the original author or authors.
// Licensed under the Apache License, Version 2.0.

// A textarea exposes LF even for CRLF and CR. Splice the changed span into the raw text.
export function editedFileText(raw: string, text: string, caret: number) {
  if (!raw.includes("\r")) return text;
  const previous = raw.replace(/\r\n?/g, "\n");
  // A pure insertion/deletion among identical lines is anchored by the caret.
  const prefixLimit = caret - Math.max(0, text.length - previous.length);
  let start = 0, rawStart = 0;
  while (start < prefixLimit && previous[start] === text[start]) {
    rawStart += raw.startsWith("\r\n", rawStart) ? 2 : 1;
    start++;
  }
  let oldEnd = previous.length, end = text.length, rawEnd = raw.length;
  while (oldEnd > start && end > start && previous[oldEnd - 1] === text[end - 1]) {
    rawEnd -= raw.endsWith("\r\n", rawEnd) ? 2 : 1;
    oldEnd--;
    end--;
  }
  const endings = raw.slice(rawStart, rawEnd).match(/\r\n?|\n/g) ?? [];
  const fallback = endings.at(-1) ?? raw.match(/\r\n?|\n/)![0];
  let line = 0;
  const changed = text.slice(start, end).replace(/\n/g, () => endings[line++] ?? fallback);
  return raw.slice(0, rawStart) + changed + raw.slice(rawEnd);
}
