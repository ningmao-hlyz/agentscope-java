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
  const chunks = [raw.slice(0, rawStart)];
  function append(part: string) {
    // Keep a bare CR followed by a separate LF from becoming one CRLF on reload.
    if (chunks.at(-1)?.endsWith("\r") && part.startsWith("\n")) chunks.push("\n");
    chunks.push(part);
  }
  for (const part of text.slice(start, end).match(/[^\n]+|\n/g) ?? []) {
    append(part === "\n" ? endings[line++] ?? fallback : part);
  }
  append(raw.slice(rawEnd));
  return chunks.join("");
}
