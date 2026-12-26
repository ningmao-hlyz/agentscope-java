// Copyright 2024-2026 the original author or authors.
// Licensed under the Apache License, Version 2.0.

function countBreaks(value: string, start: number, end: number) {
  let count = 0;
  for (let i = start; i < end; i++) if (value[i] === "\n") count++;
  return count;
}

// Textareas expose LF. Keep the source separator for each newline until serialization.
export class FileTextDraft {
  private constructor(
    readonly value: string,
    private readonly endings?: readonly string[],
    private readonly opened?: FileTextDraft,
  ) {}

  static from(raw: string) {
    if (!raw.includes("\r")) return new FileTextDraft(raw);
    return new FileTextDraft(raw.replace(/\r\n?/g, "\n"), raw.match(/\r\n?|\n/g) ?? []);
  }

  edit(value: string, caret: number): FileTextDraft {
    if (value === this.value) return this;
    const opened = this.opened ?? this;
    if (value === opened.value) return opened;
    if (!this.endings) return new FileTextDraft(value, undefined, opened);

    // Anchor the edit at the caret when several adjacent lines have identical text.
    const limit = caret - Math.max(0, value.length - this.value.length);
    let start = 0;
    while (start < limit && this.value[start] === value[start]) start++;
    let oldEnd = this.value.length, end = value.length;
    while (oldEnd > start && end > start && this.value[oldEnd - 1] === value[end - 1]) {
      oldEnd--;
      end--;
    }
    const before = countBreaks(this.value, 0, start);
    const removed = countBreaks(this.value, start, oldEnd);
    const added = countBreaks(value, start, end);
    if (removed === added) return new FileTextDraft(value, this.endings, opened);
    const reused = Math.min(added, removed);
    const fallback = (removed ? this.endings[before + removed - 1] : this.endings[0]) ?? "\n";
    return new FileTextDraft(value, [
      ...this.endings.slice(0, before + reused),
      ...Array<string>(added - reused).fill(fallback),
      ...this.endings.slice(before + removed),
    ], opened);
  }

  serialize() {
    const endings = this.endings;
    if (!endings) return this.value;
    let line = 0;
    return this.value.replace(/\n/g, (_match, offset: number) => {
      const previous = endings[line - 1];
      const ending = endings[line++];
      // Two independent separators can become neighbors after text is deleted.
      // Disambiguate them on disk without changing the separator map used for later edits.
      if (ending === "\n" && previous === "\r" && this.value[offset - 1] === "\n") return "\n\n";
      return ending;
    });
  }
}
