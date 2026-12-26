// Copyright 2024-2026 the original author or authors.
// Licensed under the Apache License, Version 2.0.
import { describe, expect, it } from "vitest";
import { editedFileText } from "./editedFileText";

describe("editedFileText", () => {
  it.each([
    ["delete the text between two line endings", "a\n\nc", 2, "a\r\n\nc"],
    ["replace the text with a blank line", "a\n\n\nc", 3, "a\r\r\n\nc"],
  ] as const)("does not lose a line when edits %s", (_label, value, caret, expected) => {
    const raw = editedFileText("a\rb\nc", value, caret);
    expect(raw).toBe(expected);
    expect(raw.replace(/\r\n?/g, "\n")).toBe(value);
  });
});
