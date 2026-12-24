import { describe, expect, it } from "vitest";
import {
  classifyFailure,
  errorFor,
  IoError,
  IsDirectoryError,
  NotADirectoryError,
  NotFoundError,
  PermissionDeniedError,
} from "../src/errors.js";

describe("classifyFailure (a command that ran and failed)", () => {
  it("classifies by the first line of stderr, case-insensitively, first rule wins", () => {
    const kind = (s: string) => classifyFailure("op", s).kind;
    expect(kind("cat: x: No such file or directory")).toBe("not_found");
    expect(kind("mv: Directory nonexistent")).toBe("not_found");
    expect(kind("cp: nonexistent directory")).toBe("not_found");
    expect(kind("IS A DIRECTORY")).toBe("is_directory");
    expect(kind("mkdir: Not a directory")).toBe("not_a_directory");
    expect(kind("sh: Permission denied")).toBe("permission_denied");
    expect(kind("something else")).toBe("io");
    expect(kind("")).toBe("io");
    expect(classifyFailure("write /a", "").detail).toBe(
      "write /a: command failed",
    );
    expect(classifyFailure("write /a", "\n  boom\nsecond").detail).toBe(
      "write /a: boom",
    );
  });

  it("returns the matching subclass for instanceof", () => {
    expect(classifyFailure("op", "No such file or directory")).toBeInstanceOf(
      NotFoundError,
    );
    expect(classifyFailure("op", "Is a directory")).toBeInstanceOf(
      IsDirectoryError,
    );
    expect(classifyFailure("op", "Not a directory")).toBeInstanceOf(
      NotADirectoryError,
    );
    expect(classifyFailure("op", "Permission denied")).toBeInstanceOf(
      PermissionDeniedError,
    );
    expect(classifyFailure("op", "boom")).toBeInstanceOf(IoError);
  });

  it("does not classify by the path in the prefix", () => {
    expect(classifyFailure("read /no such file or directory/x", "weird").kind)
      .toBe("io");
  });
});

describe("errorFor", () => {
  it("builds the subclass of each kind", () => {
    expect(errorFor("is_directory", "x")).toBeInstanceOf(IsDirectoryError);
    expect(errorFor("not_a_directory", "x")).toBeInstanceOf(NotADirectoryError);
    expect(errorFor("permission_denied", "x")).toBeInstanceOf(
      PermissionDeniedError,
    );
    expect(errorFor("io", "x")).toBeInstanceOf(IoError);
    expect(errorFor("not_found", "x")).toBeInstanceOf(NotFoundError);
  });
});
