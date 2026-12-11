import { describe, expect, it } from "vitest";
import { disallowedUrls, isAllowedUrl } from "./bundle-urls.mjs";

describe("bundle URL allow-list", () => {
  it("passes allow-listed library strings", () => {
    expect(isAllowedUrl("https://react.dev/errors/")).toBe(true);
    expect(isAllowedUrl("https://react.dev/errors/418")).toBe(true);
    expect(isAllowedUrl("https://reactrouter.com/en/main/routers/picking-a-router.")).toBe(true);
    expect(isAllowedUrl("http://www.w3.org/2000/svg")).toBe(true);
    expect(isAllowedUrl("http://localhost")).toBe(true);
  });

  it("fails any other origin", () => {
    expect(isAllowedUrl("https://example.com/errors/")).toBe(false);
    expect(isAllowedUrl("https://react.dev.evil.test/errors/")).toBe(false);
    expect(isAllowedUrl("http://react.dev/errors/")).toBe(false);
    expect(isAllowedUrl("https://cdn.example.net/app.js")).toBe(false);
  });

  it("fails an allow-listed origin with a different path", () => {
    expect(isAllowedUrl("https://react.dev/learn")).toBe(false);
    expect(isAllowedUrl("https://reactrouter.com/en/main/other")).toBe(false);
    expect(isAllowedUrl("https://github.com/someone/else")).toBe(false);
    expect(isAllowedUrl("http://localhost/api")).toBe(false);
    expect(isAllowedUrl("http://www.w3.org/2000/svg/extra")).toBe(false);
    expect(isAllowedUrl("https://react.dev/errors/?q=1")).toBe(false);
  });

  it("lists only the disallowed URLs in a text", () => {
    const text = 'a="https://react.dev/errors/"+e; fetch("https://api.example.com/x"); ns="http://www.w3.org/2000/svg"';
    expect(disallowedUrls(text)).toEqual(["https://api.example.com/x"]);
  });
});
