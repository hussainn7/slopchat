import { describe, it, expect, vi } from "vitest";

vi.mock("@/lib/env", () => ({
  getMetaGraphApiVersion: () => "v25.0",
  requireEnv: (name: string) => name,
}));

import { parseRetryAfterMs } from "../lib/meta/client";

describe("parseRetryAfterMs", () => {
  it("reads the longest estimated_time_to_regain_access across buckets", () => {
    const headers = new Headers({
      "x-business-use-case-usage": JSON.stringify({
        "1784": [
          { type: "instagram", call_count: 100, estimated_time_to_regain_access: 12 },
          { type: "messenger", call_count: 40, estimated_time_to_regain_access: 30 },
        ],
      }),
    });
    expect(parseRetryAfterMs(headers)).toBe(30 * 60_000);
  });

  it("returns undefined when Meta gives no wait time", () => {
    expect(parseRetryAfterMs(new Headers())).toBeUndefined();
    expect(
      parseRetryAfterMs(new Headers({ "x-app-usage": '{"call_count":100}' }))
    ).toBeUndefined();
  });

  it("ignores malformed headers", () => {
    expect(
      parseRetryAfterMs(new Headers({ "x-business-use-case-usage": "not json" }))
    ).toBeUndefined();
  });
});
