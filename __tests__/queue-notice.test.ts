import { describe, it, expect, vi, afterEach } from "vitest";
import { buildQueueNotice, formatEta, queueNoticeEnabled } from "../lib/queue/queue-notice";

afterEach(() => vi.unstubAllEnvs());

describe("queue notice", () => {
  it("formats the ETA", () => {
    expect(formatEta(20 * 60_000)).toBe("within the hour");
    expect(formatEta(2.2 * 3_600_000)).toBe("in ~3h");
    expect(formatEta(30 * 3_600_000)).toBe("within a day or so");
  });

  it("varies the wording and never leaves a placeholder", () => {
    const texts = new Set(
      [0, 0.2, 0.4, 0.6, 0.8, 0.99].map((r) => buildQueueNotice(600_000, () => r))
    );
    expect(texts.size).toBeGreaterThan(3);
    for (const t of texts) expect(t).not.toContain("{eta}");
  });

  it("supports custom messages and turning it off", () => {
    vi.stubEnv("QUEUE_NOTICE_MESSAGES", "hang tight, DM coming {eta}");
    expect(buildQueueNotice(600_000)).toBe("hang tight, DM coming within the hour");
    expect(queueNoticeEnabled()).toBe(true);
    vi.stubEnv("QUEUE_NOTICE", "off");
    expect(queueNoticeEnabled()).toBe(false);
  });
});
