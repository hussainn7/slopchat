/**
 * Rate Limiter — Unit Tests
 *
 * Tests the hourly private-reply cap enforcement using mocked Redis.
 * Assertions derive from RATE_LIMIT_MAX so they survive a change to the cap.
 */

import { describe, it, expect, vi, beforeEach } from "vitest";

const { mockGet, mockEval, mockDel, mockPttl, mockSet, mockExists } = vi.hoisted(() => ({
  mockSet: vi.fn(),
  mockExists: vi.fn(),
  mockGet: vi.fn(),
  mockEval: vi.fn(),
  mockDel: vi.fn(),
  mockPttl: vi.fn(),
}));

vi.mock("ioredis", () => {
  const MockRedis = vi.fn().mockImplementation(function (
    this: Record<string, unknown>
  ) {
    this.get = mockGet;
    this.eval = mockEval;
    this.del = mockDel;
    this.pttl = mockPttl;
    this.set = mockSet;
    this.exists = mockExists;
    return this;
  });
  return { default: MockRedis };
});

vi.stubEnv("REDIS_URL", "redis://localhost:6379");

import {
  acquireSendPermit,
  checkRateLimit,
  incrementDMCounter,
  reserveDMSlot,
  releaseDMSlot,
  getAccountCooldownMs,
  setAccountCooldown,
  RATE_LIMIT_MAX,
  DEFAULT_COOLDOWN_MS,
  SEND_INTERVAL_MS,
  scheduleSendSlot,
  getBacklogMs,
} from "../lib/utils/rate-limiter";

beforeEach(() => {
  vi.clearAllMocks();
});

describe("checkRateLimit", () => {
  it("should allow when count is below limit", async () => {
    mockGet.mockResolvedValue("50");

    const result = await checkRateLimit("account_123");

    expect(result.allowed).toBe(true);
    expect(result.currentCount).toBe(50);
    expect(result.remainingDMs).toBe(RATE_LIMIT_MAX - 50);
    expect(result.shouldRequeue).toBe(false);
    expect(result.shouldSkip).toBe(false);
    expect(result.reserved).toBe(false);
  });

  it("should allow when no previous count exists", async () => {
    mockGet.mockResolvedValue(null);

    const result = await checkRateLimit("account_123");

    expect(result.allowed).toBe(true);
    expect(result.currentCount).toBe(0);
    expect(result.remainingDMs).toBe(RATE_LIMIT_MAX);
  });

  it("should deny when count reaches the limit", async () => {
    mockGet.mockResolvedValue(String(RATE_LIMIT_MAX));

    const result = await checkRateLimit("account_123");

    expect(result.allowed).toBe(false);
    expect(result.shouldRequeue).toBe(true);
    expect(result.shouldSkip).toBe(false);
  });

  it("should skip after max requeue attempts", async () => {
    mockGet.mockResolvedValue(String(RATE_LIMIT_MAX));

    const result = await checkRateLimit("account_123", 3);

    expect(result.allowed).toBe(false);
    expect(result.shouldRequeue).toBe(false);
    expect(result.shouldSkip).toBe(true);
  });
});

describe("reserveDMSlot", () => {
  it("should atomically reserve a slot when below the hourly cap", async () => {
    mockEval.mockResolvedValue([1, 51, 139]);

    const result = await reserveDMSlot("account_123");

    expect(mockEval).toHaveBeenCalledWith(
      expect.any(String),
      1,
      "rate:dm:account_123",
      RATE_LIMIT_MAX,
      3600
    );
    expect(result.allowed).toBe(true);
    expect(result.reserved).toBe(true);
    expect(result.currentCount).toBe(51);
    expect(result.remainingDMs).toBe(139);
  });

  it("should requeue until the window resets when denied", async () => {
    mockEval.mockResolvedValue([0, RATE_LIMIT_MAX, 0, 1_200_000]);

    const result = await reserveDMSlot("account_123");

    expect(result.allowed).toBe(false);
    expect(result.reserved).toBe(false);
    expect(result.shouldRequeue).toBe(true);
    expect(result.shouldSkip).toBe(false);
    expect(result.requeueDelayMs).toBe(1_201_000);
  });

  it("should never give up (no skip after N requeues)", async () => {
    mockEval.mockResolvedValue(["0", String(RATE_LIMIT_MAX), "0", "60000"]);

    const result = await reserveDMSlot("account_123");

    expect(result.allowed).toBe(false);
    expect(result.shouldRequeue).toBe(true);
    expect(result.shouldSkip).toBe(false);
  });
});

describe("account cooldown", () => {
  it("reports the remaining cooldown", async () => {
    mockPttl.mockResolvedValue(90_000);
    expect(await getAccountCooldownMs("account_123")).toBe(90_000);
    expect(mockPttl).toHaveBeenCalledWith("rate:{account_123}:cooldown");
  });

  it("reports 0 when not paused", async () => {
    mockPttl.mockResolvedValue(-2);
    expect(await getAccountCooldownMs("account_123")).toBe(0);
  });

  it("escalates 5/10m when Meta gives no wait time", async () => {
    mockEval.mockResolvedValue(5 * 60_000);
    await setAccountCooldown("account_123");
    expect(mockEval).toHaveBeenCalledWith(
      expect.any(String),
      5,
      "rate:{account_123}:cooldown",
      "rate:{account_123}:next",
      "rate:{account_123}:shift",
      "rate:{account_123}:strikes",
      "rate:{account_123}:probation",
      0,
      expect.any(Number),
      expect.any(Number),
      5 * 60_000,
      DEFAULT_COOLDOWN_MS
    );
  });

  it("releases a slot on the account's hourly key", async () => {
    mockEval.mockResolvedValue(10);
    await releaseDMSlot("account_123");
    expect(mockEval).toHaveBeenCalledWith(
      expect.any(String),
      1,
      "rate:dm:account_123"
    );
  });
});

describe("incrementDMCounter", () => {
  it("should use the atomic reservation path", async () => {
    mockEval.mockResolvedValue([1, 51, 139]);

    const count = await incrementDMCounter("account_123");

    expect(mockEval).toHaveBeenCalled();
    expect(count).toBe(51);
  });
});

describe("send schedule", () => {
  it("paces sends under the hourly cap", () => {
    expect(SEND_INTERVAL_MS * RATE_LIMIT_MAX).toBeGreaterThan(3_600_000);
  });

  it("returns the delay until the booked slot", async () => {
    const now = Date.now();
    mockEval.mockResolvedValue(String(now + 60_000));
    const delay = await scheduleSendSlot("account_123", 0);
    expect(delay).toBeGreaterThan(55_000);
    expect(delay).toBeLessThanOrEqual(60_000);
    expect(mockEval).toHaveBeenCalledWith(
      expect.any(String),
      1,
      "rate:{account_123}:next",
      expect.any(Number),
      0,
      SEND_INTERVAL_MS,
      expect.any(Number)
    );
  });

  it("reports no backlog when nothing is booked ahead", async () => {
    mockGet.mockResolvedValue(null);
    expect(await getBacklogMs("account_123")).toBe(0);
    mockGet.mockResolvedValue(String(Date.now() + 30_000));
    expect(await getBacklogMs("account_123")).toBeGreaterThan(25_000);
  });

  describe("acquireSendPermit", () => {
    it("lets one probe through during probation", async () => {
      mockExists.mockResolvedValue(1);
      mockSet.mockResolvedValueOnce("OK").mockResolvedValueOnce(null);
      expect(await acquireSendPermit("acct")).toBe(true);
      expect(await acquireSendPermit("acct")).toBe(false);
      expect(mockSet).toHaveBeenCalledWith("rate:{acct}:probe", "1", "PX", 120_000, "NX");
    });

    it("spaces sends by the pace outside probation, so piled-up jobs can't burst", async () => {
      mockExists.mockResolvedValue(0);
      mockSet.mockResolvedValueOnce("OK").mockResolvedValueOnce(null);
      expect(await acquireSendPermit("acct")).toBe(true);
      expect(await acquireSendPermit("acct")).toBe(false);
      expect(mockSet).toHaveBeenCalledWith(
        "rate:{acct}:gap",
        "1",
        "PX",
        SEND_INTERVAL_MS,
        "NX"
      );
    });
  });
});
