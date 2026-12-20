import { describe, it, expect, vi, beforeEach } from "vitest";

const m = vi.hoisted(() => ({
  findManyAutomations: vi.fn(),
  findManyLogs: vi.fn(),
  createEvent: vi.fn(),
  getRecentMediaComments: vi.fn(),
  getUserMedia: vi.fn(),
  queueAdd: vi.fn(),
  getAccountCooldownMs: vi.fn(),
  getBacklogMs: vi.fn(),
  setAccountCooldown: vi.fn(),
}));

vi.mock("@/lib/db/client", () => ({
  prisma: {
    automation: { findMany: m.findManyAutomations },
    dmLog: { findMany: m.findManyLogs },
    operationalEvent: { create: m.createEvent },
  },
}));
vi.mock("@/lib/meta/client", () => {
  class MetaApiError extends Error {
    constructor(public code: number, _s: unknown, _t: unknown, message: string) {
      super(message);
    }
  }
  class RateLimitError extends MetaApiError {
    constructor(message: string, _t?: string, code = 368, public retryAfterMs?: number) {
      super(code, undefined, undefined, message);
    }
  }
  return {
    getRecentMediaComments: m.getRecentMediaComments,
    getUserMedia: m.getUserMedia,
    MetaApiError,
    RateLimitError,
  };
});
vi.mock("@/lib/meta/oauth", () => ({ decryptToken: () => "token" }));
vi.mock("@/lib/queue/client", () => ({ getDMQueue: () => ({ add: m.queueAdd }) }));
vi.mock("@/lib/utils/rate-limiter", () => ({
  getAccountCooldownMs: m.getAccountCooldownMs,
  getBacklogMs: m.getBacklogMs,
  setAccountCooldown: m.setAccountCooldown,
}));

import { reconcileComments } from "../lib/polling/comment-reconciler";
import { RateLimitError } from "@/lib/meta/client";

const automation = {
  id: "auto_1",
  name: "Earth",
  postId: "media_1",
  matchAnyPost: false,
  matchAnyWord: false,
  keywords: ["earth"],
  wholeWordMatch: false,
  publicReplyEnabled: false,
  workspaceId: "ws_1",
  instagramAccount: { id: "acc_row", instagramId: "ig_1", username: "me", accessToken: "enc" },
};
const comment = {
  id: "c_1",
  text: "earth",
  timestamp: new Date().toISOString(),
  from: { id: "user_1", username: "u" },
};

beforeEach(() => {
  vi.clearAllMocks();
  m.findManyAutomations.mockResolvedValue([automation]);
  m.findManyLogs.mockResolvedValue([]);
  m.createEvent.mockResolvedValue({});
  m.getRecentMediaComments.mockResolvedValue([comment]);
  m.getAccountCooldownMs.mockResolvedValue(0);
  m.getBacklogMs.mockResolvedValue(0);
  m.setAccountCooldown.mockResolvedValue(3_600_000);
});

describe("reconcileComments", () => {
  it("enqueues unhandled matching comments when the account is idle", async () => {
    await reconcileComments();
    expect(m.queueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({ commentId: "c_1", source: "POLLING" })
    );
  });

  it("makes no Instagram calls while the account is paused", async () => {
    m.getAccountCooldownMs.mockResolvedValue(600_000);
    await reconcileComments();
    expect(m.getRecentMediaComments).not.toHaveBeenCalled();
    expect(m.queueAdd).not.toHaveBeenCalled();
  });

  it("makes no Instagram calls while DMs are queued", async () => {
    m.getBacklogMs.mockResolvedValue(600_000);
    await reconcileComments();
    expect(m.getRecentMediaComments).not.toHaveBeenCalled();
  });

  it("treats comments already waiting (PENDING) as handled", async () => {
    await reconcileComments();
    const where = m.findManyLogs.mock.calls[0][0].where;
    expect(where.OR).toContainEqual({ status: "PENDING" });
  });

  it("pauses the account when polling itself is rate limited", async () => {
    m.getRecentMediaComments.mockRejectedValue(
      new RateLimitError("limit", undefined, 613, 900_000)
    );
    m.findManyAutomations.mockResolvedValue([automation, { ...automation, id: "auto_2" }]);
    await reconcileComments();
    expect(m.setAccountCooldown).toHaveBeenCalledWith("ig_1", 900_000);
    // Second campaign on the same account isn't polled after the 613.
    expect(m.getRecentMediaComments).toHaveBeenCalledTimes(1);
  });
});
