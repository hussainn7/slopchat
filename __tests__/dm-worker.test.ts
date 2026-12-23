import { describe, it, expect, vi, beforeEach } from "vitest";

const {
  mockPrisma,
  mockSendPrivateReply,
  mockSendPrivateReplyWithLinkButton,
  mockSendPrivateReplyWithButton,
  mockGetUserFollowStatus,
  mockSendDirectMessageWithButton,
  mockSendDirectMessage,
  mockSendDirectMessageWithLinkButton,
  mockDecryptToken,
  mockMatchKeywords,
  mockReserveDMSlot,
  mockReleaseDMSlot,
  mockGetAccountCooldownMs,
  mockSetAccountCooldown,
  mockScheduleSendSlot,
  mockGetBacklogMs,
  mockGetScheduleShiftMs,
  mockReserveNoticeSlot,
  mockSendCommentReply,
  mockHasCommentBooking,
  mockHoldsCommentBooking,
  mockSetCommentBooking,
  mockLockRecipient,
  mockUnlockRecipient,
  mockAcquireSendPermit,
  mockScheduleRetrySlot,
  mockPausePublicReplies,
  mockPublicRepliesPaused,
  mockMarkSendSucceeded,
  mockReleaseSendPermit,
  mockQueueAdd,
  mockReserveWorkspaceDMSend,
  mockReleaseWorkspaceDMReservation,
} = vi.hoisted(() => ({
  mockPrisma: {
    automation: {
      findMany: vi.fn(),
      findFirst: vi.fn(),
    },
    dmLog: {
      findUnique: vi.fn(),
      findFirst: vi.fn(),
      findMany: vi.fn(),
      upsert: vi.fn(),
      update: vi.fn(),
      create: vi.fn(),
    },
    instagramAccount: {
      findUnique: vi.fn(),
    },
    operationalEvent: {
      create: vi.fn(),
    },
  },
  mockSendPrivateReply: vi.fn(),
  mockSendPrivateReplyWithLinkButton: vi.fn(),
  mockSendPrivateReplyWithButton: vi.fn(),
  mockGetUserFollowStatus: vi.fn(),
  mockSendDirectMessageWithButton: vi.fn(),
  mockSendDirectMessage: vi.fn(),
  mockSendDirectMessageWithLinkButton: vi.fn(),
  mockDecryptToken: vi.fn(),
  mockMatchKeywords: vi.fn(),
  mockReserveDMSlot: vi.fn(),
  mockReleaseDMSlot: vi.fn(),
  mockGetAccountCooldownMs: vi.fn(),
  mockSetAccountCooldown: vi.fn(),
  mockScheduleSendSlot: vi.fn(),
  mockGetBacklogMs: vi.fn(),
  mockGetScheduleShiftMs: vi.fn(),
  mockReserveNoticeSlot: vi.fn(),
  mockSendCommentReply: vi.fn(),
  mockHasCommentBooking: vi.fn(),
  mockHoldsCommentBooking: vi.fn(),
  mockSetCommentBooking: vi.fn(),
  mockLockRecipient: vi.fn(),
  mockUnlockRecipient: vi.fn(),
  mockAcquireSendPermit: vi.fn(),
  mockScheduleRetrySlot: vi.fn(),
  mockPausePublicReplies: vi.fn(),
  mockPublicRepliesPaused: vi.fn(),
  mockMarkSendSucceeded: vi.fn(),
  mockReleaseSendPermit: vi.fn(),
  mockQueueAdd: vi.fn(),
  mockReserveWorkspaceDMSend: vi.fn(),
  mockReleaseWorkspaceDMReservation: vi.fn(),
}));

vi.mock("@/lib/db/client", () => ({
  prisma: mockPrisma,
}));

vi.mock("@/lib/meta/client", () => ({
  sendPrivateReply: mockSendPrivateReply,
  sendPrivateReplyWithLinkButton: mockSendPrivateReplyWithLinkButton,
  sendPrivateReplyWithButton: mockSendPrivateReplyWithButton,
  getUserFollowStatus: mockGetUserFollowStatus,
  sendDirectMessageWithButton: mockSendDirectMessageWithButton,
  sendDirectMessage: mockSendDirectMessage,
  sendDirectMessageWithLinkButton: mockSendDirectMessageWithLinkButton,
  sendCommentReply: mockSendCommentReply,
  MetaApiError: class MetaApiError extends Error {
    code: number;
    constructor(
      code: number,
      _subcode: number | undefined,
      _fbTraceId: string | undefined,
      message: string
    ) {
      super(message);
      this.code = code;
      this.name = "MetaApiError";
    }
  },
  TokenExpiredError: class TokenExpiredError extends Error {
    name = "TokenExpiredError";
  },
  RateLimitError: class RateLimitError extends Error {
    name = "RateLimitError";
    constructor(
      message: string,
      _fbTraceId?: string,
      public code: number = 368,
      public retryAfterMs?: number
    ) {
      super(message);
    }
  },
}));

vi.mock("@/lib/meta/oauth", () => ({
  decryptToken: mockDecryptToken,
}));

vi.mock("@/lib/utils/keyword-matcher", () => ({
  matchKeywords: mockMatchKeywords,
}));

vi.mock("@/lib/utils/rate-limiter", () => ({
  reserveDMSlot: mockReserveDMSlot,
  releaseDMSlot: mockReleaseDMSlot,
  getAccountCooldownMs: mockGetAccountCooldownMs,
  setAccountCooldown: mockSetAccountCooldown,
  recordThrottle: vi.fn().mockResolvedValue(undefined),
  scheduleSendSlot: mockScheduleSendSlot,
  getBacklogMs: mockGetBacklogMs,
  getScheduleShiftMs: mockGetScheduleShiftMs,
  reserveNoticeSlot: mockReserveNoticeSlot,
  hasCommentBooking: mockHasCommentBooking,
  holdsCommentBooking: mockHoldsCommentBooking,
  setCommentBooking: mockSetCommentBooking,
  lockRecipient: mockLockRecipient,
  unlockRecipient: mockUnlockRecipient,
  acquireSendPermit: mockAcquireSendPermit,
  scheduleRetrySlot: mockScheduleRetrySlot,
  pausePublicReplies: mockPausePublicReplies,
  publicRepliesPaused: mockPublicRepliesPaused,
  markSendSucceeded: mockMarkSendSucceeded,
  releaseSendPermit: mockReleaseSendPermit,
  // No randomness in tests: deferred delays are exact.
  withJitter: (ms: number) => ms,
}));

vi.mock("@/lib/billing/usage", () => ({
  reserveWorkspaceDMSend: mockReserveWorkspaceDMSend,
  releaseWorkspaceDMReservation: mockReleaseWorkspaceDMReservation,
}));

vi.mock("@/lib/ops/worker-health", () => ({
  recordWorkerAlert: vi.fn(),
}));

vi.mock("@/lib/queue/client", () => ({
  getDMQueue: () => ({
    add: mockQueueAdd,
  }),
  getRedisConnection: vi.fn(),
  POSTBACK_JOB_NAME: "process-postback",
  FOLLOWUP_JOB_NAME: "process-followup",
  MESSAGE_JOB_NAME: "process-message",
}));

vi.mock("bullmq", () => {
  function MockWorker(_name: string, processor: unknown) {
    (global as Record<string, unknown>).__dmWorkerProcessor = processor;
    return {
      on: vi.fn(),
      close: vi.fn(),
    };
  }
  return {
    Worker: MockWorker,
  };
});

import {
  commentDmsPaused,
  createDMWorker,
  isAfterCommentDmCutoff,
} from "../lib/queue/dm-worker";
import { RateLimitError } from "@/lib/meta/client";

const usagePeriodStart = new Date("2026-05-01T00:00:00.000Z");

const mockAutomation = {
  id: "auto_789",
  workspaceId: "workspace_123",
  instagramAccountId: "ig_account_row_1",
  postId: "media_101",
  keywords: ["LINK", "PRICE"],
  dmMessage: "Hey {username}! Here is the link: https://example.com",
  isActive: true,
  wholeWordMatch: true,
  matchAnyPost: false,
  matchAnyWord: false,
  openingDmEnabled: false,
  openingDmMessage: null,
  openingDmButtonLabel: null,
  linkButtonLabel: null,
  publicReplyEnabled: false,
  publicReplyMessage: null,
  publicReplyMessages: [],
  instagramAccount: {
    id: "ig_account_row_1",
    instagramId: "ig_456",
    accessToken: "encrypted_token_abc",
  },
  workspace: {
    id: "workspace_123",
  },
  trackedLinks: [],
};

const mockJobData = {
  instagramAccountId: "ig_456",
  commentId: "comment_555",
  commentText: "I want the LINK!",
  commenterId: "commenter_999",
  commenterName: "commenter_user",
  mediaId: "media_101",
};

function getProcessor(): (job: {
  name?: string;
  data: typeof mockJobData | Record<string, unknown>;
  id: string;
  attemptsMade: number;
}) => Promise<void> {
  createDMWorker();
  return (global as Record<string, unknown>).__dmWorkerProcessor as (job: {
    name?: string;
    data: typeof mockJobData | Record<string, unknown>;
    id: string;
    attemptsMade: number;
  }) => Promise<void>;
}

function createMockJob(data: Record<string, unknown> = mockJobData) {
  return {
    name: "process-comment",
    data,
    id: "job_001",
    attemptsMade: 0,
    timestamp: Date.now(),
  };
}

function createMockPostbackJob(
  data: Record<string, unknown> = {
    instagramAccountId: "ig_456",
    userId: "commenter_999",
    payload: "reveal:auto_789",
  }
) {
  return {
    name: "process-postback",
    data,
    id: "postback_job_001",
    attemptsMade: 0,
    timestamp: Date.now(),
  };
}

beforeEach(() => {
  vi.clearAllMocks();
  process.env.COMMENT_DM_CUTOFF = "off";
  process.env.COMMENT_DMS_PAUSED = "off";

  mockGetAccountCooldownMs.mockResolvedValue(0);
  mockSetAccountCooldown.mockImplementation(
    async (_id: string, ms?: number) => ms ?? 3_600_000
  );
  mockReleaseDMSlot.mockResolvedValue(undefined);
  mockGetBacklogMs.mockResolvedValue(0);
  mockGetScheduleShiftMs.mockResolvedValue(0);
  mockScheduleSendSlot.mockResolvedValue(1_200_000);
  mockReserveNoticeSlot.mockResolvedValue(true);
  mockHasCommentBooking.mockResolvedValue(false);
  mockHoldsCommentBooking.mockResolvedValue(true);
  mockSetCommentBooking.mockResolvedValue(undefined);
  mockLockRecipient.mockResolvedValue(true);
  mockUnlockRecipient.mockResolvedValue(undefined);
  mockAcquireSendPermit.mockResolvedValue(true);
  mockScheduleRetrySlot.mockResolvedValue(7_600);
  mockPausePublicReplies.mockResolvedValue(undefined);
  mockPublicRepliesPaused.mockResolvedValue(false);
  mockMarkSendSucceeded.mockResolvedValue(undefined);
  mockReleaseSendPermit.mockResolvedValue(undefined);
  mockPrisma.dmLog.findMany.mockResolvedValue([]);
  mockSendCommentReply.mockResolvedValue({ id: "reply_1" });

  mockPrisma.automation.findMany.mockResolvedValue([mockAutomation]);
  mockPrisma.automation.findFirst.mockResolvedValue(null);
  mockPrisma.dmLog.findUnique.mockResolvedValue(null);
  mockPrisma.dmLog.create.mockResolvedValue({});
  // Two different lookups share findFirst: the cross-campaign private-reply
  // check (keyed on status SENT) and the postback's name lookup. Only the
  // latter should resolve by default, or every comment would look like a
  // duplicate of an already-answered one.
  mockPrisma.dmLog.findFirst.mockImplementation(
    async (args: { where?: { status?: string; OR?: unknown } } = {}) =>
      args.where?.status === "SENT" || args.where?.OR
        ? null
        : { commenterName: "commenter_user" }
  );
  mockPrisma.dmLog.upsert.mockResolvedValue({});
  mockPrisma.dmLog.update.mockResolvedValue({});
  mockPrisma.instagramAccount.findUnique.mockResolvedValue({
    workspaceId: "workspace_123",
  });
  mockPrisma.operationalEvent.create.mockResolvedValue({});
  mockDecryptToken.mockReturnValue("decrypted_token");
  mockMatchKeywords.mockReturnValue({ matched: true, matchedKeyword: "LINK" });
  mockReserveWorkspaceDMSend.mockResolvedValue({
    allowed: true,
    reserved: true,
    remaining: 100,
    limit: 2000,
    periodStart: usagePeriodStart,
  });
  mockReserveDMSlot.mockResolvedValue({
    allowed: true,
    currentCount: 11,
    remainingDMs: 179,
    shouldRequeue: false,
    requeueDelayMs: 0,
    shouldSkip: false,
    reserved: true,
  });
  mockReleaseWorkspaceDMReservation.mockResolvedValue({ count: 1 });
  mockSendPrivateReply.mockResolvedValue({
    recipient_id: "commenter_999",
    message_id: "msg_001",
  });
  mockSendPrivateReplyWithLinkButton.mockResolvedValue({
    recipient_id: "commenter_999",
    message_id: "msg_002",
  });
  mockSendPrivateReplyWithButton.mockResolvedValue({
    recipient_id: "commenter_999",
    message_id: "msg_003",
  });
  mockSendDirectMessageWithButton.mockResolvedValue({
    recipient_id: "commenter_999",
    message_id: "msg_004",
  });
  mockSendDirectMessage.mockResolvedValue({
    recipient_id: "commenter_999",
    message_id: "msg_005",
  });
  mockSendDirectMessageWithLinkButton.mockResolvedValue({
    recipient_id: "commenter_999",
    message_id: "msg_006",
  });
  mockGetUserFollowStatus.mockResolvedValue(true);
});

describe("DM Worker — Full Pipeline", () => {
  it("should send a private reply for a matching comment", async () => {
    const processor = getProcessor();

    await processor(createMockJob());

    expect(mockPrisma.automation.findMany).toHaveBeenCalledWith({
      where: {
        OR: [{ postId: "media_101" }, { matchAnyPost: true }],
        isActive: true,
        instagramAccount: { instagramId: "ig_456" },
      },
      include: {
        instagramAccount: true,
        workspace: true,
        trackedLinks: {
          select: {
            slug: true,
            label: true,
            destinationUrl: true,
          },
          orderBy: { createdAt: "asc" },
        },
      },
      orderBy: { createdAt: "asc" },
    });
    expect(mockMatchKeywords).toHaveBeenCalledWith(
      "I want the LINK!",
      ["LINK", "PRICE"],
      true
    );
    expect(mockReserveWorkspaceDMSend).toHaveBeenCalledWith("workspace_123");
    expect(mockReserveDMSlot).toHaveBeenCalledWith("ig_456");
    expect(mockDecryptToken).toHaveBeenCalledWith("encrypted_token_abc");
    expect(mockSendPrivateReply).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "comment_555",
      "Hey commenter_user! Here is the link: https://example.com"
    );
    expect(mockReleaseWorkspaceDMReservation).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith({
      where: {
        automationId_commentId: {
          automationId: "auto_789",
          commentId: "comment_555",
        },
      },
      data: expect.objectContaining({ status: "SENT" }),
    });
  });

  it("should skip when no automations match the media", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    const processor = getProcessor();

    await processor(createMockJob());

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.upsert).not.toHaveBeenCalled();
  });

  it("should skip when keywords do not match", async () => {
    mockMatchKeywords.mockReturnValue({ matched: false, matchedKeyword: null });
    const processor = getProcessor();

    await processor(createMockJob());

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
  });

  it("should skip duplicate comments already sent", async () => {
    mockPrisma.dmLog.findUnique.mockResolvedValue({
      id: "existing_log",
      status: "SENT",
    });
    const processor = getProcessor();

    await processor(createMockJob());

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
  });

  it("should skip when monthly plan limit is reached", async () => {
    mockReserveWorkspaceDMSend.mockResolvedValue({
      allowed: false,
      reserved: false,
      remaining: 0,
      limit: 100,
      periodStart: usagePeriodStart,
    });

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockReserveDMSlot).not.toHaveBeenCalled();
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({ status: "SKIPPED_PLAN_LIMIT" }),
      })
    );
  });

  it("should defer until the hourly window resets and release monthly usage", async () => {
    mockReserveDMSlot.mockResolvedValue({
      allowed: false,
      currentCount: 500,
      remainingDMs: 0,
      shouldRequeue: true,
      requeueDelayMs: 1_200_000,
      shouldSkip: false,
      reserved: false,
    });

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockReleaseWorkspaceDMReservation).toHaveBeenCalledWith(
      "workspace_123",
      usagePeriodStart
    );
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({
        commentId: "comment_555",
        requeueAttempt: 1,
        deferrals: 1,
      }),
      expect.objectContaining({
        delay: 1_200_000,
        jobId: expect.stringMatching(/^job_001_d\d+$/),
      })
    );
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          status: "PENDING",
          errorMessage: expect.stringContaining("Hourly DM limit reached"),
        }),
      })
    );
  });

  it("should keep deferring a rate-limited DM instead of ever skipping it", async () => {
    mockReserveDMSlot.mockResolvedValue({
      allowed: false,
      currentCount: 500,
      remainingDMs: 0,
      shouldRequeue: true,
      requeueDelayMs: 1_200_000,
      shouldSkip: false,
      reserved: false,
    });

    const processor = getProcessor();
    await processor(createMockJob({ ...mockJobData, requeueAttempt: 12 }));

    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({ requeueAttempt: 13 }),
      expect.anything()
    );
    expect(mockPrisma.dmLog.update).not.toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({ status: "SKIPPED_RATE_LIMIT" }),
      })
    );
  });

  it("should give up once Instagram's 7-day private reply window would close", async () => {
    mockReserveDMSlot.mockResolvedValue({
      allowed: false,
      currentCount: 500,
      remainingDMs: 0,
      shouldRequeue: true,
      requeueDelayMs: 1_200_000,
      shouldSkip: false,
      reserved: false,
    });

    const processor = getProcessor();
    await processor(
      createMockJob({
        ...mockJobData,
        firstSeenAt: Date.now() - 7 * 24 * 60 * 60 * 1000,
      })
    );

    expect(mockQueueAdd).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          status: "FAILED",
          errorMessage: expect.stringContaining("7-day"),
        }),
      })
    );
  });

  it("should pause the account and defer when Meta returns 613", async () => {
    mockSendPrivateReply.mockRejectedValue(
      new RateLimitError("Calls to this api have exceeded the rate limit.", undefined, 613)
    );

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSetAccountCooldown).toHaveBeenCalledWith("ig_456", undefined);
    expect(mockReleaseDMSlot).toHaveBeenCalledWith("ig_456");
    expect(mockReleaseWorkspaceDMReservation).toHaveBeenCalled();
    // A fresh DM books the first send time after the 1h pause.
    const [, minStart] = mockScheduleSendSlot.mock.calls[0];
    expect(minStart).toBeGreaterThanOrEqual(Date.now() + 3_600_000 - 5_000);
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({ commentId: "comment_555", slotAt: expect.any(Number) }),
      expect.objectContaining({ delay: 1_200_000 })
    );
    expect(mockPrisma.dmLog.update).not.toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({ status: "FAILED" }),
      })
    );
  });

  it("should not call Instagram at all while the account is paused", async () => {
    mockGetAccountCooldownMs.mockResolvedValue(900_000);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockReserveDMSlot).not.toHaveBeenCalled();
    const [, minStart] = mockScheduleSendSlot.mock.calls[0];
    expect(minStart).toBeGreaterThanOrEqual(Date.now() + 900_000 - 5_000);
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.anything(),
      expect.objectContaining({ delay: 1_200_000 })
    );
  });

  it("should send new comments to the back of the line while there's a backlog", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);
    mockScheduleSendSlot.mockResolvedValue(600_000);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockScheduleSendSlot).toHaveBeenCalledWith("ig_456", 0);
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({ slotAt: expect.any(Number), shiftSeen: 0 }),
      expect.objectContaining({ delay: 600_000 })
    );
  });

  it("should reply publicly that the DM is queued, as the comment's public reply", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);
    mockScheduleSendSlot.mockResolvedValue(2.5 * 3_600_000);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendCommentReply).toHaveBeenCalledTimes(1);
    const [, repliedTo, text] = mockSendCommentReply.mock.calls[0];
    expect(repliedTo).toBe("comment_555");
    expect(text).toMatch(/instagram/i);
    expect(text).toContain("~3h");
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({ publicReplySentAt: expect.any(Date) }),
      })
    );
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
  });

  it("should not post a queued notice when the comment already got a reply", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);
    mockPrisma.dmLog.findUnique.mockResolvedValue({
      status: "PENDING",
      publicReplySentAt: new Date(),
    });

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendCommentReply).not.toHaveBeenCalled();
    expect(mockQueueAdd).toHaveBeenCalled();
  });

  it("should skip the notice (but still queue the DM) when the notice budget is used", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);
    mockReserveNoticeSlot.mockResolvedValue(false);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendCommentReply).not.toHaveBeenCalled();
    expect(mockQueueAdd).toHaveBeenCalled();
  });

  it("should pause only public replies if the notice itself is blocked", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);
    mockSendCommentReply.mockRejectedValue(new RateLimitError("comment blocked", undefined, 368));

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockPausePublicReplies).toHaveBeenCalledWith("ig_456");
    expect(mockSetAccountCooldown).not.toHaveBeenCalled();
    expect(mockQueueAdd).toHaveBeenCalled();
  });

  it("should still send the DM when Instagram blocks the public reply", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([{
      ...mockAutomation,
      publicReplyEnabled: true,
      publicReplyMessages: ["sent you a DM!"],
    }]);
    mockSendCommentReply.mockRejectedValue(new RateLimitError("comment blocked", undefined, 368));

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockPausePublicReplies).toHaveBeenCalledWith("ig_456");
    expect(mockSetAccountCooldown).not.toHaveBeenCalled();
    const dmCalls =
      mockSendPrivateReply.mock.calls.length +
      mockSendPrivateReplyWithButton.mock.calls.length +
      mockSendPrivateReplyWithLinkButton.mock.calls.length;
    expect(dmCalls).toBe(1);
  });

  it("should skip public replies while they are paused", async () => {
    mockPublicRepliesPaused.mockResolvedValue(true);
    mockPrisma.automation.findMany.mockResolvedValue([{
      ...mockAutomation,
      publicReplyEnabled: true,
      publicReplyMessages: ["sent you a DM!"],
    }]);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendCommentReply).not.toHaveBeenCalled();
  });

  it("should not post a notice while Instagram has the account paused", async () => {
    mockGetAccountCooldownMs.mockResolvedValue(900_000);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendCommentReply).not.toHaveBeenCalled();
  });

  it("should give a queued comment one booking, carried on the deferred job", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSetCommentBooking).toHaveBeenCalledWith(
      "ig_456",
      "comment_555",
      expect.any(String),
      expect.any(Number)
    );
    const bookingId = mockSetCommentBooking.mock.calls[0][2];
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({ bookingId }),
      expect.anything()
    );
  });

  it("should drop a new job for a comment that is already in line", async () => {
    mockHasCommentBooking.mockResolvedValue(true);
    mockGetBacklogMs.mockResolvedValue(600_000);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockScheduleSendSlot).not.toHaveBeenCalled();
    expect(mockQueueAdd).not.toHaveBeenCalled();
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockSendCommentReply).not.toHaveBeenCalled();
  });

  it("should drop a booked duplicate whose comment is owned by another job", async () => {
    mockHoldsCommentBooking.mockResolvedValue(false);

    const processor = getProcessor();
    await processor(createMockJob({ ...mockJobData, slotAt: Date.now(), bookingId: "other" }));

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockQueueAdd).not.toHaveBeenCalled();
  });

  describe("one DM per person per campaign", () => {
    // findFirst also serves the cross-campaign check; only answer the
    // same-campaign, same-person SENT lookup.
    function personAlreadySent() {
      mockPrisma.dmLog.findFirst.mockImplementation(
        async (args: { where?: Record<string, unknown> } = {}) =>
          args.where?.commenterId === "commenter_999" &&
          args.where?.automationId === "auto_789" &&
          (args.where?.status === "SENT" || Array.isArray(args.where?.OR))
            ? { commentId: "earlier_comment" }
            : null
      );
    }

    it("skips a repeat comment from someone who already got the DM", async () => {
      personAlreadySent();

      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockSendPrivateReply).not.toHaveBeenCalled();
      expect(mockSendPrivateReplyWithLinkButton).not.toHaveBeenCalled();
      expect(mockQueueAdd).not.toHaveBeenCalled();
      expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
        expect.objectContaining({
          data: expect.objectContaining({
            status: "SKIPPED_DEDUP",
            errorMessage: expect.stringContaining("Already sent this person"),
          }),
        })
      );
    });

    it("skips a repeat comment while their earlier one is already in line", async () => {
      mockPrisma.dmLog.findMany.mockResolvedValue([{ commentId: "earlier_comment" }]);
      mockHasCommentBooking.mockImplementation(
        async (_a: string, c: string) => c === "earlier_comment"
      );
      mockGetBacklogMs.mockResolvedValue(600_000);

      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockScheduleSendSlot).not.toHaveBeenCalled();
      expect(mockQueueAdd).not.toHaveBeenCalled();
      expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
        expect.objectContaining({
          data: expect.objectContaining({ status: "SKIPPED_DEDUP" }),
        })
      );
    });

    it("ignores an earlier PENDING comment that has no live place in line", async () => {
      mockPrisma.dmLog.findMany.mockResolvedValue([{ commentId: "stale_comment" }]);
      mockHasCommentBooking.mockResolvedValue(false);

      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockSendPrivateReply).toHaveBeenCalled();
    });

    it("re-checks right before sending, for a booked DM whose person got it meanwhile", async () => {
      personAlreadySent();

      const processor = getProcessor();
      await processor(createMockJob({ ...mockJobData, slotAt: Date.now(), shiftSeen: 0 }));

      expect(mockSendPrivateReply).not.toHaveBeenCalled();
      expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
        expect.objectContaining({
          data: expect.objectContaining({ status: "SKIPPED_DEDUP" }),
        })
      );
    });

    it("waits instead of sending when another comment of theirs is mid-send", async () => {
      mockLockRecipient.mockResolvedValue(false);

      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockSendPrivateReply).not.toHaveBeenCalled();
      expect(mockReleaseWorkspaceDMReservation).toHaveBeenCalled();
      expect(mockReleaseDMSlot).toHaveBeenCalledWith("ig_456");
      expect(mockQueueAdd).toHaveBeenCalledWith(
        "process-comment",
        expect.anything(),
        expect.objectContaining({ delay: 60_000 })
      );
    });

    it("counts 'already got a private reply' errors on another comment as messaged", async () => {
      mockPrisma.dmLog.findFirst.mockImplementation(
        async (args: { where?: { OR?: unknown[]; commenterId?: string } } = {}) =>
          args.where?.commenterId === "commenter_999" &&
          JSON.stringify(args.where?.OR ?? []).includes("invalid for a private reply")
            ? { commentId: "earlier_comment" }
            : null
      );

      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockSendPrivateReply).not.toHaveBeenCalled();
    });

    it("after a pause, waits for the single test DM instead of sending", async () => {
      mockAcquireSendPermit.mockResolvedValue(false);

      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockSendPrivateReply).not.toHaveBeenCalled();
      expect(mockReleaseDMSlot).toHaveBeenCalledWith("ig_456");
      expect(mockQueueAdd).toHaveBeenCalledWith(
        "process-comment",
        expect.anything(),
        expect.objectContaining({ delay: 7_600 })
      );
    });

    it("reopens the line after a DM gets through", async () => {
      const processor = getProcessor();
      await processor(createMockJob());

      expect(mockSendPrivateReply).toHaveBeenCalled();
      expect(mockMarkSendSucceeded).toHaveBeenCalledWith("ig_456");
    });

    it("releases the person lock when the send fails", async () => {
      mockSendPrivateReply.mockRejectedValue(new Error("API Error"));

      const processor = getProcessor();
      await expect(processor(createMockJob())).rejects.toThrow("API Error");

      expect(mockUnlockRecipient).toHaveBeenCalledWith("ig_456", "auto_789", "commenter_999");
    });
  });

  it("should send a DM whose booked turn has come, despite the backlog behind it", async () => {
    mockGetBacklogMs.mockResolvedValue(600_000);

    const processor = getProcessor();
    await processor(createMockJob({ ...mockJobData, slotAt: Date.now(), shiftSeen: 0 }));

    expect(mockSendPrivateReply).toHaveBeenCalled();
    expect(mockQueueAdd).not.toHaveBeenCalledWith(
      "process-comment",
      expect.anything(),
      expect.anything()
    );
  });

  it("should slide a waiting DM back by a pause that began after it booked", async () => {
    mockGetScheduleShiftMs.mockResolvedValue(3_600_000);

    const processor = getProcessor();
    await processor(createMockJob({ ...mockJobData, slotAt: Date.now(), shiftSeen: 0 }));

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockScheduleSendSlot).not.toHaveBeenCalled();
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-comment",
      expect.objectContaining({ shiftSeen: 3_600_000 }),
      expect.objectContaining({ delay: 3_600_000 })
    );
  });

  it("should defer a button-tap reveal when Meta rate limits it", async () => {
    mockSendDirectMessage.mockRejectedValue(
      new RateLimitError("rate limited", undefined, 613, 1_800_000)
    );
    mockSendDirectMessageWithLinkButton.mockRejectedValue(
      new RateLimitError("rate limited", undefined, 613, 1_800_000)
    );
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      requireFollow: false,
    });

    const processor = getProcessor();
    await processor(createMockPostbackJob());

    // A DM throttle backs off this job only; it doesn't pause comment replies.
    expect(mockSetAccountCooldown).not.toHaveBeenCalled();
    expect(mockQueueAdd).toHaveBeenCalledWith(
      "process-postback",
      expect.objectContaining({ payload: "reveal:auto_789", deferrals: 1 }),
      expect.objectContaining({ delay: 1_800_000 })
    );
  });

  it("should deliver a button-tap reveal while comment replies are paused", async () => {
    mockGetAccountCooldownMs.mockResolvedValue(900_000);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      requireFollow: false,
    });

    const processor = getProcessor();
    await processor(createMockPostbackJob());

    const sent =
      mockSendDirectMessage.mock.calls.length +
      mockSendDirectMessageWithLinkButton.mock.calls.length;
    expect(sent).toBe(1);
    expect(mockQueueAdd).not.toHaveBeenCalledWith(
      "process-postback",
      expect.anything(),
      expect.anything()
    );
  });

  it("should release the hourly slot when a send fails", async () => {
    mockSendPrivateReply.mockRejectedValue(new Error("API Error"));

    const processor = getProcessor();
    await expect(processor(createMockJob())).rejects.toThrow("API Error");

    expect(mockReleaseDMSlot).toHaveBeenCalledWith("ig_456");
  });

  it("should log FAILED, release usage, and re-throw when private reply sending fails", async () => {
    const error = new Error("API Error");
    mockSendPrivateReply.mockRejectedValue(error);

    const processor = getProcessor();

    await expect(processor(createMockJob())).rejects.toThrow("API Error");
    expect(mockReleaseWorkspaceDMReservation).toHaveBeenCalledWith(
      "workspace_123",
      usagePeriodStart
    );
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith({
      where: {
        automationId_commentId: {
          automationId: "auto_789",
          commentId: "comment_555",
        },
      },
      data: expect.objectContaining({
        status: "FAILED",
        errorMessage: "API Error",
      }),
    });
  });

  it("should handle missing access token", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        instagramAccount: {
          ...mockAutomation.instagramAccount,
          accessToken: null,
        },
      },
    ]);

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockPrisma.dmLog.upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        create: expect.objectContaining({
          status: "FAILED",
          errorMessage: "No Instagram access token available",
        }),
      })
    );
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
  });

  it("should use 'there' when commenter name is not available", async () => {
    const processor = getProcessor();
    const jobDataWithoutName = {
      instagramAccountId: mockJobData.instagramAccountId,
      commentId: mockJobData.commentId,
      commentText: mockJobData.commentText,
      commenterId: mockJobData.commenterId,
      mediaId: mockJobData.mediaId,
    };

    await processor(createMockJob(jobDataWithoutName as typeof mockJobData));

    expect(mockSendPrivateReply).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "comment_555",
      "Hey there! Here is the link: https://example.com"
    );
  });

  it("should deliver tracked links as web_url buttons (one or two)", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        dmMessage: "Hey {username}! Here is the offer: {link}",
        linkButtonLabel: "Get offer",
        trackedLinks: [
          {
            slug: "abc123",
            label: "Primary campaign link",
            destinationUrl: "https://example.com",
          },
          {
            slug: "def456",
            label: "Book a call",
            destinationUrl: "https://example.com/book",
          },
        ],
      },
    ]);

    const processor = getProcessor();
    await processor(createMockJob());

    // Primary button title comes from linkButtonLabel; the second from its
    // own stored label. Both point at their tracked /r/<slug> URLs.
    expect(mockSendPrivateReplyWithLinkButton).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "comment_555",
      "Hey commenter_user! Here is the offer:",
      [
        { title: "Get offer", url: "http://localhost:3000/r/abc123" },
        { title: "Book a call", url: "http://localhost:3000/r/def456" },
      ]
    );
  });

  it("should send a follow-gate prompt when a non-follower comments", async () => {
    mockGetUserFollowStatus.mockResolvedValue(false); // not following yet
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        requireFollow: true,
        followPromptMessage: "Follow me first {username}, then tap 👇",
        followPromptButtonLabel: "I'm following ✅",
        trackedLinks: [
          {
            slug: "abc123",
            label: "Primary campaign link",
            destinationUrl: "https://example.com",
          },
        ],
      },
    ]);

    const processor = getProcessor();
    await processor(createMockJob());

    // The follow prompt goes out with a `followcheck:` postback button; the
    // link is NOT delivered yet.
    expect(mockSendPrivateReplyWithButton).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "comment_555",
      "Follow me first commenter_user, then tap 👇",
      "I'm following ✅",
      "followcheck:auto_789"
    );
    expect(mockSendPrivateReplyWithLinkButton).not.toHaveBeenCalled();
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
  });

  it("should skip the prompt and send the link when the commenter already follows", async () => {
    mockGetUserFollowStatus.mockResolvedValue(true); // already following
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        requireFollow: true,
        followPromptMessage: "Follow me first, then tap 👇",
        followPromptButtonLabel: "I'm following ✅",
        dmMessage: "Hey {username}! Here is the offer: {link}",
        linkButtonLabel: "Get offer",
        trackedLinks: [
          {
            slug: "abc123",
            label: "Primary campaign link",
            destinationUrl: "https://example.com",
          },
        ],
      },
    ]);

    const processor = getProcessor();
    await processor(createMockJob());

    // Confirmed follower: no prompt, link delivered right away.
    expect(mockSendPrivateReplyWithButton).not.toHaveBeenCalled();
    expect(mockSendPrivateReplyWithLinkButton).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "comment_555",
      "Hey commenter_user! Here is the offer:",
      [{ title: "Get offer", url: "http://localhost:3000/r/abc123" }]
    );
  });

  it("should send the opening DM first (routing to the follow check) when both opening DM and follow-gate are on", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        openingDmEnabled: true,
        openingDmMessage: "Hey {username}, welcome!",
        openingDmButtonLabel: "Get the link",
        requireFollow: true,
        followPromptButtonLabel: "I'm following ✅",
        trackedLinks: [
          {
            slug: "abc123",
            label: "Primary campaign link",
            destinationUrl: "https://example.com",
          },
        ],
      },
    ]);

    const processor = getProcessor();
    await processor(createMockJob());

    // Opening DM goes out first; its button routes into the follow check.
    expect(mockSendPrivateReplyWithButton).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "comment_555",
      "Hey commenter_user, welcome!",
      "Get the link",
      "followcheck:auto_789"
    );
    // Follow status is verified on the tap, not at comment time.
    expect(mockGetUserFollowStatus).not.toHaveBeenCalled();
    expect(mockSendPrivateReplyWithLinkButton).not.toHaveBeenCalled();
  });

  it("should deliver the next DM from a read fallback when no button tap has sent it yet", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      trackedLinks: [],
    });

    const processor = getProcessor();
    await processor(
      createMockPostbackJob({
        instagramAccountId: "ig_456",
        userId: "commenter_999",
        payload: "reveal:auto_789",
        fallback: true,
      })
    );

    expect(mockPrisma.dmLog.findUnique).toHaveBeenCalledWith({
      where: {
        automationId_commentId: {
          automationId: "auto_789",
          commentId: "reveal:commenter_999",
        },
      },
    });
    expect(mockSendDirectMessage).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "commenter_999",
      "Hey commenter_user! Here is the link: https://example.com"
    );
  });

  it("should not deliver a read fallback when the button tap already sent the reveal", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      trackedLinks: [],
    });
    mockPrisma.dmLog.findUnique.mockResolvedValue({
      id: "existing_reveal",
      status: "SENT",
    });

    const processor = getProcessor();
    await processor(
      createMockPostbackJob({
        instagramAccountId: "ig_456",
        userId: "commenter_999",
        payload: "reveal:auto_789",
        fallback: true,
      })
    );

    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
  });

  it("should not let a read fallback bypass the follow gate", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      requireFollow: true,
      trackedLinks: [],
    });
    mockGetUserFollowStatus.mockResolvedValue(false); // still not following

    const processor = getProcessor();
    await processor(
      createMockPostbackJob({
        instagramAccountId: "ig_456",
        userId: "commenter_999",
        payload: "reveal:auto_789",
        fallback: true,
      })
    );

    // Non-follower on a read fallback: no link, and no re-prompt spam either.
    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockSendDirectMessageWithButton).not.toHaveBeenCalled();
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
  });

  it("should deliver a follow-gated read fallback once the user follows", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      requireFollow: true,
      trackedLinks: [],
    });
    mockGetUserFollowStatus.mockResolvedValue(true);

    const processor = getProcessor();
    await processor(
      createMockPostbackJob({
        instagramAccountId: "ig_456",
        userId: "commenter_999",
        payload: "reveal:auto_789",
        fallback: true,
      })
    );

    expect(mockSendDirectMessage).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "commenter_999",
      "Hey commenter_user! Here is the link: https://example.com"
    );
  });

  it("should not log a failure when a read fallback hits a closed messaging window", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      trackedLinks: [],
    });
    mockSendDirectMessage.mockRejectedValue(
      new Error("This message is sent outside of allowed window.")
    );

    const processor = getProcessor();
    // The window cannot reopen on its own, so this must not throw (no retries)
    // and must not leave a FAILED row the user can do nothing about.
    await expect(
      processor(
        createMockPostbackJob({
          instagramAccountId: "ig_456",
          userId: "commenter_999",
          payload: "reveal:auto_789",
          fallback: true,
        })
      )
    ).resolves.toBeUndefined();

    expect(mockPrisma.dmLog.upsert).not.toHaveBeenCalled();
    expect(mockReleaseWorkspaceDMReservation).toHaveBeenCalled();
  });

  it("should still log a failure for a real button tap that fails", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([]);
    mockPrisma.automation.findFirst.mockResolvedValue({
      ...mockAutomation,
      trackedLinks: [],
    });
    mockSendDirectMessage.mockRejectedValue(new Error("boom"));

    const processor = getProcessor();
    await expect(
      processor(
        createMockPostbackJob({
          instagramAccountId: "ig_456",
          userId: "commenter_999",
          payload: "reveal:auto_789",
        })
      )
    ).rejects.toThrow("boom");

    expect(mockPrisma.dmLog.upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        update: expect.objectContaining({ status: "FAILED" }),
      })
    );
  });
});

describe("DM Worker — one private reply per comment", () => {
  it("should skip a campaign when another already used the comment's private reply", async () => {
    mockPrisma.dmLog.findFirst.mockImplementation(
      async (args: { where?: { status?: string; commentId?: unknown; OR?: unknown } } = {}) =>
        args.where?.status === "SENT" && args.where?.commentId === "comment_555"
          ? { automation: { name: "openreply 1" } }
          : args.where?.status === "SENT" || args.where?.OR
            ? null
            : { commenterName: "commenter_user" }
    );

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          status: "SKIPPED_DEDUP",
          errorMessage: expect.stringContaining("openreply 1"),
        }),
      })
    );
  });

  it("should not fall back to a plain-text private reply when the window is the problem", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        trackedLinks: [
          { slug: "abc123", label: null, destinationUrl: "https://example.com" },
        ],
      },
    ]);
    mockSendPrivateReplyWithLinkButton.mockRejectedValue(
      new Error("The comment is invalid for a private reply")
    );

    const processor = getProcessor();
    await expect(processor(createMockJob())).rejects.toThrow(
      "The comment is invalid for a private reply"
    );

    // A text retry on the same comment would fail identically and overwrite the
    // real reason, so it must not be attempted.
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          status: "FAILED",
          errorMessage: "The comment is invalid for a private reply",
        }),
      })
    );
  });

  it("should still fall back to plain text when the button template itself is rejected", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...mockAutomation,
        trackedLinks: [
          { slug: "abc123", label: null, destinationUrl: "https://example.com" },
        ],
      },
    ]);
    mockSendPrivateReplyWithLinkButton.mockRejectedValue(
      new Error("Unsupported message template")
    );

    const processor = getProcessor();
    await processor(createMockJob());

    expect(mockSendPrivateReply).toHaveBeenCalled();
    expect(mockPrisma.dmLog.update).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({ status: "SENT" }),
      })
    );
  });
});

describe("DM Worker — DM keyword trigger", () => {
  const dmTriggerAutomation = {
    ...mockAutomation,
    dmTriggerEnabled: true,
    requireFollow: false,
    followPromptMessage: null,
    followPromptButtonLabel: null,
  };

  function createMockMessageJob(data: Record<string, unknown> = {}) {
    return {
      name: "process-message",
      data: {
        instagramAccountId: "ig_456",
        messageId: "mid_abc",
        messageText: "can I get the LINK?",
        senderId: "commenter_999",
        ...data,
      },
      id: "message_job_001",
      attemptsMade: 0,
    };
  }

  beforeEach(() => {
    mockPrisma.automation.findMany.mockResolvedValue([dmTriggerAutomation]);
  });

  it("should not answer a keyword DM that waited out a pause if they got the DM since", async () => {
    mockPrisma.dmLog.findFirst.mockImplementation(
      async (args: { where?: Record<string, unknown> } = {}) =>
        args.where?.commenterId === "commenter_999" && args.where?.dmSentAt
          ? { id: "log_sent" }
          : null
    );

    const processor = getProcessor();
    await processor(
      createMockMessageJob({ deferrals: 1, firstSeenAt: Date.now() - 3_600_000 })
    );

    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockSendDirectMessageWithLinkButton).not.toHaveBeenCalled();
  });

  it("should reply to a DM whose text matches the campaign keywords", async () => {
    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockPrisma.automation.findMany).toHaveBeenCalledWith(
      expect.objectContaining({
        where: expect.objectContaining({
          dmTriggerEnabled: true,
          isActive: true,
        }),
      })
    );
    expect(mockSendDirectMessage).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "commenter_999",
      "Hey commenter_user! Here is the link: https://example.com"
    );
    // Never a private reply — there is no comment to reply to.
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
  });

  it("should not reply when the DM text matches no keyword", async () => {
    mockMatchKeywords.mockReturnValue({ matched: false, matchedKeyword: null });

    const processor = getProcessor();
    await processor(createMockMessageJob({ messageText: "hello there" }));

    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockSendDirectMessageWithLinkButton).not.toHaveBeenCalled();
  });

  it("should log the reply against the inbound message id for dedup", async () => {
    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockPrisma.dmLog.upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        where: {
          automationId_commentId: {
            automationId: "auto_789",
            commentId: "dm:mid_abc",
          },
        },
        create: expect.objectContaining({
          commenterId: "commenter_999",
          commentText: "can I get the LINK?",
          matchedKeyword: "LINK",
          status: "SENT",
        }),
      })
    );
  });

  it("should not re-send when this message was already answered", async () => {
    mockPrisma.dmLog.findUnique.mockResolvedValue({ status: "SENT" });

    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockReserveWorkspaceDMSend).not.toHaveBeenCalled();
  });

  it("should send the link as buttons when the campaign has tracked links", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      {
        ...dmTriggerAutomation,
        linkButtonLabel: "Get it",
        trackedLinks: [
          {
            slug: "abc123",
            label: "Get it",
            destinationUrl: "https://example.com/offer",
          },
        ],
      },
    ]);

    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockSendDirectMessageWithLinkButton).toHaveBeenCalled();
    expect(mockSendDirectMessage).not.toHaveBeenCalled();
  });

  it("should send the follow prompt instead of the link to a non-follower", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      { ...dmTriggerAutomation, requireFollow: true },
    ]);
    mockGetUserFollowStatus.mockResolvedValue(false);

    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockSendDirectMessageWithButton).toHaveBeenCalledWith(
      "decrypted_token",
      "ig_456",
      "commenter_999",
      expect.any(String),
      "I'm following ✅",
      "followcheck:auto_789"
    );
    expect(mockSendDirectMessage).not.toHaveBeenCalled();
  });

  // First contact, so the gate is fail-closed like processComment: an
  // unverifiable status must not hand out the link.
  it("should send the follow prompt when follow status cannot be verified", async () => {
    mockPrisma.automation.findMany.mockResolvedValue([
      { ...dmTriggerAutomation, requireFollow: true },
    ]);
    mockGetUserFollowStatus.mockResolvedValue(null);

    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockSendDirectMessageWithButton).toHaveBeenCalled();
    expect(mockSendDirectMessage).not.toHaveBeenCalled();
  });

  it("should skip and log when the workspace is over its monthly limit", async () => {
    mockReserveWorkspaceDMSend.mockResolvedValue({
      allowed: false,
      reserved: false,
      remaining: 0,
      limit: 2000,
      periodStart: usagePeriodStart,
    });

    const processor = getProcessor();
    await processor(createMockMessageJob());

    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockPrisma.dmLog.upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        create: expect.objectContaining({ status: "SKIPPED_PLAN_LIMIT" }),
      })
    );
  });

  it("should release the usage reservation and rethrow when the send fails", async () => {
    mockSendDirectMessage.mockRejectedValue(new Error("Meta is down"));

    const processor = getProcessor();
    await expect(processor(createMockMessageJob())).rejects.toThrow(
      "Meta is down"
    );

    expect(mockReleaseWorkspaceDMReservation).toHaveBeenCalledWith(
      "workspace_123",
      usagePeriodStart
    );
    expect(mockPrisma.dmLog.upsert).toHaveBeenCalledWith(
      expect.objectContaining({
        create: expect.objectContaining({ status: "FAILED" }),
      })
    );
  });
});

describe("DM Worker — waited button taps", () => {
  it("skips a tap that waited out a pause when the link was delivered after the tap", async () => {
    mockPrisma.automation.findFirst.mockResolvedValue({ ...mockAutomation, requireFollow: false });
    mockPrisma.dmLog.findUnique.mockResolvedValue({ status: "SENT", dmSentAt: new Date() });

    const processor = getProcessor();
    await processor({
      ...createMockPostbackJob({
        instagramAccountId: "ig_456",
        userId: "commenter_999",
        payload: "reveal:auto_789",
        deferrals: 1,
        firstSeenAt: Date.now() - 60 * 60_000,
      }),
    });

    expect(mockSendDirectMessage).not.toHaveBeenCalled();
    expect(mockSendDirectMessageWithLinkButton).not.toHaveBeenCalled();
  });

  it("still re-sends on a fresh tap (taps re-send on purpose)", async () => {
    mockPrisma.automation.findFirst.mockResolvedValue({ ...mockAutomation, requireFollow: false });
    mockPrisma.dmLog.findUnique.mockResolvedValue({ status: "SENT", dmSentAt: new Date() });

    const processor = getProcessor();
    await processor(createMockPostbackJob());

    expect(
      mockSendDirectMessage.mock.calls.length +
        mockSendDirectMessageWithLinkButton.mock.calls.length
    ).toBe(1);
  });
});

describe("DM Worker — hand-off cutoff", () => {
  it("only blocks comments first seen at or after the cutoff", () => {
    process.env.COMMENT_DM_CUTOFF = "2026-12-20T18:00:00Z";
    expect(isAfterCommentDmCutoff(new Date("2026-12-20T17:59:59Z"))).toBe(false);
    expect(isAfterCommentDmCutoff(new Date("2026-12-20T18:00:00Z"))).toBe(true);
    process.env.COMMENT_DM_CUTOFF = "off";
    expect(isAfterCommentDmCutoff(new Date("2030-01-01T00:00:00Z"))).toBe(false);
  });
});

describe("DM Worker — comment DM pause", () => {
  it("is on unless COMMENT_DMS_PAUSED turns it off", () => {
    delete process.env.COMMENT_DMS_PAUSED;
    expect(commentDmsPaused()).toBe(true);
    process.env.COMMENT_DMS_PAUSED = "off";
    expect(commentDmsPaused()).toBe(false);
  });

  it("sends no comment DM while paused but still answers button taps", async () => {
    process.env.COMMENT_DMS_PAUSED = "on";
    const processor = getProcessor();
    await processor(createMockJob());
    expect(mockSendPrivateReply).not.toHaveBeenCalled();
    expect(mockSendPrivateReplyWithButton).not.toHaveBeenCalled();
    expect(mockSendPrivateReplyWithLinkButton).not.toHaveBeenCalled();

    mockPrisma.automation.findFirst.mockResolvedValue({ ...mockAutomation, requireFollow: false });
    await processor(createMockPostbackJob());
    expect(
      mockSendDirectMessage.mock.calls.length +
        mockSendDirectMessageWithLinkButton.mock.calls.length
    ).toBe(1);
    process.env.COMMENT_DMS_PAUSED = "off";
  });
});
