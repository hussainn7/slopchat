import { Worker, type Job } from "bullmq";
import { randomUUID } from "node:crypto";
import {
  getDMQueue,
  getRedisConnection,
  MESSAGE_JOB_NAME,
  POSTBACK_JOB_NAME,
  FOLLOWUP_JOB_NAME,
  type DmQueueJob,
  type ProcessCommentJob,
  type ProcessMessageJob,
  type ProcessPostbackJob,
  type ProcessFollowUpJob,
  type DeferrableJob,
} from "./client";
import { prisma } from "@/lib/db/client";
import {
  MetaApiError,
  RateLimitError,
  TokenExpiredError,
  getUserFollowStatus,
  sendCommentReply,
  sendDirectMessage,
  sendDirectMessageWithButton,
  sendDirectMessageWithLinkButton,
  sendPrivateReply,
  sendPrivateReplyWithButton,
  sendPrivateReplyWithLinkButton,
} from "@/lib/meta/client";
import { decryptToken } from "@/lib/meta/oauth";
import { matchKeywords } from "@/lib/utils/keyword-matcher";
import {
  acquireSendPermit,
  scheduleRetrySlot,
  pausePublicReplies,
  publicRepliesPaused,
  markSendSucceeded,
  releaseSendPermit,
  getAccountCooldownMs,
  getBacklogMs,
  getScheduleShiftMs,
  hasCommentBooking,
  holdsCommentBooking,
  lockRecipient,
  releaseDMSlot,
  reserveDMSlot,
  reserveNoticeSlot,
  scheduleSendSlot,
  setAccountCooldown,
  setCommentBooking,
  recordThrottle,
  unlockRecipient,
  withJitter,
} from "@/lib/utils/rate-limiter";
import {
  releaseWorkspaceDMReservation,
  reserveWorkspaceDMSend,
} from "@/lib/billing/usage";
import { recordWorkerAlert } from "@/lib/ops/worker-health";
import { buildQueueNotice, queueNoticeEnabled } from "./queue-notice";
import {
  buildTrackedUrl,
  renderMessageWithTracking,
  renderMessageWithoutLink,
} from "@/lib/tracking/message";

const BACKOFF_DELAYS = [5 * 60 * 1000, 15 * 60 * 1000, 45 * 60 * 1000];

// Instagram accepts a private reply up to 7 days after the comment. Rate-limited
// comment DMs keep waiting for the next reset until just before that deadline.
export const PRIVATE_REPLY_WINDOW_MS = 7 * 24 * 60 * 60 * 1000 - 2 * 60 * 60 * 1000;
// Button taps, follow-ups and DM replies ride the 24-hour messaging window.
const MESSAGING_WINDOW_MS = 23 * 60 * 60 * 1000;

function resumeLabel(delayMs: number): string {
  return `${new Date(Date.now() + delayMs).toISOString().slice(11, 16)} UTC`;
}

function firstSeenAt(job: Job<DmQueueJob>): number {
  return job.data.firstSeenAt ?? job.timestamp;
}

/**
 * Re-add a job to run after `delayMs`. A fresh job id is needed: the current
 * job's id is still taken (it is active), and BullMQ ignores duplicate ids.
 */
async function deferJob(
  job: Job<DmQueueJob>,
  delayMs: number,
  extra: Partial<DeferrableJob> = {}
): Promise<void> {
  const data = {
    ...job.data,
    ...extra,
    firstSeenAt: firstSeenAt(job),
    deferrals: (job.data.deferrals ?? 0) + 1,
    ...("commentId" in job.data
      ? { requeueAttempt: (job.data.requeueAttempt ?? 0) + 1 }
      : {}),
  } as DmQueueJob;
  const baseId = String(job.id ?? job.name).replace(/_d\d+$/, "");
  await getDMQueue().add(job.name, data, {
    delay: delayMs,
    jobId: `${baseId}_d${Date.now()}`,
  });
}

/**
 * Hold a comment DM until the account can send again instead of dropping it.
 * The log stays PENDING with the expected send time, unless Instagram's
 * private-reply window will have closed by then.
 */
async function deferCommentForRateLimit(
  job: Job<ProcessCommentJob>,
  automationId: string,
  commentId: string,
  delayMs: number,
  reason: string,
  // False when the DM already went out and only the public reply is pending:
  // keep the SENT status, just come back later for the reply.
  dmPending: boolean = true,
  extra: Partial<DeferrableJob> = {}
): Promise<boolean> {
  const where = { automationId_commentId: { automationId, commentId } };
  if (!dmPending) {
    if (Date.now() + delayMs - firstSeenAt(job) <= PRIVATE_REPLY_WINDOW_MS) {
      await deferJob(job, delayMs, extra);
      return true;
    }
    return false;
  }
  if (Date.now() + delayMs - firstSeenAt(job) > PRIVATE_REPLY_WINDOW_MS) {
    await prisma.dmLog.update({
      where,
      data: {
        status: "FAILED",
        errorMessage: `${reason}; Instagram's 7-day private reply window closed before the limit reset`,
      },
    });
    return false;
  }
  // Enqueue first: if the log write fails afterwards the DM is still queued.
  await deferJob(job, delayMs, extra);
  await prisma.dmLog.update({
    where,
    data: {
      status: "PENDING",
      errorMessage: `${reason}; queued to send around ${resumeLabel(delayMs)}`,
    },
  });
  console.log(
    `[DM Worker] Deferred comment ${commentId} by ${Math.round(delayMs / 60_000)}m (${reason})`
  );
  return true;
}

/**
 * Book this comment the account's next free send time (never before
 * `minStartMs`) and wait for it. Bookings are FIFO and paced under the hourly
 * cap, so each waiting DM wakes once, in order, instead of every waiting DM
 * waking at each reset and fighting over the slots.
 */
async function queueCommentForSlot(
  job: Job<ProcessCommentJob>,
  automationId: string,
  commentId: string,
  minStartMs: number,
  reason: string,
  dmPending: boolean = true
): Promise<number | null> {
  const account = job.data.instagramAccountId;
  const [delayMs, shift] = await Promise.all([
    scheduleSendSlot(account, minStartMs),
    getScheduleShiftMs(account),
  ]);
  const bookingId = job.data.bookingId ?? randomUUID();
  await setCommentBooking(account, commentId, bookingId, delayMs + 2 * 60 * 60 * 1000);
  const deferred = await deferCommentForRateLimit(job, automationId, commentId, delayMs, reason, dmPending, {
    slotAt: Date.now() + delayMs,
    shiftSeen: shift,
    bookingId,
  });
  // null = not queued (Instagram's reply window would close first).
  return deferred ? delayMs : null;
}

/**
 * Tell a commenter publicly that their DM is queued behind Instagram's limit.
 * It doubles as the comment's public reply (publicReplySentAt), so a campaign
 * with public replies on doesn't spend a second call on it later. Best-effort:
 * capped per hour, skipped when the comment already has a reply, and never
 * blocks the DM.
 */
async function postQueuedNotice(
  accessToken: string,
  instagramAccountId: string,
  automationId: string,
  commentId: string,
  delayMs: number,
  alreadyReplied: boolean
): Promise<void> {
  if (alreadyReplied || !queueNoticeEnabled()) return;
  try {
    if (await publicRepliesPaused(instagramAccountId)) return;
    if (!(await reserveNoticeSlot(instagramAccountId))) return;
    await sendCommentReply(accessToken, commentId, buildQueueNotice(delayMs));
    await prisma.dmLog.update({
      where: { automationId_commentId: { automationId, commentId } },
      data: { publicReplySentAt: new Date(), publicReplyError: null },
    });
  } catch (error) {
    // Commenting is blocked/throttled: stop public replies for a while. DMs
    // are a separate limit and carry on.
    if (error instanceof RateLimitError) {
      await pausePublicReplies(instagramAccountId).catch(() => {});
      await recordThrottle(instagramAccountId, {
        ...(error.details ?? { code: error.code }),
        message: error.message,
        kind: "public-reply",
        pausedMs: 0,
      }).catch(() => {});
    }
    console.log("[DM Worker] Queued notice not posted:", formatError(error));
  }
}

/**
 * One DM per person per campaign. Returns why this comment should be skipped
 * because its author was already contacted, or null to go ahead.
 *  - Any SENT log for this campaign and person (another comment, a DM-keyword
 *    reply or a button reveal) means they already have it.
 *  - With `includeQueued`, another of their comments already waiting in line
 *    (PENDING with a live booking) also counts, so repeat comments don't each
 *    take a send slot. A PENDING row without a live booking is ignored, so a
 *    lost job can never strand the person.
 */
async function alreadyContacted(
  instagramAccountId: string,
  automationId: string,
  commenterId: string,
  commentId: string,
  includeQueued: boolean
): Promise<string | null> {
  // Evidence they were already messaged: a SENT log, any recorded send time,
  // or Instagram refusing a private reply because one was already delivered
  // for that comment (a DM that went out but wasn't logged as SENT).
  const sent = await prisma.dmLog.findFirst({
    where: {
      automationId,
      commenterId,
      commentId: { not: commentId },
      OR: [
        { status: "SENT" },
        { dmSentAt: { not: null } },
        { errorMessage: { contains: "invalid for a private reply" } },
      ],
    },
    select: { commentId: true },
  });
  if (sent) return "Already sent this person the DM for this campaign";
  if (!includeQueued) return null;

  const queued = await prisma.dmLog.findMany({
    where: {
      automationId,
      commenterId,
      status: "PENDING",
      commentId: { not: commentId },
      NOT: [
        { commentId: { startsWith: "reveal:" } },
        { commentId: { startsWith: "dm:" } },
      ],
    },
    select: { commentId: true },
    take: 5,
  });
  for (const other of queued) {
    if (await hasCommentBooking(instagramAccountId, other.commentId)) {
      return "This person's earlier comment is already in line for the DM";
    }
  }
  return null;
}

async function skipAsContacted(
  automationId: string,
  commentId: string,
  reason: string
): Promise<void> {
  await prisma.dmLog.update({
    where: { automationId_commentId: { automationId, commentId } },
    data: { status: "SKIPPED_DEDUP", errorMessage: reason },
  });
}

/**
 * This comment's send was throttled by Meta mid-flight. A DM that already had
 * a booked time slides back by the pause (like everyone queued behind it);
 * a fresh one books the first time after the pause.
 */
async function requeueAfterPause(
  job: Job<ProcessCommentJob>,
  automationId: string,
  commentId: string,
  pauseMs: number,
  reason: string,
  dmPending: boolean = true
): Promise<void> {
  if (job.data.slotAt === undefined) {
    await queueCommentForSlot(job, automationId, commentId, Date.now() + pauseMs, reason, dmPending);
    return;
  }
  const shift = await getScheduleShiftMs(job.data.instagramAccountId);
  const bookingId = job.data.bookingId ?? String(job.id);
  await setCommentBooking(job.data.instagramAccountId, commentId, bookingId, pauseMs + 2 * 60 * 60 * 1000);
  await deferCommentForRateLimit(job, automationId, commentId, pauseMs, reason, dmPending, {
    slotAt: Date.now() + pauseMs,
    shiftSeen: shift,
    bookingId,
  });
}

/** Meta throttled us: pause the whole account, return the wait (ms). */
async function pauseAccount(
  instagramAccountId: string,
  error: RateLimitError
): Promise<number> {
  const ms = await setAccountCooldown(instagramAccountId, error.retryAfterMs);
  await recordThrottle(instagramAccountId, {
    ...(error.details ?? { code: error.code }),
    message: error.message,
    pausedMs: ms,
  }).catch(() => {});
  console.warn(
    `[DM Worker] Instagram rate limit (${error.code}) on ${instagramAccountId}; pausing ${Math.round(ms / 60_000)}m`
  );
  return ms;
}

function formatError(error: unknown): string {
  if (error instanceof MetaApiError) {
    return `Meta API Error ${error.code}: ${error.message}`;
  }
  if (error instanceof Error) {
    return error.message;
  }
  return "Unknown error";
}

// Meta rejections that a plain-text retry cannot fix: the send was refused for
// the conversation, not for the button template. Retrying as text just burns
// the attempt and — worse — overwrites the real error with a misleading one
// ("invalid for a private reply", because the first attempt already used up the
// comment's single allowed private reply).
const NON_TEMPLATE_REJECTIONS = [
  /outside of allowed window/i,
  /invalid for a private reply/i,
  /requested user cannot be found/i,
];

function isTemplateRejection(error: unknown): boolean {
  if (error instanceof TokenExpiredError || error instanceof RateLimitError) {
    return false;
  }
  const message = error instanceof Error ? error.message : "";
  return !NON_TEMPLATE_REJECTIONS.some((pattern) => pattern.test(message));
}

/** Meta 2534014 — private reply via comment_id fails, but direct IGSID DM may work. */
function isUserNotFoundError(error: unknown): boolean {
  if (error instanceof MetaApiError && error.subcode === 2534014) return true;
  const message = error instanceof Error ? error.message : "";
  return /requested user cannot be found/i.test(message);
}

async function sendPrivateOrDirectText(
  accessToken: string,
  instagramAccountId: string,
  commentId: string,
  commenterId: string,
  message: string
): Promise<void> {
  try {
    await sendPrivateReply(accessToken, instagramAccountId, commentId, message);
  } catch (error) {
    if (!isUserNotFoundError(error)) throw error;
    console.log(
      `[DM Worker] Private reply failed (${formatError(error)}); falling back to direct DM`
    );
    await sendDirectMessage(accessToken, instagramAccountId, commenterId, message);
  }
}

async function sendPrivateOrDirectButton(
  accessToken: string,
  instagramAccountId: string,
  commentId: string,
  commenterId: string,
  text: string,
  buttonTitle: string,
  payload: string
): Promise<void> {
  try {
    await sendPrivateReplyWithButton(
      accessToken,
      instagramAccountId,
      commentId,
      text,
      buttonTitle,
      payload
    );
  } catch (error) {
    if (!isUserNotFoundError(error)) throw error;
    console.log(
      `[DM Worker] Private button reply failed (${formatError(error)}); falling back to direct DM`
    );
    await sendDirectMessageWithButton(
      accessToken,
      instagramAccountId,
      commenterId,
      text,
      buttonTitle,
      payload
    );
  }
}

async function sendPrivateOrDirectLinkButtons(
  accessToken: string,
  instagramAccountId: string,
  commentId: string,
  commenterId: string,
  text: string,
  buttons: { title: string; url: string }[]
): Promise<void> {
  try {
    await sendPrivateReplyWithLinkButton(
      accessToken,
      instagramAccountId,
      commentId,
      text,
      buttons
    );
  } catch (error) {
    if (!isUserNotFoundError(error)) throw error;
    console.log(
      `[DM Worker] Private link reply failed (${formatError(error)}); falling back to direct DM`
    );
    await sendDirectMessageWithLinkButton(
      accessToken,
      instagramAccountId,
      commenterId,
      text,
      buttons
    );
  }
}

type WorkerTrackedLink = {
  slug: string;
  label: string | null;
  destinationUrl: string;
};

/**
 * Build the tappable link buttons for a DM. The first link uses the campaign's
 * `linkButtonLabel`; each additional link uses its own stored `label`. Capped at
 * Meta's 3-button limit for a button template.
 */
function buildLinkButtons(
  trackedLinks: WorkerTrackedLink[],
  primaryLabel: string | null
): { title: string; url: string }[] {
  return trackedLinks.slice(0, 3).map((link, index) => ({
    url: buildTrackedUrl(link.slug),
    title: (index === 0 ? primaryLabel : link.label) || link.label || "Open link",
  }));
}

/**
 * Fallback text when Meta rejects the button template: render the primary link
 * inline, then append any extra tracked URLs on their own lines so no link is
 * lost.
 */
function buildInlineLinkFallback(
  message: string,
  commenterName: string | null | undefined,
  trackedLinks: WorkerTrackedLink[],
  bodyText: string
): string {
  const base =
    renderMessageWithTracking({ message, commenterName, trackedLinks }) ||
    bodyText;
  const extraUrls = trackedLinks.slice(1).map((link) => buildTrackedUrl(link.slug));
  return extraUrls.length > 0 ? `${base}\n${extraUrls.join("\n")}` : base;
}

type RevealAutomation = {
  dmMessage: string;
  linkButtonLabel: string | null;
  trackedLinks: WorkerTrackedLink[];
  instagramAccount: { instagramId: string };
};

/**
 * Deliver a campaign's reveal message as a direct message. Shared by the
 * button-tap (postback) path and the DM keyword-trigger path — both already
 * have an open conversation with the user, so neither uses a private reply.
 */
async function sendRevealDirectMessage(
  accessToken: string,
  automation: RevealAutomation,
  userId: string,
  commenterName: string | null,
  context: string
): Promise<void> {
  if (automation.trackedLinks.length === 0) {
    await sendDirectMessage(
      accessToken,
      automation.instagramAccount.instagramId,
      userId,
      renderMessageWithTracking({
        message: automation.dmMessage,
        commenterName,
        trackedLinks: automation.trackedLinks,
      })
    );
    return;
  }

  // Try button template first; if Meta rejects it, fall back to inline links.
  const bodyText =
    renderMessageWithoutLink({
      message: automation.dmMessage,
      commenterName,
    }) || "Here's your link:";
  const buttons = buildLinkButtons(
    automation.trackedLinks,
    automation.linkButtonLabel
  );

  try {
    await sendDirectMessageWithLinkButton(
      accessToken,
      automation.instagramAccount.instagramId,
      userId,
      bodyText,
      buttons
    );
  } catch (buttonError) {
    // A closed messaging window rejects the text retry too, so don't let it
    // overwrite the original error with a misleading one.
    if (!isTemplateRejection(buttonError)) throw buttonError;

    console.log(
      `[DM Worker] Button template rejected in ${context}, falling back to inline link:`,
      formatError(buttonError)
    );
    try {
      await sendDirectMessage(
        accessToken,
        automation.instagramAccount.instagramId,
        userId,
        buildInlineLinkFallback(
          automation.dmMessage,
          commenterName,
          automation.trackedLinks,
          bodyText
        )
      );
    } catch {
      throw buttonError;
    }
  }
}

/**
 * Comments first seen after this time are handled by another tool (LinkDM),
 * so they never get a comment DM from here. Override with COMMENT_DM_CUTOFF
 * (an ISO time), or set it to "off" to turn the cutoff off.
 */
const DEFAULT_COMMENT_DM_CUTOFF = "2026-12-20T18:00:00Z";
const HANDED_OFF_REASON =
  "Comment came in after the hand-off to another DM tool; not sent from here";

export function isAfterCommentDmCutoff(firstSeen: Date): boolean {
  const raw = process.env.COMMENT_DM_CUTOFF ?? DEFAULT_COMMENT_DM_CUTOFF;
  if (!raw || raw.toLowerCase() === "off") return false;
  const cutoff = Date.parse(raw);
  if (Number.isNaN(cutoff)) return false;
  return firstSeen.getTime() >= cutoff;
}

/**
 * The owner stopped the old comment queue (2026-12-21): comment DMs are not
 * sent from here at all right now. Rows are left as they are (PENDING stays
 * PENDING) so the queue can be picked up again later. Set COMMENT_DMS_PAUSED
 * to "off" to send comment DMs again. Button taps and DM replies are not
 * affected.
 */
const DEFAULT_COMMENT_DMS_PAUSED = "on";

export function commentDmsPaused(): boolean {
  const raw = (process.env.COMMENT_DMS_PAUSED ?? DEFAULT_COMMENT_DMS_PAUSED)
    .trim()
    .toLowerCase();
  return !["off", "false", "0", "no"].includes(raw);
}

async function processComment(job: Job<ProcessCommentJob>): Promise<void> {
  console.log(`[DM Worker] Starting to process comment: ${job.data.commentText} for reel ${job.data.mediaId}`);
  const {
    instagramAccountId,
    commentId,
    commentText,
    commenterId,
    commenterName,
    mediaId,
  } = job.data;

  // Never DM yourself — webhook/poll can still surface the account's own comments.
  if (commenterId === instagramAccountId) {
    console.log(`[DM Worker] Skipping own-account comment ${commentId}`);
    return;
  }

  const automations = await prisma.automation.findMany({
    where: {
      // Match campaigns bound to this specific post, plus any-post campaigns.
      OR: [{ postId: mediaId }, { matchAnyPost: true }],
      isActive: true,
      instagramAccount: {
        instagramId: instagramAccountId,
      },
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
  console.log(`[DM Worker] Found ${automations.length} potential campaigns for post ${mediaId}`);

  let matchFound = false;
  for (const automation of automations) {
    // "Any word" campaigns fire on every comment; otherwise require a keyword hit.
    const matchResult = automation.matchAnyWord
      ? { matched: true, matchedKeyword: null }
      : matchKeywords(
          commentText,
          automation.keywords,
          automation.wholeWordMatch
        );

    if (!matchResult.matched) {
      console.log(`[DM Worker] Automation ${automation.id} failed match against text "${commentText}"`);
      continue;
    }
    
    matchFound = true;
    console.log(`[DM Worker] Automation ${automation.id} matched!`);

    const existingLog = await prisma.dmLog.findUnique({
      where: {
        automationId_commentId: {
          automationId: automation.id,
          commentId,
        },
      },
    });

    const alreadyDmd = existingLog?.status === "SENT";
    const alreadyPublicReplied = Boolean(existingLog?.publicReplySentAt);
    const publicReplyDead = /does not exist|Unsupported post request|missing permissions/i.test(
      existingLog?.publicReplyError ?? ""
    );
    const needsDm = !alreadyDmd;

    // Skip only when there is genuinely nothing left to do. A comment whose DM
    // already sent but whose public reply never posted (e.g. it hit a rate
    // limit) must still come back so the public reply can be retried — unless
    // Meta already said the comment object is gone (deleted / no permission).
    if (existingLog?.status === "SKIPPED_PLAN_LIMIT") continue;

    // Comments first seen after the hand-off cutoff belong to another tool
    // (LinkDM). Never DM them from here, or the person could get two DMs.
    const firstSeen = existingLog?.createdAt ?? new Date();
    if (needsDm && isAfterCommentDmCutoff(firstSeen)) {
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: { automationId: automation.id, commentId },
        },
        create: {
          workspaceId: automation.workspaceId,
          automationId: automation.id,
          instagramAccountId: automation.instagramAccountId,
          commenterId,
          commenterName,
          commentText,
          commentId,
          matchedKeyword: matchResult.matchedKeyword,
          status: "SKIPPED_DEDUP",
          errorMessage: HANDED_OFF_REASON,
        },
        update: { status: "SKIPPED_DEDUP", errorMessage: HANDED_OFF_REASON },
      });
      continue;
    }

    // Comment DMs are paused by the owner: leave the row untouched so it can
    // be sent later, and send nothing now.
    if (needsDm && commentDmsPaused()) continue;

    if (
      alreadyDmd &&
      (alreadyPublicReplied ||
        !automation.publicReplyEnabled ||
        publicReplyDead)
    ) {
      continue;
    }
    // Don't keep DM-spamming the same comment after a permanent Meta refusal.
    if (
      existingLog?.status === "FAILED" &&
      /outside of allowed window/i.test(existingLog.errorMessage ?? "")
    ) {
      continue;
    }

    if (!automation.instagramAccount.accessToken) {
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId,
          },
        },
        create: {
          workspaceId: automation.workspaceId,
          automationId: automation.id,
          instagramAccountId: automation.instagramAccountId,
          commenterId,
          commenterName,
          commentText,
          commentId,
          matchedKeyword: matchResult.matchedKeyword,
          status: "FAILED",
          errorMessage: "No Instagram access token available",
        },
        update: {
          status: "FAILED",
          errorMessage: "No Instagram access token available",
        },
      });
      continue;
    }

    let accessToken: string;
    try {
      accessToken = decryptToken(automation.instagramAccount.accessToken);
    } catch {
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId,
          },
        },
        create: {
          workspaceId: automation.workspaceId,
          automationId: automation.id,
          instagramAccountId: automation.instagramAccountId,
          commenterId,
          commenterName,
          commentText,
          commentId,
          matchedKeyword: matchResult.matchedKeyword,
          status: "FAILED",
          errorMessage: "Failed to decrypt Instagram access token",
        },
        update: {
          status: "FAILED",
          errorMessage: "Failed to decrypt Instagram access token",
        },
      });
      continue;
    }

    // Ensure a log row exists before the public reply leg (which updates it).
    // Only (re)set PENDING when the DM will actually be attempted, so a prior
    // SENT is never clobbered while we come back just to retry the public reply.
    if (!existingLog) {
      await prisma.dmLog.create({
        data: {
          workspaceId: automation.workspaceId,
          automationId: automation.id,
          instagramAccountId: automation.instagramAccountId,
          commenterId,
          commenterName,
          commentText,
          commentId,
          matchedKeyword: matchResult.matchedKeyword,
          status: "PENDING",
          attempts: job.attemptsMade + 1,
        },
      });
    } else if (needsDm) {
      await prisma.dmLog.update({
        where: {
          automationId_commentId: { automationId: automation.id, commentId },
        },
        data: {
          status: "PENDING",
          attempts: job.attemptsMade + 1,
          matchedKeyword: matchResult.matchedKeyword,
          errorMessage: null,
        },
      });
    }

    // One DM per person per campaign: a repeat comment from someone who
    // already got it (or is already in line) is skipped, not queued.
    if (needsDm) {
      const contacted = await alreadyContacted(
        instagramAccountId,
        automation.id,
        commenterId,
        commentId,
        job.data.slotAt === undefined
      );
      if (contacted) {
        await skipAsContacted(automation.id, commentId, contacted);
        continue;
      }
    }

    // One job per comment in line. A job that was booked but isn't the
    // comment's owner is a duplicate (webhook retry / poll): drop it. An
    // unbooked job for a comment already in line is dropped too.
    if (job.data.slotAt !== undefined) {
      const bookingId = job.data.bookingId ?? String(job.id);
      if (!(await holdsCommentBooking(instagramAccountId, commentId, bookingId))) {
        console.log(`[DM Worker] Dropping duplicate job ${job.id} for comment ${commentId}`);
        return;
      }
      if (!job.data.bookingId) job.data.bookingId = bookingId;
    } else if (await hasCommentBooking(instagramAccountId, commentId)) {
      console.log(`[DM Worker] Comment ${commentId} already in line; dropping duplicate ${job.id}`);
      return;
    }

    // A DM waiting in line keeps its place: if the account was paused after
    // it booked its time, it slides back by the pause like everyone else.
    if (job.data.slotAt !== undefined) {
      const shift = await getScheduleShiftMs(instagramAccountId);
      const owedMs = shift - (job.data.shiftSeen ?? 0);
      if (owedMs > 0) {
        await deferCommentForRateLimit(
          job,
          automation.id,
          commentId,
          owedMs,
          "Instagram rate limit",
          needsDm,
          { slotAt: Date.now() + owedMs, shiftSeen: shift }
        );
        return;
      }
    }

    // Account paused after Meta throttled it: wait out the cooldown rather than
    // spend more calls (which would extend the throttle).
    const cooldownMs = await getAccountCooldownMs(instagramAccountId);
    if (cooldownMs > 0) {
      await queueCommentForSlot(
        job,
        automation.id,
        commentId,
        Date.now() + cooldownMs,
        "Instagram rate limit",
        needsDm
      );
      return;
    }

    // Others are already waiting: join the back of the line, don't cut in.
    if (job.data.slotAt === undefined) {
      const backlogMs = await getBacklogMs(instagramAccountId);
      if (backlogMs > 0) {
        const delayMs = await queueCommentForSlot(
          job,
          automation.id,
          commentId,
          0,
          "High volume, waiting in line",
          needsDm
        );
        if (needsDm && delayMs !== null) {
          await postQueuedNotice(
            accessToken,
            instagramAccountId,
            automation.id,
            commentId,
            delayMs,
            Boolean(existingLog?.publicReplySentAt)
          );
        }
        return;
      }
    }

    // Public reply leg — decoupled from the DM and posted first so a DM failure
    // (e.g. a non-follower whose messaging is restricted) never suppresses it.
    // Idempotent across retries via publicReplySentAt.
    const replyPool =
      automation.publicReplyMessages.length > 0
        ? automation.publicReplyMessages
        : automation.publicReplyMessage
          ? [automation.publicReplyMessage]
          : [];
    if (
      automation.publicReplyEnabled &&
      replyPool.length > 0 &&
      !existingLog?.publicReplySentAt &&
      !(await publicRepliesPaused(instagramAccountId))
    ) {
      try {
        const chosen = replyPool[Math.floor(Math.random() * replyPool.length)];
        const publicReply = renderMessageWithTracking({
          message: chosen,
          commenterName,
          trackedLinks: automation.trackedLinks,
        });
        await sendCommentReply(accessToken, commentId, publicReply);
        await prisma.dmLog.update({
          where: {
            automationId_commentId: { automationId: automation.id, commentId },
          },
          data: { publicReplySentAt: new Date(), publicReplyError: null },
        });
      } catch (error) {
        console.error(
          "[DM Worker] Public comment reply failed:",
          formatError(error)
        );
        await prisma.dmLog
          .update({
            where: {
              automationId_commentId: { automationId: automation.id, commentId },
            },
            data: { publicReplyError: formatError(error) },
          })
          .catch(() => {});
        // Commenting blocked/throttled: pause public replies only and go on
        // to the DM, which is a separate limit.
        if (error instanceof RateLimitError) {
          await pausePublicReplies(instagramAccountId).catch(() => {});
          await recordThrottle(instagramAccountId, {
            ...(error.details ?? { code: error.code }),
            message: error.message,
            kind: "public-reply",
            pausedMs: 0,
          }).catch(() => {});
        }
      }
    }

    // DM already sent on an earlier pass; the public reply retry above was all
    // this run needed. Don't re-send the DM.
    if (!needsDm) continue;

    // Meta allows exactly ONE private reply per comment, ever — across every
    // campaign. When several campaigns match the same comment (duplicated
    // campaigns, or an any-post campaign overlapping a post-specific one), only
    // the first can deliver; the rest would fail with "The comment is invalid
    // for a private reply". Skip them explicitly instead of burning an API call
    // and logging a failure the user can do nothing about. The public reply
    // above still goes out per campaign — only the DM leg is deduped.
    const privateReplyUsedBy = await prisma.dmLog.findFirst({
      where: {
        commentId,
        status: "SENT",
        automationId: { not: automation.id },
      },
      select: { automation: { select: { name: true } } },
    });
    if (privateReplyUsedBy) {
      await prisma.dmLog.update({
        where: {
          automationId_commentId: { automationId: automation.id, commentId },
        },
        data: {
          status: "SKIPPED_DEDUP",
          matchedKeyword: matchResult.matchedKeyword,
          errorMessage: `Another campaign (${privateReplyUsedBy.automation?.name ?? "unknown"}) already sent the one private reply Instagram allows for this comment`,
        },
      });
      continue;
    }

    const usage = await reserveWorkspaceDMSend(automation.workspaceId);
    if (!usage.allowed) {
      await prisma.dmLog.update({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId,
          },
        },
        data: {
          status: "SKIPPED_PLAN_LIMIT",
          matchedKeyword: matchResult.matchedKeyword,
          errorMessage: `Monthly DM limit reached (${usage.limit})`,
        },
      });
      continue;
    }

    let rateLimit;
    try {
      rateLimit = await reserveDMSlot(instagramAccountId);
    } catch (error) {
      await releaseWorkspaceDMReservation(
        automation.workspaceId,
        usage.periodStart
      );
      await prisma.dmLog.update({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId,
          },
        },
        data: {
          status: "FAILED",
          attempts: job.attemptsMade + 1,
          errorMessage: formatError(error),
        },
      });
      throw error;
    }

    if (!rateLimit.allowed) {
      await releaseWorkspaceDMReservation(
        automation.workspaceId,
        usage.periodStart
      );
      // Never drop it: book a send time after the hourly window resets.
      const delayMs = await queueCommentForSlot(
        job,
        automation.id,
        commentId,
        Date.now() + rateLimit.requeueDelayMs,
        "Hourly DM limit reached"
      );
      if (delayMs === null) return;
      // The public reply leg above may have just posted the campaign's reply.
      const replied = await prisma.dmLog.findUnique({
        where: { automationId_commentId: { automationId: automation.id, commentId } },
        select: { publicReplySentAt: true },
      });
      await postQueuedNotice(
        accessToken,
        instagramAccountId,
        automation.id,
        commentId,
        delayMs,
        Boolean(replied?.publicReplySentAt)
      );
      return;
    }

    // Final guard right before sending: re-check that this person hasn't been
    // DM'd for this campaign meanwhile, and hold a short per-person lock so two
    // of their comments can't send at the same moment.
    const contactedNow = await alreadyContacted(
      instagramAccountId,
      automation.id,
      commenterId,
      commentId,
      false
    );
    if (contactedNow) {
      await releaseWorkspaceDMReservation(automation.workspaceId, usage.periodStart);
      await releaseDMSlot(instagramAccountId).catch(() => {});
      await skipAsContacted(automation.id, commentId, contactedNow);
      continue;
    }
    // Right after a pause only one test DM goes first; the rest wait for it.
    if (!(await acquireSendPermit(instagramAccountId))) {
      await releaseWorkspaceDMReservation(automation.workspaceId, usage.periodStart);
      await releaseDMSlot(instagramAccountId).catch(() => {});
      // Take a turn in line rather than polling every few seconds.
      await deferJob(job, await scheduleRetrySlot(instagramAccountId));
      return;
    }
    if (!(await lockRecipient(instagramAccountId, automation.id, commenterId))) {
      await releaseSendPermit(instagramAccountId).catch(() => {});
      // Another comment of theirs is mid-send; look again in a minute (it will
      // then see that DM as SENT and skip).
      await releaseWorkspaceDMReservation(automation.workspaceId, usage.periodStart);
      await releaseDMSlot(instagramAccountId).catch(() => {});
      await deferJob(job, 60_000);
      return;
    }

    // With an opening DM, the private reply is a button message; tapping it
    // fires a postback that delivers the reveal (see processPostback). Without
    // one, we send the reveal text directly as today.
    const useOpeningDm =
      automation.openingDmEnabled &&
      Boolean(automation.openingDmMessage) &&
      Boolean(automation.openingDmButtonLabel);

    // Follow-gating: the link is revealed only after a follow. When an opening
    // DM is enabled it comes FIRST, and its button routes into the follow check
    // (opening DM → follow gate → link). Without an opening DM, we check follow
    // status at comment time: confirmed followers get the link now, everyone
    // else gets the "follow me first" prompt (re-verified on tap).
    let sendFollowPrompt = false;
    if (automation.requireFollow && !useOpeningDm) {
      const alreadyFollows = await getUserFollowStatus(accessToken, commenterId);
      sendFollowPrompt = alreadyFollows !== true;
    }

    try {
      if (useOpeningDm) {
        const openingText = renderMessageWithTracking({
          message: automation.openingDmMessage as string,
          commenterName,
          trackedLinks: [],
        });
        await sendPrivateOrDirectButton(
          accessToken,
          automation.instagramAccount.instagramId,
          commentId,
          commenterId,
          openingText,
          automation.openingDmButtonLabel as string,
          automation.requireFollow
            ? `followcheck:${automation.id}`
            : `reveal:${automation.id}`
        );
      } else if (sendFollowPrompt) {
        const promptText = renderMessageWithoutLink({
          message:
            automation.followPromptMessage ||
            "quick favor before i send your link. i don't make any money from this, it's free. if you want to support me, just don't unfollow after, and star the repo on github if it helps you. tap the button once you're following and i'll send it over",
          commenterName,
        });
        await sendPrivateOrDirectButton(
          accessToken,
          automation.instagramAccount.instagramId,
          commentId,
          commenterId,
          promptText,
          automation.followPromptButtonLabel || "i'm following",
          `followcheck:${automation.id}`
        );
      } else if (automation.trackedLinks.length > 0) {
        // Try button template first; if Meta rejects it, fall back to inline links.
        const bodyText =
          renderMessageWithoutLink({
            message: automation.dmMessage,
            commenterName,
          }) || "Here's your link:";
        const buttons = buildLinkButtons(
          automation.trackedLinks,
          automation.linkButtonLabel
        );

        try {
          await sendPrivateOrDirectLinkButtons(
            accessToken,
            automation.instagramAccount.instagramId,
            commentId,
            commenterId,
            bodyText,
            buttons
          );
        } catch (buttonError) {
          // Only a template rejection is worth retrying as text. Anything else
          // (closed window, comment already replied to) fails the same way and
          // would replace the real error with a misleading one.
          if (!isTemplateRejection(buttonError)) throw buttonError;

          console.log(
            "[DM Worker] Button template rejected, falling back to inline link:",
            formatError(buttonError)
          );
          const fallbackMessage = buildInlineLinkFallback(
            automation.dmMessage,
            commenterName,
            automation.trackedLinks,
            bodyText
          );
          try {
            await sendPrivateOrDirectText(
              accessToken,
              automation.instagramAccount.instagramId,
              commentId,
              commenterId,
              fallbackMessage
            );
          } catch {
            // The first attempt consumed the comment's single private reply, so
            // this one reports "invalid for a private reply" no matter what the
            // underlying problem was. Surface the original rejection instead.
            throw buttonError;
          }
        }
      } else {
        const dmMessage = renderMessageWithTracking({
          message: automation.dmMessage,
          commenterName,
          trackedLinks: automation.trackedLinks,
        });
        await sendPrivateOrDirectText(
          accessToken,
          automation.instagramAccount.instagramId,
          commentId,
          commenterId,
          dmMessage
        );
      }

      await prisma.dmLog.update({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId,
          },
        },
        data: {
          status: "SENT",
          dmSentAt: new Date(),
          errorMessage: null,
        },
      });
      // Got through: the account isn't throttled, open the line back up.
      await markSendSucceeded(instagramAccountId).catch(() => {});
    } catch (error) {
      await releaseWorkspaceDMReservation(
        automation.workspaceId,
        usage.periodStart
      );
      // Nothing was delivered, so don't let it count against the hourly cap,
      // and let this person's other comment (if any) try.
      await releaseDMSlot(instagramAccountId).catch(() => {});
      await unlockRecipient(instagramAccountId, automation.id, commenterId).catch(() => {});
      // A non-throttle failure says nothing about the limit: let the next DM
      // try. (A throttle sets a new pause below, which keeps probation on.)
      if (!(error instanceof RateLimitError)) {
        await releaseSendPermit(instagramAccountId).catch(() => {});
      }

      if (error instanceof RateLimitError) {
        const ms = await pauseAccount(instagramAccountId, error);
        await requeueAfterPause(
          job,
          automation.id,
          commentId,
          ms,
          `Instagram rate limit (${error.code})`
        );
        return;
      }

      await prisma.dmLog.update({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId,
          },
        },
        data: {
          status: "FAILED",
          attempts: job.attemptsMade + 1,
          errorMessage: formatError(error),
        },
      });
      throw error;
    }
  }
}

/**
 * Deliver the reveal message after a user taps an opening DM's button.
 * The postback payload is `reveal:<automationId>`; the sender is the user's
 * IGSID (same id as their comment author id), which we DM directly.
 */
async function processPostback(job: Job<ProcessPostbackJob>): Promise<void> {
  const { instagramAccountId, userId, payload, fallback } = job.data;

  const isFollowCheck = payload.startsWith("followcheck:");
  if (!isFollowCheck && !payload.startsWith("reveal:")) return;
  const automationId = payload.slice(
    isFollowCheck ? "followcheck:".length : "reveal:".length
  );

  const automation = await prisma.automation.findFirst({
    where: { id: automationId, isActive: true },
    include: {
      instagramAccount: true,
      workspace: true,
      trackedLinks: {
        select: { slug: true, label: true, destinationUrl: true },
        orderBy: { createdAt: "asc" },
      },
    },
  });

  if (
    !automation ||
    automation.instagramAccount.instagramId !== instagramAccountId ||
    !automation.instagramAccount.accessToken
  ) {
    return;
  }

  // Duplicate sends are enabled: every button tap re-sends the reveal
  // instead of only firing once per person.
  const dedupeId = `reveal:${userId}`;

  // A tap that had to wait out a rate limit is skipped if the link already
  // reached this person after the tap (several taps during a pause would
  // otherwise all deliver at once when it lifts).
  const deferred = (job.data.deferrals ?? 0) > 0;
  if (fallback || deferred) {
    const existingReveal = await prisma.dmLog.findUnique({
      where: {
        automationId_commentId: {
          automationId: automation.id,
          commentId: dedupeId,
        },
      },
    });
    if (existingReveal?.status === "SENT") {
      if (fallback) return;
      const sentAt = existingReveal.dmSentAt?.getTime() ?? 0;
      if (sentAt >= firstSeenAt(job)) return;
    }
  }

  // Personalize {username} from the opening DM log for this user, if present.
  const openingLog = await prisma.dmLog.findFirst({
    where: { automationId: automation.id, commenterId: userId },
    select: { commenterName: true },
  });
  const commenterName = openingLog?.commenterName ?? null;

  let accessToken: string;
  try {
    accessToken = decryptToken(automation.instagramAccount.accessToken);
  } catch {
    return;
  }

  // Follow-gate: before revealing the link, verify the user follows. On a
  // `followcheck:` tap a non-follower gets the prompt again (no quota spent);
  // on a read fallback a non-follower is silently skipped — the gate must not
  // be bypassable by just reading the DM and waiting. Following, or
  // unverifiable (null), falls through and delivers the link — fail-open so a
  // real follower is never trapped.
  if ((isFollowCheck || fallback) && automation.requireFollow) {
    const follows = await getUserFollowStatus(accessToken, userId);
    if (follows === false) {
      if (fallback) return;
      const promptText = renderMessageWithoutLink({
        message:
          automation.followPromptMessage ||
          "quick favor before i send your link. i don't make any money from this, it's free. if you want to support me, just don't unfollow after, and star the repo on github if it helps you. tap the button once you're following and i'll send it over",
        commenterName,
      });
      try {
        await sendDirectMessageWithButton(
          accessToken,
          automation.instagramAccount.instagramId,
          userId,
          promptText,
          automation.followPromptButtonLabel || "i'm following",
          `followcheck:${automation.id}`
        );
      } catch (error) {
        console.log(
          "[DM Worker] Failed to re-send follow prompt:",
          formatError(error)
        );
      }
      return;
    }
  }

  const usage = await reserveWorkspaceDMSend(automation.workspaceId);
  if (!usage.allowed) {
    await prisma.dmLog.upsert({
      where: {
        automationId_commentId: { automationId: automation.id, commentId: dedupeId },
      },
      create: {
        workspaceId: automation.workspaceId,
        automationId: automation.id,
        instagramAccountId: automation.instagramAccountId,
        commenterId: userId,
        commenterName,
        commentText: "(button tap)",
        commentId: dedupeId,
        status: "SKIPPED_PLAN_LIMIT",
        errorMessage: `Monthly DM limit reached (${usage.limit})`,
      },
      update: { status: "SKIPPED_PLAN_LIMIT" },
    });
    return;
  }

  try {
    await sendRevealDirectMessage(
      accessToken,
      automation,
      userId,
      commenterName,
      "postback"
    );
    // Optional appreciation follow-up: once the link has been delivered, send a
    // short thank-you. It is scheduled as its own delayed job so it can go out
    // some minutes later (followUpDelayMinutes) rather than immediately. The
    // deterministic job id dedupes repeat button taps to one follow-up per user.
    if (automation.followUpEnabled && automation.followUpMessage?.trim()) {
      const delayMs =
        Math.max(0, automation.followUpDelayMinutes ?? 0) * 60_000;
      // The link is already delivered: a queue outage here only loses the
      // optional thank-you, so it must not mark this tap FAILED.
      try {
        await getDMQueue().add(
          FOLLOWUP_JOB_NAME,
          {
            instagramAccountId: automation.instagramAccount.instagramId,
            userId,
            automationId: automation.id,
            commenterName,
          },
          {
            delay: delayMs,
            jobId: `followup_${automation.id}_${userId}`,
          }
        );
      } catch (error) {
        console.log(
          "[DM Worker] Could not schedule follow-up:",
          formatError(error)
        );
      }
    }
    await prisma.dmLog.upsert({
      where: {
        automationId_commentId: { automationId: automation.id, commentId: dedupeId },
      },
      create: {
        workspaceId: automation.workspaceId,
        automationId: automation.id,
        instagramAccountId: automation.instagramAccountId,
        commenterId: userId,
        commenterName,
        commentText: "(button tap)",
        commentId: dedupeId,
        status: "SENT",
        dmSentAt: new Date(),
      },
      update: { status: "SENT", dmSentAt: new Date(), errorMessage: null },
    });
  } catch (error) {
    await releaseWorkspaceDMReservation(automation.workspaceId, usage.periodStart);
    // Throttled, not refused: processJob pauses the account and retries later.
    if (error instanceof RateLimitError) throw error;

    // The read fallback is speculative: it only runs when the user read the
    // opening DM and never tapped the button, which means they never messaged
    // us, which means the 24-hour window is closed and Meta rejects the send
    // ("outside of allowed window"). That is the expected outcome here, not a
    // failure the user can act on — so don't log it as FAILED and don't retry
    // it against a window that cannot reopen on its own. It still delivers in
    // the case that does work: the user replied by typing instead of tapping.
    if (fallback) {
      console.log(
        "[DM Worker] Read fallback not delivered (messaging window closed):",
        formatError(error)
      );
      return;
    }

    await prisma.dmLog.upsert({
      where: {
        automationId_commentId: { automationId: automation.id, commentId: dedupeId },
      },
      create: {
        workspaceId: automation.workspaceId,
        automationId: automation.id,
        instagramAccountId: automation.instagramAccountId,
        commenterId: userId,
        commenterName,
        commentText: "(button tap)",
        commentId: dedupeId,
        status: "FAILED",
        errorMessage: formatError(error),
      },
      update: { status: "FAILED", errorMessage: formatError(error) },
    });
    throw error;
  }
}

/**
 * Send the scheduled appreciation follow-up. Runs after its delay elapses.
 * Best-effort: if the message can't be delivered (e.g. the 24-hour messaging
 * window closed because the delay was long), it is logged, not retried forever.
 */
async function processFollowUp(job: Job<ProcessFollowUpJob>): Promise<void> {
  const { instagramAccountId, userId, automationId, commenterName } = job.data;

  const automation = await prisma.automation.findFirst({
    where: { id: automationId, isActive: true },
    include: { instagramAccount: true },
  });

  if (
    !automation ||
    !automation.followUpEnabled ||
    !automation.followUpMessage?.trim() ||
    automation.instagramAccount.instagramId !== instagramAccountId ||
    !automation.instagramAccount.accessToken
  ) {
    return;
  }

  let accessToken: string;
  try {
    accessToken = decryptToken(automation.instagramAccount.accessToken);
  } catch {
    return;
  }

  try {
    await sendDirectMessage(
      accessToken,
      automation.instagramAccount.instagramId,
      userId,
      renderMessageWithoutLink({
        message: automation.followUpMessage,
        commenterName: commenterName ?? null,
      })
    );
  } catch (error) {
    if (error instanceof RateLimitError) throw error;
    console.log(
      "[DM Worker] Failed to send follow-up message:",
      formatError(error)
    );
  }
}

/**
 * Reply to an inbound DM whose text matches a campaign's keywords.
 *
 * The user has messaged us, so the conversation is already open: this path
 * skips the opening DM (which exists to work around private-reply limits from
 * comments) and delivers the reveal directly, honouring the follow gate.
 * Dedup is per inbound message id, so each message triggers at most one reply.
 */
async function processMessage(job: Job<ProcessMessageJob>): Promise<void> {
  const { instagramAccountId, messageId, messageText, senderId } = job.data;

  const automations = await prisma.automation.findMany({
    where: {
      dmTriggerEnabled: true,
      isActive: true,
      instagramAccount: { instagramId: instagramAccountId },
    },
    include: {
      instagramAccount: true,
      workspace: true,
      trackedLinks: {
        select: { slug: true, label: true, destinationUrl: true },
        orderBy: { createdAt: "asc" },
      },
    },
    orderBy: { createdAt: "asc" },
  });

  const dedupeId = `dm:${messageId}`;

  for (const automation of automations) {
    const matchResult = automation.matchAnyWord
      ? { matched: true, matchedKeyword: null }
      : matchKeywords(
          messageText,
          automation.keywords,
          automation.wholeWordMatch
        );

    if (!matchResult.matched) continue;

    const existingLog = await prisma.dmLog.findUnique({
      where: {
        automationId_commentId: {
          automationId: automation.id,
          commentId: dedupeId,
        },
      },
    });

    // Already replied to this message (or deliberately skipped it) — a retry
    // of the job must not send a second DM.
    if (
      existingLog?.status === "SENT" ||
      existingLog?.status === "SKIPPED_PLAN_LIMIT"
    ) {
      continue;
    }

    // A keyword DM that had to wait out a rate limit is skipped if this person
    // already got this campaign's DM after they sent it (several "keyword"
    // messages during a pause would otherwise all be answered at once).
    if ((job.data.deferrals ?? 0) > 0) {
      const answered = await prisma.dmLog.findFirst({
        where: {
          automationId: automation.id,
          commenterId: senderId,
          status: "SENT",
          dmSentAt: { gte: new Date(firstSeenAt(job)) },
        },
        select: { id: true },
      });
      if (answered) continue;
    }

    const logBase = {
      workspaceId: automation.workspaceId,
      automationId: automation.id,
      instagramAccountId: automation.instagramAccountId,
      commenterId: senderId,
      commentText: messageText,
      commentId: dedupeId,
      matchedKeyword: matchResult.matchedKeyword,
    };

    if (!automation.instagramAccount.accessToken) {
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId: dedupeId,
          },
        },
        create: {
          ...logBase,
          status: "FAILED",
          errorMessage: "No Instagram access token available",
        },
        update: {
          status: "FAILED",
          errorMessage: "No Instagram access token available",
        },
      });
      continue;
    }

    let accessToken: string;
    try {
      accessToken = decryptToken(automation.instagramAccount.accessToken);
    } catch {
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId: dedupeId,
          },
        },
        create: {
          ...logBase,
          status: "FAILED",
          errorMessage: "Failed to decrypt Instagram access token",
        },
        update: {
          status: "FAILED",
          errorMessage: "Failed to decrypt Instagram access token",
        },
      });
      continue;
    }

    // Reuse a name captured on an earlier interaction so {username} still
    // renders — the messages webhook carries only the sender's IGSID.
    const priorLog = await prisma.dmLog.findFirst({
      where: { automationId: automation.id, commenterId: senderId },
      select: { commenterName: true },
    });
    const commenterName = priorLog?.commenterName ?? null;

    // Follow gate: anyone not confirmed as a follower gets the prompt instead of
    // the link, with the same `followcheck:` button that re-verifies on tap.
    // `null` (unverifiable) prompts too — this is first contact, exactly like a
    // comment, so it follows processComment's fail-closed rule rather than the
    // postback path's fail-open one. Fail-open is only safe after a tap, where
    // the user has already claimed to follow; here it would hand the link to
    // anyone whose status the API happens not to resolve.
    let sendFollowPrompt = false;
    if (automation.requireFollow) {
      const follows = await getUserFollowStatus(accessToken, senderId);
      sendFollowPrompt = follows !== true;
    }

    const usage = await reserveWorkspaceDMSend(automation.workspaceId);
    if (!usage.allowed) {
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId: dedupeId,
          },
        },
        create: {
          ...logBase,
          status: "SKIPPED_PLAN_LIMIT",
          errorMessage: `Monthly DM limit reached (${usage.limit})`,
        },
        update: {
          status: "SKIPPED_PLAN_LIMIT",
          errorMessage: `Monthly DM limit reached (${usage.limit})`,
        },
      });
      continue;
    }

    try {
      if (sendFollowPrompt) {
        const promptText = renderMessageWithoutLink({
          message:
            automation.followPromptMessage ||
            "Almost there! Follow me and tap the button below to grab your link 💛",
          commenterName,
        });
        await sendDirectMessageWithButton(
          accessToken,
          automation.instagramAccount.instagramId,
          senderId,
          promptText,
          automation.followPromptButtonLabel || "I'm following ✅",
          `followcheck:${automation.id}`
        );
      } else {
        await sendRevealDirectMessage(
          accessToken,
          automation,
          senderId,
          commenterName,
          "message trigger"
        );

        // The link has been delivered, so the appreciation follow-up applies
        // here exactly as it does after a button tap. Not scheduled behind the
        // follow prompt — no link went out yet in that branch.
        if (automation.followUpEnabled && automation.followUpMessage?.trim()) {
          await getDMQueue().add(
            FOLLOWUP_JOB_NAME,
            {
              instagramAccountId: automation.instagramAccount.instagramId,
              userId: senderId,
              automationId: automation.id,
              commenterName,
            },
            {
              delay: Math.max(0, automation.followUpDelayMinutes ?? 0) * 60_000,
              jobId: `followup_${automation.id}_${senderId}`,
            }
          );
        }
      }

      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId: dedupeId,
          },
        },
        create: {
          ...logBase,
          commenterName,
          status: "SENT",
          dmSentAt: new Date(),
        },
        update: {
          status: "SENT",
          dmSentAt: new Date(),
          errorMessage: null,
        },
      });
    } catch (error) {
      await releaseWorkspaceDMReservation(
        automation.workspaceId,
        usage.periodStart
      );
      if (error instanceof RateLimitError) throw error;
      await prisma.dmLog.upsert({
        where: {
          automationId_commentId: {
            automationId: automation.id,
            commentId: dedupeId,
          },
        },
        create: {
          ...logBase,
          commenterName,
          status: "FAILED",
          attempts: job.attemptsMade + 1,
          errorMessage: formatError(error),
        },
        update: {
          status: "FAILED",
          attempts: job.attemptsMade + 1,
          errorMessage: formatError(error),
        },
      });
      throw error;
    }
  }
}

/**
 * Button taps, follow-ups and DM replies: if the account is paused (or Meta
 * throttles this send), re-run the job after the cooldown instead of failing.
 * Comment jobs handle this inline so their DmLog shows the expected send time.
 */
/** Back-off for a throttled DM in an open conversation. */
const DM_RETRY_MS = 2 * 60_000;

async function runWhenAccountReady(
  job: Job<DmQueueJob>,
  run: () => Promise<void>
): Promise<void> {
  // These are ordinary DMs inside an open conversation (button taps, follow-ups,
  // DM keywords). Meta's comment-reply throttle doesn't apply to them, so they
  // don't wait for the comment pause, and a throttle here doesn't pause the
  // comment queue either: just this job backs off.
  const { instagramAccountId } = job.data;
  const expired = () => Date.now() - firstSeenAt(job) > MESSAGING_WINDOW_MS;

  try {
    await run();
  } catch (error) {
    if (!(error instanceof RateLimitError)) throw error;
    await recordThrottle(instagramAccountId, {
      ...(error.details ?? { code: error.code }),
      message: error.message,
      kind: job.name,
      pausedMs: 0,
    }).catch(() => {});
    if (expired()) {
      console.warn(`[DM Worker] Dropping ${job.id}: messaging window closed while rate limited`);
      return;
    }
    await deferJob(job, withJitter(error.retryAfterMs ?? DM_RETRY_MS));
  }
}

/**
 * Handle a button tap right away, without the queue. The webhook uses this
 * when Redis is down, so a tap still gets its reply. A RateLimitError is
 * thrown to the caller (there is no queue to retry it later).
 */
export async function handlePostbackDirect(
  data: ProcessPostbackJob
): Promise<void> {
  const now = Date.now();
  const job = {
    id: `direct_${data.userId}_${now}`,
    name: POSTBACK_JOB_NAME,
    data: { ...data, firstSeenAt: data.firstSeenAt ?? now },
    timestamp: now,
  } as unknown as Job<ProcessPostbackJob>;
  await processPostback(job);
}

async function processJob(job: Job<DmQueueJob>): Promise<void> {
  if (job.name === POSTBACK_JOB_NAME) {
    return runWhenAccountReady(job, () =>
      processPostback(job as Job<ProcessPostbackJob>)
    );
  }
  if (job.name === FOLLOWUP_JOB_NAME) {
    return runWhenAccountReady(job, () =>
      processFollowUp(job as Job<ProcessFollowUpJob>)
    );
  }
  if (job.name === MESSAGE_JOB_NAME) {
    return runWhenAccountReady(job, () =>
      processMessage(job as Job<ProcessMessageJob>)
    );
  }
  return processComment(job as Job<ProcessCommentJob>);
}

async function recordWorkerFailure(
  job: Job<DmQueueJob> | undefined,
  error: Error
) {
  try {
    const instagramAccountId = job?.data.instagramAccountId;
    const commentId =
      job && "commentId" in job.data ? job.data.commentId : null;
    const account = instagramAccountId
      ? await prisma.instagramAccount.findUnique({
          where: { instagramId: instagramAccountId },
          select: { workspaceId: true },
        })
      : null;

    await prisma.operationalEvent.create({
      data: {
        workspaceId: account?.workspaceId ?? null,
        source: "WORKER",
        level: "ERROR",
        message: `DM worker job ${job?.id ?? "unknown"} failed: ${error.message}`,
        payload: {
          jobId: job?.id ?? null,
          attemptsMade: job?.attemptsMade ?? null,
          instagramAccountId: instagramAccountId ?? null,
          commentId,
        },
      },
    });

    await recordWorkerAlert({
      level: "error",
      message: error.message,
      jobId: job?.id,
      instagramAccountId,
      commentId: commentId ?? undefined,
    });
  } catch (recordError) {
    console.error(
      "[DM Worker] Failed to record worker failure:",
      formatError(recordError)
    );
  }
}

export function createDMWorker(): Worker<DmQueueJob> {
  const worker = new Worker<DmQueueJob>(
    "dm-processing",
    processJob,
    {
      connection: getRedisConnection(),
      concurrency: 5,
      // Optimize for Upstash (pay-per-request):
      // drainDelay (seconds) dictates how long the worker blocks waiting for a job.
      // stalledInterval (ms) dictates how often it runs the stalled-job check script.
      drainDelay: 60,
      stalledInterval: 300_000,
      settings: {
        backoffStrategy: (attemptsMade: number) =>
          BACKOFF_DELAYS[Math.min(attemptsMade - 1, BACKOFF_DELAYS.length - 1)],
      },
    }
  );

  worker.on("completed", (job) => {
    console.log(`[DM Worker] Job ${job.id} completed`);
  });

  worker.on("failed", (job, err) => {
    console.error(
      `[DM Worker] Job ${job?.id} failed (attempt ${job?.attemptsMade}):`,
      err.message
    );
    void recordWorkerFailure(job, err);
  });

  worker.on("error", (err) => {
    console.error("[DM Worker] Worker error:", err.message);
    void prisma.operationalEvent
      .create({
        data: {
          source: "WORKER",
          level: "ERROR",
          message: `DM worker process error: ${err.message}`,
          payload: { name: err.name },
        },
      })
      .catch((recordError) => {
        console.error(
          "[DM Worker] Failed to record worker process error:",
          formatError(recordError)
        );
      });
  });

  return worker;
}

