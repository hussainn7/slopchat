import { prisma } from "@/lib/db/client";
import { getDMQueue } from "@/lib/queue/client";

// Instagram accepts a private reply up to 7 days after the comment.
const PRIVATE_REPLY_WINDOW_MS = 7 * 24 * 60 * 60 * 1000 - 2 * 60 * 60 * 1000;

// Meta's "too many calls" codes, as formatError() writes them into DmLog.
const RATE_LIMIT_ERROR_MARKERS = [4, 17, 32, 368, 613, 80002, 80006].map(
  (code) => `Meta API Error ${code}:`
);

/**
 * Re-queue comment DMs that an earlier version gave up on because of a rate
 * limit (SKIPPED_RATE_LIMIT, or FAILED with a Meta throttling code). Throttled
 * calls are never executed by Meta, so the comment's one private reply is
 * still unused and the DM can go out now — as long as the comment is under
 * 7 days old. Each rescued log flips to PENDING, so it's picked up only once.
 */
export async function rescueRateLimitedDms(limit = 200): Promise<number> {
  const since = new Date(Date.now() - PRIVATE_REPLY_WINDOW_MS);
  const logs = await prisma.dmLog.findMany({
    where: {
      createdAt: { gte: since },
      // Comment DMs only — button taps (reveal:) and DM replies (dm:) use
      // synthetic ids and ride the 24h messaging window instead.
      NOT: [
        { commentId: { startsWith: "reveal:" } },
        { commentId: { startsWith: "dm:" } },
      ],
      OR: [
        { status: "SKIPPED_RATE_LIMIT" },
        {
          status: "FAILED",
          OR: RATE_LIMIT_ERROR_MARKERS.map((marker) => ({
            errorMessage: { startsWith: marker },
          })),
        },
      ],
    },
    orderBy: { createdAt: "asc" },
    take: limit,
    select: {
      id: true,
      commentId: true,
      commentText: true,
      commenterId: true,
      commenterName: true,
      createdAt: true,
      automation: {
        select: {
          postId: true,
          instagramAccount: { select: { instagramId: true } },
        },
      },
    },
  });
  if (logs.length === 0) return 0;

  const queue = getDMQueue();
  const queued = new Set<string>();

  for (const log of logs) {
    await prisma.dmLog.update({
      where: { id: log.id },
      data: {
        status: "PENDING",
        errorMessage: "Re-queued after rate limit",
      },
    });

    // Several campaigns can share one comment; one job processes them all.
    if (queued.has(log.commentId)) continue;
    queued.add(log.commentId);

    const instagramAccountId = log.automation.instagramAccount.instagramId;
    await queue.add(
      "process-comment",
      {
        instagramAccountId,
        commentId: log.commentId,
        commentText: log.commentText,
        commenterId: log.commenterId,
        commenterName: log.commenterName ?? undefined,
        // Post-specific campaigns match on postId; any-post campaigns match
        // regardless, so an empty id is fine for them.
        mediaId: log.automation.postId ?? "",
        source: "WEBHOOK",
        firstSeenAt: log.createdAt.getTime(),
      },
      {
        jobId: `comment_${instagramAccountId}_${log.commentId}_rescue_${Date.now()}`,
      }
    );
  }

  return queued.size;
}
