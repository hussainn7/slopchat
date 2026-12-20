/**
 * Rate Limiter
 *
 * Redis-based rate limiter for Instagram private replies.
 *
 * The cap matches Meta's documented limit for this exact call: 750 private
 * replies per hour per Instagram professional account, for comments on posts
 * and reels. Exceeding it risks 429s and app-level restrictions, so the worker
 * requeues rather than pushing through.
 * https://developers.facebook.com/docs/graph-api/overview/rate-limiting/
 *
 * Note this is a hard ceiling with no headroom. If Meta throttles before the
 * documented limit, or other calls on the same account share the bucket, lower
 * this value.
 */

import Redis from "ioredis";

// Meta documents 750 private replies/hour, but the same bucket is shared with
// follow checks, opening DMs, reveals and follow-ups, and Meta returns 613
// well before 750 in practice. Default lower; override with DM_HOURLY_LIMIT.
const RATE_LIMIT_MAX = Number(process.env.DM_HOURLY_LIMIT) > 0
  ? Number(process.env.DM_HOURLY_LIMIT)
  : 500;
const RATE_LIMIT_WINDOW = 3600; // 1 hour in seconds
// Fallback wait when the window's remaining TTL can't be read.
const REQUEUE_DELAY_MS = 30 * 60 * 1000; // 30 minutes
// Kept for backwards compatibility with checkRateLimit callers. The worker no
// longer gives up after N requeues — a rate-limited DM waits for the reset.
const MAX_REQUEUE_ATTEMPTS = 3;
// How long to pause an account after Meta throttles it, when Meta doesn't say:
// escalates with consecutive failed pauses, resets after a successful send.
const COOLDOWN_LADDER_MS = [5 * 60 * 1000, 10 * 60 * 1000];
const DEFAULT_COOLDOWN_MS = COOLDOWN_LADDER_MS[COOLDOWN_LADDER_MS.length - 1];
// Spread deferred sends over this window so a reset isn't a thundering herd.
const REQUEUE_JITTER_MS = 10 * 60 * 1000;
// Backlogged DMs go out one per interval, paced 5% under the hourly cap so a
// paced hour never trips the cap itself. 500/h -> one every ~7.6s.
const SEND_INTERVAL_MS = Math.ceil(
  (RATE_LIMIT_WINDOW * 1000) / (RATE_LIMIT_MAX * 0.95)
);
// Keep schedule bookkeeping a little past Instagram's 7-day reply window.
const SCHEDULE_KEY_TTL_MS = 8 * 24 * 60 * 60 * 1000;

let redis: Redis | null = null;

function getRedis(): Redis {
  if (!redis) {
    redis = new Redis(process.env.REDIS_URL!, {
      maxRetriesPerRequest: null, // required by BullMQ
    });
  }
  return redis;
}

export interface RateLimitResult {
  allowed: boolean;
  currentCount: number;
  remainingDMs: number;
  shouldRequeue: boolean;
  requeueDelayMs: number;
  shouldSkip: boolean;
  reserved: boolean;
}

const RESERVE_DM_SLOT_SCRIPT = `
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
local max = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])

if current >= max then
  return {0, current, 0, redis.call("PTTL", KEYS[1])}
end

local next_count = redis.call("INCR", KEYS[1])
if next_count == 1 or redis.call("TTL", KEYS[1]) < 0 then
  redis.call("EXPIRE", KEYS[1], ttl)
end

return {1, next_count, max - next_count, redis.call("PTTL", KEYS[1])}
`;

// Give a reserved slot back (the send never reached Instagram). Never below 0.
const RELEASE_DM_SLOT_SCRIPT = `
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
if current > 0 then
  return redis.call("DECR", KEYS[1])
end
return 0
`;

// Hand out the next free send time for an account: max(now, minStart, next
// free), then move "next free" one interval on. FIFO, one send per interval.
// KEYS[1] = rate:{acct}:next
const SCHEDULE_SLOT_SCRIPT = `
local now = tonumber(ARGV[1])
local minStart = tonumber(ARGV[2])
local interval = tonumber(ARGV[3])
local keyTtl = tonumber(ARGV[4])
local stored = tonumber(redis.call("GET", KEYS[1]) or "0")
local slot = math.max(now, minStart, stored)
redis.call("SET", KEYS[1], string.format("%.0f", slot + interval), "PX", keyTtl)
return string.format("%.0f", slot)
`;

// Start or extend an account's pause. A NEW pause:
//  - lasts what Meta said (ARGV[1] > 0), else escalates 15m -> 30m -> 60m by
//    how many pauses in a row failed (strikes reset on a successful send);
//  - pushes the whole schedule back by its length ("next free" moves and the
//    shift counter grows, so queued DMs keep their order and spacing);
//  - puts the account on probation: after it, one test DM goes first.
// Concurrent 613s while already paused don't stack strikes or shifts.
// KEYS: cooldown, next, shift, strikes, probation
const SET_COOLDOWN_SCRIPT = `
local existing = redis.call("PTTL", KEYS[1])
local explicit = tonumber(ARGV[1])
local now = tonumber(ARGV[2])
local keyTtl = tonumber(ARGV[3])
if existing > 0 and explicit <= existing then
  return existing
end
local wanted = explicit
local fresh = existing <= 0
if fresh then
  local strikes = redis.call("INCR", KEYS[4])
  redis.call("PEXPIRE", KEYS[4], 21600000)
  if wanted <= 0 then
    -- ARGV[4..] is the ladder, any length; past its end, stay on the last step.
    local steps = #ARGV - 3
    wanted = tonumber(ARGV[3 + math.min(strikes, steps)])
  end
end
if wanted <= 0 or (not fresh and wanted <= existing) then
  return existing
end
redis.call("SET", KEYS[1], string.format("%.0f", wanted), "PX", wanted)
redis.call("SET", KEYS[5], "1", "PX", 86400000)
if fresh then
  redis.call("INCRBY", KEYS[3], wanted)
  redis.call("PEXPIRE", KEYS[3], keyTtl)
  local stored = tonumber(redis.call("GET", KEYS[2]) or "0")
  if stored > now then
    redis.call("SET", KEYS[2], string.format("%.0f", stored + wanted), "PX", keyTtl)
  end
end
return wanted
`;

function toScriptNumber(value: unknown): number {
  if (typeof value === "number") return value;
  if (typeof value === "string") return Number.parseInt(value, 10);
  return 0;
}

/** Random 0..REQUEUE_JITTER_MS so deferred sends trickle out after a reset. */
export function withJitter(delayMs: number): number {
  return delayMs + Math.floor(Math.random() * REQUEUE_JITTER_MS);
}

// A full hourly window never gives up: requeueDelayMs is when it resets.
function blockedResult(count: number, windowPttlMs: number): RateLimitResult {
  const untilReset = windowPttlMs > 0 ? windowPttlMs : REQUEUE_DELAY_MS;
  return {
    allowed: false,
    currentCount: count,
    remainingDMs: 0,
    shouldRequeue: true,
    requeueDelayMs: untilReset + 1000,
    shouldSkip: false,
    reserved: false,
  };
}

/**
 * Check if an Instagram account is within its DM rate limit.
 *
 * Uses a Redis counter with a 1-hour TTL per account.
 * Key pattern: `rate:dm:{instagramAccountId}`
 *
 * @param instagramAccountId - The Instagram account ID to check
 * @param requeueAttempt - How many times this job has been requeued (0 = first attempt)
 * @returns Rate limit result with action recommendations
 */
export async function checkRateLimit(
  instagramAccountId: string,
  requeueAttempt: number = 0
): Promise<RateLimitResult> {
  const client = getRedis();
  const key = `rate:dm:${instagramAccountId}`;

  const currentCount = await client.get(key);
  const count = currentCount ? parseInt(currentCount, 10) : 0;

  if (count >= RATE_LIMIT_MAX) {
    // Over the limit
    if (requeueAttempt >= MAX_REQUEUE_ATTEMPTS) {
      // Exceeded max requeue attempts — skip this DM
      return {
        allowed: false,
        currentCount: count,
        remainingDMs: 0,
        shouldRequeue: false,
        requeueDelayMs: 0,
        shouldSkip: true,
        reserved: false,
      };
    }

    return {
      allowed: false,
      currentCount: count,
      remainingDMs: 0,
      shouldRequeue: true,
      requeueDelayMs: REQUEUE_DELAY_MS,
      shouldSkip: false,
      reserved: false,
    };
  }

  return {
    allowed: true,
    currentCount: count,
    remainingDMs: RATE_LIMIT_MAX - count,
    shouldRequeue: false,
    requeueDelayMs: 0,
    shouldSkip: false,
    reserved: false,
  };
}

/**
 * Atomically reserve a DM send slot for an Instagram account.
 * This is the worker-safe path; it prevents concurrent jobs from all passing
 * the rate-limit check before any of them increments the Redis counter.
 */
export async function reserveDMSlot(
  instagramAccountId: string
): Promise<RateLimitResult> {
  const client = getRedis();
  const key = `rate:dm:${instagramAccountId}`;

  const result = await client.eval(
    RESERVE_DM_SLOT_SCRIPT,
    1,
    key,
    RATE_LIMIT_MAX,
    RATE_LIMIT_WINDOW
  );
  const values = Array.isArray(result) ? result : [];
  const allowedFlag = toScriptNumber(values[0]);
  const count = toScriptNumber(values[1]);
  const remaining = toScriptNumber(values[2]);
  const pttl = toScriptNumber(values[3]);

  if (allowedFlag !== 1) {
    return blockedResult(count, pttl);
  }

  return {
    allowed: true,
    currentCount: count,
    remainingDMs: remaining,
    shouldRequeue: false,
    requeueDelayMs: 0,
    shouldSkip: false,
    reserved: true,
  };
}

/**
 * Return a reserved slot when the send didn't go out (Meta refused it, or it
 * errored before reaching Meta), so failures don't eat the hourly allowance.
 */
export async function releaseDMSlot(instagramAccountId: string): Promise<void> {
  await getRedis().eval(RELEASE_DM_SLOT_SCRIPT, 1, `rate:dm:${instagramAccountId}`);
}

/**
 * Pause every send for an account — used when Meta itself throttles us (613
 * etc.). Returns the pause length in ms.
 */
export async function setAccountCooldown(
  instagramAccountId: string,
  // Meta's stated wait, if any. Undefined = escalate 15m -> 30m -> 60m.
  durationMs?: number
): Promise<number> {
  const explicit =
    durationMs && durationMs > 0 ? Math.max(60_000, Math.round(durationMs)) : 0;
  const result = await getRedis().eval(
    SET_COOLDOWN_SCRIPT,
    5,
    `rate:{${instagramAccountId}}:cooldown`,
    `rate:{${instagramAccountId}}:next`,
    `rate:{${instagramAccountId}}:shift`,
    `rate:{${instagramAccountId}}:strikes`,
    `rate:{${instagramAccountId}}:probation`,
    explicit,
    Date.now(),
    SCHEDULE_KEY_TTL_MS,
    ...COOLDOWN_LADDER_MS
  );
  return toScriptNumber(result);
}

/**
 * After a pause, only one DM at a time may try until one gets through, so a
 * still-throttled account costs one failed call instead of a burst. Returns
 * true when this job may send now.
 */
export async function acquireSendPermit(instagramAccountId: string): Promise<boolean> {
  const redis = getRedis();
  if (await redis.exists(`rate:{${instagramAccountId}}:probation`)) {
    const ok = await redis.set(`rate:{${instagramAccountId}}:probe`, "1", "PX", 120_000, "NX");
    return ok === "OK";
  }
  // Outside probation, still never fire comment replies faster than the pace:
  // jobs whose slots piled up (e.g. after a pause) would otherwise burst out
  // together, and a burst of refusals keeps Meta's throttle going.
  const ok = await redis.set(`rate:{${instagramAccountId}}:gap`, "1", "PX", SEND_INTERVAL_MS, "NX");
  return ok === "OK";
}

/**
 * Public comment replies (campaign replies and queue notices) have their own
 * pause. Instagram blocks commenting separately from DMs (e.g. 368 "comment
 * blocked"), so a block there must not hold up DMs, and must not be hammered.
 */
export const PUBLIC_REPLY_PAUSE_MS = 6 * 60 * 60 * 1000;

export async function pausePublicReplies(
  instagramAccountId: string,
  durationMs: number = PUBLIC_REPLY_PAUSE_MS
): Promise<void> {
  await getRedis().set(`rate:{${instagramAccountId}}:replypause`, "1", "PX", durationMs);
}

export async function publicRepliesPaused(instagramAccountId: string): Promise<boolean> {
  return (await getRedis().exists(`rate:{${instagramAccountId}}:replypause`)) === 1;
}

/** A DM went through: end probation and reset the pause escalation. */
export async function markSendSucceeded(instagramAccountId: string): Promise<void> {
  await getRedis().del(
    `rate:{${instagramAccountId}}:probation`,
    `rate:{${instagramAccountId}}:probe`,
    `rate:{${instagramAccountId}}:strikes`
  );
}

/** The probe failed for a non-throttle reason: let the next DM probe. */
export async function releaseSendPermit(instagramAccountId: string): Promise<void> {
  await getRedis().del(`rate:{${instagramAccountId}}:probe`);
}

/** Milliseconds left on an account's cooldown, or 0 when it may send. */
export async function getAccountCooldownMs(
  instagramAccountId: string
): Promise<number> {
  const pttl = await getRedis().pttl(`rate:{${instagramAccountId}}:cooldown`);
  return pttl > 0 ? pttl : 0;
}

/**
 * A due job that couldn't send yet (another send just went, or a test DM is
 * out) gets its own retry time, one per send interval, instead of everyone
 * re-checking every few seconds. Keeps Redis/DB churn proportional to what
 * can actually be sent. Returns the delay from now.
 */
export async function scheduleRetrySlot(
  instagramAccountId: string,
  minStartMs: number = 0
): Promise<number> {
  const now = Date.now();
  const result = await getRedis().eval(
    SCHEDULE_SLOT_SCRIPT,
    1,
    `rate:{${instagramAccountId}}:retry`,
    now,
    Math.round(minStartMs),
    SEND_INTERVAL_MS,
    60 * 60 * 1000
  );
  return Math.max(SEND_INTERVAL_MS, toScriptNumber(result) - now);
}

/**
 * Book the next free send time for an account (never before `minStartMs`).
 * Returns the delay from now, 0 if it can go right away.
 */
export async function scheduleSendSlot(
  instagramAccountId: string,
  minStartMs: number = 0
): Promise<number> {
  const now = Date.now();
  const result = await getRedis().eval(
    SCHEDULE_SLOT_SCRIPT,
    1,
    `rate:{${instagramAccountId}}:next`,
    now,
    Math.round(minStartMs),
    SEND_INTERVAL_MS,
    SCHEDULE_KEY_TTL_MS
  );
  return Math.max(0, toScriptNumber(result) - now);
}

/** How far into the future DMs are already booked (0 = no backlog). */
export async function getBacklogMs(instagramAccountId: string): Promise<number> {
  const stored = Number(await getRedis().get(`rate:{${instagramAccountId}}:next`));
  return Number.isFinite(stored) && stored > Date.now() ? stored - Date.now() : 0;
}

/** Total pause time added to the schedule so far (see SET_COOLDOWN_SCRIPT). */
export async function getScheduleShiftMs(
  instagramAccountId: string
): Promise<number> {
  const value = Number(await getRedis().get(`rate:{${instagramAccountId}}:shift`));
  return Number.isFinite(value) ? value : 0;
}

// "You're in line" comment notices get their own small hourly budget so they
// never crowd out DMs. Override with QUEUE_NOTICE_HOURLY_LIMIT.
const NOTICE_HOURLY_MAX = Number(process.env.QUEUE_NOTICE_HOURLY_LIMIT) > 0
  ? Number(process.env.QUEUE_NOTICE_HOURLY_LIMIT)
  : 100;

/** Take one queued-notice slot for the hour; false when the budget is used. */
export async function reserveNoticeSlot(instagramAccountId: string): Promise<boolean> {
  const result = await getRedis().eval(
    RESERVE_DM_SLOT_SCRIPT,
    1,
    `rate:{${instagramAccountId}}:notice`,
    NOTICE_HOURLY_MAX,
    RATE_LIMIT_WINDOW
  );
  return Array.isArray(result) && toScriptNumber(result[0]) === 1;
}

// One booking per comment: a comment's queued DM is owned by exactly one job.
// Duplicate jobs for the same comment (webhook retries, polling) are dropped
// instead of each taking a send slot.
const CLAIM_BOOKING_SCRIPT = `
local current = redis.call("GET", KEYS[1])
if (not current) or current == ARGV[1] then
  redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[2]))
  return 1
end
return 0
`;

function bookingKey(instagramAccountId: string, commentId: string): string {
  return `rate:{${instagramAccountId}}:booked:${commentId}`;
}

/** Record that `bookingId` owns this comment's place in line. */
export async function setCommentBooking(
  instagramAccountId: string,
  commentId: string,
  bookingId: string,
  ttlMs: number
): Promise<void> {
  await getRedis().set(
    bookingKey(instagramAccountId, commentId),
    bookingId,
    "PX",
    Math.max(60_000, Math.round(ttlMs))
  );
}

/** Whether some job already holds a place in line for this comment. */
export async function hasCommentBooking(
  instagramAccountId: string,
  commentId: string
): Promise<boolean> {
  return (await getRedis().exists(bookingKey(instagramAccountId, commentId))) === 1;
}

/**
 * True if `bookingId` owns this comment's booking (claiming it when nobody
 * does). False means another job owns it and this one is a duplicate.
 */
export async function holdsCommentBooking(
  instagramAccountId: string,
  commentId: string,
  bookingId: string,
  ttlMs: number = 2 * 60 * 60 * 1000
): Promise<boolean> {
  const result = await getRedis().eval(
    CLAIM_BOOKING_SCRIPT,
    1,
    bookingKey(instagramAccountId, commentId),
    bookingId,
    Math.max(60_000, Math.round(ttlMs))
  );
  return toScriptNumber(result) === 1;
}

/**
 * Short lock so two comments from the same person can't both be DM'd at the
 * same moment (concurrent jobs). Returns false if another send holds it.
 */
export async function lockRecipient(
  instagramAccountId: string,
  automationId: string,
  recipientId: string,
  ttlMs: number = 10 * 60 * 1000
): Promise<boolean> {
  const ok = await getRedis().set(
    `rate:{${instagramAccountId}}:dmto:${automationId}:${recipientId}`,
    "1",
    "PX",
    ttlMs,
    "NX"
  );
  return ok === "OK";
}

export async function unlockRecipient(
  instagramAccountId: string,
  automationId: string,
  recipientId: string
): Promise<void> {
  await getRedis().del(
    `rate:{${instagramAccountId}}:dmto:${automationId}:${recipientId}`
  );
}

/** Keep Meta's last few throttle responses for diagnosis (no tokens). */
export async function recordThrottle(
  instagramAccountId: string,
  detail: Record<string, unknown>
): Promise<void> {
  const key = `rate:{${instagramAccountId}}:throttles`;
  await getRedis()
    .multi()
    .lpush(key, JSON.stringify({ at: new Date().toISOString(), ...detail }))
    .ltrim(key, 0, 19)
    .pexpire(key, 3 * 24 * 60 * 60 * 1000)
    .exec();
}

/**
 * Backwards-compatible helper for tests and admin scripts.
 * Prefer reserveDMSlot in workers.
 */
export async function incrementDMCounter(
  instagramAccountId: string
): Promise<number> {
  const result = await reserveDMSlot(instagramAccountId);
  return result.currentCount;
}

/**
 * Get the current DM count for an Instagram account.
 */
export async function getCurrentDMCount(
  instagramAccountId: string
): Promise<number> {
  const client = getRedis();
  const key = `rate:dm:${instagramAccountId}`;
  const count = await client.get(key);
  return count ? parseInt(count, 10) : 0;
}

/**
 * Reset the rate limiter for an account (useful for testing).
 */
export async function resetRateLimit(
  instagramAccountId: string
): Promise<void> {
  const client = getRedis();
  const key = `rate:dm:${instagramAccountId}`;
  await client.del(key);
}

// Export constants for use in tests
export {
  RATE_LIMIT_MAX,
  RATE_LIMIT_WINDOW,
  REQUEUE_DELAY_MS,
  MAX_REQUEUE_ATTEMPTS,
  DEFAULT_COOLDOWN_MS,
  COOLDOWN_LADDER_MS,
  REQUEUE_JITTER_MS,
  SEND_INTERVAL_MS,
};
