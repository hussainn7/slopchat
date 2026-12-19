/**
 * Public "you're in line" reply for comments whose DM is queued behind a rate
 * limit, so commenters know the DM is coming and why it's late.
 *
 * Several phrasings on purpose: Instagram treats many identical replies as
 * spam. Override with QUEUE_NOTICE_MESSAGES ("|"-separated, {eta} placeholder)
 * or turn off with QUEUE_NOTICE=off.
 */

const DEFAULT_MESSAGES = [
  "so many requests rn 😅 instagram only lets me send so many DMs an hour, you're in line and yours is coming {eta}",
  "you're in the queue! instagram limits how fast i can send DMs, so yours will land {eta}",
  "lots of comments at once so instagram is slowing my DMs down. don't worry, you're in line, coming {eta}",
  "got you! DMs are rate limited by instagram rn, yours is queued and coming {eta}",
  "you're on the list 🙌 instagram caps how many DMs i can send per hour, yours is coming {eta}",
  "high demand rn so instagram is pacing my DMs, you're in line and it'll be in your inbox {eta}",
];

export function queueNoticeEnabled(): boolean {
  return !/^(off|false|0|no)$/i.test(process.env.QUEUE_NOTICE?.trim() ?? "");
}

export function formatEta(delayMs: number): string {
  const hours = delayMs / 3_600_000;
  if (hours <= 1) return "within the hour";
  if (hours >= 24) return "within a day or so";
  return `in ~${Math.ceil(hours)}h`;
}

export function buildQueueNotice(
  delayMs: number,
  random: () => number = Math.random
): string {
  const custom = (process.env.QUEUE_NOTICE_MESSAGES ?? "")
    .split("|")
    .map((m) => m.trim())
    .filter(Boolean);
  const pool = custom.length > 0 ? custom : DEFAULT_MESSAGES;
  const template = pool[Math.floor(random() * pool.length)] ?? pool[0];
  return template.replaceAll("{eta}", formatEta(delayMs));
}
