import { createDMWorker } from "@/lib/queue/dm-worker";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import os from "node:os";

const worker = createDMWorker();
const startedAt = new Date().toISOString();
// Redis is on the Upstash free tier (500K commands/month). The heartbeat used
// to fire every 30s and the comment poll every 5 min — together with BullMQ's
// idle loops that burned the whole monthly quota in days (2026-10-06).
// Heartbeat is now every 5 min (matches WORKER_HEARTBEAT_TTL_SECONDS = 600);
// the poll safety net every 15 min is plenty for a shadow soak.
const HEARTBEAT_INTERVAL_MS = Number(
  process.env.WORKER_HEARTBEAT_INTERVAL_MS ?? 5 * 60_000
);
// Polling safety net for comments that webhooks miss. Runs in the worker because
// it must fire every few minutes and Vercel's free crons only run once a day.
const POLL_INTERVAL_MS = Number(
  process.env.COMMENT_POLL_INTERVAL_MS ?? 15 * 60_000
);

// Quota circuit breaker: when the Upstash free tier is exhausted, Redis rejects
// every command. Without this the worker error-spams multi-MB logs and burns
// CPU for nothing. Exit cleanly instead — the watchdog restarts hourly, which
// is the natural retry once the quota resets.
let quotaTripped = false;
function isQuotaExceeded(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? "");
  return /max requests limit exceeded/i.test(message);
}
function tripQuotaBreaker(where: string, error: unknown) {
  if (quotaTripped) return;
  quotaTripped = true;
  const message = error instanceof Error ? error.message : String(error ?? "");
  console.error(
    `[DM Worker] Upstash quota exhausted (${where}) — exiting cleanly. ${message}`
  );
  clearInterval(heartbeatTimer);
  clearInterval(pollTimer);
  // worker.close() can hang on the dead Redis connection — force the exit.
  setTimeout(() => process.exit(2), 10_000);
  void worker.close().then(
    () => process.exit(2),
    () => process.exit(2)
  );
}
worker.on("error", (err) => {
  if (isQuotaExceeded(err)) tripQuotaBreaker("bullmq", err);
});

// A transient failure (e.g. a DNS blip resolving Upstash) must not kill the
// worker outright — it is the hourly EAI_AGAIN death (2026-12-03). Stay alive
// for transient network errors; anything else exits so the supervisor can
// restart the process cleanly.
const TRANSIENT_ERROR_PATTERN =
  /EAI_AGAIN|ECONNRESET|ETIMEDOUT|ENOTFOUND|EPIPE/i;
function isTransientError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? "");
  const code = (error as { code?: unknown } | null)?.code;
  return (
    TRANSIENT_ERROR_PATTERN.test(message) ||
    (typeof code === "string" && TRANSIENT_ERROR_PATTERN.test(code))
  );
}
process.on("uncaughtException", (err) => {
  if (isTransientError(err)) {
    console.error(
      "[DM Worker] Transient uncaught error — staying alive:",
      err.message
    );
    return;
  }
  console.error("[DM Worker] Fatal uncaught exception — exiting:", err);
  process.exit(1);
});
process.on("unhandledRejection", (reason) => {
  if (isTransientError(reason)) {
    const message =
      reason instanceof Error ? reason.message : String(reason ?? "");
    console.error(
      "[DM Worker] Transient unhandled rejection — staying alive:",
      message
    );
    return;
  }
  console.error("[DM Worker] Fatal unhandled rejection — exiting:", reason);
  process.exit(1);
});

console.log("[DM Worker] Started");

async function heartbeat() {
  try {
    await recordWorkerHeartbeat({
      pid: process.pid,
      hostname: os.hostname(),
      startedAt,
    });
  } catch (error) {
    if (isQuotaExceeded(error)) {
      tripQuotaBreaker("heartbeat", error);
      return;
    }
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Heartbeat failed:", message);
  }
}

void heartbeat();
const heartbeatTimer = setInterval(() => void heartbeat(), HEARTBEAT_INTERVAL_MS);

async function poll() {
  try {
    const attached = await attachPendingNextReels();
    if (attached.bound > 0 || attached.failedAccounts > 0) {
      console.log("[DM Worker] Next-reel attachment:", attached);
    }
    await reconcileComments();
  } catch (error) {
    if (isQuotaExceeded(error)) {
      tripQuotaBreaker("comment-poll", error);
      return;
    }
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Comment reconciliation failed:", message);
  }
}

// Kick off one sweep shortly after boot, then on a fixed interval.
setTimeout(() => void poll(), 10_000);
const pollTimer = setInterval(() => void poll(), POLL_INTERVAL_MS);

async function shutdown(signal: string) {
  console.log(`[DM Worker] ${signal} received, closing worker`);
  clearInterval(heartbeatTimer);
  clearInterval(pollTimer);
  await worker.close();
  process.exit(0);
}

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
