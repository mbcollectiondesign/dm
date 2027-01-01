import { NextRequest, NextResponse } from "next/server";
import { createDMWorker } from "@/lib/queue/dm-worker";
import { getDMQueue, getRedisConnection } from "@/lib/queue/client";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";

/**
 * Serverless stand-in for the always-on worker (`npm run worker`).
 *
 * An external scheduler (for example cron-job.org) calls this every minute
 * with `Authorization: Bearer <CRON_SECRET>`. Each call:
 *  - records the worker heartbeat (health stays green while ticks keep coming),
 *  - runs a BullMQ worker until the queue has nothing ready to process, or
 *    until the time budget runs out, then closes it,
 *  - runs the polling reconciler at most every COMMENT_POLL_INTERVAL_MS
 *    (one hour by default here, see DEFAULT_POLL_INTERVAL_MS).
 *
 * Delayed jobs (follow-gate re-checks, follow-ups, pacing) are picked up by
 * the first tick after they come due, so they can be up to a minute late.
 * Do not run this and the always-on worker at the same time for long: it is
 * safe (BullMQ locks each job) but pointless.
 */

export const runtime = "nodejs";
export const dynamic = "force-dynamic";
export const maxDuration = 60;

// Stay well under cron-job.org's 30-second request timeout.
const TIME_BUDGET_MS = 20_000;
const IDLE_CHECKS_TO_STOP = 2;
const CHECK_EVERY_MS = 1_000;
const POLL_LOCK_KEY = "worker-tick:poll-lock";
const TICK_LOCK_KEY = "worker-tick:lock";
// The sweep is the only part of an idle tick that queries Postgres. Neon's free
// plan suspends the compute after 5 idle minutes and allows about 400 hours
// awake a month, so sweeping every 5 minutes kept it awake around the clock and
// used up the month's quota in about 17 days, which stopped every DM. Webhooks
// still deliver comments right away; the sweep only catches the ones they miss.
const DEFAULT_POLL_INTERVAL_MS = 60 * 60_000;
// After a failed sweep (database down, say), try again soon rather than
// leaving people waiting for the next full interval.
const POLL_RETRY_SECONDS = 5 * 60 - 20;

function isAuthorized(request: NextRequest): boolean {
  const cronSecret = process.env.CRON_SECRET || process.env.NEXTAUTH_SECRET;
  if (!cronSecret) return false;
  const header = request.headers.get("authorization");
  return header === `Bearer ${cronSecret}`;
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function readyJobCount(): Promise<number> {
  const counts = await getDMQueue().getJobCounts(
    "waiting",
    "active",
    "prioritized"
  );
  return (counts.waiting ?? 0) + (counts.active ?? 0) + (counts.prioritized ?? 0);
}

async function maybePoll(): Promise<string> {
  const intervalMs = Number(
    process.env.COMMENT_POLL_INTERVAL_MS ?? DEFAULT_POLL_INTERVAL_MS
  );
  // Leave a little slack so a tick that arrives a few seconds early still runs.
  const lockSeconds = Math.max(30, Math.floor(intervalMs / 1000) - 20);
  const acquired = await getRedisConnection().set(
    POLL_LOCK_KEY,
    String(Date.now()),
    "EX",
    lockSeconds,
    "NX"
  );
  if (!acquired) return "skipped";
  try {
    await attachPendingNextReels();
    await reconcileComments();
    return "ran";
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[Worker tick] Comment reconciliation failed:", message);
    await getRedisConnection().expire(
      POLL_LOCK_KEY,
      Math.min(lockSeconds, POLL_RETRY_SECONDS)
    );
    return "failed";
  }
}

export async function GET(request: NextRequest) {
  if (!isAuthorized(request)) {
    return NextResponse.json(
      { success: false, error: "Unauthorized" },
      { status: 401 }
    );
  }

  // One tick at a time; a slow tick must not overlap the next one.
  const redis = getRedisConnection();
  const gotTick = await redis.set(TICK_LOCK_KEY, "1", "EX", 58, "NX");
  if (!gotTick) {
    return NextResponse.json({ success: true, skipped: "tick already running" });
  }

  const startedAt = Date.now();
  let processed = 0;
  let poll = "skipped";

  try {
    await recordWorkerHeartbeat({
      pid: process.pid,
      hostname: "vercel-worker-tick",
      startedAt: new Date(startedAt).toISOString(),
    });

    const worker = createDMWorker();
    worker.on("completed", () => {
      processed += 1;
    });
    worker.on("failed", () => {
      processed += 1;
    });

    try {
      let idleChecks = 0;
      while (Date.now() - startedAt < TIME_BUDGET_MS) {
        await sleep(CHECK_EVERY_MS);
        if ((await readyJobCount()) === 0) {
          idleChecks += 1;
          if (idleChecks >= IDLE_CHECKS_TO_STOP) break;
        } else {
          idleChecks = 0;
        }
      }
    } finally {
      // Waits for jobs already in progress to finish.
      await worker.close();
    }

    poll = await maybePoll();
  } finally {
    await redis.del(TICK_LOCK_KEY);
  }

  return NextResponse.json({
    success: true,
    processed,
    poll,
    ms: Date.now() - startedAt,
  });
}
