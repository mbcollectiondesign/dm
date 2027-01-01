import { beforeEach, describe, expect, it, vi } from "vitest";
import { NextRequest } from "next/server";

const { redis, reconcileComments } = vi.hoisted(() => ({
  redis: { set: vi.fn(), del: vi.fn(), expire: vi.fn() },
  reconcileComments: vi.fn(),
}));

vi.mock("@/lib/queue/client", () => ({
  getRedisConnection: () => redis,
  getDMQueue: () => ({ getJobCounts: async () => ({}) }),
}));
vi.mock("@/lib/queue/dm-worker", () => ({
  createDMWorker: () => ({ on: vi.fn(), close: vi.fn() }),
}));
vi.mock("@/lib/ops/worker-health", () => ({ recordWorkerHeartbeat: vi.fn() }));
vi.mock("@/lib/automation/attach-next-reel", () => ({
  attachPendingNextReels: vi.fn(),
}));
vi.mock("@/lib/polling/comment-reconciler", () => ({ reconcileComments }));

import { GET } from "@/app/api/cron/worker-tick/route";

const POLL_LOCK = "worker-tick:poll-lock";

async function tick() {
  const response = await GET(
    new NextRequest("http://localhost/api/cron/worker-tick", {
      headers: { authorization: "Bearer test-secret" },
    })
  );
  return response.json();
}

describe("worker-tick comment sweep", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubEnv("CRON_SECRET", "test-secret");
    vi.stubEnv("COMMENT_POLL_INTERVAL_MS", undefined);
    redis.set.mockResolvedValue("OK");
    reconcileComments.mockResolvedValue(undefined);
  });

  it("sweeps once an hour by default, so the database can sleep", async () => {
    expect((await tick()).poll).toBe("ran");
    const lock = redis.set.mock.calls.find(([key]) => key === POLL_LOCK)!;
    expect(lock.slice(2)).toEqual(["EX", 3580, "NX"]);
    expect(redis.expire).not.toHaveBeenCalled();
  });

  it("does not touch the database while the interval lock is held", async () => {
    redis.set.mockImplementation(async (key: string) =>
      key === POLL_LOCK ? null : "OK"
    );
    expect((await tick()).poll).toBe("skipped");
    expect(reconcileComments).not.toHaveBeenCalled();
  });

  it("retries within minutes when a sweep fails", async () => {
    reconcileComments.mockRejectedValue(new Error("exceeded the quota"));
    expect((await tick()).poll).toBe("failed");
    expect(redis.expire).toHaveBeenCalledWith(POLL_LOCK, 280);
  });
});
