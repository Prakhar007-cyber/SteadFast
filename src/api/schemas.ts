/**
 * api/schemas.ts
 * Zod schemas for every request body and query string, plus the one error shape the API uses:
 *   { "error": { "code": "VALIDATION" | "NOT_FOUND" | "CONFLICT" | "INTERNAL", "message": "...", "details"?: ... } }
 */
import { z } from "zod";

export const StartBody = z.object({ input: z.unknown().optional() }).strict();
export const SignalBody = z.object({ payload: z.unknown().optional() }).strict();
export const CancelBody = z.object({ reason: z.string().max(500).optional() }).strict();

export const ListQuery = z.object({
  status: z.enum(["running", "completed", "failed", "cancelled"]).optional(),
  type: z.string().optional(),
  limit: z.coerce.number().int().min(1).max(500).default(50),
});

export const ScheduleBody = z
  .object({
    scheduleId: z.string().min(1).max(100).optional(),
    cron: z.string().min(1),
    workflowType: z.string().min(1),
    input: z.unknown().optional(),
    enabled: z.boolean().optional(),
  })
  .strict();

export const SchedulePatch = ScheduleBody.omit({ scheduleId: true }).partial();

/** Tenant comes from a header; ids are restricted to a safe charset. */
export const TenantHeader = z
  .string()
  .regex(/^[A-Za-z0-9_.-]{1,64}$/, "X-Tenant-Id must be 1-64 chars of [A-Za-z0-9_.-]")
  .default("default");

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: "VALIDATION" | "NOT_FOUND" | "CONFLICT" | "INTERNAL",
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
  }
}

/** Parses or throws a 400 ApiError carrying Zod's issues. */
export function parse<T>(schema: z.ZodType<T>, value: unknown): T {
  const result = schema.safeParse(value);
  if (!result.success) {
    throw new ApiError(
      400,
      "VALIDATION",
      "request validation failed",
      result.error.issues.map((i) => ({ path: i.path.join("."), message: i.message })),
    );
  }
  return result.data;
}
