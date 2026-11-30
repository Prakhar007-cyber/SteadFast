/**
 * workflows/index.ts
 * The default registry used by the API server, the CLI and the scripts: workflow type name ->
 * function, plus the fake activities they call.
 */
import { fakeActivities } from "../activities/fake.ts";
import type { Registry } from "../core/types.ts";
import { nondeterministicWorkflow } from "./nondeterministic.ts";
import { onboardingWorkflow } from "./onboarding.ts";
import { orderWorkflow } from "./order.ts";
import { shipmentWorkflow } from "./shipment.ts";

export const workflows: Registry["workflows"] = {
  orderWorkflow,
  shipmentWorkflow,
  onboardingWorkflow,
  nondeterministicWorkflow,
};

export const activities: Registry["activities"] = fakeActivities;
