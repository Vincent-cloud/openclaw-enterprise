import {
  ObserverExecutorFailure,
  type ObserverExecutionContext,
  type ObserverExecutor,
} from "@openclaw-enterprise/contracts";
import { isNonEmptyString } from "@openclaw-enterprise/utils";

import type { ControllerTransactions } from "./controller-transactions.ts";
import type { ClaimedWork } from "./controller-work.ts";
import { ScopeViolationError } from "./errors.ts";

export type ObserverWorkerOutcome =
  | { readonly outcome: "succeeded" }
  | {
      readonly outcome: "retry" | "permanent" | "pending" | "settled";
      readonly code: string;
      readonly reason?: string;
    };

export interface ObserverWorkerOptions {
  readonly executor: ObserverExecutor;
  readonly runEffect?: <T>(operation: (signal: AbortSignal) => Promise<T>) => Promise<T>;
}

interface ObserverWorkerDependencies {
  readonly transactions: Pick<ControllerTransactions, "read" | "transact">;
}

export function createObserverWorker({ transactions }: ObserverWorkerDependencies) {
  async function processObserverInvocation(
    claim: ClaimedWork,
    options: ObserverWorkerOptions,
  ): Promise<Readonly<ObserverWorkerOutcome>> {
    if (!isNonEmptyString(claim.idempotencyKey) || !isNonEmptyString(claim.claimToken)) {
      throw new ScopeViolationError("Observer execution requires an exact claimed work item.");
    }

    const observed = await transactions.read((state) =>
      state.observer.findWithWork(claim.idempotencyKey),
    );
    if (observed === undefined) {
      return Object.freeze({
        outcome: "permanent" as const,
        code: "OBSERVER_INVOCATION_NOT_FOUND",
      });
    }

    const { record, work } = observed;
    if (
      work === undefined ||
      work.kind !== "observer" ||
      work.idempotencyKey !== claim.idempotencyKey ||
      work.namespaceId !== record.namespaceId ||
      work.agentId !== record.agentId ||
      work.revisionId !== record.revisionId ||
      work.actorId !== record.actorId ||
      work.state !== "claimed" ||
      work.claimToken !== claim.claimToken ||
      work.leaseActive !== true
    ) {
      throw new ScopeViolationError(
        "Observer execution requires its exact persisted controller work.",
      );
    }

    if (record.status === "succeeded") {
      return Object.freeze({ outcome: "succeeded" as const });
    }
    if (record.status === "failed") {
      return Object.freeze({ outcome: "permanent" as const, code: "OBSERVER_FAILED" });
    }
    if (record.status === "cancelled") {
      return Object.freeze({ outcome: "permanent" as const, code: "OBSERVER_CANCELLED" });
    }

    if (record.plan.backendVersion !== options.executor.backendVersion) {
      return Object.freeze({
        outcome: "permanent" as const,
        code: "OBSERVER_BACKEND_UNAVAILABLE",
      });
    }

    const context: Readonly<ObserverExecutionContext> = Object.freeze({
      workId: record.workId,
      namespaceId: record.namespaceId,
      agentId: record.agentId,
      revisionId: record.revisionId,
      targetRole: record.targetRole,
      plan: record.plan,
    });

    const runEffect =
      options.runEffect ??
      (<T>(operation: (signal: AbortSignal) => Promise<T>) =>
        operation(new AbortController().signal));
    const resolveObserverTarget = async () => {
      try {
        return Object.freeze({
          outcome: "resolved" as const,
          targetResolution: await runEffect((signal) =>
            options.executor.resolveTarget(context, signal),
          ),
        });
      } catch (error) {
        if (
          error instanceof ObserverExecutorFailure &&
          error.phase === "target_resolution" &&
          error.kind === "unavailable"
        ) {
          return Object.freeze({
            outcome: "retry" as const,
            code: error.code,
          });
        }
        throw error;
      }
    };

    if (
      record.completedPhase === "cleanup" &&
      record.status === "running" &&
      record.progress.retryResume?.resumeFrom === "target_resolution"
    ) {
      const resolution = await resolveObserverTarget();
      if (resolution.outcome === "retry") {
        return resolution;
      }
      const targetResolution = resolution.targetResolution;
      await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "target_resolved",
          status: "running",
          progress: { targetResolution },
        }),
      );
      return Object.freeze({
        outcome: "pending" as const,
        code: "OBSERVER_TARGET_RESOLVED",
      });
    }

    if (record.completedPhase === "admitted") {
      const resolution = await resolveObserverTarget();
      if (resolution.outcome === "retry") {
        return resolution;
      }
      const targetResolution = resolution.targetResolution;

      await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "target_resolved",
          status: "running",
          progress: {
            ...record.progress,
            targetResolution,
          },
        }),
      );

      return Object.freeze({
        outcome: "pending" as const,
        code: "OBSERVER_TARGET_RESOLVED",
      });
    }

    if (record.completedPhase === "target_resolved") {
      const targetResolution = record.progress.targetResolution;
      if (targetResolution === undefined) {
        throw new ScopeViolationError(
          "Observer creation requires persisted target-resolution evidence.",
        );
      }
      if (record.progress.observerCreateDispatch !== undefined) {
        const reconciliation = await runEffect((signal) =>
          options.executor.reconcileObserverCreation(
            context,
            targetResolution,
            record.progress.observerCreateDispatch!,
            signal,
          ),
        );
        if (reconciliation.outcome === "unresolved") {
          return Object.freeze({
            outcome: "pending" as const,
            code: "OBSERVER_CREATION_RECONCILIATION_REQUIRED",
          });
        }
        const { retryResume, ...reconciledProgress } = record.progress;
        void retryResume;
        await transactions.transact((state) =>
          state.observer.checkpoint(claim, {
            completedPhase: "observer_created",
            status: "running",
            progress: {
              ...reconciledProgress,
              observer: reconciliation.observer,
            },
          }),
        );
        return Object.freeze({
          outcome: "pending" as const,
          code: "OBSERVER_CREATED",
        });
      }
      const dispatched = await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "target_resolved",
          status: "running",
          progress: {
            ...record.progress,
            observerCreateDispatch: {
              invocationId: record.workId,
              dispatchedAt: new Date().toISOString(),
            },
            retryResume: {
              failedPhase: "observer_created",
              resumeFrom: "observer_creation_reconciliation",
            },
          },
        }),
      );
      const observer = await runEffect((signal) =>
        options.executor.createObserver(context, targetResolution, signal),
      );
      const { retryResume, ...createdProgress } = dispatched.progress;
      void retryResume;
      await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "observer_created",
          status: "running",
          progress: { ...createdProgress, observer },
        }),
      );
      return Object.freeze({ outcome: "pending" as const, code: "OBSERVER_CREATED" });
    }

    if (record.completedPhase === "observer_created") {
      const targetResolution = record.progress.targetResolution;
      const observer = record.progress.observer;
      if (targetResolution === undefined || observer === undefined) {
        throw new ScopeViolationError(
          "Observer readiness requires persisted target and observer evidence.",
        );
      }
      const readiness = await runEffect((signal) =>
        options.executor.awaitReadiness(context, targetResolution, observer, signal),
      );
      await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "ready",
          status: "running",
          progress: { ...record.progress, readiness },
        }),
      );
      return Object.freeze({ outcome: "pending" as const, code: "OBSERVER_READY" });
    }

    if (record.completedPhase === "ready") {
      if (record.progress.observationExhaustion !== undefined) {
        const targetResolution = record.progress.targetResolution;
        const observer = record.progress.observer;
        if (targetResolution === undefined || observer === undefined) {
          throw new ScopeViolationError(
            "Exhausted observer cleanup requires persisted target and observer evidence.",
          );
        }
        const cleanup = await runEffect((signal) =>
          options.executor.cleanup(context, targetResolution, observer, signal),
        );
        if ("reason" in cleanup) {
          throw new ScopeViolationError(
            "Exhausted observer cleanup requires ordinary cleanup evidence.",
          );
        }
        await transactions.transact((state) =>
          state.observer.recordFailure(
            claim,
            {
              completedPhase: "cleanup",
              status: "failed",
              progress: { ...record.progress, cleanup },
            },
            {
              disposition: "permanent",
              code: "OBSERVER_OBSERVATION_ATTEMPTS_EXHAUSTED",
              message: "Observer observation attempts are exhausted after verified cleanup.",
            },
          ),
        );
        return Object.freeze({
          outcome: "settled" as const,
          code: "OBSERVER_OBSERVATION_ATTEMPTS_EXHAUSTED",
        });
      }
      const targetResolution = record.progress.targetResolution;
      const observer = record.progress.observer;
      const readiness = record.progress.readiness;
      if (targetResolution === undefined || observer === undefined || readiness === undefined) {
        throw new ScopeViolationError(
          "Observer terminal observation requires persisted target, observer, and readiness evidence.",
        );
      }
      const observation = await runEffect((signal) =>
        options.executor.observe(context, targetResolution, observer, readiness, signal),
      );
      await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "terminal",
          status: "running",
          progress: { ...record.progress, terminal: observation.terminal },
          captureEvidence: {
            contractId: context.plan.evidenceDestination.contractId,
            destinationId: context.plan.evidenceDestination.destinationId,
            captures: observation.captures,
            captureBytes: observation.captureBytes,
          },
        }),
      );
      return Object.freeze({ outcome: "pending" as const, code: "OBSERVER_TERMINAL" });
    }

    if (record.completedPhase === "terminal") {
      const targetResolution = record.progress.targetResolution;
      const observer = record.progress.observer;
      if (targetResolution === undefined || observer === undefined) {
        throw new ScopeViolationError(
          "Observer cleanup requires persisted target and observer evidence.",
        );
      }
      const cleanup = await runEffect((signal) =>
        options.executor.cleanup(context, targetResolution, observer, signal),
      );
      if ("reason" in cleanup) {
        throw new ScopeViolationError(
          "Successful observer execution requires ordinary cleanup evidence.",
        );
      }
      await transactions.transact((state) =>
        state.observer.checkpoint(claim, {
          completedPhase: "cleanup",
          status: "succeeded",
          progress: { ...record.progress, cleanup },
        }),
      );
      return Object.freeze({ outcome: "succeeded" as const });
    }

    return Object.freeze({
      outcome: "pending" as const,
      code: "OBSERVER_EXECUTION_PENDING",
    });
  }

  return { processObserverInvocation };
}
