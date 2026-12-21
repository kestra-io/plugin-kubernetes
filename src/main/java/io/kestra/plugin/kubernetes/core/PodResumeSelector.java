package io.kestra.plugin.kubernetes.core;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;

import io.kestra.plugin.kubernetes.shared.services.PodService;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;

/**
 * Decides which existing pod of a taskrun a {@link PodCreate} run should reattach to, and which ones are stale.
 */
final class PodResumeSelector {

    private PodResumeSelector() {
    }

    /**
     * Picks the pod to resume among the pods of a taskrun, or {@code null} when none is resumable.
     * Priority first (Succeeded > Running > Pending), then the newest creationTimestamp, then the name.
     */
    static Pod select(List<Pod> pods, String attempt) {
        // creationTimestamp has 1-second granularity; equal stamps fall back to name, which is arbitrary
        Comparator<Pod> byPriority = Comparator.comparingInt(PodResumeSelector::resumePriority);
        return pods.stream()
            .filter(p -> isResumableForAttempt(p, attempt))
            .max(
                byPriority
                    .thenComparing(p -> p.getMetadata().getCreationTimestamp(), Comparator.nullsFirst(Comparator.naturalOrder()))
                    .thenComparing(p -> p.getMetadata().getName())
            )
            .orElse(null);
    }

    /**
     * Deletes stale pods so a previous attempt cannot break quotas or concurrency limits.
     * Active ones are always removed; terminal ones follow the `delete` property so
     * `delete=false` still keeps them for debugging. The delete waits for finalization:
     * with a pinned metadata name, creating the replacement before the old pod is gone
     * would fail with 409 AlreadyExists.
     */
    static void deleteStalePods(KubernetesClient client, List<Pod> pods, Pod resumed, boolean rDelete, String taskrunId, Logger logger) {
        for (Pod other : pods) {
            if (other != resumed && (isActive(other) || rDelete)) {
                logger.warn(
                    "Deleting stale pod '{}' left behind by a previous attempt of taskrun '{}'",
                    other.getMetadata().getName(), taskrunId
                );
                try {
                    PodService.podRef(client, other).withTimeout(30, TimeUnit.SECONDS).delete();
                } catch (Exception e) {
                    // Best-effort cleanup: never abort the run because a stale pod would not go away
                    logger.warn("Unable to delete stale pod '{}'", other.getMetadata().getName(), e);
                }
            }
        }
    }

    /**
     * A pod is resumable while it can still deliver a result: Pending, Running, or Succeeded,
     * and not already terminating (a deleted pod keeps its phase until finalized).
     */
    static boolean isResumable(Pod pod) {
        if (isTerminating(pod)) {
            return false;
        }
        if (pod.getStatus() == null || pod.getStatus().getPhase() == null) {
            return false;
        }
        String phase = pod.getStatus().getPhase();
        return PodService.PodPhase.PENDING.value().equals(phase)
            || PodService.PodPhase.RUNNING.value().equals(phase)
            || PodService.PodPhase.SUCCEEDED.value().equals(phase);
    }

    /**
     * A pod is active until it reaches a terminal phase or starts terminating.
     * Unknown or missing status counts as active.
     */
    static boolean isActive(Pod pod) {
        if (isTerminating(pod)) {
            return false;
        }
        if (pod.getStatus() == null || pod.getStatus().getPhase() == null) {
            return true;
        }
        String phase = pod.getStatus().getPhase();
        return !PodService.PodPhase.SUCCEEDED.value().equals(phase)
            && !PodService.PodPhase.FAILED.value().equals(phase);
    }

    /**
     * Cross-attempt resume is what lets a RESUBMITTED task reconnect (issue #249), but a Succeeded
     * pod is only reused within the same attempt: task-level retries bump the attempt count too,
     * and resuming the completed pod would turn the retry into a no-op.
     */
    static boolean isResumableForAttempt(Pod pod, String attempt) {
        if (!isResumable(pod)) {
            return false;
        }
        if (!PodService.PodPhase.SUCCEEDED.value().equals(pod.getStatus().getPhase())) {
            return true;
        }
        String podAttempt = pod.getMetadata() != null && pod.getMetadata().getLabels() != null
            ? pod.getMetadata().getLabels().get("kestra.io/taskrun-attempt")
            : null;
        return attempt.equals(podAttempt);
    }

    private static boolean isTerminating(Pod pod) {
        return pod.getMetadata() != null && pod.getMetadata().getDeletionTimestamp() != null;
    }

    /**
     * Succeeded outranks Running outranks Pending: a completed pod already holds the taskrun's result.
     */
    static int resumePriority(Pod pod) {
        if (pod.getStatus() == null || pod.getStatus().getPhase() == null) {
            return 0;
        }
        String phase = pod.getStatus().getPhase();
        if (PodService.PodPhase.SUCCEEDED.value().equals(phase)) {
            return 3;
        }
        if (PodService.PodPhase.RUNNING.value().equals(phase)) {
            return 2;
        }
        return 1;
    }
}
