package io.kestra.plugin.kubernetes.core;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.slf4j.Logger;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kubernetes.models.Metadata;
import io.kestra.plugin.kubernetes.models.PodStatus;
import io.kestra.plugin.kubernetes.shared.services.PodLogService;
import io.kestra.plugin.kubernetes.shared.services.PodService;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;

/**
 * End-of-run steps of {@link PodCreate} that need no task properties.
 */
final class PodCompletion {

    static final Duration LOG_QUIET_PERIOD = Duration.ofSeconds(1);
    static final Duration LOG_QUIET_POLL_INTERVAL = Duration.ofMillis(100);

    private PodCompletion() {
    }

    // Returns once no new log line arrived for quietPeriod, or after maxWait.
    static void awaitLogQuiescence(Supplier<Instant> lastLogTimestamp, Duration maxWait, Duration quietPeriod, Duration pollInterval)
        throws InterruptedException {
        var deadline = System.nanoTime() + maxWait.toNanos();
        var lastSeen = lastLogTimestamp.get();
        var quietSince = System.nanoTime();

        while (true) {
            var now = System.nanoTime();
            if (now - quietSince >= quietPeriod.toNanos() || now >= deadline) {
                return;
            }

            Thread.sleep(Math.max(1, Math.min(pollInterval.toMillis(), TimeUnit.NANOSECONDS.toMillis(deadline - now))));

            var current = lastLogTimestamp.get();
            if (!Objects.equals(current, lastSeen)) {
                lastSeen = current;
                quietSince = System.nanoTime();
            }
        }
    }

    /**
     * Collects late logs and returns the failure as an {@link IllegalStateException} if the pod or a
     * container failed, {@code null} otherwise. It does not throw on pod/container failure (it may still
     * throw while fetching logs), so the caller can build the {@link PodCreate.Output} before raising the failure
     * and keep the original exception as the cause.
     */
    static IllegalStateException handleEnd(Pod ended, RunContext runContext, boolean hasOutputFiles, KubernetesClient client, PodLogService podLogService, AbstractLogConsumer logConsumer,
        Duration rWaitForLogInterval, String sidecarContainerName)
        throws Exception {
        Logger logger = runContext.logger();

        awaitLogQuiescence(
            () -> podLogService.getOutputStream().getLastTimestamp(),
            rWaitForLogInterval,
            LOG_QUIET_PERIOD,
            LOG_QUIET_POLL_INTERVAL
        );

        // Fetch any remaining logs that the watch stream may have missed
        // Check if pod still exists after the wait (may have been deleted during the wait window)
        Pod currentPod = PodService.podRef(client, ended).get();
        if (currentPod != null) {
            podLogService.fetchFinalLogs(client, ended, runContext);

            if (!PodService.PodPhase.SUCCEEDED.value().equals(ended.getStatus().getPhase())) {
                PodService.logPodEvents(client, ended, logger, logConsumer);
            }
        } else {
            logger.debug("Pod '{}' was already deleted, skipping fetchFinalLogs", ended.getMetadata().getName());
        }

        // Check for failures based on whether outputFiles are configured
        if (hasOutputFiles) {
            // For pods with outputFiles, check container exit codes
            // (pod phase stays "Running" due to sidecar container)
            try {
                PodService.checkContainerFailures(ended, sidecarContainerName, logger);
            } catch (IllegalStateException e) {
                return e;
            }
        } else if (ended.getStatus() != null && ended.getStatus().getPhase().equals(PodService.PodPhase.FAILED.value())) {
            // For pods without outputFiles, check pod phase
            return PodService.failedMessage(ended);
        }

        return null;
    }

    /**
     * Builds the task {@link PodCreate.Output} from a pod's final state: metadata, status, the vars parsed from
     * its logs, and any captured output files (may be null). Shared by the success and failure paths so
     * a non-zero exit still surfaces them.
     */
    static PodCreate.Output buildOutput(Pod pod, AbstractLogConsumer logConsumer, Map<String, URI> outputFiles) {
        return PodCreate.Output.builder()
            .metadata(Metadata.from(pod.getMetadata()))
            .status(PodStatus.from(pod.getStatus()))
            .vars(logConsumer.getOutputs())
            .outputFiles(outputFiles)
            .build();
    }

    /**
     * Signals the sidecar to exit gracefully before pod deletion. The sidecar container only exists when
     * outputFiles is configured. Never throws: the pod might already be terminating.
     */
    static void signalSidecar(RunContext runContext, KubernetesClient client, Pod pod, Logger logger, String sidecarContainerName, String endedMarker) {
        boolean hasSidecar = pod.getSpec().getContainers().stream()
            .anyMatch(container -> sidecarContainerName.equals(container.getName()));

        if (hasSidecar) {
            try {
                PodService.uploadMarker(
                    runContext, PodService.podRef(client, pod),
                    logger, endedMarker, sidecarContainerName
                );
                logger.debug("Signaled sidecar to exit gracefully before pod deletion");
            } catch (Exception markerException) {
                // Failure is acceptable - pod might already be terminating
                logger.debug("Could not signal sidecar (pod may be terminating): {}", markerException.getMessage());
            }
        }
    }
}
