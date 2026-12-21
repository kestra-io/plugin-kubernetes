package io.kestra.plugin.kubernetes.core;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.models.tasks.runners.DefaultLogConsumer;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kubernetes.shared.services.PodLogService;
import io.kestra.plugin.kubernetes.shared.services.PodService;
import io.kestra.plugin.kubernetes.shared.watchers.PodWatcher;

import io.fabric8.kubernetes.api.model.ListOptions;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.Watch;
import io.fabric8.kubernetes.client.dsl.PodResource;

import static io.kestra.plugin.kubernetes.shared.services.PodService.waitForCompletion;

/**
 * Per-run execution phases of {@link PodCreate}, from waiting for the pod to cleaning it up.
 * Properties are kept unrendered and rendered at the point of use, as {@code PodCreate} always did.
 */
final class PodRun {

    // Short retry budget for the best-effort output-file download after a pod has already failed.
    private static final Duration FAILED_OUTPUT_FILES_RETRY_MAX_DURATION = Duration.ofSeconds(5);

    // protected in AbstractPod, so PodCreate hands them over as method references
    @FunctionalInterface
    interface ListOptionsProvider {
        ListOptions get() throws Exception;
    }

    @FunctionalInterface
    interface InputUploader {
        void upload(RunContext runContext, PodResource podResource, Logger logger, Set<String> inputFiles) throws IOException;
    }

    @FunctionalInterface
    interface OutputDownloader {
        Map<Path, Path> download(RunContext runContext, PodResource podResource, Logger logger, Map<String, Object> additionalVars, Duration retryMaxDuration)
            throws Exception;
    }

    private final RunContext runContext;
    private final Logger logger;
    private final KubernetesClient client;
    private final PodLogService podLogService;
    private final AtomicBoolean killed;
    private final Property<List<String>> outputFiles;
    private final Property<Duration> waitRunning;
    private final Property<Duration> waitForLogInterval;
    private final Property<Boolean> delete;
    private final String sidecarContainerName;
    private final String endedMarker;
    private final ListOptionsProvider listOptions;
    private final InputUploader inputUploader;
    private final OutputDownloader outputDownloader;

    @SuppressWarnings("java:S107")
    PodRun(
        RunContext runContext,
        KubernetesClient client,
        PodLogService podLogService,
        AtomicBoolean killed,
        Property<List<String>> outputFiles,
        Property<Duration> waitRunning,
        Property<Duration> waitForLogInterval,
        Property<Boolean> delete,
        String sidecarContainerName,
        String endedMarker,
        ListOptionsProvider listOptions,
        InputUploader inputUploader,
        OutputDownloader outputDownloader) {
        this.runContext = runContext;
        this.logger = runContext.logger();
        this.client = client;
        this.podLogService = podLogService;
        this.killed = killed;
        this.outputFiles = outputFiles;
        this.waitRunning = waitRunning;
        this.waitForLogInterval = waitForLogInterval;
        this.delete = delete;
        this.sidecarContainerName = sidecarContainerName;
        this.endedMarker = endedMarker;
        this.listOptions = listOptions;
        this.inputUploader = inputUploader;
        this.outputDownloader = outputDownloader;
    }

    PodCreate.Output run(Pod initialPod, Map<String, Object> additionalVars, Map<String, String> validatedInputFiles, String initContainerName, Duration rWaitUntilRunning)
        throws Exception {
        // The phases reassign the pod; cleanup must see the latest reference
        AtomicReference<Pod> currentPod = new AtomicReference<>(initialPod);

        try (Watch ignored = PodService.podRef(client, initialPod).watch(listOptions.get(), new PodWatcher(logger))) {
            try {
                return runPhases(currentPod, additionalVars, validatedInputFiles, initContainerName, rWaitUntilRunning);
            } finally {
                cleanup(currentPod.get());
            }
        } catch (InterruptedException | InterruptedIOException e) {
            logger.info("Task was interrupted.");
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private PodCreate.Output runPhases(
        AtomicReference<Pod> currentPod,
        Map<String, Object> additionalVars,
        Map<String, String> validatedInputFiles,
        String initContainerName,
        Duration rWaitUntilRunning) throws Exception {
        currentPod.set(awaitReadyAndUpload(currentPod.get(), validatedInputFiles, initContainerName, rWaitUntilRunning));

        // Set up log consumer for output parsing (used by both watch and fetchFinalLogs)
        AbstractLogConsumer logConsumer = new DefaultLogConsumer(runContext);
        podLogService.setLogConsumer(logConsumer);

        failIfNotStarted(currentPod.get(), logConsumer);

        // Wait for containers to start (Running) or pod to reach terminal state (Succeeded/Failed/Unknown)
        // This ensures we proceed with log collection regardless of pod outcome
        currentPod.set(PodService.waitForContainersStartedOrCompleted(client, logger, currentPod.get(), rWaitUntilRunning));
        Pod pod = currentPod.get();

        Pod ended = streamAndWait(pod, logConsumer);

        var rWaitForLogInterval = runContext.render(this.waitForLogInterval).as(Duration.class).orElse(PodCreate.DEFAULT_WAIT_FOR_LOG_INTERVAL);
        IllegalStateException failure = PodCompletion.handleEnd(
            ended, runContext, this.outputFiles != null, client, podLogService, logConsumer, rWaitForLogInterval, sidecarContainerName
        );

        Map<String, URI> capturedOutputFiles = collectOutputFiles(pod, additionalVars, failure != null);

        PodCreate.Output builtOutput = PodCompletion.buildOutput(ended, logConsumer, capturedOutputFiles);

        if (failure != null) {
            throw new RunnableTaskException(failure.getMessage(), failure, builtOutput);
        }

        return builtOutput;
    }

    // Skips init-container setup and waitForPodReady for pods already running or completed (e.g. on resume).
    // Snapshot phase from the list call - fast-path GET in waitForContainersStartedOrCompleted is authoritative.
    private Pod awaitReadyAndUpload(Pod pod, Map<String, String> validatedInputFiles, String initContainerName, Duration rWaitUntilRunning)
        throws Exception {
        var podPhase = Optional.ofNullable(pod.getStatus()).map(io.fabric8.kubernetes.api.model.PodStatus::getPhase).orElse(null);
        if (PodService.PodPhase.RUNNING.value().equals(podPhase) || PodService.isCompletedPhase(podPhase)) {
            return pod;
        }

        // Files already validated and created before pod creation: wait for init container and upload them
        if (validatedInputFiles != null) {
            pod = PodService.waitForInitContainerRunning(client, pod, initContainerName, rWaitUntilRunning);
            inputUploader.upload(runContext, PodService.podRef(client, pod), logger, validatedInputFiles.keySet());
        }

        return PodService.waitForPodReady(client, pod, rWaitUntilRunning);
    }

    private void failIfNotStarted(Pod pod, AbstractLogConsumer logConsumer) throws Exception {
        if (pod.getStatus() == null) {
            return;
        }
        if (PodService.PodPhase.FAILED.value().equals(pod.getStatus().getPhase()) || PodService.hasNonTransientWaitingContainer(pod)) {
            if (PodService.hasAnyContainerStarted(pod)) {
                podLogService.fetchFinalLogs(client, pod, runContext);
            }
            PodService.logPodEvents(client, pod, logger, logConsumer);
            // A pod that exits before ContainersReady is observed lands here; build the Output
            // so vars already parsed by fetchFinalLogs survive the failure (issue #322).
            IllegalStateException failure = PodService.failedMessage(pod);
            throw new RunnableTaskException(failure.getMessage(), failure, PodCompletion.buildOutput(pod, logConsumer, null));
        }
    }

    private Pod streamAndWait(Pod pod, AbstractLogConsumer logConsumer) throws Exception {
        // Only start log streaming if pod is actually running
        // For pods that complete quickly, fetchFinalLogs will handle log collection
        if (pod.getStatus() != null && PodService.PodPhase.RUNNING.value().equals(pod.getStatus().getPhase())) {
            podLogService.watch(client, pod, logConsumer, runContext);
        }

        var waitRunningValue = runContext.render(this.waitRunning).as(Duration.class).orElseThrow();

        if (this.outputFiles != null) {
            return PodService.waitForCompletionExcept(client, logger, pod, waitRunningValue, sidecarContainerName);
        }
        return waitForCompletion(client, logger, pod, waitRunningValue);
    }

    private Map<String, URI> collectOutputFiles(Pod pod, Map<String, Object> additionalVars, boolean podFailed) throws Exception {
        if (this.outputFiles == null) {
            return null;
        }

        var podRef = PodService.podRef(client, pod);
        try {
            // Full retry budget on success; a short one on failure so an already-failed pod
            // does not burn the whole ~60s window for best-effort output files.
            Duration downloadRetryBudget = podFailed
                ? FAILED_OUTPUT_FILES_RETRY_MAX_DURATION
                : PodService.DEFAULT_RETRY_MAX_DURATION;
            Map<Path, Path> pathMap = outputDownloader.download(runContext, podRef, logger, additionalVars, downloadRetryBudget);
            return PodCreate.outputFiles(runContext, runContext.render(this.outputFiles).asList(String.class), pathMap);
        } catch (Exception e) {
            // On success a download error is a real failure and must propagate.
            if (!podFailed) {
                throw e;
            }
            logger.warn("Unable to download output files after pod failure: {}", e.getMessage(), e);
            return null;
        }
    }

    private void cleanup(Pod pod) throws IllegalVariableEvaluationException {
        PodCompletion.signalSidecar(runContext, client, pod, logger, sidecarContainerName, endedMarker);

        // Delete the pod if not already killed externally (kill() deletes the pod itself)
        if (!killed.get()) {
            // Clear interrupt status before deletion to ensure the delete operation can complete
            // When a task timeout occurs, the thread is interrupted, but we still need to clean up resources
            boolean wasInterrupted = Thread.interrupted();
            try {
                delete(pod);
            } finally {
                // Restore interrupt status after cleanup
                if (wasInterrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private void delete(Pod pod) throws IllegalVariableEvaluationException {
        if (runContext.render(delete).as(Boolean.class).orElseThrow()) {
            try {
                PodService.podRef(client, pod).delete();
                logger.info("Pod '{}' is deleted", pod.getMetadata().getName());
            } catch (Throwable e) {
                logger.warn("Unable to delete pod '{}'", pod.getMetadata().getName(), e);
            }
        }
    }
}
