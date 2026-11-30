package io.kestra.plugin.kubernetes.core;

import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.ImmutableMap;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.models.tasks.runners.DefaultLogConsumer;
import io.kestra.core.models.tasks.runners.PluginUtilsService;
import io.kestra.core.models.tasks.runners.ScriptService;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.kubernetes.AbstractPod;
import io.kestra.plugin.kubernetes.models.Metadata;
import io.kestra.plugin.kubernetes.models.PodStatus;
import io.kestra.plugin.kubernetes.shared.models.Connection;
import io.kestra.plugin.kubernetes.shared.services.InstanceService;
import io.kestra.plugin.kubernetes.shared.services.PodLogService;
import io.kestra.plugin.kubernetes.shared.services.PodService;
import io.kestra.plugin.kubernetes.shared.watchers.PodWatcher;

import io.fabric8.kubernetes.api.model.*;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.Watch;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import lombok.extern.slf4j.Slf4j;

import static io.kestra.core.utils.Rethrow.throwFunction;
import static io.kestra.plugin.kubernetes.shared.services.PodService.waitForCompletion;

/**
 * Creates and manages a Kubernetes pod, handling its complete lifecycle from creation to cleanup.
 *
 * <h2>Key Features</h2>
 * <ul>
 * <li>Creates pods from YAML specifications with template variable support</li>
 * <li>Supports input file upload and output file download via init containers and sidecars</li>
 * <li>Streams logs in real-time during pod execution</li>
 * <li>Can resume execution of existing pods when task is restarted</li>
 * <li>Handles graceful cleanup and pod deletion after completion or failure</li>
 * </ul>
 *
 * <h2>File Transfer Mechanism</h2>
 * When inputFiles or outputFiles are specified, the pod is configured with additional containers:
 * <ul>
 * <li><b>Init container (init-files):</b> Waits for input files to be uploaded before starting main containers.
 * Files are uploaded to {@code /kestra/working-dir} via Kubernetes exec API.</li>
 * <li><b>Sidecar container (out-files):</b> Waits for an "ended" marker file before allowing pod deletion,
 * ensuring output files are collected. The sidecar exits gracefully when signaled.</li>
 * <li><b>Shared volume:</b> A volume named "kestra-files" is mounted at {@code /kestra} in all containers
 * to enable file sharing between Kestra and the pod.</li>
 * </ul>
 *
 * <h2>Resume Behavior</h2>
 * When {@code resume=true} (default), the task attempts to reconnect to an existing pod with a matching
 * {@code kestra.io/taskrun-id} label, whatever attempt created it. This allows recovery from
 * interrupted executions (including RESUBMITTED tasks after a worker crash) without restarting the pod.
 * Stale non-terminal pods from previous attempts are deleted, and a new pod is created when none is resumable.
 *
 * <h2>Pod Lifecycle</h2>
 * <ol>
 * <li>Pod is created (or existing pod is found if resuming)</li>
 * <li>Wait for pod to reach Running state (timeout: waitUntilRunning)</li>
 * <li>Upload input files if specified</li>
 * <li>Stream logs from all containers</li>
 * <li>Wait for pod completion (timeout: waitRunning)</li>
 * <li>Download output files if specified</li>
 * <li>Delete pod if delete=true</li>
 * </ol>
 *
 * @see io.kestra.plugin.kubernetes.AbstractPod for file transfer implementation details
 * @see io.kestra.plugin.kubernetes.shared.services.PodService for pod lifecycle utilities
 * @see io.kestra.plugin.kubernetes.shared.services.PodLogService for log streaming
 */
@SuperBuilder
@ToString
@EqualsAndHashCode(callSuper = true)
@Getter
@NoArgsConstructor
@Schema(
    title = "Run a Kubernetes pod and collect logs",
    description = "Creates or resumes a pod from the provided spec, streams container logs, and handles file upload/download via init and sidecar containers. Deletes the pod by default after completion and waits briefly for late-arriving logs. Transient ResourceQuota `409 Conflict` errors on pod creation are retried automatically (up to 5 attempts)."
)
@Plugin(
    aliases = { "io.kestra.plugin.kubernetes.PodCreate" },
    examples = {
        @Example(
            title = "Create a Pod with a service account.",
            full = true,
            code = """
                id: kubernetes_pod_create
                namespace: company.team

                tasks:
                  - id: pod_create
                    type: io.kestra.plugin.kubernetes.core.PodCreate
                    namespace: default
                    connection:
                      masterUrl: "{{ secret('K8S_MASTER_URL') }}"
                      oauthToken: "{{ secret('K8S_TOKEN') }}"
                    metadata:
                      labels:
                        my-label: my-value
                    spec:
                      containers:
                      - name: unittest
                        image: debian:stable-slim
                        command:
                          - 'bash'
                          - '-c'
                          - 'for i in {1..10}; do echo $i; sleep 0.1; done'
                      restartPolicy: Never
                """
        ),
        @Example(
            title = "Create a Pod with input files and gather its output files.",
            full = true,
            code = """
                id: kubernetes_pod_create
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: pod_create
                    type: io.kestra.plugin.kubernetes.core.PodCreate
                    connection:
                      masterUrl: "{{ secret('K8S_MASTER_URL') }}"
                      oauthToken: "{{ secret('K8S_TOKEN') }}"
                    spec:
                      containers:
                      - name: unittest
                        image: centos
                        command:
                          - cp
                          - "{{workingDir}}/data.txt"
                          - "{{workingDir}}/out.txt"
                      restartPolicy: Never
                    waitUntilRunning: PT3M
                    inputFiles:
                      data.txt: "{{inputs.file}}"
                    outputFiles:
                      - out.txt
                """
        ),
        @Example(
            title = "Create a Pod with input files and gather its output files limiting resources for the init and sidecar containers.",
            full = true,
            code = """
                id: kubernetes_pod_create
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: pod_create
                    type: io.kestra.plugin.kubernetes.core.PodCreate
                    connection:
                      masterUrl: "{{ secret('K8S_MASTER_URL') }}"
                      oauthToken: "{{ secret('K8S_TOKEN') }}"
                    fileSidecar:
                      resources:
                        limits:
                          cpu: "300m"
                          memory: "512Mi"
                    spec:
                      containers:
                      - name: unittest
                        image: centos
                        command:
                          - cp
                          - "{{workingDir}}/data.txt"
                          - "{{workingDir}}/out.txt"
                      restartPolicy: Never
                    waitUntilRunning: PT3M
                    inputFiles:
                      data.txt: "{{inputs.file}}"
                    outputFiles:
                      - out.txt
                """
        ),
        @Example(
            title = "Create a Pod with default container spec applied to all containers for restrictive environments.",
            full = true,
            code = """
                id: kubernetes_pod_create_secure
                namespace: company.team

                inputs:
                  - id: file
                    type: FILE

                tasks:
                  - id: pod_create
                    type: io.kestra.plugin.kubernetes.core.PodCreate
                    connection:
                      masterUrl: "{{ secret('K8S_MASTER_URL') }}"
                      oauthToken: "{{ secret('K8S_TOKEN') }}"
                    containerDefaultSpec:
                      securityContext:
                        allowPrivilegeEscalation: false
                        capabilities:
                          drop:
                            - ALL
                        readOnlyRootFilesystem: true
                        seccompProfile:
                          type: RuntimeDefault
                      volumeMounts:
                        - name: tmp
                          mountPath: /tmp
                    spec:
                      volumes:
                        - name: tmp
                          emptyDir: {}
                      containers:
                      - name: main
                        image: centos
                        command:
                          - cp
                          - "{{workingDir}}/data.txt"
                          - "{{workingDir}}/out.txt"
                      restartPolicy: Never
                    waitUntilRunning: PT3M
                    inputFiles:
                      data.txt: "{{inputs.file}}"
                    outputFiles:
                      - out.txt
                """
        )
    }
)
@Slf4j
public class PodCreate extends AbstractPod implements RunnableTask<PodCreate.Output> {

    @Schema(
        title = "Pod metadata",
        description = "Name, labels, and annotations applied to the pod. Name is auto-generated from the task run when omitted. Supports template expressions."
    )
    @PluginProperty(dynamic = true, group = "advanced")
    private Map<String, Object> metadata;

    @Schema(
        title = "Pod specification",
        description = """
            Kubernetes Pod spec map defining containers, volumes, restart policy, and related settings.
            Must declare at least one container. Template expressions are allowed, including {{ workingDir }} resolving to '/kestra/working-dir' when inputFiles or outputFiles are configured.
            See [using pods](https://kubernetes.io/docs/concepts/workloads/pods/#using-pods) in the Kubernetes documentation for the full spec format.

            When inputFiles or outputFiles are configured, Kestra automatically injects file-transfer containers
            named `init-files` (init container) and `out-files` (sidecar). Any user-provided containers with
            those reserved names will be silently removed and replaced by Kestra's own containers.
            Additional containers you define alongside your main container are fully preserved as sidecars.
            """
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    private Map<String, Object> spec;

    @Schema(
        title = "Delete pod after task completion",
        description = "Default true. Deletes the pod after success or failure; set to false to keep it for debugging. Pods are still deleted when the task is killed."
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "advanced")
    private final Property<Boolean> delete = Property.ofValue(true);

    @Schema(
        title = "Resume an existing pod when possible",
        description = "Default true. Reconnects to a pod labeled with the current taskrun ID, whatever attempt created it. A completed (Succeeded) pod is only resumed within the same attempt, so task retries re-run the workload. Stale pods from previous attempts are deleted. Still-active stale pods are removed even when `delete` is false, to protect quotas and concurrency limits."
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "advanced")
    private final Property<Boolean> resume = Property.ofValue(true);

    @Schema(
        title = "Maximum grace period for late logs",
        description = "Maximum duration to wait after completion for the log stream to go quiet before fetching final logs. The wait ends as soon as no new log line arrives for 1 second. Default PT30S; increase in high-throughput clusters to avoid missing trailing logs."
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Duration> waitForLogInterval = Property.ofValue(Duration.ofSeconds(30));

    // Constants for file paths and working directory
    private static final String KESTRA_WORKING_DIR = "/kestra/working-dir";
    private static final String WORKING_DIR_VAR = "workingDir";
    private static final String OUTPUT_FILES_VAR = "outputFiles";

    // Short retry budget for the best-effort output-file download after a pod has already failed.
    private static final Duration FAILED_OUTPUT_FILES_RETRY_MAX_DURATION = Duration.ofSeconds(5);

    // The wait for late logs ends once no log line has arrived for this long.
    private static final Duration LOG_QUIET_PERIOD = Duration.ofSeconds(1);
    private static final Duration LOG_QUIET_POLL_INTERVAL = Duration.ofMillis(100);

    // Kill handling state (internal runtime state, not user-configurable)
    @JsonIgnore
    private final AtomicBoolean killed = new AtomicBoolean(false);
    @JsonIgnore
    private final AtomicReference<String> currentPodName = new AtomicReference<>();
    @JsonIgnore
    private volatile String currentNamespace;
    @JsonIgnore
    private volatile Config currentConfig;

    /**
     * Executes the pod creation task and manages its complete lifecycle.
     *
     * <p>
     * This method orchestrates the following workflow:
     * <ol>
     * <li>Validates and prepares input files (if specified)</li>
     * <li>Creates a new pod or resumes an existing one (if resume=true)</li>
     * <li>Waits for pod initialization and uploads input files</li>
     * <li>Starts log streaming from all containers</li>
     * <li>Waits for pod completion with timeout enforcement</li>
     * <li>Downloads output files (if specified)</li>
     * <li>Cleans up and deletes the pod (if delete=true)</li>
     * </ol>
     *
     * <p>
     * <b>Thread Safety:</b> This method can be interrupted via {@link #kill()}, which will attempt
     * to delete the pod. The interrupt flag is temporarily cleared during cleanup to ensure
     * pod deletion succeeds even when the thread is interrupted.
     *
     * <p>
     * <b>Error Handling:</b> If the pod fails or times out, this method throws an exception
     * after attempting cleanup. The pod is deleted (if delete=true) regardless of success or failure.
     *
     * @param runContext the execution context providing access to variables, storage, and logging
     * @return Output containing pod metadata, status, output files, and any variables extracted from logs
     * @throws Exception if pod creation fails, times out, or terminates with a non-zero exit code
     * @throws IllegalStateException if input files are invalid or if pod fails to reach Running state
     * @throws RunnableTaskException if the pod or a container exits non-zero after completion; carries the Output so vars are not lost
     * @throws InterruptedException if the task is interrupted and returns null
     * @see #kill() for handling task interruption
     */
    @Override
    public PodCreate.Output run(RunContext runContext) throws Exception {

        Duration rWaitUntilRunning = runContext.render(this.waitUntilRunning).as(Duration.class).orElseThrow();

        try {
            Connection connection = this.getConnection();
            this.currentConfig = connection != null
                ? connection.toConfig(runContext, renderInheritClusterConfig(runContext))
                : null;

            super.init(runContext);
            Map<String, Object> additionalVars = new HashMap<>();
            additionalVars.put(WORKING_DIR_VAR, KESTRA_WORKING_DIR);
            var outputFilesList = runContext.render(this.outputFiles).asList(String.class);
            if (!outputFilesList.isEmpty()) {
                Map<String, Object> outputFileVariables = new HashMap<>();
                outputFilesList.forEach(file -> outputFileVariables.put(file, KESTRA_WORKING_DIR + "/" + file));
                additionalVars.put(OUTPUT_FILES_VAR, outputFileVariables);
            }

            String namespace = runContext.render(this.namespace).as(String.class).orElseThrow();
            Logger logger = runContext.logger();

            this.currentNamespace = namespace;

            // Validate and prepare inputFiles BEFORE creating any Kubernetes resources
            // This provides fast failure with clear error messages instead of waiting for pod timeout
            Map<String, String> validatedInputFiles = null;
            if (this.inputFiles != null) {
                validatedInputFiles = PluginUtilsService.transformInputFiles(runContext, additionalVars, this.inputFiles);

                // Check for null/empty values that would cause pod to hang indefinitely
                for (Map.Entry<String, String> entry : validatedInputFiles.entrySet()) {
                    if (entry.getValue() == null || entry.getValue().isEmpty()) {
                        throw new IllegalStateException(
                            "Input file '" + entry.getKey() + "' references a null or empty value. " +
                                "Please verify that the upstream task output exists."
                        );
                    }
                }

                // Pre-create files to validate accessibility before pod creation
                PluginUtilsService.createInputFiles(
                    runContext,
                    PodService.tempDir(runContext),
                    validatedInputFiles,
                    additionalVars
                );
            }

            try (
                KubernetesClient client = PodService.client(currentConfig);
                PodLogService podLogService = new PodLogService()
            ) {

                Pod pod = findOrCreatePod(runContext, client, namespace, additionalVars, logger);
                currentPodName.set(pod.getMetadata().getName());

                try (Watch ignored = PodService.podRef(client, pod).watch(listOptions(runContext), new PodWatcher(logger))) {
                    try {
                        // Skip init-container setup and waitForPodReady for pods already running or completed (e.g. on resume).
                        // Snapshot phase from the list call — fast-path GET in waitForContainersStartedOrCompleted is authoritative.
                        var podPhase = Optional.ofNullable(pod.getStatus()).map(io.fabric8.kubernetes.api.model.PodStatus::getPhase).orElse(null);
                        if (!PodService.PodPhase.RUNNING.value().equals(podPhase) && !PodService.isCompletedPhase(podPhase)) {
                            // wait for init container and upload files
                            if (validatedInputFiles != null) {
                                // Files already validated and created before pod creation
                                // Just need to wait for init container and upload them
                                pod = PodService.waitForInitContainerRunning(client, pod, INIT_FILES_CONTAINER_NAME, rWaitUntilRunning);
                                this.uploadInputFiles(runContext, PodService.podRef(client, pod), logger, validatedInputFiles.keySet());
                            }

                            // wait for pods ready
                            pod = PodService.waitForPodReady(client, pod, rWaitUntilRunning);
                        }

                        // Set up log consumer for output parsing (used by both watch and fetchFinalLogs)
                        AbstractLogConsumer logConsumer = new DefaultLogConsumer(runContext);
                        podLogService.setLogConsumer(logConsumer);

                        if (pod.getStatus() != null) {
                            if (PodService.PodPhase.FAILED.value().equals(pod.getStatus().getPhase()) || PodService.hasNonTransientWaitingContainer(pod)) {
                                if (PodService.hasAnyContainerStarted(pod)) {
                                    podLogService.fetchFinalLogs(client, pod, runContext);
                                }
                                PodService.logPodEvents(client, pod, logger, logConsumer);
                                // A pod that exits before ContainersReady is observed lands here; build the Output
                                // so vars already parsed by fetchFinalLogs survive the failure (issue #322).
                                IllegalStateException failure = PodService.failedMessage(pod);
                                throw new RunnableTaskException(failure.getMessage(), failure, buildOutput(pod, logConsumer, null));
                            }
                        }

                        // Wait for containers to start (Running) or pod to reach terminal state (Succeeded/Failed/Unknown)
                        // This ensures we proceed with log collection regardless of pod outcome
                        pod = PodService.waitForContainersStartedOrCompleted(client, logger, pod, rWaitUntilRunning);

                        // Only start log streaming if pod is actually running
                        // For pods that complete quickly, fetchFinalLogs will handle log collection
                        if (pod.getStatus() != null && PodService.PodPhase.RUNNING.value().equals(pod.getStatus().getPhase())) {
                            podLogService.watch(client, pod, logConsumer, runContext);
                        }

                        // wait until completion of the pods
                        Pod ended;
                        var waitRunningValue = runContext.render(this.waitRunning).as(Duration.class).orElseThrow();

                        if (this.outputFiles != null) {
                            ended = PodService.waitForCompletionExcept(client, logger, pod, waitRunningValue, SIDECAR_FILES_CONTAINER_NAME);
                        } else {
                            ended = waitForCompletion(client, logger, pod, waitRunningValue);
                        }

                        IllegalStateException failure = handleEnd(ended, runContext, this.outputFiles != null, client, podLogService, logConsumer);

                        Map<String, URI> capturedOutputFiles = null;
                        if (this.outputFiles != null) {
                            var podRef = PodService.podRef(client, pod);
                            try {
                                // Full retry budget on success; a short one on failure so an already-failed pod
                                // does not burn the whole ~60s window for best-effort output files.
                                Duration downloadRetryBudget = failure == null
                                    ? PodService.DEFAULT_RETRY_MAX_DURATION
                                    : FAILED_OUTPUT_FILES_RETRY_MAX_DURATION;
                                Map<Path, Path> pathMap = this.downloadOutputFiles(runContext, podRef, logger, additionalVars, downloadRetryBudget);
                                capturedOutputFiles = outputFiles(runContext, runContext.render(this.outputFiles).asList(String.class), pathMap);
                            } catch (Exception e) {
                                // On success a download error is a real failure and must propagate.
                                if (failure == null) {
                                    throw e;
                                }
                                logger.warn("Unable to download output files after pod failure: {}", e.getMessage(), e);
                            }
                        }

                        Output builtOutput = buildOutput(ended, logConsumer, capturedOutputFiles);

                        if (failure != null) {
                            throw new RunnableTaskException(failure.getMessage(), failure, builtOutput);
                        }

                        return builtOutput;
                    } finally {
                        // Signal sidecar to exit gracefully before pod deletion
                        // The sidecar container only exists when outputFiles is configured
                        boolean hasSidecar = pod.getSpec().getContainers().stream()
                            .anyMatch(container -> SIDECAR_FILES_CONTAINER_NAME.equals(container.getName()));

                        if (hasSidecar) {
                            try {
                                PodService.uploadMarker(
                                    runContext, PodService.podRef(client, pod),
                                    logger, ENDED_MARKER, SIDECAR_FILES_CONTAINER_NAME
                                );
                                logger.debug("Signaled sidecar to exit gracefully before pod deletion");
                            } catch (Exception markerException) {
                                // Failure is acceptable - pod might already be terminating
                                logger.debug("Could not signal sidecar (pod may be terminating): {}", markerException.getMessage());
                            }
                        }

                        // Delete the pod if not already killed externally (kill() deletes the pod itself)
                        if (!killed.get()) {
                            // Clear interrupt status before deletion to ensure the delete operation can complete
                            // When a task timeout occurs, the thread is interrupted, but we still need to clean up resources
                            boolean wasInterrupted = Thread.interrupted();
                            try {
                                delete(client, logger, pod, runContext);
                            } finally {
                                // Restore interrupt status after cleanup
                                if (wasInterrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                        }
                    }
                } catch (InterruptedException | InterruptedIOException e) {
                    logger.info("Task was interrupted.");
                    Thread.currentThread().interrupt();
                    return null;
                }
            }
        } finally {
            killed.set(false);
            currentPodName.set(null);
            currentNamespace = null;
            currentConfig = null;
        }
    }

    /**
     * Finds an existing pod to resume or creates a new pod.
     *
     * <p>
     * When {@code resume=true}, resumes the most recent resumable pod matching the taskrun ID,
     * whatever attempt created it (so a RESUBMITTED task reconnects, see issue #249). Other
     * non-terminal pods of the taskrun are deleted. Creates a new pod when none is resumable.
     *
     * @param runContext execution context for rendering properties and accessing variables
     * @param client Kubernetes client for pod operations
     * @param namespace namespace to search for or create the pod in
     * @param additionalVars additional variables to use for pod template rendering
     * @param logger logger for diagnostic messages
     * @return the pod to use (either found for resumption or newly created)
     * @throws Exception if pod creation fails or label selector construction fails
     */
    private Pod findOrCreatePod(
        RunContext runContext,
        KubernetesClient client,
        String namespace,
        Map<String, Object> additionalVars,
        Logger logger) throws Exception {
        if (runContext.render(this.resume).as(Boolean.class).orElseThrow()) {
            // Safe cast: runContext.getVariables() returns Map<String, Object> where "taskrun" is always a Map
            @SuppressWarnings("unchecked")
            Map<String, Object> taskrun = (Map<String, Object>) runContext.getVariables().get("taskrun");
            String taskrunId = ScriptService.normalize(String.valueOf(taskrun.get("id")));
            String attempt = ScriptService.normalize(String.valueOf(taskrun.get("attemptsCount")));
            String labelSelector = "kestra.io/taskrun-id=" + taskrunId;

            var existingPods = client.pods()
                .inNamespace(namespace)
                .list(new ListOptionsBuilder().withLabelSelector(labelSelector).build())
                .getItems();

            // creationTimestamp has 1-second granularity; equal stamps fall back to name, which is arbitrary
            Comparator<Pod> byPriority = Comparator.comparingInt(PodCreate::resumePriority);
            var resumed = existingPods.stream()
                .filter(p -> isResumableForAttempt(p, attempt))
                .max(
                    byPriority
                        .thenComparing(p -> p.getMetadata().getCreationTimestamp(), Comparator.nullsFirst(Comparator.naturalOrder()))
                        .thenComparing(p -> p.getMetadata().getName())
                )
                .orElse(null);

            // Delete stale pods so a previous attempt cannot break quotas or concurrency limits.
            // Active ones are always removed; terminal ones follow the `delete` property so
            // `delete=false` still keeps them for debugging. The delete waits for finalization:
            // with a pinned metadata name, creating the replacement before the old pod is gone
            // would fail with 409 AlreadyExists.
            boolean rDelete = runContext.render(this.delete).as(Boolean.class).orElse(true);
            for (Pod other : existingPods) {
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

            if (resumed != null) {
                logger.info("Pod '{}' is resumed from an already running pod", resumed.getMetadata().getName());
                return resumed;
            }
        }

        // Create new pod if resume is disabled or no suitable pod was found
        Pod pod = createPod(runContext, client, namespace, additionalVars);
        logger.info("Pod '{}' is created", pod.getMetadata().getName());
        return pod;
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

    /**
     * Maps output files from the pod's working directory to Kestra internal storage.
     *
     * <p>
     * This method is adapted from {@code FilesService.outputFiles()} to handle file paths
     * containing special characters (spaces, unicode) that are URL-encoded during transfer
     * from Kubernetes pods. The {@code pathMap} parameter preserves the mapping between
     * sanitized paths (used internally) and original unsanitized paths (for user visibility).
     *
     * <p>
     * <b>Why this exists:</b> When files are downloaded from Kubernetes pods via the exec API,
     * paths containing spaces or special characters are URL-encoded. This method uses the pathMap
     * to restore original file names when storing files in Kestra, ensuring users see the correct
     * file names in task outputs.
     *
     * @param runContext execution context for storage access and template rendering
     * @param outputs list of glob patterns matching files to capture (supports wildcards like {@code *.txt})
     * @param pathMap mapping from sanitized (encoded) paths to original unsanitized relative paths
     * @return map of original file paths to their storage URIs in Kestra's internal storage
     * @throws Exception if file matching fails, storage upload fails, or pathMap is missing entries
     * @throws IllegalStateException if a file path has no corresponding entry in pathMap
     */
    public static Map<String, URI> outputFiles(RunContext runContext, List<String> outputs, Map<Path, Path> pathMap) throws Exception {
        List<String> renderedOutputs = outputs != null ? runContext.render(outputs) : null;
        List<Path> allFilesMatching = runContext.workingDir().findAllFilesMatching(renderedOutputs);
        var outputFiles = allFilesMatching.stream()
            .map(throwFunction(path ->
            {
                Path unsanitizedRelative = pathMap.get(path);
                if (unsanitizedRelative == null) {
                    throw new IllegalStateException("No unsanitized relative file path found for " + path);
                }
                return new AbstractMap.SimpleEntry<>(
                    unsanitizedRelative.toString(),
                    runContext.storage().putFile(path.toFile(), resolveUniqueNameForFile(path))
                );
            }))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        if (runContext.logger().isTraceEnabled()) {
            runContext.logger().trace("Captured {} output file(s).", allFilesMatching.size());
        }

        return outputFiles;
    }

    private static String resolveUniqueNameForFile(final Path path) {
        return IdUtils.from(path.toString()) + "-" + path.toFile().getName();
    }

    private Pod createPod(RunContext runContext, KubernetesClient client, String namespace, Map<String, Object> additionalVars)
        throws java.io.IOException, io.kestra.core.exceptions.IllegalVariableEvaluationException {
        ObjectMeta metadata = InstanceService.fromMap(
            ObjectMeta.class,
            runContext,
            additionalVars,
            this.metadata,
            ImmutableMap.of("labels", ScriptService.labels(runContext, "kestra.io/"))
        );

        if (metadata.getName() == null) {
            metadata.setName(ScriptService.jobName(runContext));
        }

        PodSpec spec = InstanceService.fromMap(
            PodSpec.class,
            runContext,
            additionalVars,
            this.spec
        );

        // Apply default container spec to user-defined containers before adding file handling containers
        this.applyContainerDefaultSpec(runContext, spec);

        // Remove any user-provided containers that use Kestra's reserved file-transfer names.
        // This prevents conflicts when inputFiles or outputFiles are configured, since Kestra
        // injects its own init-files and out-files containers with those exact names.
        removeReservedContainers(spec, runContext.logger());

        this.handleFiles(runContext, spec);

        var pod = new PodBuilder()
            .withMetadata(metadata)
            .withSpec(spec)
            .build();

        return PodService.createWithConflictRetry(
            runContext.logger(),
            "pod",
            () -> client.pods().inNamespace(namespace).resource(pod).create()
        );
    }

    /**
     * Removes user-provided containers whose names conflict with Kestra's reserved file-transfer containers.
     * This ensures that when inputFiles or outputFiles are configured, Kestra can safely inject its own
     * init-files and out-files containers without duplicates. A warning is logged for each removed container.
     */
    private void removeReservedContainers(PodSpec spec, Logger logger) {
        var reserved = Set.of(INIT_FILES_CONTAINER_NAME, SIDECAR_FILES_CONTAINER_NAME);
        var containers = spec.getContainers();
        var toRemove = containers.stream()
            .filter(c -> reserved.contains(c.getName()))
            .toList();
        toRemove.forEach(c ->
        {
            logger.warn(
                "User-provided container '{}' uses a name reserved by Kestra for file transfer. " +
                    "It will be replaced by Kestra's own container.",
                c.getName()
            );
            containers.remove(c);
        });
    }

    private void delete(KubernetesClient client, Logger logger, Pod pod, RunContext runContext) throws IllegalVariableEvaluationException {
        if (runContext.render(delete).as(Boolean.class).orElseThrow()) {
            try {
                PodService.podRef(client, pod).delete();
                logger.info("Pod '{}' is deleted", pod.getMetadata().getName());
            } catch (Throwable e) {
                logger.warn("Unable to delete pod '{}'", pod.getMetadata().getName(), e);
            }
        }
    }

    /**
     * Builds the task {@link Output} from a pod's final state: metadata, status, the vars parsed from
     * its logs, and any captured output files (may be null). Shared by the success and failure paths so
     * a non-zero exit still surfaces them.
     */
    private Output buildOutput(Pod pod, AbstractLogConsumer logConsumer, Map<String, URI> outputFiles) {
        return Output.builder()
            .metadata(Metadata.from(pod.getMetadata()))
            .status(PodStatus.from(pod.getStatus()))
            .vars(logConsumer.getOutputs())
            .outputFiles(outputFiles)
            .build();
    }

    /**
     * Waits until no new log line has been received for {@code quietPeriod}, or until {@code maxWait} has elapsed.
     * A pod that stops logging returns after about {@code quietPeriod} instead of always waiting {@code maxWait}.
     *
     * @param lastLogTimestamp timestamp of the last log line received, may return null when no log was received yet
     */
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
     * throw while fetching logs), so the caller can build the {@link Output} before raising the failure
     * and keep the original exception as the cause.
     */
    private IllegalStateException handleEnd(Pod ended, RunContext runContext, boolean hasOutputFiles, KubernetesClient client, PodLogService podLogService, AbstractLogConsumer logConsumer)
        throws Exception {
        Logger logger = runContext.logger();

        // Wait for the async log stream (watchLog) to go quiet, at most waitForLogInterval
        var rWaitForLogInterval = runContext.render(this.waitForLogInterval).as(Duration.class).orElseThrow();
        awaitLogQuiescence(
            () -> podLogService.getOutputStream() == null ? null : podLogService.getOutputStream().getLastTimestamp(),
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
                PodService.checkContainerFailures(ended, SIDECAR_FILES_CONTAINER_NAME, logger);
            } catch (IllegalStateException e) {
                return e;
            }
        } else if (ended.getStatus() != null && ended.getStatus().getPhase().equals(PodService.PodPhase.FAILED.value())) {
            // For pods without outputFiles, check pod phase
            return PodService.failedMessage(ended);
        }

        return null;
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Returned pod metadata",
            description = "Metadata from the pod at task completion."
        )
        private final Metadata metadata;

        @Schema(
            title = "Returned pod status",
            description = "Kubernetes status snapshot used to set the task final state."
        )
        private final PodStatus status;

        @Schema(
            title = "Downloaded output file URIs",
            description = "Kestra internal storage URIs for files fetched from the pod sidecar."
        )
        @PluginProperty(additionalProperties = URI.class)
        private final Map<String, URI> outputFiles;

        @Schema(
            title = "Extracted variables from pod logs",
            description = "Key/value pairs parsed from container log output."
        )
        private final Map<String, Object> vars;

        @Override
        public Optional<State.Type> finalState() {
            return status != null ? stateFromStatus(status) : io.kestra.core.models.tasks.Output.super.finalState();
        }

        private Optional<State.Type> stateFromStatus(PodStatus status) {
            if (isFailed(status)) {
                return Optional.of(State.Type.FAILED);
            }
            return Optional.empty();
        }
    }

    private static boolean isFailed(PodStatus podStatus) {
        return podStatus.getConditions().stream().anyMatch(podCondition -> Objects.equals(podCondition.getReason(), "PodFailed")) ||
            podStatus.getContainerStatuses().stream().anyMatch(
                containerStatus -> containerStatus.getState().getTerminated() != null && Objects.equals(containerStatus.getState().getTerminated().getReason(), "ContainerCannotRun")
            );
    }

    /**
     * Terminates the running pod immediately when the task is killed.
     *
     * <p>
     * This method is called by the Kestra framework when a task needs to be terminated,
     * typically due to:
     * <ul>
     * <li>Task-level timeout configured in the flow</li>
     * <li>Manual task cancellation by a user</li>
     * <li>Execution cancellation</li>
     * </ul>
     *
     * <p>
     * <b>Thread Safety:</b> This method uses {@link AtomicBoolean#compareAndSet(boolean, boolean)}
     * to ensure the pod is deleted exactly once, even if kill() is called multiple times or
     * concurrently from different threads.
     *
     * <p>
     * <b>Grace Period:</b> The pod is deleted with a grace period of 0 seconds, which forces
     * immediate termination. This is intentional for kill operations to stop the pod as quickly
     * as possible without waiting for graceful shutdown.
     *
     * <p>
     * <b>Error Handling:</b> If pod deletion fails (e.g., pod already deleted, API error),
     * the error is logged but not thrown, allowing the kill operation to complete without
     * disrupting the task cancellation process.
     *
     * @see #run(RunContext) for the main execution flow that this method interrupts
     */
    @Override
    public void kill() {
        if (!killed.compareAndSet(false, true)) {
            return;
        }

        if (currentPodName.get() == null || currentNamespace == null) {
            log.debug("Kill called but pod context not available.");
            return;
        }

        log.warn("Task was killed, deleting the pod '{}' in namespace '{}'.", currentPodName.get(), currentNamespace);

        try (KubernetesClient client = PodService.client(currentConfig)) {
            client.pods()
                .inNamespace(currentNamespace)
                .withName(currentPodName.get())
                .withGracePeriod(0L)
                .delete();
            log.info("Pod '{}' from killed task has been deleted.", currentPodName.get());
        } catch (Exception e) {
            log.warn("Failed to delete pod '{}' on kill: {}", currentPodName.get(), e.getMessage());
        }
    }
}
