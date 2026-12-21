package io.kestra.plugin.kubernetes.core;

import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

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
        description = """
            Maximum duration to wait after completion for the log stream to go quiet before fetching final logs.
            The wait ends as soon as no new log line arrives for 1 second.
            Default PT30S; increase in high-throughput clusters to avoid missing trailing logs."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Duration> waitForLogInterval = Property.ofValue(DEFAULT_WAIT_FOR_LOG_INTERVAL);

    // Constants for file paths and working directory
    private static final String KESTRA_WORKING_DIR = "/kestra/working-dir";
    private static final String WORKING_DIR_VAR = "workingDir";
    private static final String OUTPUT_FILES_VAR = "outputFiles";

    // Short retry budget for the best-effort output-file download after a pod has already failed.
    private static final Duration FAILED_OUTPUT_FILES_RETRY_MAX_DURATION = Duration.ofSeconds(5);

    private static final Duration DEFAULT_WAIT_FOR_LOG_INTERVAL = Duration.ofSeconds(30);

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
     * Executes the pod lifecycle: validate input files, find or create the pod, wait for it and upload
     * input files, stream logs, wait for completion, download output files, then clean up.
     * See the private step methods for each phase.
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
            Map<String, Object> additionalVars = buildAdditionalVars(runContext);

            String namespace = runContext.render(this.namespace).as(String.class).orElseThrow();
            Logger logger = runContext.logger();

            this.currentNamespace = namespace;

            Map<String, String> validatedInputFiles = prepareInputFiles(runContext, additionalVars);

            try (
                KubernetesClient client = PodService.client(currentConfig);
                PodLogService podLogService = new PodLogService()
            ) {
                Pod pod = findOrCreatePod(runContext, client, namespace, additionalVars, logger);
                currentPodName.set(pod.getMetadata().getName());

                return runPod(runContext, client, podLogService, pod, additionalVars, validatedInputFiles, rWaitUntilRunning);
            }
        } finally {
            killed.set(false);
            currentPodName.set(null);
            currentNamespace = null;
            currentConfig = null;
        }
    }

    private Map<String, Object> buildAdditionalVars(RunContext runContext) throws IllegalVariableEvaluationException {
        Map<String, Object> additionalVars = new HashMap<>();
        additionalVars.put(WORKING_DIR_VAR, KESTRA_WORKING_DIR);
        var outputFilesList = runContext.render(this.outputFiles).asList(String.class);
        if (!outputFilesList.isEmpty()) {
            Map<String, Object> outputFileVariables = new HashMap<>();
            outputFilesList.forEach(file -> outputFileVariables.put(file, KESTRA_WORKING_DIR + "/" + file));
            additionalVars.put(OUTPUT_FILES_VAR, outputFileVariables);
        }
        return additionalVars;
    }

    // Validate and prepare inputFiles BEFORE creating any Kubernetes resources
    // This provides fast failure with clear error messages instead of waiting for pod timeout
    private Map<String, String> prepareInputFiles(RunContext runContext, Map<String, Object> additionalVars) throws Exception {
        if (this.inputFiles == null) {
            return null;
        }

        Map<String, String> validatedInputFiles = PluginUtilsService.transformInputFiles(runContext, additionalVars, this.inputFiles);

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
        return validatedInputFiles;
    }

    private Output runPod(
        RunContext runContext,
        KubernetesClient client,
        PodLogService podLogService,
        Pod initialPod,
        Map<String, Object> additionalVars,
        Map<String, String> validatedInputFiles,
        Duration rWaitUntilRunning) throws Exception {
        Logger logger = runContext.logger();
        // The phases reassign the pod; cleanup must see the latest reference
        AtomicReference<Pod> currentPod = new AtomicReference<>(initialPod);

        try (Watch ignored = PodService.podRef(client, initialPod).watch(listOptions(runContext), new PodWatcher(logger))) {
            try {
                return runPhases(runContext, client, podLogService, currentPod, additionalVars, validatedInputFiles, rWaitUntilRunning);
            } finally {
                cleanup(runContext, client, currentPod.get(), logger);
            }
        } catch (InterruptedException | InterruptedIOException e) {
            logger.info("Task was interrupted.");
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private Output runPhases(
        RunContext runContext,
        KubernetesClient client,
        PodLogService podLogService,
        AtomicReference<Pod> currentPod,
        Map<String, Object> additionalVars,
        Map<String, String> validatedInputFiles,
        Duration rWaitUntilRunning) throws Exception {
        Logger logger = runContext.logger();

        currentPod.set(awaitReadyAndUpload(runContext, client, currentPod.get(), validatedInputFiles, rWaitUntilRunning));

        // Set up log consumer for output parsing (used by both watch and fetchFinalLogs)
        AbstractLogConsumer logConsumer = new DefaultLogConsumer(runContext);
        podLogService.setLogConsumer(logConsumer);

        failIfNotStarted(runContext, client, podLogService, currentPod.get(), logConsumer);

        // Wait for containers to start (Running) or pod to reach terminal state (Succeeded/Failed/Unknown)
        // This ensures we proceed with log collection regardless of pod outcome
        currentPod.set(PodService.waitForContainersStartedOrCompleted(client, logger, currentPod.get(), rWaitUntilRunning));
        Pod pod = currentPod.get();

        Pod ended = streamAndWait(runContext, client, podLogService, pod, logConsumer);

        var rWaitForLogInterval = runContext.render(this.waitForLogInterval).as(Duration.class).orElse(DEFAULT_WAIT_FOR_LOG_INTERVAL);
        IllegalStateException failure = PodCompletion.handleEnd(
            ended, runContext, this.outputFiles != null, client, podLogService, logConsumer, rWaitForLogInterval, SIDECAR_FILES_CONTAINER_NAME
        );

        Map<String, URI> capturedOutputFiles = collectOutputFiles(runContext, client, pod, additionalVars, failure != null);

        Output builtOutput = PodCompletion.buildOutput(ended, logConsumer, capturedOutputFiles);

        if (failure != null) {
            throw new RunnableTaskException(failure.getMessage(), failure, builtOutput);
        }

        return builtOutput;
    }

    // Skips init-container setup and waitForPodReady for pods already running or completed (e.g. on resume).
    // Snapshot phase from the list call - fast-path GET in waitForContainersStartedOrCompleted is authoritative.
    private Pod awaitReadyAndUpload(RunContext runContext, KubernetesClient client, Pod pod, Map<String, String> validatedInputFiles, Duration rWaitUntilRunning)
        throws Exception {
        var podPhase = Optional.ofNullable(pod.getStatus()).map(io.fabric8.kubernetes.api.model.PodStatus::getPhase).orElse(null);
        if (PodService.PodPhase.RUNNING.value().equals(podPhase) || PodService.isCompletedPhase(podPhase)) {
            return pod;
        }

        // Files already validated and created before pod creation: wait for init container and upload them
        if (validatedInputFiles != null) {
            pod = PodService.waitForInitContainerRunning(client, pod, INIT_FILES_CONTAINER_NAME, rWaitUntilRunning);
            this.uploadInputFiles(runContext, PodService.podRef(client, pod), runContext.logger(), validatedInputFiles.keySet());
        }

        return PodService.waitForPodReady(client, pod, rWaitUntilRunning);
    }

    private void failIfNotStarted(RunContext runContext, KubernetesClient client, PodLogService podLogService, Pod pod, AbstractLogConsumer logConsumer)
        throws Exception {
        if (pod.getStatus() == null) {
            return;
        }
        if (PodService.PodPhase.FAILED.value().equals(pod.getStatus().getPhase()) || PodService.hasNonTransientWaitingContainer(pod)) {
            if (PodService.hasAnyContainerStarted(pod)) {
                podLogService.fetchFinalLogs(client, pod, runContext);
            }
            PodService.logPodEvents(client, pod, runContext.logger(), logConsumer);
            // A pod that exits before ContainersReady is observed lands here; build the Output
            // so vars already parsed by fetchFinalLogs survive the failure (issue #322).
            IllegalStateException failure = PodService.failedMessage(pod);
            throw new RunnableTaskException(failure.getMessage(), failure, PodCompletion.buildOutput(pod, logConsumer, null));
        }
    }

    private Pod streamAndWait(RunContext runContext, KubernetesClient client, PodLogService podLogService, Pod pod, AbstractLogConsumer logConsumer)
        throws Exception {
        Logger logger = runContext.logger();

        // Only start log streaming if pod is actually running
        // For pods that complete quickly, fetchFinalLogs will handle log collection
        if (pod.getStatus() != null && PodService.PodPhase.RUNNING.value().equals(pod.getStatus().getPhase())) {
            podLogService.watch(client, pod, logConsumer, runContext);
        }

        var waitRunningValue = runContext.render(this.waitRunning).as(Duration.class).orElseThrow();

        if (this.outputFiles != null) {
            return PodService.waitForCompletionExcept(client, logger, pod, waitRunningValue, SIDECAR_FILES_CONTAINER_NAME);
        }
        return waitForCompletion(client, logger, pod, waitRunningValue);
    }

    private Map<String, URI> collectOutputFiles(RunContext runContext, KubernetesClient client, Pod pod, Map<String, Object> additionalVars, boolean podFailed)
        throws Exception {
        if (this.outputFiles == null) {
            return null;
        }

        var podRef = PodService.podRef(client, pod);
        Logger logger = runContext.logger();
        try {
            // Full retry budget on success; a short one on failure so an already-failed pod
            // does not burn the whole ~60s window for best-effort output files.
            Duration downloadRetryBudget = podFailed
                ? FAILED_OUTPUT_FILES_RETRY_MAX_DURATION
                : PodService.DEFAULT_RETRY_MAX_DURATION;
            Map<Path, Path> pathMap = this.downloadOutputFiles(runContext, podRef, logger, additionalVars, downloadRetryBudget);
            return outputFiles(runContext, runContext.render(this.outputFiles).asList(String.class), pathMap);
        } catch (Exception e) {
            // On success a download error is a real failure and must propagate.
            if (!podFailed) {
                throw e;
            }
            logger.warn("Unable to download output files after pod failure: {}", e.getMessage(), e);
            return null;
        }
    }

    private void cleanup(RunContext runContext, KubernetesClient client, Pod pod, Logger logger) throws IllegalVariableEvaluationException {
        PodCompletion.signalSidecar(runContext, client, pod, logger, SIDECAR_FILES_CONTAINER_NAME, ENDED_MARKER);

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

            var resumed = PodResumeSelector.select(existingPods, attempt);

            boolean rDelete = runContext.render(this.delete).as(Boolean.class).orElse(true);
            PodResumeSelector.deleteStalePods(client, existingPods, resumed, rDelete, taskrunId, logger);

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
     * Maps output files from the pod's working directory to Kestra internal storage.
     * Delegates to {@link AbstractPod#outputFiles(RunContext, List, Map)}, kept here as public API.
     */
    public static Map<String, URI> outputFiles(RunContext runContext, List<String> outputs, Map<Path, Path> pathMap) throws Exception {
        return AbstractPod.outputFiles(runContext, outputs, pathMap);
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
