package io.kestra.plugin.kubernetes.core;

import java.net.URI;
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
import io.kestra.core.models.tasks.runners.PluginUtilsService;
import io.kestra.core.models.tasks.runners.ScriptService;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.kubernetes.AbstractPod;
import io.kestra.plugin.kubernetes.models.Metadata;
import io.kestra.plugin.kubernetes.models.PodStatus;
import io.kestra.plugin.kubernetes.shared.models.Connection;
import io.kestra.plugin.kubernetes.shared.services.InstanceService;
import io.kestra.plugin.kubernetes.shared.services.LogCheckpoint;
import io.kestra.plugin.kubernetes.shared.services.PodLogService;
import io.kestra.plugin.kubernetes.shared.services.PodService;

import io.fabric8.kubernetes.api.model.*;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import lombok.extern.slf4j.Slf4j;

import static io.kestra.plugin.kubernetes.shared.services.FileTransferProtocol.INIT_FILES_CONTAINER_NAME;
import static io.kestra.plugin.kubernetes.shared.services.FileTransferProtocol.SIDECAR_FILES_CONTAINER_NAME;
import static io.kestra.plugin.kubernetes.shared.services.FileTransferProtocol.WORKING_DIR;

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
 * The position of the last log line read is recorded on the pod, so a resumed attempt does not log earlier lines again.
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
        description = "Default true. Reconnects to a pod labeled with the current taskrun ID, whatever attempt created it. A completed (Succeeded) pod is only resumed within the same attempt, so task retries re-run the workload. Stale pods from previous attempts are deleted. Still-active stale pods are removed even when `delete` is false, to protect quotas and concurrency limits. A resumed attempt continues logging after the last position recorded on the pod, which needs the `patch` permission on pods; without it, earlier log lines are repeated."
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

    private static final String WORKING_DIR_VAR = "workingDir";
    private static final String OUTPUT_FILES_VAR = "outputFiles";

    static final Duration DEFAULT_WAIT_FOR_LOG_INTERVAL = Duration.ofSeconds(30);

    // Kill handling state (internal runtime state, not user-configurable)
    @JsonIgnore
    private final AtomicBoolean killed = new AtomicBoolean(false);
    @JsonIgnore
    private final AtomicReference<String> currentPodName = new AtomicReference<>();
    @JsonIgnore
    private volatile String currentNamespace;
    @JsonIgnore
    private volatile Config currentConfig;
    @JsonIgnore
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final AtomicReference<LogCheckpoint> logCheckpoint = new AtomicReference<>();

    /**
     * Validates input files, finds or creates the pod, then delegates the lifecycle to {@link PodRun}.
     * The interrupt flag is cleared during cleanup so the pod deletion succeeds, and a failing pod
     * throws a {@link RunnableTaskException} carrying the Output so parsed vars survive (issue #322).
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
            var additionalVars = buildAdditionalVars(runContext);

            String namespace = runContext.render(this.namespace).as(String.class).orElseThrow();
            Logger logger = runContext.logger();

            this.currentNamespace = namespace;

            var validatedInputFiles = prepareInputFiles(runContext, additionalVars);

            try (
                KubernetesClient client = PodService.client(currentConfig);
                PodLogService podLogService = new PodLogService()
            ) {
                // Resumes a pod of the same taskrun when possible (issue #249)
                Pod resumedPod = PodResumeSelector.findResumable(runContext, client, namespace, this.resume, this.delete, logger);
                Pod pod = resumedPod != null ? resumedPod : createPod(runContext, client, namespace, additionalVars, logger);
                currentPodName.set(pod.getMetadata().getName());

                return PodRun.builder()
                    .runContext(runContext)
                    .client(client)
                    .podLogService(podLogService)
                    .killed(killed)
                    .logCheckpoint(logCheckpoint)
                    .resume(this.resume)
                    .isResumed(resumedPod != null)
                    .outputFiles(this.outputFiles)
                    .waitRunning(this.waitRunning)
                    .waitForLogInterval(this.waitForLogInterval)
                    .delete(this.delete)
                    .listOptions(() -> listOptions(runContext))
                    .inputUploader(this::uploadInputFiles)
                    .outputDownloader(this::downloadOutputFiles)
                    .build()
                    .run(pod, additionalVars, validatedInputFiles, rWaitUntilRunning);
            }
        } finally {
            logCheckpoint.set(null);
            killed.set(false);
            currentPodName.set(null);
            currentNamespace = null;
            currentConfig = null;
        }
    }

    Map<String, Object> buildAdditionalVars(RunContext runContext) throws IllegalVariableEvaluationException {
        Map<String, Object> additionalVars = new HashMap<>();
        additionalVars.put(WORKING_DIR_VAR, WORKING_DIR);
        var outputFilesList = runContext.render(this.outputFiles).asList(String.class);
        if (!outputFilesList.isEmpty()) {
            Map<String, Object> outputFileVariables = new HashMap<>();
            outputFilesList.forEach(file -> outputFileVariables.put(file, WORKING_DIR + "/" + file));
            additionalVars.put(OUTPUT_FILES_VAR, outputFileVariables);
        }
        return additionalVars;
    }

    // Validate and prepare inputFiles BEFORE creating any Kubernetes resources
    // This provides fast failure with clear error messages instead of waiting for pod timeout
    Map<String, String> prepareInputFiles(RunContext runContext, Map<String, Object> additionalVars) throws Exception {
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
        // Raw: the contents are already rendered
        PluginUtilsService.createInputFilesRaw(
            runContext,
            PodService.tempDir(runContext),
            validatedInputFiles
        );
        return validatedInputFiles;
    }

    private Pod createPod(RunContext runContext, KubernetesClient client, String namespace, Map<String, Object> additionalVars, Logger logger)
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

        var created = PodService.createWithConflictRetry(
            runContext.logger(),
            "pod",
            () -> client.pods().inNamespace(namespace).resource(pod).create()
        );
        logger.info("Pod '{}' is created", created.getMetadata().getName());
        return created;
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
     * Requests an immediate save of the log position when the worker shuts down, so the attempt resuming the pod
     * does not log the lines read since the last periodic save again. Never blocks.
     */
    @Override
    public void stop() {
        Optional.ofNullable(logCheckpoint.get()).ifPresent(LogCheckpoint::saveNow);
    }

    /**
     * Deletes the running pod with a grace period of 0 when the task is killed (timeout, cancellation).
     * The AtomicBoolean guard makes the deletion happen once; failures are logged, never thrown.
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
