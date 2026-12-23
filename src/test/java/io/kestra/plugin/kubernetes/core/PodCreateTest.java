package io.kestra.plugin.kubernetes.core;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.slf4j.Logger;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.google.common.io.CharStreams;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.executions.TaskRun;
import io.kestra.core.models.executions.TaskRunAttempt;
import io.kestra.core.models.flows.Flow;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.queues.QueueFactoryInterface;
import io.kestra.core.queues.QueueInterface;
import io.kestra.core.runners.*;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.Await;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.kubernetes.TestUtils;
import io.kestra.plugin.kubernetes.shared.models.SideCar;
import io.kestra.plugin.kubernetes.shared.services.LogCheckpoint;
import io.kestra.plugin.kubernetes.shared.services.PodService;

import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.client.KubernetesClient;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import reactor.core.publisher.Flux;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

@KestraTest
@Timeout(value = 15, unit = java.util.concurrent.TimeUnit.MINUTES)
@org.junit.jupiter.api.parallel.Execution(ExecutionMode.SAME_THREAD)
class PodCreateTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    @Named(QueueFactoryInterface.WORKERTASKLOG_NAMED)
    private QueueInterface<LogEntry> workerTaskLogQueue;

    @Inject
    private StorageInterface storageInterface;

    @Inject
    private RunContextInitializer runContextInitializer;

    /**
     * Asserts that a log with the exact message appears exactly once (no missing, no duplicates).
     */
    private void assertLogExactlyOnce(List<LogEntry> logs, String expectedMessage) {
        long count = logs.stream()
            .filter(log -> log.getMessage() != null && log.getMessage().equals(expectedMessage))
            .count();

        // Debug: If assertion fails, print all logs and similar messages
        if (count != 1L) {
            System.err.println("=== ASSERTION FAILURE DEBUG ===");
            System.err.println("Expected message: '" + expectedMessage + "'");
            System.err.println("Count: " + count);
            System.err.println("Total logs collected: " + logs.size());
            System.err.println("\nAll collected log messages with timestamps and levels:");
            logs.forEach(log ->
            {
                String msg = log.getMessage();
                System.err.println("  - [" + log.getTimestamp() + "] [" + log.getLevel() + "] [" + (msg != null ? msg.length() : 0) + " chars] '" + msg + "'");
            });
            System.err.println("\nMessages containing '" + expectedMessage.substring(0, Math.min(10, expectedMessage.length())) + "':");
            logs.stream()
                .filter(log -> log.getMessage() != null && log.getMessage().contains(expectedMessage.substring(0, Math.min(10, expectedMessage.length()))))
                .forEach(log -> System.err.println("  - [" + log.getTimestamp() + "] [" + log.getLevel() + "] '" + log.getMessage() + "'"));
            System.err.println("=== END DEBUG ===\n");
        }

        assertThat("Missing or duplicate log: " + expectedMessage, count, is(1L));
    }

    @Test
    void run() throws Exception {
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            //            .delete(Property.ofValue(false)) // Uncomment for tests if you need to check kubectl logs your_pod
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'seq 1 20 | while read i; do echo \"Log line $i from test pod\"; {{ inputs.command }} 0.05; done; >&2 echo \"error\"'",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of("command", "sleep"));

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        PodCreate.Output runOutput = task.run(runContext);

        assertThat(runOutput.getMetadata().getName(), containsString("podcreate"));

        // The log queue delivers asynchronously, so wait for all expected entries to land before asserting exactly-once
        Await.until(
            () -> logs.stream().filter(l -> l.getMessage() != null && l.getMessage().startsWith("Log line ")).count() >= 20
                && logs.stream().anyMatch(l -> "error".equals(l.getMessage())),
            Duration.ofMillis(100),
            Duration.ofSeconds(30)
        );

        // Verify all 20 log lines are present exactly once (no duplicates, no missing)
        for (int i = 1; i <= 20; i++) {
            assertLogExactlyOnce(logs, "Log line " + i + " from test pod");
        }

        // Verify 'error' log appears exactly once
        assertLogExactlyOnce(logs, "error");
    }

    @Test
    void fastExitingPodShouldNotWaitFullWaitForLogsBudget() throws Exception {
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'printf \"a\\nlast\"'",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        var start = System.nanoTime();
        task.run(runContext);
        var elapsed = Duration.ofNanos(System.nanoTime() - start);

        // the default waitForLogInterval is 30s, a quiet pod must not wait for all of it
        assertThat(elapsed, lessThan(Duration.ofSeconds(20)));
        awaitLogContains(logs, "last");
    }

    @Test
    void failed() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .resume(Property.ofValue(false))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContextFinal = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(runContextFinal, null)) {
            // A container that exits immediately can take the early-failure path; it must still raise
            // RunnableTaskException (carrying the Output), same as a container that fails after startup.
            RunnableTaskException exception = assertThrows(RunnableTaskException.class, () -> task.run(runContextFinal));
            assertThat(exception.getOutput(), notNullValue());

            // Verify pod was deleted after failure
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofSeconds(10)
            );
        }
    }

    @Test
    void failedAfterStartup() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'sleep 1 && exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext runContextFinal = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        RunnableTaskException exception = assertThrows(RunnableTaskException.class, () -> task.run(runContextFinal));
        assertThat(exception.getOutput(), notNullValue());
    }

    @Test
    void failedWithOutputFiles() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("results.json")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo \"{\\\"partial\\\": true}\" > {{ workingDir }}/results.json && sleep 1 && exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext runContextFinal = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        RunnableTaskException exception = assertThrows(RunnableTaskException.class, () -> task.run(runContextFinal));
        PodCreate.Output output = (PodCreate.Output) exception.getOutput();
        assertThat(output, notNullValue());
        // Files written before the container exited non-zero are still surfaced on the failed run.
        assertThat(output.getOutputFiles(), hasKey("results.json"));
    }

    @Test
    void failedWithOutputFilesDeletesPod() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("results.json")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo \"Container failing\" && sleep 1 && exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<?> taskFuture = executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task failed as expected.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod creation
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                return !pods.isEmpty();
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().get(0);
            String podName = createdPod.getMetadata().getName();
            logger.info("Test detected pod creation: {}", podName);

            // Wait for pod to be deleted despite the failure
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(2)
            );

            logger.info("Pod {} was successfully deleted after failure with outputFiles.", podName);
        } finally {
            taskFuture.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void sidecarExitsGracefullyOnFailure() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("results.json")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo \"Container failing\" && exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<?> taskFuture = executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task failed as expected.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod creation and completion
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }
                var pod = pods.get(0);
                String phase = pod.getStatus() != null ? pod.getStatus().getPhase() : null;
                return "Failed".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var completedPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().get(0);
            String podName = completedPod.getMetadata().getName();
            logger.info("Pod {} completed with phase: {}", podName, completedPod.getStatus().getPhase());

            // Verify sidecar container exists and check its status
            var containerStatuses = completedPod.getStatus().getContainerStatuses();
            var sidecarStatus = containerStatuses.stream()
                .filter(status -> status.getName().equals("out-files"))
                .findFirst();

            assertThat("Sidecar container should exist", sidecarStatus.isPresent(), is(true));

            // Check if sidecar is still running (it shouldn't be if marker was signaled)
            if (sidecarStatus.get().getState().getRunning() != null) {
                logger.warn("Sidecar is still running - marker may not have been signaled");
            }

            // Wait for pod deletion and measure time
            long deletionStartTime = System.currentTimeMillis();
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (!pods.isEmpty()) {
                    var pod = pods.get(0);
                    var sidecarCurrentStatus = pod.getStatus().getContainerStatuses().stream()
                        .filter(status -> status.getName().equals("out-files"))
                        .findFirst();

                    if (sidecarCurrentStatus.isPresent()) {
                        var state = sidecarCurrentStatus.get().getState();
                        if (state.getTerminated() != null) {
                            String reason = state.getTerminated().getReason();
                            logger.info("Sidecar terminated with reason: {}", reason);
                            // Verify sidecar terminated gracefully (Completed), not force-killed (Error/Killed)
                            assertThat(
                                "Sidecar should exit gracefully with Completed status",
                                reason, is("Completed")
                            );
                        }
                    }
                }
                return pods.isEmpty();
            }, Duration.ofMillis(200), Duration.ofMinutes(1));
            long deletionDuration = System.currentTimeMillis() - deletionStartTime;

            // Verify pod deletion was fast (< 15 seconds indicates graceful sidecar exit)
            assertThat(
                "Pod deletion should be fast when sidecar exits gracefully (< 15s)",
                deletionDuration, lessThan(15000L)
            );

            logger.info("Pod {} deleted in {}ms - sidecar exited gracefully", podName, deletionDuration);
        } finally {
            taskFuture.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void missingInputFilesFailsFastWithValidation() throws Exception {
        // Test for issue #211: validation prevents pod creation when inputFiles are invalid
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .inputFiles(Map.of("data.txt", "{{ outputs['nonexistent-task']['outputFiles']['data.txt'] }}"))
            .waitUntilRunning(Property.ofValue(Duration.ofSeconds(10)))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'cat {{ workingDir }}/data.txt'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        // Should fail fast with validation error before pod creation
        long startTime = System.currentTimeMillis();
        Exception exception = assertThrows(Exception.class, () -> task.run(finalRunContext));
        long elapsedTime = System.currentTimeMillis() - startTime;

        // Verify error message mentions the problematic file reference
        assertThat(exception.getMessage(), containsString("outputs"));
        assertThat(exception.getMessage(), containsString("nonexistent-task"));

        // Should fail in < 2 seconds, not wait 30 seconds for timeout
        assertThat(elapsedTime, lessThan(2000L));

        // Verify no pod was created
        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
            assertThat(pods, empty());
        }

        logger.info("Validation prevented pod creation and failed in {}ms", elapsedTime);
    }

    @Test
    void resume() throws Exception {
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            //            .delete(Property.ofValue(false)) // Uncomment for tests if you need to check kubectl logs your_pod
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'seq 1 10 | while read i; do echo \"Resume log line $i\"; {{ inputs.command }} 0.1; done'",
                    "restartPolicy: Never"
                )
            )
            .resume(Property.ofValue(true))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of("command", "sleep"));
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());

        runContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        RunContext finalRunContext = runContext;
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();

        Flux<LogEntry> shutdownReceive = TestsUtils.receive(workerTaskLogQueue, logEntry ->
        {
            if (logEntry.getLeft().getMessage() != null && logEntry.getLeft().getMessage().equals("Resume log line 1")) {
                executorService.shutdownNow();
            }
        });

        executorService.execute(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.warn("Exception", e);
            }
        });

        Await.until(executorService::isShutdown, Duration.ofMillis(100), Duration.ofMinutes(1));
        shutdownReceive.blockLast();

        task.run(finalRunContext);

        // The log queue delivers asynchronously, so wait for all expected entries to land before asserting exactly-once
        Await.until(
            () -> logs.stream().anyMatch(l -> "Resume log line 10".equals(l.getMessage())),
            Duration.ofMillis(100),
            Duration.ofSeconds(30)
        );

        assertLogExactlyOnce(logs, "Resume log line 10");
    }

    @Test
    void resumeAfterResubmitReconnectsToPreviousAttemptPod() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'seq 1 10 | while read i; do echo \"Resubmit log line $i\"; {{ inputs.command }} 0.5; done'",
                    "restartPolicy: Never"
                )
            )
            .resume(Property.ofValue(true))
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext attempt1Context = resubmitContext(task, taskRun);

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();
        String staleName = "stale-" + IdUtils.create().toLowerCase();
        String orphanName = "orphan-" + IdUtils.create().toLowerCase();

        try (KubernetesClient client = PodService.client(attempt1Context, null)) {
            // A worker crash runs no cleanup: plant what it leaves behind - a stale duplicate
            // and the still-running attempt-0 pod, created in that order so the orphan is newest.
            plantPod(client, staleName, taskRun.getId(), "0", "sleep 300");
            awaitPhase(client, staleName, "Running");
            Thread.sleep(1500);
            plantPod(client, orphanName, taskRun.getId(), "0", "seq 1 10 | while read i; do echo \"Resubmit log line $i\"; sleep 0.5; done");
            awaitPhase(client, orphanName, "Running");

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            task.run(attempt1Context);

            // The newest attempt-0 pod itself was resumed, the older duplicate deleted
            awaitLogContains(logs, "Pod '" + orphanName + "' is resumed");
            awaitLogContains(logs, "Deleting stale pod '" + staleName + "'");

            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(500), Duration.ofMinutes(1)
            );
        } finally {
            deleteLeftoverPods(attempt1Context, labelSelector);
        }
    }

    @Test
    void resubmitReplacesFailedPodWithPinnedName() throws Exception {
        String pinnedName = "pinned-" + IdUtils.create().toLowerCase();
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .metadata(Map.of("name", pinnedName))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'sleep 2; echo \"Pinned rerun done\"; sleep 2'",
                    "restartPolicy: Never"
                )
            )
            .resume(Property.ofValue(true))
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext attempt1Context = resubmitContext(task, taskRun);

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(attempt1Context, null)) {
            // The previous attempt failed and its pod uses the same pinned name the resubmit
            // will want: cleanup must wait for finalization or the create hits 409 AlreadyExists.
            plantPod(client, pinnedName, taskRun.getId(), "0", "exit 1");
            awaitPhase(client, pinnedName, "Failed");

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            task.run(attempt1Context);

            awaitLogContains(logs, "Deleting stale pod '" + pinnedName + "'");
            awaitLogContains(logs, "Pinned rerun done");

            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(500), Duration.ofMinutes(1)
            );
        } finally {
            deleteLeftoverPods(attempt1Context, labelSelector);
        }
    }

    @Test
    void retryDoesNotResumeSucceededPodFromPreviousAttempt() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'sleep 2; echo \"Retry rerun done\"; sleep 2'",
                    "restartPolicy: Never"
                )
            )
            .resume(Property.ofValue(true))
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext attempt1Context = resubmitContext(task, taskRun);

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();
        String succeededName = "succeeded-" + IdUtils.create().toLowerCase();

        try (KubernetesClient client = PodService.client(attempt1Context, null)) {
            // A retry bumps the attempt count like a resubmit does, but the previous attempt's
            // Succeeded pod must not be resumed: the retry has to re-run the workload.
            plantPod(client, succeededName, taskRun.getId(), "0", "echo done");
            awaitPhase(client, succeededName, "Succeeded");

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            task.run(attempt1Context);

            awaitLogContains(logs, "Retry rerun done");
            assertThat(
                logs.stream().anyMatch(
                    log -> log.getMessage() != null
                        && log.getMessage().contains("Pod '" + succeededName + "' is resumed")
                ),
                is(false)
            );
        } finally {
            deleteLeftoverPods(attempt1Context, labelSelector);
        }
    }

    @Test
    void resumingSucceededPodWithInputFilesSkipsUploadAndCompletes() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .inputFiles(Map.of("data.txt", "content"))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo unused'",
                    "restartPolicy: Never"
                )
            )
            .resume(Property.ofValue(true))
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext attempt1Context = resubmitContext(task, taskRun);

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();
        String succeededName = "completed-" + IdUtils.create().toLowerCase();

        try (KubernetesClient client = PodService.client(attempt1Context, null)) {
            // Same attempt, so the Succeeded pod is resumed. The init-container wait and input
            // file upload must be skipped for it, or the run blocks for the full waitUntilRunning.
            plantPod(client, succeededName, taskRun.getId(), "1", "echo \"Completed while worker was down\"");
            awaitPhase(client, succeededName, "Succeeded");

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            assertTimeoutPreemptively(Duration.ofMinutes(2), () -> task.run(attempt1Context));

            awaitLogContains(logs, "Pod '" + succeededName + "' is resumed");
        } finally {
            deleteLeftoverPods(attempt1Context, labelSelector);
        }
    }

    private RunContext resubmitContext(PodCreate task, TaskRun taskRun) {
        // A RESUBMIT reruns the same taskrun id with the failed attempt recorded, so attemptsCount is higher
        TaskRun resubmitted = taskRun.toBuilder()
            .attempts(List.of(TaskRunAttempt.builder().build()))
            .build();
        return runContextInitializer.forWorker(
            (DefaultRunContext) TestsUtils.mockRunContext(runContextFactory, task, Map.of("command", "sleep")),
            WorkerTask.builder().task(task).taskRun(resubmitted).build()
        );
    }

    @Test
    void resumeAfterRecordedPositionLogsOnlyNewLinesAndKeepsAllOutputs() throws Exception {
        resumeFromRecordedPosition("main");
    }

    @Test
    void resumeAfterRecordedPositionWithTwoContainers() throws Exception {
        // "quiet" stops logging before the position recorded from "main"
        resumeFromRecordedPosition("quiet", "main");
    }

    private void resumeFromRecordedPosition(String... containers) throws Exception {
        var task = resumeTask(true, true);
        var taskRun = TestsUtils.mockTaskRun(TestsUtils.mockExecution(TestsUtils.mockFlow(), Map.of()), task);
        var runContext = resubmitContext(task, taskRun);
        var name = "position-" + IdUtils.create().toLowerCase();

        try (var client = PodService.client(runContext, null)) {
            var scripts = new LinkedHashMap<String, String>();
            for (var i = 0; i < containers.length; i++) {
                var container = containers[i];
                // Each container writes later than the previous one, so the last one holds the position
                var before = "sleep " + i * 2 + "; echo \"old " + container + "\"; echo '::{\"outputs\":{\"old_" + container + "\":\"1\"}}::'; ";
                var isQuiet = containers.length > 1 && i == 0;
                var after = isQuiet ? "until [ -f /tmp/go ]; do sleep 0.2; done" : "until [ -f /tmp/go ]; do sleep 0.2; done; echo \"new " + container + "\"; echo '::{\"outputs\":{\"new_" + container + "\":\"2\"}}::'";
                scripts.put(container, before + after);
            }
            plantPod(client, name, taskRun.getId(), "0", scripts);
            awaitPhase(client, name, "Running");

            var last = containers[containers.length - 1];
            Await.until(() -> containerLog(client, name, last).contains("old_" + last), Duration.ofMillis(200), Duration.ofMinutes(1));
            var position = containerLog(client, name, last).strip().lines()
                .map(line -> line.substring(0, line.indexOf(' ')))
                .reduce((first, second) -> second)
                .orElseThrow();
            annotate(client, name, position);

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            var executor = Executors.newSingleThreadExecutor();
            try {
                var output = executor.submit(() -> task.run(runContext));
                awaitLogContains(logs, "Pod '" + name + "' is resumed");
                allowToEnd(client, name, last);
                if (containers.length > 1) {
                    awaitLogContains(logs, "new " + last);
                    allowToEnd(client, name, containers[0]);
                }

                var vars = output.get(3, TimeUnit.MINUTES).getVars();

                awaitLogContains(logs, "new " + last);
                assertLogExactlyOnce(logs, "new " + last);
                for (var container : containers) {
                    assertThat(logs.stream().filter(l -> ("old " + container).equals(l.getMessage())).count(), is(0L));
                    assertThat(vars, hasEntry("old_" + container, "1"));
                }
                assertThat(vars, hasEntry("new_" + last, "2"));
            } finally {
                executor.shutdownNow();
            }
        } finally {
            deleteLeftoverPods(runContext, "kestra.io/taskrun-id=" + taskRun.getId());
        }
    }

    @Test
    void resumeWithoutAPositionReadsTheWholeLog() throws Exception {
        resumeAndExpectTheWholeLog(null);
    }

    @Test
    void resumeWithAnInvalidPositionReadsTheWholeLog() throws Exception {
        resumeAndExpectTheWholeLog("not-a-timestamp");
    }

    private void resumeAndExpectTheWholeLog(String position) throws Exception {
        var task = resumeTask(true, true);
        var taskRun = TestsUtils.mockTaskRun(TestsUtils.mockExecution(TestsUtils.mockFlow(), Map.of()), task);
        var runContext = resubmitContext(task, taskRun);
        var name = "whole-log-" + IdUtils.create().toLowerCase();

        try (var client = PodService.client(runContext, null)) {
            plantPod(client, name, taskRun.getId(), "0", "echo \"old line\"; sleep 10; echo \"new line\"");
            awaitPhase(client, name, "Running");
            if (position != null) {
                annotate(client, name, position);
            }

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            task.run(runContext);

            awaitLogContains(logs, "new line");
            assertLogExactlyOnce(logs, "old line");
            assertLogExactlyOnce(logs, "new line");
        } finally {
            deleteLeftoverPods(runContext, "kestra.io/taskrun-id=" + taskRun.getId());
        }
    }

    @Test
    void stopRecordsTheLogPositionAtOnce() throws Exception {
        var task = resumeTask(true, true);
        var taskRun = TestsUtils.mockTaskRun(TestsUtils.mockExecution(TestsUtils.mockFlow(), Map.of()), task);
        var runContext = resubmitContext(task, taskRun);
        var name = "stopped-" + IdUtils.create().toLowerCase();

        // harmless before the run
        task.stop();

        try (var client = PodService.client(runContext, null)) {
            plantPod(client, name, taskRun.getId(), "0", "echo \"a line\"; until [ -f /tmp/go ]; do sleep 0.2; done");
            awaitPhase(client, name, "Running");

            List<LogEntry> logs = new CopyOnWriteArrayList<>();
            TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));
            var executor = Executors.newSingleThreadExecutor();
            try {
                var output = executor.submit(() -> task.run(runContext));
                awaitLogContains(logs, "a line");
                assertThat(position(client, name), nullValue());

                task.stop();

                // well under the 30s interval of the periodic save
                Await.until(() -> position(client, name) != null, Duration.ofMillis(100), Duration.ofSeconds(10));
                Instant.parse(position(client, name));

                allowToEnd(client, name, "unittest");
                output.get(3, TimeUnit.MINUTES);
            } finally {
                executor.shutdownNow();
            }

            // harmless after the run
            task.stop();
        } finally {
            deleteLeftoverPods(runContext, "kestra.io/taskrun-id=" + taskRun.getId());
        }
    }

    @Test
    void keptPodHoldsTheFinalLogPosition() throws Exception {
        runAndKeepThePod(true);
    }

    @Test
    void keptPodHoldsNoLogPositionWithoutResume() throws Exception {
        runAndKeepThePod(false);
    }

    private void runAndKeepThePod(boolean resume) throws Exception {
        var task = resumeTask(resume, false);
        var taskRun = TestsUtils.mockTaskRun(TestsUtils.mockExecution(TestsUtils.mockFlow(), Map.of()), task);
        var runContext = resubmitContext(task, taskRun);

        try (var client = PodService.client(runContext, null)) {
            var name = task.run(runContext).getMetadata().getName();

            assertThat(position(client, name), resume ? notNullValue() : nullValue());
        } finally {
            deleteLeftoverPods(runContext, "kestra.io/taskrun-id=" + taskRun.getId());
        }
    }

    private PodCreate resumeTask(boolean resume, boolean delete) throws Exception {
        return PodCreate.builder()
            .id(PodCreate.class.getSimpleName() + IdUtils.create())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .resume(Property.ofValue(resume))
            .delete(Property.ofValue(delete))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ['bash', '-c', 'echo \"created line\"']",
                    "restartPolicy: Never"
                )
            )
            .build();
    }

    private static void allowToEnd(KubernetesClient client, String pod, String container) throws Exception {
        try (var exec = client.pods().inNamespace("default").withName(pod).inContainer(container).writingOutput(new ByteArrayOutputStream()).exec("touch", "/tmp/go")) {
            exec.exitCode().get(30, TimeUnit.SECONDS);
        }
    }

    private static String containerLog(KubernetesClient client, String pod, String container) {
        return client.pods().inNamespace("default").withName(pod).inContainer(container).usingTimestamps().getLog();
    }

    private static String position(KubernetesClient client, String name) {
        var annotations = client.pods().inNamespace("default").withName(name).get().getMetadata().getAnnotations();
        return annotations == null ? null : annotations.get(LogCheckpoint.ANNOTATION);
    }

    private static void annotate(KubernetesClient client, String name, String position) {
        client.pods().inNamespace("default").withName(name).edit(
            pod -> new PodBuilder(pod).editMetadata().addToAnnotations(LogCheckpoint.ANNOTATION, position).endMetadata().build()
        );
    }

    private void plantPod(KubernetesClient client, String name, String taskrunId, String attempt, String script) {
        plantPod(client, name, taskrunId, attempt, Map.of("unittest", script));
    }

    private void plantPod(KubernetesClient client, String name, String taskrunId, String attempt, Map<String, String> scripts) {
        var pod = new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace("default")
            .addToLabels("kestra.io/taskrun-id", taskrunId)
            .addToLabels("kestra.io/taskrun-attempt", attempt)
            .endMetadata()
            .withNewSpec()
            .withContainers(
                scripts.entrySet().stream()
                    .map(e -> new ContainerBuilder().withName(e.getKey()).withImage("debian:stable-slim").withCommand("bash", "-c", e.getValue()).build())
                    .toList()
            )
            .withRestartPolicy("Never")
            .endSpec()
            .build();
        client.pods().inNamespace("default").resource(pod).create();
    }

    private void awaitPhase(KubernetesClient client, String name, String phase) throws Exception {
        Await.until(
            () ->
            {
                Pod current = client.pods().inNamespace("default").withName(name).get();
                return current != null && current.getStatus() != null && phase.equals(current.getStatus().getPhase());
            },
            Duration.ofMillis(200), Duration.ofMinutes(1)
        );
    }

    private void deleteLeftoverPods(RunContext runContext, String labelSelector) throws Exception {
        try (KubernetesClient client = PodService.client(runContext, null)) {
            client.pods().inNamespace("default").withLabelSelector(labelSelector).delete();
        }
    }

    /**
     * Log queue delivery is asynchronous, so expected entries are awaited, never just collected.
     */
    private static void awaitLogContains(List<LogEntry> logs, String needle) {
        TestsUtils.awaitLogs(
            logs,
            log -> log.getMessage() != null && log.getMessage().contains(needle),
            1
        );
    }

    @Test
    void inputOutputFiles() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(Arrays.asList("xml", "csv")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            //            .delete(Property.ofValue(false)) // Uncomment for tests if you need to check kubectl logs your_pod
            .inputFiles(
                Map.of(
                    "files/in/in.txt", "I'm here",
                    "main.sh", "sleep 1\n" +
                        "echo '::{\"outputs\": {\"extract\":\"'$(cat files/in/in.txt)'\"}}::'\n" +
                        "echo 1 >> {{ outputFiles.xml }}\n" +
                        "echo 2 >> {{ outputFiles.csv }}\n" +
                        "echo 3 >> {{ outputFiles.xml }}\n" +
                        "sleep 1"
                )
            )
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  workingDir: /kestra/working-dir",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c' ",
                    "    - 'ls -lh && bash main.sh {{ outputFiles.xml }}'",
                    "restartPolicy: Never"
                )
            )
            .metadata(Map.of("name", "custom-name-" + IdUtils.create().toLowerCase()))
            .resume(Property.ofValue(true))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of("command", "sleep"));

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        PodCreate.Output run = task.run(runContext);

        Thread.sleep(500);

        assertThat(run.getVars().get("extract"), is("I'm here"));

        InputStream get = storageInterface.get(TenantService.MAIN_TENANT, null, run.getOutputFiles().get("xml"));

        assertThat(
            CharStreams.toString(new InputStreamReader(get)),
            is("1\n3\n")
        );

        get = storageInterface.get(TenantService.MAIN_TENANT, null, run.getOutputFiles().get("csv"));

        assertThat(
            CharStreams.toString(new InputStreamReader(get)),
            is("2\n")
        );
    }

    @Test
    void workingDirCreatedWithOnlyOutputFiles() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("*.txt")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: file-writer",
                    "  image: debian:stable-slim",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      echo 'hello from pod' > {{ workingDir }}/hello.txt",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker(
            (DefaultRunContext) runContext,
            WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build()
        );

        PodCreate.Output run = task.run(runContext);

        assertThat(run.getOutputFiles(), hasKey("hello.txt"));

        InputStream file = storageInterface.get(TenantService.MAIN_TENANT, null, run.getOutputFiles().get("hello.txt"));
        String content = CharStreams.toString(new InputStreamReader(file));
        assertThat(content.trim(), is("hello from pod"));
    }

    @Test
    void sidecarResources() throws Exception {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory()).findAndRegisterModules();
        SideCar sidecar = mapper.readValue(
            """
                resources:
                  limits:
                    cpu: 200m
                    memory: 256Mi
                  requests:
                    cpu: 100m
                    memory: 128Mi""",
            SideCar.class
        );

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .fileSidecar(sidecar)
            .inputFiles(
                Map.of(
                    "in.txt", "File content"
                )
            )
            .outputFiles(Property.ofValue(List.of("out.txt")))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: in-out-files",
                    "  image: busybox",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      cat {{ workingDir }}/in.txt > {{ workingDir }}/out.txt",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        final PodCreate.Output[] run = new PodCreate.Output[1];
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                run[0] = task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Unexpected error.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }

                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(3));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            assertThat(createdPod.getStatus().getPhase(), is("Running"));
            String podName = createdPod.getMetadata().getName();
            logger.info("Test detected pod creation: {}", podName);

            ResourceRequirements initReqs = createdPod.getSpec().getInitContainers().getFirst().getResources();
            assertThat(initReqs.getLimits().get("cpu"), is(Quantity.parse("200m")));
            assertThat(initReqs.getLimits().get("memory"), is(Quantity.parse("256Mi")));
            assertThat(initReqs.getRequests().get("cpu"), is(Quantity.parse("100m")));
            assertThat(initReqs.getRequests().get("memory"), is(Quantity.parse("128Mi")));

            ResourceRequirements sideReqs = createdPod.getSpec().getContainers().getLast().getResources();
            assertThat(sideReqs.getLimits().get("cpu"), is(Quantity.parse("200m")));
            assertThat(sideReqs.getLimits().get("memory"), is(Quantity.parse("256Mi")));
            assertThat(sideReqs.getRequests().get("cpu"), is(Quantity.parse("100m")));
            assertThat(sideReqs.getRequests().get("memory"), is(Quantity.parse("128Mi")));

            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(1)
            );

            logger.info("Pod {} has successfully completed.", podName);
        }

        assertThat(run[0].getOutputFiles(), hasKey("out.txt"));
        InputStream file = storageInterface.get(TenantService.MAIN_TENANT, null, run[0].getOutputFiles().get("out.txt"));
        String content = CharStreams.toString(new InputStreamReader(file));
        assertThat(content.trim(), is("File content"));
    }

    @Test
    void outputFilesWithSpecialChars() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("**.txt")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: file-writer",
                    "  image: debian:stable-slim",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      echo 'I am fulfilled' > {{ workingDir }}/special\\ file.txt &&",
                    "      mkdir {{ workingDir }}/sub\\ dir &&",
                    "      echo 'I have content' > {{ workingDir }}/sub\\ dir/more\\ special\\ file.txt",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker(
            (DefaultRunContext) runContext,
            WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build()
        );

        PodCreate.Output run = task.run(runContext);

        assertThat(run.getOutputFiles(), hasKey("special file.txt"));
        assertThat(run.getOutputFiles(), hasKey("sub dir/more special file.txt"));

        InputStream file = storageInterface.get(TenantService.MAIN_TENANT, null, run.getOutputFiles().get("special file.txt"));
        String content = CharStreams.toString(new InputStreamReader(file));
        assertThat(content.trim(), is("I am fulfilled"));

        file = storageInterface.get(TenantService.MAIN_TENANT, null, run.getOutputFiles().get("sub dir/more special file.txt"));
        content = CharStreams.toString(new InputStreamReader(file));
        assertThat(content.trim(), is("I have content"));
    }

    @Test
    void kill() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo start kestra task && sleep 60 && echo end kestra test'",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<?> taskFuture = executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task run interrupted.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                return !pods.isEmpty() && pods.get(0).getStatus().getPhase().equals("Running");
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().get(0);
            String podName = createdPod.getMetadata().getName();
            logger.info("Test detected pod creation: {}", podName);
            assertThat(createdPod.getStatus().getPhase(), is("Running"));

            task.kill();

            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(1)
            );

            logger.info("Pod {} has been successfully deleted after kill.", podName);
        } finally {
            taskFuture.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void parseOutputsWithSpecialChars() throws Exception {
        PodCreate task = PodCreate.builder()
            .id("special-char-test")
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: special-char-container",
                    "  image: debian:stable-slim",
                    "  command:",
                    "    - 'bash'",
                    "    - '-c'",
                    "    - \"echo '::{\\\"outputs\\\": {\\\"PROJECT_ID\\\": 101, \\\"PROJECT_NAME\\\": \\\"One O One\\\", \\\"LABEL\\\": \\\"4004\\\"}}::'\"",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker(
            (DefaultRunContext) runContext,
            WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build()
        );

        PodCreate.Output runOutput = task.run(runContext);

        // Assert that all special char outputs are parsed and available
        assertThat(runOutput.getVars().get("PROJECT_ID").toString(), is("101"));
        assertThat(runOutput.getVars().get("PROJECT_NAME"), is("One O One"));
        assertThat(runOutput.getVars().get("LABEL").toString(), is("4004"));
    }

    @Test
    void parseOutputsSurviveContainerFailure() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .resume(Property.ofValue(false))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: special-char-container",
                    "  image: debian:stable-slim",
                    "  command:",
                    "    - 'bash'",
                    "    - '-c'",
                    "    - \"echo '::{\\\"outputs\\\": {\\\"PROJECT_ID\\\": 101, \\\"PROJECT_NAME\\\": \\\"One O One\\\"}}::' && sleep 1 && exit 1\"",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        runContext = runContextInitializer.forWorker(
            (DefaultRunContext) runContext,
            WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build()
        );

        RunContext runContextFinal = runContext;
        RunnableTaskException exception = assertThrows(RunnableTaskException.class, () -> task.run(runContextFinal));

        PodCreate.Output output = (PodCreate.Output) exception.getOutput();
        assertThat(output, notNullValue());
        assertThat(output.getVars().get("PROJECT_ID").toString(), is("101"));
        assertThat(output.getVars().get("PROJECT_NAME"), is("One O One"));
        assertThat(output.getStatus(), notNullValue());
        assertThat(output.getMetadata(), notNullValue());
    }

    @Test
    void successWithOutputFiles() throws Exception {
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("result.txt")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo \"Task succeeded\" > {{ workingDir }}/result.txt && sleep 1 && exit 0'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext runContextFinal = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        PodCreate.Output output = task.run(runContextFinal);

        assertThat(output.getOutputFiles(), hasKey("result.txt"));
        InputStream file = storageInterface.get(TenantService.MAIN_TENANT, null, output.getOutputFiles().get("result.txt"));
        String content = CharStreams.toString(new InputStreamReader(file));
        assertThat(content.trim(), is("Task succeeded"));
    }

    @Test
    void multipleContainersOneFailsWithOutputFiles() throws Exception {
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("result.txt")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: container-success",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo \"First container succeeded\" && sleep 1 && exit 0'",
                    "- name: container-failure",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo \"Second container failing\" && sleep 1 && exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext runContextFinal = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(TestsUtils.mockTaskRun(execution, task)).build());

        RunnableTaskException exception = assertThrows(RunnableTaskException.class, () -> task.run(runContextFinal));
        assertThat(exception.getMessage(), containsString("container-failure"));
        assertThat(exception.getMessage(), containsString("exit code 1"));
        assertThat(exception.getOutput(), notNullValue());

        // The log queue delivers asynchronously, so wait for all expected entries to land before asserting exactly-once
        Await.until(
            () -> logs.stream().anyMatch(l -> "First container succeeded".equals(l.getMessage()))
                && logs.stream().anyMatch(l -> "Second container failing".equals(l.getMessage())),
            Duration.ofMillis(100),
            Duration.ofSeconds(30)
        );

        // Verify logs from both containers were collected exactly once (no duplicates)
        assertLogExactlyOnce(logs, "First container succeeded");
        assertLogExactlyOnce(logs, "Second container failing");
    }

    @Test
    void completeLogCollectionAfterQuickTermination() throws Exception {
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));

        // Generate exactly 20 identifiable log lines in quick succession, then fail
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .outputFiles(Property.ofValue(List.of("result.txt")))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command:",
                    "    - 'bash'",
                    "    - '-c'",
                    "    - 'seq 1 20 | while read i; do echo \"Quick termination log line $i\"; done; echo \"FINAL\" && sleep 1 && exit 1'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContextFinal = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        assertThrows(RunnableTaskException.class, () -> task.run(runContextFinal));

        // Wait for all 20 numbered logs (ignores DEBUG/system logs from queue)
        TestsUtils.awaitLogs(
            logs,
            log -> log.getMessage() != null && log.getMessage().contains("Quick termination log line"),
            20
        );

        // Wait for Flux completion (ensures FINAL and any remaining logs are processed)
        receive.blockLast();

        // Verify all 20 log lines are present exactly once (no duplicates, no missing)
        for (int i = 1; i <= 20; i++) {
            assertLogExactlyOnce(logs, "Quick termination log line " + i);
        }

        // Verify 'FINAL' log appears exactly once
        assertLogExactlyOnce(logs, "FINAL");
    }

    @Test
    void timeoutDeletesPod() throws Exception {
        // Verify that pod deletion succeeds when the task thread is interrupted.
        // When a thread is interrupted during pod waiting, the cleanup code must
        // still successfully delete the pod, despite the interrupt flag being set.

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(workerTaskLogQueue, l -> logs.add(l.getLeft()));

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo start && sleep 120 && echo end'",
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<?> taskFuture = executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task interrupted as expected.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                return !pods.isEmpty() && pods.get(0).getStatus().getPhase().equals("Running");
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().get(0);
            String podName = createdPod.getMetadata().getName();
            logger.info("Test detected pod creation: {}", podName);
            assertThat(createdPod.getStatus().getPhase(), is("Running"));

            // Interrupt the task thread (simulates timeout or cancellation)
            logger.info("Interrupting task thread");
            taskFuture.cancel(true);

            // Wait for task thread to complete cleanup (poll instead of fixed sleep)
            Await.until(taskFuture::isDone, Duration.ofMillis(100), Duration.ofSeconds(10));

            // Verify that pod deletion was successfully initiated
            // Pod should either be completely removed OR have deletionTimestamp set
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    logger.info("Pod {} has been completely removed", podName);
                    return true;
                }
                var pod = pods.get(0);
                boolean isTerminating = pod.getMetadata().getDeletionTimestamp() != null;

                if (isTerminating) {
                    logger.info(
                        "Pod {} is terminating (deletionTimestamp: {})",
                        podName, pod.getMetadata().getDeletionTimestamp()
                    );
                    return true;
                }

                String phase = pod.getStatus() != null ? pod.getStatus().getPhase() : null;
                logger.warn("Pod {} still exists without deletionTimestamp. Phase: {}", podName, phase);
                return false;
            }, Duration.ofMillis(500), Duration.ofSeconds(30));

            logger.info("Pod {} deletion was initiated successfully", podName);

            // Wait for log collection to complete (with timeout)
            receive.blockLast(Duration.ofSeconds(30));

            // Verify no deletion warnings were logged
            long deletionWarnings = logs.stream()
                .filter(log -> log.getMessage() != null && log.getMessage().contains("Unable to delete pod"))
                .count();

            assertThat(
                "Pod deletion should succeed without warnings when thread is interrupted",
                deletionWarnings, is(0L)
            );

        } finally {
            taskFuture.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void waitRunningExpirationFailsTask() throws Exception {
        // Verify that waitRunning enforces a maximum duration for pod completion.
        // When a pod runs longer than waitRunning:
        // - Task should fail with an exception after waitRunning duration
        // - Pod should be deleted after failure
        // - Total execution time should be close to waitRunning (not multiple retry cycles)
        //
        // Bug symptom: Task hangs indefinitely, waiting multiple waitRunning cycles
        // instead of failing after the first cycle expires.

        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .waitUntilRunning(Property.ofValue(Duration.ofSeconds(60))) // Allow time for pod startup
            .waitRunning(Property.ofValue(Duration.ofSeconds(3))) // Short wait to keep test fast
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: unittest",
                    "  image: debian:stable-slim",
                    "  command: ",
                    "    - 'bash' ",
                    "    - '-c'",
                    "    - 'echo start && sleep 300'", // Sleep longer than waitRunning
                    "restartPolicy: Never"
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        // Run task in background thread
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        long startTime = System.currentTimeMillis();

        Future<?> taskFuture = executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task failed as expected: {}", e.getMessage());
                throw new RuntimeException(e);
            }
        });

        try {
            // Expected behavior (with fix): Task fails with ExecutionException
            // Bug behavior (without fix): Task hangs indefinitely, triggering TimeoutException
            // Timeout set generously to accommodate slow CI (waitUntilRunning + waitRunning + 30s overhead)
            taskFuture.get(100, TimeUnit.SECONDS);

            // If we reach here, task completed successfully (unexpected)
            long elapsedTime = System.currentTimeMillis() - startTime;
            throw new AssertionError(
                String.format(
                    "Task unexpectedly completed successfully after %dms. " +
                        "It should have failed because pod runs longer than waitRunning.",
                    elapsedTime
                )
            );

        } catch (java.util.concurrent.ExecutionException e) {
            // Expected: Task failed because waitRunning expired
            long elapsedTime = System.currentTimeMillis() - startTime;
            logger.info("Task correctly failed after {}ms (waitRunning: 3s)", elapsedTime);

            // Success - we don't assert on exact timing as it's environment-dependent
            // The important thing is the task failed (not hung indefinitely)

        } catch (java.util.concurrent.TimeoutException e) {
            // Bug detected: Task hung beyond expected failure time
            long elapsedTime = System.currentTimeMillis() - startTime;
            taskFuture.cancel(true);

            throw new AssertionError(
                String.format(
                    "Task hung for %dms without failing. " +
                        "This indicates waitRunning is not enforcing a maximum duration. " +
                        "Expected task to fail after waitRunning expired.",
                    elapsedTime
                )
            );
        } finally {
            executorService.shutdownNow();
        }

        // Verify pod is deleted after failure
        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return true;
                }
                // Also accept pods with deletionTimestamp (being deleted)
                return pods.get(0).getMetadata().getDeletionTimestamp() != null;
            }, Duration.ofMillis(500), Duration.ofSeconds(10));

            logger.info("Pod was successfully deleted after waitRunning expiration");
        }
    }

    @Test
    void containerDefaultSpecSecurityContext() throws Exception {
        // Test that containerDefaultSpec.securityContext is applied to all containers
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .containerDefaultSpec(
                Property.ofValue(
                    Map.of(
                        "securityContext", Map.of(
                            "runAsUser", 1000,
                            "runAsGroup", 1000,
                            "allowPrivilegeEscalation", false
                        )
                    )
                )
            )
            .inputFiles(Map.of("in.txt", "test content"))
            .outputFiles(Property.ofValue(List.of("out.txt")))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: main",
                    "  image: debian:stable-slim",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      cat {{ workingDir }}/in.txt > {{ workingDir }}/out.txt",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        final PodCreate.Output[] run = new PodCreate.Output[1];
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                run[0] = task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Unexpected error.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }

                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(3));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            logger.info("Test detected pod creation: {}", createdPod.getMetadata().getName());

            // Verify security context on main container
            var mainContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("main"))
                .findFirst()
                .orElseThrow();
            assertThat("Main container should have security context", mainContainer.getSecurityContext(), notNullValue());
            assertThat(mainContainer.getSecurityContext().getRunAsUser(), is(1000L));
            assertThat(mainContainer.getSecurityContext().getRunAsGroup(), is(1000L));
            assertThat(mainContainer.getSecurityContext().getAllowPrivilegeEscalation(), is(false));

            // Verify security context on init container
            var initContainer = createdPod.getSpec().getInitContainers().stream()
                .filter(c -> c.getName().equals("init-files"))
                .findFirst()
                .orElseThrow();
            assertThat("Init container should have security context", initContainer.getSecurityContext(), notNullValue());
            assertThat(initContainer.getSecurityContext().getRunAsUser(), is(1000L));
            assertThat(initContainer.getSecurityContext().getAllowPrivilegeEscalation(), is(false));

            // Verify security context on sidecar container
            var sidecarContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("out-files"))
                .findFirst()
                .orElseThrow();
            assertThat("Sidecar container should have security context", sidecarContainer.getSecurityContext(), notNullValue());
            assertThat(sidecarContainer.getSecurityContext().getRunAsUser(), is(1000L));
            assertThat(sidecarContainer.getSecurityContext().getAllowPrivilegeEscalation(), is(false));

            // Wait for pod deletion
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(1)
            );

            logger.info("containerDefaultSpec securityContext test passed");
        }

        assertThat(run[0].getOutputFiles(), hasKey("out.txt"));
    }

    @Test
    void containerDefaultSpecVolumeMounts() throws Exception {
        // Test that containerDefaultSpec.volumeMounts is applied to all containers
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .containerDefaultSpec(
                Property.ofValue(
                    Map.of(
                        "volumeMounts", List.of(
                            Map.of("name", "shared-tmp", "mountPath", "/tmp")
                        )
                    )
                )
            )
            .inputFiles(Map.of("in.txt", "test content"))
            .outputFiles(Property.ofValue(List.of("out.txt")))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "volumes:",
                    "  - name: shared-tmp",
                    "    emptyDir: {}",
                    "containers:",
                    "- name: main",
                    "  image: debian:stable-slim",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      echo 'temp file' > /tmp/test.txt && cat {{ workingDir }}/in.txt > {{ workingDir }}/out.txt",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        final PodCreate.Output[] run = new PodCreate.Output[1];
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                run[0] = task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Unexpected error.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }

                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(3));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            logger.info("Test detected pod creation: {}", createdPod.getMetadata().getName());

            // Verify volume mount on main container
            var mainContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("main"))
                .findFirst()
                .orElseThrow();
            var tmpMount = mainContainer.getVolumeMounts().stream()
                .filter(vm -> vm.getMountPath().equals("/tmp"))
                .findFirst();
            assertThat("Main container should have /tmp volume mount", tmpMount.isPresent(), is(true));
            assertThat(tmpMount.get().getName(), is("shared-tmp"));

            // Verify volume mount on init container
            var initContainer = createdPod.getSpec().getInitContainers().stream()
                .filter(c -> c.getName().equals("init-files"))
                .findFirst()
                .orElseThrow();
            var initTmpMount = initContainer.getVolumeMounts().stream()
                .filter(vm -> vm.getMountPath().equals("/tmp"))
                .findFirst();
            assertThat("Init container should have /tmp volume mount", initTmpMount.isPresent(), is(true));

            // Verify volume mount on sidecar container
            var sidecarContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("out-files"))
                .findFirst()
                .orElseThrow();
            var sidecarTmpMount = sidecarContainer.getVolumeMounts().stream()
                .filter(vm -> vm.getMountPath().equals("/tmp"))
                .findFirst();
            assertThat("Sidecar container should have /tmp volume mount", sidecarTmpMount.isPresent(), is(true));

            // Wait for pod deletion
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(1)
            );

            logger.info("containerDefaultSpec volumeMounts test passed");
        }

        assertThat(run[0].getOutputFiles(), hasKey("out.txt"));
    }

    @Test
    void containerDefaultSpecContainerOverridesDefaults() throws Exception {
        // Test that container-specific values override containerDefaultSpec defaults
        // Use allowPrivilegeEscalation as the override field since it doesn't affect pod scheduling
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .containerDefaultSpec(
                Property.ofValue(
                    Map.of(
                        "securityContext", Map.of(
                            "runAsUser", 1000,
                            "runAsGroup", 1000,
                            "allowPrivilegeEscalation", false
                        )
                    )
                )
            )
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: main",
                    "  image: debian:stable-slim",
                    "  securityContext:",
                    "    allowPrivilegeEscalation: true", // Override the default allowPrivilegeEscalation
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - 'id && echo done'",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        final PodCreate.Output[] run = new PodCreate.Output[1];
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                run[0] = task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Unexpected error.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running or completed
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty())
                    return false;
                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            logger.info("Test detected pod creation: {}", createdPod.getMetadata().getName());

            // Verify container-specific allowPrivilegeEscalation overrides the default
            var mainContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("main"))
                .findFirst()
                .orElseThrow();
            assertThat("Main container should have security context", mainContainer.getSecurityContext(), notNullValue());
            assertThat("Container-specific allowPrivilegeEscalation should override default", mainContainer.getSecurityContext().getAllowPrivilegeEscalation(), is(true));
            // runAsUser and runAsGroup should come from defaults (deep merge)
            assertThat("Default runAsUser should be preserved", mainContainer.getSecurityContext().getRunAsUser(), is(1000L));
            assertThat("Default runAsGroup should be preserved", mainContainer.getSecurityContext().getRunAsGroup(), is(1000L));

            // Wait for pod deletion
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(1)
            );

            logger.info("containerDefaultSpec override test passed");
        }
    }

    @Test
    void containerDefaultSpecMultipleFields() throws Exception {
        // Test that multiple fields (securityContext + volumeMounts + resources) work together
        PodCreate task = PodCreate.builder()
            .id(PodCreate.class.getSimpleName())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .containerDefaultSpec(
                Property.ofValue(
                    Map.of(
                        "securityContext", Map.of(
                            "runAsUser", 1000,
                            "allowPrivilegeEscalation", false
                        ),
                        "volumeMounts", List.of(
                            Map.of("name", "shared-tmp", "mountPath", "/tmp")
                        ),
                        "resources", Map.of(
                            "limits", Map.of("memory", "128Mi"),
                            "requests", Map.of("memory", "64Mi")
                        )
                    )
                )
            )
            .inputFiles(Map.of("in.txt", "test content"))
            .outputFiles(Property.ofValue(List.of("out.txt")))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "volumes:",
                    "  - name: shared-tmp",
                    "    emptyDir: {}",
                    "containers:",
                    "- name: main",
                    "  image: busybox",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      cat {{ workingDir }}/in.txt > {{ workingDir }}/out.txt",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker((DefaultRunContext) runContext, WorkerTask.builder().task(task).taskRun(taskRun).build());
        Logger logger = finalRunContext.logger();

        final PodCreate.Output[] run = new PodCreate.Output[1];
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                run[0] = task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Unexpected error.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }

                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(3));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            logger.info("Test detected pod creation: {}", createdPod.getMetadata().getName());

            // Verify all fields on main container
            var mainContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("main"))
                .findFirst()
                .orElseThrow();

            // Security context
            assertThat(mainContainer.getSecurityContext().getRunAsUser(), is(1000L));
            assertThat(mainContainer.getSecurityContext().getAllowPrivilegeEscalation(), is(false));

            // Volume mounts
            var tmpMount = mainContainer.getVolumeMounts().stream()
                .filter(vm -> vm.getMountPath().equals("/tmp"))
                .findFirst();
            assertThat("Main container should have /tmp volume mount", tmpMount.isPresent(), is(true));

            // Resources
            assertThat(mainContainer.getResources().getLimits().get("memory"), is(Quantity.parse("128Mi")));
            assertThat(mainContainer.getResources().getRequests().get("memory"), is(Quantity.parse("64Mi")));

            // Wait for pod deletion
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(1)
            );

            logger.info("containerDefaultSpec multiple fields test passed");
        }

        assertThat(run[0].getOutputFiles(), hasKey("out.txt"));
    }

    @Test
    void podSpecSidecarsPreserved() throws Exception {
        // Verify that user-defined sidecar containers (not using reserved names) are preserved
        // alongside Kestra's file-transfer containers when inputFiles/outputFiles are configured.
        PodCreate task = PodCreate.builder()
            .id(IdUtils.create())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .outputFiles(Property.ofValue(List.of("out.txt")))
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: main",
                    "  image: debian:stable-slim",
                    "  command: [\"/bin/sh\"]",
                    "  args:",
                    "    - -c",
                    "    - >-",
                    "      echo 'hello' > {{ workingDir }}/out.txt && sleep 2",
                    "- name: my-sidecar",
                    "  image: busybox",
                    "  command: ['sh', '-c', 'echo sidecar-done']",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker(
            (DefaultRunContext) runContext,
            WorkerTask.builder().task(task).taskRun(taskRun).build()
        );
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task completed.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }
                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            logger.info("Test detected pod creation: {}", createdPod.getMetadata().getName());

            var containerNames = createdPod.getSpec().getContainers().stream()
                .map(c -> c.getName())
                .toList();

            // User sidecar must be preserved
            assertThat("User-defined sidecar 'my-sidecar' should be present", containerNames, hasItem("my-sidecar"));
            // Kestra's out-files sidecar must also be present
            assertThat("Kestra 'out-files' container should be present", containerNames, hasItem("out-files"));
            // Main container must be present
            assertThat("User 'main' container should be present", containerNames, hasItem("main"));

            // Wait for pod deletion
            Await.until(
                () -> client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().isEmpty(),
                Duration.ofMillis(200), Duration.ofMinutes(2)
            );

            logger.info("podSpecSidecarsPreserved test passed");
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void containerDefaultSpecEnvMerging() throws Exception {
        // Verify that when a container defines an env var with the same name as one in
        // containerDefaultSpec, the container-specific value wins (not the default).
        // Also verifies that env vars only present in the default are passed through.
        PodCreate task = PodCreate.builder()
            .id(IdUtils.create())
            .type(PodCreate.class.getName())
            .namespace(Property.ofValue("default"))
            .waitForLogInterval(Property.ofValue(Duration.ofSeconds(1)))
            .delete(Property.ofValue(true))
            .resume(Property.ofValue(false))
            .containerDefaultSpec(
                Property.ofValue(
                    Map.of(
                        "env", List.of(
                            Map.of("name", "MY_VAR", "value", "from-default"),
                            Map.of("name", "DEFAULT_ONLY_VAR", "value", "default-value")
                        )
                    )
                )
            )
            .spec(
                TestUtils.convert(
                    ObjectMeta.class,
                    "containers:",
                    "- name: main",
                    "  image: debian:stable-slim",
                    "  env:",
                    "    - name: MY_VAR",
                    "      value: from-container",
                    "  command: ['sleep', '300']",
                    "restartPolicy: Never"
                )
            )
            .build();

        Flow flow = TestsUtils.mockFlow();
        Execution execution = TestsUtils.mockExecution(flow, Map.of());
        TaskRun taskRun = TestsUtils.mockTaskRun(execution, task);
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        RunContext finalRunContext = runContextInitializer.forWorker(
            (DefaultRunContext) runContext,
            WorkerTask.builder().task(task).taskRun(taskRun).build()
        );
        Logger logger = finalRunContext.logger();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() ->
        {
            try {
                task.run(finalRunContext);
            } catch (Exception e) {
                logger.debug("Task completed.", e);
            }
        });

        String labelSelector = "kestra.io/taskrun-id=" + taskRun.getId();

        try (KubernetesClient client = PodService.client(finalRunContext, null)) {
            // Wait for pod to be running
            Await.until(() ->
            {
                var pods = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems();
                if (pods.isEmpty()) {
                    return false;
                }
                String phase = pods.getFirst().getStatus().getPhase();
                return "Running".equals(phase) || "Succeeded".equals(phase);
            }, Duration.ofMillis(200), Duration.ofMinutes(1));

            var createdPod = client.pods().inNamespace("default").withLabelSelector(labelSelector).list().getItems().getFirst();
            logger.info("Test detected pod creation: {}", createdPod.getMetadata().getName());

            var mainContainer = createdPod.getSpec().getContainers().stream()
                .filter(c -> c.getName().equals("main"))
                .findFirst()
                .orElseThrow();

            var envVars = mainContainer.getEnv();

            // MY_VAR should appear exactly once (deduplication), with the container-specific value winning
            var myVarEntries = envVars.stream()
                .filter(e -> "MY_VAR".equals(e.getName()))
                .toList();
            assertThat("MY_VAR should appear exactly once after deduplication", myVarEntries, hasSize(1));
            assertThat("Container-specific MY_VAR value should win over the default", myVarEntries.getFirst().getValue(), is("from-container"));

            // DEFAULT_ONLY_VAR should be present (contributed by containerDefaultSpec)
            var defaultOnlyEntries = envVars.stream()
                .filter(e -> "DEFAULT_ONLY_VAR".equals(e.getName()))
                .toList();
            assertThat("DEFAULT_ONLY_VAR from containerDefaultSpec should be present", defaultOnlyEntries, hasSize(1));
            assertThat(defaultOnlyEntries.getFirst().getValue(), is("default-value"));

            logger.info("containerDefaultSpecEnvMerging assertions passed");
        } finally {
            executorService.shutdownNow();
        }
    }

}
