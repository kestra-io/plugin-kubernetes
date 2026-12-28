package io.kestra.plugin.kubernetes;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.kubernetes.core.PodCreate;
import io.kestra.plugin.kubernetes.shared.models.SideCar;
import io.kestra.plugin.kubernetes.shared.services.FileTransferProtocol;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodSpecBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

@MicronautTest
class AbstractPodRenderOnceTest {
    private static final String DATA = "{{ 7 * 7 }}";

    private static final String DEFAULT_SPEC = """
        {
          "env": [{"name": "DATA", "value": "{{ inputs.data }}"}],
          "securityContext": {"seLinuxOptions": {"role": "{{ inputs.data }}"}},
          "volumeMounts": [{"name": "tmp", "mountPath": "/{{ inputs.data }}"}],
          "resources": {"requests": {"cpu": "{{ inputs.data }}"}, "limits": {"memory": "{{ inputs.data }}"}}
        }
        """;

    @Inject
    RunContextFactory runContextFactory;

    @Test
    void containerDefaultSpecIsRenderedOnce() throws Exception {
        var task = task().containerDefaultSpec(Property.ofExpression(DEFAULT_SPEC)).build();

        var spec = applyDefaults(task, runContext(task, Map.of("data", DATA)));

        assertThat(allContainers(spec), hasSize(3));
        allContainers(spec).forEach(AbstractPodRenderOnceTest::assertDefaults);
    }

    @Test
    void containerDefaultSpecReferencedByAnExpressionIsRenderedOnce() throws Exception {
        var task = task().containerDefaultSpec(Property.ofExpression("{{ inputs.defaults }}")).build();
        var defaults = Map.<String, Object> of(
            "env", List.of(Map.of("name", "DATA", "value", DATA)),
            "securityContext", Map.of("seLinuxOptions", Map.of("role", DATA)),
            "volumeMounts", List.of(Map.of("name", "tmp", "mountPath", "/" + DATA)),
            "resources", Map.of("requests", Map.of("cpu", DATA), "limits", Map.of("memory", DATA))
        );

        var spec = applyDefaults(task, runContext(task, Map.of("defaults", defaults)));

        assertThat(allContainers(spec), hasSize(3));
        allContainers(spec).forEach(AbstractPodRenderOnceTest::assertDefaults);
    }

    @Test
    void fileSidecarDefaultSpecIsRenderedOnce() throws Exception {
        var task = task().fileSidecar(SideCar.builder().defaultSpec(Property.ofExpression(DEFAULT_SPEC)).build()).build();

        var spec = applyDefaults(task, runContext(task, Map.of("data", DATA)));

        assertDefaults(spec.getInitContainers().getFirst());
        assertDefaults(spec.getContainers().getLast());
    }

    @Test
    void alreadyRenderedContainerValuesAreKeptWhenMergingDefaults() throws Exception {
        var task = task().containerDefaultSpec(Property.ofExpression("{\"securityContext\": {\"runAsUser\": 1000}, \"resources\": {\"limits\": {\"cpu\": \"1\"}}}")).build();
        var spec = new PodSpecBuilder()
            .withContainers(
                new ContainerBuilder()
                    .withName("main")
                    .withNewSecurityContext().withNewSeLinuxOptions().withRole(DATA).endSeLinuxOptions().endSecurityContext()
                    .withNewResources().addToRequests("cpu", new Quantity(DATA)).endResources()
                    .build()
            )
            .build();

        task.applyContainerDefaultSpec(runContext(task, Map.of()), spec);

        var securityContext = spec.getContainers().getFirst().getSecurityContext();
        assertThat(securityContext.getSeLinuxOptions().getRole(), is(DATA));
        assertThat(securityContext.getRunAsUser(), is(1000L));
        var resources = spec.getContainers().getFirst().getResources();
        assertThat(resources.getRequests().get("cpu").toString(), is(DATA));
        assertThat(resources.getLimits().get("cpu").toString(), is("1"));
    }

    @Test
    void renderedOutputFilesPatternsAreNotRenderedAgain() throws Exception {
        var task = task().build();
        var runContext = runContext(task, Map.of());
        // Rendered again, the pattern would lose its comment and match this file
        Path file = Files.writeString(runContext.workingDir().path().resolve("report.txt"), "content");

        var outputs = AbstractPod.outputFiles(runContext, List.of("report{# x #}.txt"), Map.of(file, Path.of("report.txt")));

        assertThat(outputs, is(anEmptyMap()));
    }

    @Test
    void renderFunctionEvaluatesExpressionsNestedInAMapOrAList() throws Exception {
        var task = task()
            .containerDefaultSpec(Property.ofExpression("{{ render(inputs.defaults) }}"))
            .outputFiles(Property.ofExpression("{{ render(inputs.patterns) }}"))
            .build();
        var runContext = runContext(task, Map.of(
            "name", "report",
            "defaults", Map.of("env", List.of(Map.of("name", "DATA", "value", "{{ inputs.name }}"))),
            "patterns", List.of("{{ inputs.name }}.txt")
        ));

        var spec = applyDefaults(task, runContext);

        assertThat(spec.getContainers().getFirst().getEnv().getFirst().getValue(), is("report"));
        assertThat(runContext.render(task.getOutputFiles()).asList(String.class), is(List.of("report.txt")));
    }

    @Test
    void outputFilesOnlyInitContainerMakesWorkingDirectoryWritable() throws Exception {
        // inputFiles must be null: with inputFiles set, the files container is used instead of the working directory init container
        var task = task().inputFiles(null).build();

        var spec = applyDefaults(task, runContext(task, Map.of()));

        var initContainer = spec.getInitContainers().getFirst();
        assertThat(String.join(" ", initContainer.getCommand()), containsString("chmod 0777 " + FileTransferProtocol.WORKING_DIR));
    }

    private static PodCreate.PodCreateBuilder<?, ?> task() {
        return PodCreate.builder()
            .id(IdUtils.create())
            .type(PodCreate.class.getName())
            .spec(Map.of("containers", List.of()))
            .inputFiles(Map.of())
            .outputFiles(Property.ofValue(List.of("out.txt")));
    }

    private RunContext runContext(PodCreate task, Map<String, Object> inputs) {
        return TestsUtils.mockRunContext(runContextFactory, task, inputs);
    }

    // Same order as PodCreate: defaults on the user containers, then the file containers are added
    private static PodSpec applyDefaults(PodCreate task, RunContext runContext) throws Exception {
        var spec = new PodSpecBuilder()
            .withContainers(new ContainerBuilder().withName("main").build())
            .withInitContainers(new ArrayList<>())
            .build();

        task.applyContainerDefaultSpec(runContext, spec);
        task.handleFiles(runContext, spec);

        return spec;
    }

    private static List<Container> allContainers(PodSpec spec) {
        return Stream.concat(spec.getInitContainers().stream(), spec.getContainers().stream()).toList();
    }

    private static void assertDefaults(Container container) {
        assertThat(container.getEnv().getFirst().getValue(), is(DATA));
        assertThat(container.getSecurityContext().getSeLinuxOptions().getRole(), is(DATA));
        assertThat(container.getVolumeMounts().getFirst().getMountPath(), is("/" + DATA));
        assertThat(container.getResources().getRequests().get("cpu").toString(), is(DATA));
        assertThat(container.getResources().getLimits().get("memory").toString(), is(DATA));
    }
}
