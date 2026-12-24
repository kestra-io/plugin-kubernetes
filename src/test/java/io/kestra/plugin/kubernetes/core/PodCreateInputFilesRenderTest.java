package io.kestra.plugin.kubernetes.core;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.kubernetes.shared.services.FileTransferProtocol;
import io.kestra.plugin.kubernetes.shared.services.PodService;

import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@MicronautTest
class PodCreateInputFilesRenderTest {
    private static final String DATA = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void expressionsInMapValuesAreRenderedOnce() throws Exception {
        var task = task(Map.of("data.txt", "value: {{ inputs.data }}", "sub/plain.txt", "{{ 'a' }}"));
        var runContext = runContext(task, Map.of("data", DATA));

        prepare(task, runContext);

        assertThat(read(runContext, "data.txt"), is("value: " + DATA));
        assertThat(read(runContext, "sub/plain.txt"), is("a"));
    }

    @Test
    void expressionsInAStringFormAreRenderedOnce() throws Exception {
        var task = task("{\"data.txt\": \"{{ inputs.data }}\"}");
        var runContext = runContext(task, Map.of("data", DATA));

        prepare(task, runContext);

        assertThat(read(runContext, "data.txt"), is(DATA));
    }

    @Test
    void mapReferencedByAnExpressionIsRenderedOnce() throws Exception {
        var task = task("{{ inputs.files }}");
        var runContext = runContext(task, Map.of("files", Map.of("data.txt", DATA)));

        prepare(task, runContext);

        assertThat(read(runContext, "data.txt"), is(DATA));
    }

    @Test
    void taskVariablesStillResolve() throws Exception {
        var task = task(Map.of("paths.txt", "{{ workingDir }} {{ outputFiles['out.txt'] }}"));
        var runContext = runContext(task, Map.of());

        prepare(task, runContext);

        var workingDir = FileTransferProtocol.WORKING_DIR;
        assertThat(read(runContext, "paths.txt"), is(workingDir + " " + workingDir + "/out.txt"));
    }

    @Test
    void storageUriFromAnInputIsStillFetched() throws Exception {
        var task = task(Map.of("data.txt", "{{ inputs.uri }}"));
        var runContext = runContext(task, Map.of());
        URI uri = runContext.storage().putFile(new ByteArrayInputStream(DATA.getBytes(StandardCharsets.UTF_8)), IdUtils.create() + ".txt");
        runContext = runContext(task, Map.of("uri", uri.toString()));

        prepare(task, runContext);

        assertThat(read(runContext, "data.txt"), is(DATA));
    }

    private static PodCreate task(Object inputFiles) {
        return PodCreate.builder()
            .id(IdUtils.create())
            .type(PodCreate.class.getName())
            .spec(Map.of("containers", List.of()))
            .outputFiles(Property.ofValue(List.of("out.txt")))
            .inputFiles(inputFiles)
            .build();
    }

    private RunContext runContext(PodCreate task, Map<String, Object> inputs) {
        return TestsUtils.mockRunContext(runContextFactory, task, inputs);
    }

    private static void prepare(PodCreate task, RunContext runContext) throws Exception {
        PodService.tempDir(runContext).toFile().mkdir();
        task.prepareInputFiles(runContext, task.buildAdditionalVars(runContext));
    }

    private static String read(RunContext runContext, String file) throws Exception {
        return Files.readString(PodService.tempDir(runContext).resolve(file));
    }
}
