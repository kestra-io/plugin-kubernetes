package io.kestra.plugin.kubernetes.core;

import java.util.List;

import org.junit.jupiter.api.Test;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

class PodResumeSelectorTest {

    private Pod pod(String phase, boolean terminating) {
        var builder = new PodBuilder()
            .withNewMetadata()
            .withName("selection-test");
        if (terminating) {
            builder = builder.withDeletionTimestamp("2026-07-23T00:00:00Z");
        }
        var metadataDone = builder.endMetadata();
        if (phase == null) {
            return metadataDone.build();
        }
        return metadataDone
            .withNewStatus()
            .withPhase(phase)
            .endStatus()
            .build();
    }

    @Test
    void pendingRunningAndSucceededAreResumable() {
        assertThat(PodResumeSelector.isResumable(pod("Pending", false)), is(true));
        assertThat(PodResumeSelector.isResumable(pod("Running", false)), is(true));
        assertThat(PodResumeSelector.isResumable(pod("Succeeded", false)), is(true));
    }

    @Test
    void failedUnknownAndMissingStatusAreNotResumable() {
        assertThat(PodResumeSelector.isResumable(pod("Failed", false)), is(false));
        assertThat(PodResumeSelector.isResumable(pod("Unknown", false)), is(false));
        assertThat(PodResumeSelector.isResumable(pod(null, false)), is(false));
    }

    @Test
    void terminatingPodIsNeitherResumableNorActive() {
        // A deleted pod keeps its phase until finalized - deletionTimestamp is the only signal
        assertThat(PodResumeSelector.isResumable(pod("Running", true)), is(false));
        assertThat(PodResumeSelector.isActive(pod("Running", true)), is(false));
    }

    @Test
    void terminalPhasesAreNotActive() {
        assertThat(PodResumeSelector.isActive(pod("Succeeded", false)), is(false));
        assertThat(PodResumeSelector.isActive(pod("Failed", false)), is(false));
    }

    @Test
    void nonTerminalAndUnknownPhasesAreActive() {
        assertThat(PodResumeSelector.isActive(pod("Pending", false)), is(true));
        assertThat(PodResumeSelector.isActive(pod("Running", false)), is(true));
        assertThat(PodResumeSelector.isActive(pod("Unknown", false)), is(true));
        assertThat(PodResumeSelector.isActive(pod(null, false)), is(true));
    }

    @Test
    void succeededOutranksRunningOutranksPending() {
        int succeeded = PodResumeSelector.resumePriority(pod("Succeeded", false));
        int running = PodResumeSelector.resumePriority(pod("Running", false));
        int pending = PodResumeSelector.resumePriority(pod("Pending", false));

        assertThat(succeeded, is(greaterThan(running)));
        assertThat(running, is(greaterThan(pending)));
    }

    @Test
    void missingStatusRanksLowest() {
        assertThat(PodResumeSelector.resumePriority(pod(null, false)), is(0));
    }

    @Test
    void succeededPodIsOnlyResumableWithinTheSameAttempt() {
        assertThat(PodResumeSelector.isResumableForAttempt(podWithAttempt("Succeeded", "1"), "1"), is(true));
        assertThat(PodResumeSelector.isResumableForAttempt(podWithAttempt("Succeeded", "0"), "1"), is(false));
        // Live pods stay resumable across attempts - that is the issue #249 reconnect
        assertThat(PodResumeSelector.isResumableForAttempt(podWithAttempt("Running", "0"), "1"), is(true));
        assertThat(PodResumeSelector.isResumableForAttempt(podWithAttempt("Pending", "0"), "1"), is(true));
    }

    private Pod podWithAttempt(String phase, String attempt) {
        return new PodBuilder()
            .withNewMetadata()
            .withName("selection-test")
            .addToLabels("kestra.io/taskrun-attempt", attempt)
            .endMetadata()
            .withNewStatus()
            .withPhase(phase)
            .endStatus()
            .build();
    }

    private Pod named(String name, String phase, String createdAt, String attempt) {
        var meta = new PodBuilder().withNewMetadata().withName(name);
        if (createdAt != null) {
            meta = meta.withCreationTimestamp(createdAt);
        }
        if (attempt != null) {
            meta = meta.addToLabels("kestra.io/taskrun-attempt", attempt);
        }
        return meta.endMetadata().withNewStatus().withPhase(phase).endStatus().build();
    }

    @Test
    void selectPrefersSucceededOverRunningOverPending() {
        var pending = named("a-pending", "Pending", "2026-07-23T00:00:03Z", "1");
        var running = named("b-running", "Running", "2026-07-23T00:00:02Z", "1");
        var succeeded = named("c-succeeded", "Succeeded", "2026-07-23T00:00:01Z", "1");

        assertThat(PodResumeSelector.select(List.of(pending, running, succeeded), "1"), is(sameInstance(succeeded)));
        assertThat(PodResumeSelector.select(List.of(pending, running), "1"), is(sameInstance(running)));
        assertThat(PodResumeSelector.select(List.of(pending), "1"), is(sameInstance(pending)));
    }

    @Test
    void selectPrefersNewerCreationTimestampAtEqualPriority() {
        var older = named("z-older", "Running", "2026-07-23T00:00:01Z", "1");
        var newer = named("a-newer", "Running", "2026-07-23T00:00:02Z", "1");

        assertThat(PodResumeSelector.select(List.of(newer, older), "1"), is(sameInstance(newer)));
        assertThat(PodResumeSelector.select(List.of(older, newer), "1"), is(sameInstance(newer)));
    }

    @Test
    void selectBreaksTiesByName() {
        var a = named("pod-a", "Running", "2026-07-23T00:00:01Z", "1");
        var b = named("pod-b", "Running", "2026-07-23T00:00:01Z", "1");

        assertThat(PodResumeSelector.select(List.of(a, b), "1"), is(sameInstance(b)));
        assertThat(PodResumeSelector.select(List.of(b, a), "1"), is(sameInstance(b)));
    }

    @Test
    void selectNeverPicksSucceededPodOfAnotherAttempt() {
        var previousAttempt = named("done", "Succeeded", "2026-07-23T00:00:09Z", "0");
        var running = named("live", "Running", "2026-07-23T00:00:01Z", "0");

        assertThat(PodResumeSelector.select(List.of(previousAttempt, running), "1"), is(sameInstance(running)));
        assertThat(PodResumeSelector.select(List.of(previousAttempt), "1"), is(nullValue()));
        assertThat(PodResumeSelector.select(List.of(), "1"), is(nullValue()));
    }
}
