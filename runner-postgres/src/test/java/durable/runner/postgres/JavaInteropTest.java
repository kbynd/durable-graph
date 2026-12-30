package durable.runner.postgres;

import durable.Cleanup;
import durable.InMemoryHistoryStore;
import durable.InMemoryRunQueue;
import durable.Retention;
import durable.RunStatus;
import durable.Subject;
import durable.Telemetry;
import durable.postgres.PostgresConversationRegistry;
import durable.postgres.PostgresHistoryStore;
import durable.postgres.PostgresRunQueue;
import durable.runner.Effect;
import durable.runner.EffectResolution;
import durable.runner.EffectRetry;
import durable.runner.EffectsKt;
import durable.runner.RetryPolicy;
import durable.runner.Runner;
import durable.runner.RunnerSettings;
import durable.runner.SignalResult;
import durable.runner.UnknownOutcome;
import durable.saver.EventLogCheckpointSaver;
import durable.saver.Timer;
import durable.testkit.TestPostgres;
import durable.trace.TraceSteps;
import durable.trace.langgraph4j.AddTracingKt;
import durable.trace.langgraph4j.TracedNodesKt;
import durable.trace.langgraph4j.TracedState;
import org.bsc.langgraph4j.CompileConfig;
import org.bsc.langgraph4j.StateGraph;
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer;
import org.bsc.langgraph4j.state.AgentState;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.bsc.langgraph4j.GraphDefinition.END;
import static org.bsc.langgraph4j.GraphDefinition.START;
import static org.bsc.langgraph4j.action.AsyncNodeActionWithConfig.node_async;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises the public API from plain Java to verify overloads, static factories and lambdas. */
class JavaInteropTest {
    private static final ObjectStreamStateSerializer<AgentState> STATE =
            new ObjectStreamStateSerializer<>(AgentState::new);

    @Test
    void postgresRunnerQuickstartWorksFromJava() throws Exception {
        var db = TestPostgres.INSTANCE.dataSource(TestPostgres.INSTANCE.newDatabaseUrl());
        var payment = new Effect(EffectRetry.NEVER, UnknownOutcome.RETRY_WITH_KEY);
        var settings = new PostgresRunnerSettings<AgentState>();
        settings.setInterruptBefore(Set.of("pay"));
        settings.setPollEvery(Duration.ofMillis(20));
        settings.setRetry(RetryPolicy.exponential(3, Duration.ofMillis(50), e -> e instanceof IOException));
        settings.configureWith(builder -> builder.putMetadata("caller", "java"));
        settings.setTelemetry(Telemetry.NONE);

        try (var runner = PostgresRunnerKt.postgresRunner(db, STATE, settings, saver ->
                new StateGraph<>(STATE)
                        .addNode("assess", node_async((state, config) ->
                                Map.of("risk", (int) state.value("amount").orElse(0) > 100 ? "high" : "low")))
                        .addNode("pay", EffectsKt.effect(saver, "pay", payment, node_async((state, config) ->
                                Map.of("receipt", "paid:" + AddTracingKt.idempotencyKey(config).orElseThrow()))))
                        .addEdge(START, "assess")
                        .addEdge("assess", "pay")
                        .addEdge("pay", END))) {
            runner.start();
            assertTrue(runner.submit("java-refund-1", Map.of("amount", 120)));
            var signal = runner.signalOrKeep("java-refund-1", "approval-1", "pay");
            assertTrue(signal == SignalResult.DELIVERED || signal == SignalResult.KEPT);

            var done = runner.await("java-refund-1", Duration.ofSeconds(30));
            assertEquals("paid:java-refund-1/pay#0", done.data().get("receipt"));

            var steps = TracedNodesKt.trace(done);
            var rendered = TraceSteps.render(steps, steps.get(steps.size() - 1).getId());
            assertTrue(rendered.contains("pay#0  <- assess#0"));

            var latest = runner.state("java-refund-1");
            assertNotNull(latest);
            assertEquals("paid:java-refund-1/pay#0", latest.data().get("receipt"));
            assertNull(runner.nextNode("java-refund-1"));
            assertEquals(Map.of(RunStatus.DONE, 1), runner.counts());
            assertEquals(1, runner.runs(RunStatus.DONE).size());
        }
    }

    @Test
    void manualWiringEffectsTimersAndCleanupWorkFromJava() throws Exception {
        var store = new InMemoryHistoryStore(Telemetry.NONE);
        var queue = new InMemoryRunQueue();
        var conversations = new durable.InMemoryConversationRegistry();
        var saver = new EventLogCheckpointSaver<>(store, STATE);

        var effect = new Effect(EffectRetry.with(RetryPolicy.NONE), UnknownOutcome.PAUSE);
        var failOnce = new AtomicBoolean(true);

        var graph = new StateGraph<>(TracedState.SCHEMA, STATE)
                .addNode("step", EffectsKt.effect(saver, "step", effect, node_async((state, config) -> {
                    if (failOnce.getAndSet(false)) {
                        throw new IllegalStateException("ambiguous timeout");
                    }
                    return Map.of("done", true);
                })))
                .addEdge(START, "step")
                .addEdge("step", END);
        AddTracingKt.addTracing(graph);
        var app = graph.compile(CompileConfig.builder().checkpointSaver(saver).build());

        var settings = new RunnerSettings<AgentState>();
        settings.setPollEvery(Duration.ofMillis(20));
        settings.setConversations(conversations);
        settings.setTimers((node, state) -> new Timer(Instant.now().plusSeconds(60)));
        settings.setEffects(Map.of("step", effect));

        var subject = Subject.known("customer-1");
        try (var runner = new Runner<>(app, saver, store, queue, settings)) {
            runner.start();
            assertTrue(runner.submit("java-run-1", Map.of(), subject));

            // First attempt fails with unknown outcome; wake retries -> pauses on UnknownOutcome.PAUSE.
            var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (runner.status("java-run-1") == null || runner.status("java-run-1").getStatus() != RunStatus.FAILED) {
                assertTrue(System.nanoTime() < deadline, "timed out waiting for FAILED");
                Thread.sleep(20);
            }
            assertTrue(runner.wake("java-run-1"));
            while (runner.status("java-run-1").getStatus() != RunStatus.WAITING) {
                assertTrue(System.nanoTime() < deadline, "timed out waiting for WAITING");
                Thread.sleep(20);
            }

            var unresolved = runner.unresolvedEffects("java-run-1");
            assertEquals(1, unresolved.size());
            assertTrue(runner.resolveEffect(
                    "java-run-1",
                    unresolved.get(0).getKey(),
                    EffectResolution.done(Map.of("done", true))));

            var finalState = runner.await("java-run-1", Duration.ofSeconds(10));
            assertEquals(true, finalState.data().get("done"));
        }

        var cleanup = new Cleanup(store, conversations, queue, new Retention().withKnown(Duration.ofDays(30)));
        assertEquals(1, cleanup.erase(subject));
        assertNull(store.latest("java-run-1", durable.Kind.RUN_SUBMITTED));

        // Verify Postgres store/queue/registry constructors accept a single DataSource cleanly.
        var db = TestPostgres.INSTANCE.dataSource(TestPostgres.INSTANCE.newDatabaseUrl());
        var pgStore = new PostgresHistoryStore(db);
        pgStore.migrate();
        var pgStoreWithTelemetry = new PostgresHistoryStore(db, Telemetry.NONE);
        var pgQueue = new PostgresRunQueue(db);
        var pgRegistry = new PostgresConversationRegistry(db);
        assertEquals(0L, pgStoreWithTelemetry.nextSeq("unused"));
        assertEquals(0, pgQueue.backlog().getDue());
        assertNull(pgRegistry.get("unused"));
    }
}
