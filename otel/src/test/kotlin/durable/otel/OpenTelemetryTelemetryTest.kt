package durable.otel

import durable.Metric
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlin.test.Test
import kotlin.test.assertEquals

class OpenTelemetryTelemetryTest {
    private val reader = InMemoryMetricReader.create()
    private val spans = InMemorySpanExporter.create()
    private val telemetry = OpenTelemetryTelemetry(
        OpenTelemetrySdk.builder()
            .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
            .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(spans)).build())
            .build(),
    )

    private fun metric(name: String): MetricData =
        reader.collectAllMetrics().firstOrNull { it.name == name } ?: error("no metric $name")

    @Test
    fun `counts keep their attributes`() {
        telemetry.count(Metric.APPENDS, mapOf("kind" to "checkpoint_saved"))
        telemetry.count(Metric.APPENDS, mapOf("kind" to "checkpoint_saved"), by = 2)
        telemetry.count(Metric.APPENDS, mapOf("kind" to "run_claimed"))
        val points: Map<String?, Long> =
            metric(Metric.APPENDS).longSumData.points.associate { it.attributes.get(AttributeKey.stringKey("kind")) to it.value }
        assertEquals(mapOf<String?, Long>("checkpoint_saved" to 3L, "run_claimed" to 1L), points)
    }

    @Test
    fun `times are histograms in milliseconds`() {
        telemetry.record(Metric.CLAIM_DELAY, 12.0)
        telemetry.record(Metric.CLAIM_DELAY, 30.0)
        val metric = metric(Metric.CLAIM_DELAY)
        assertEquals("ms", metric.unit)
        val point = metric.histogramData.points.single()
        assertEquals(2, point.count)
        assertEquals(42.0, point.sum)
    }

    @Test
    fun `a gauge is read when the metrics are collected`() {
        var backlog = 5.0
        telemetry.gauge(Metric.BACKLOG) { backlog }
        assertEquals(5.0, metric(Metric.BACKLOG).doubleGaugeData.points.single().value)
        backlog = 9.0
        assertEquals(9.0, metric(Metric.BACKLOG).doubleGaugeData.points.single().value)
    }

    @Test
    fun `a gauge that throws is skipped`() {
        telemetry.gauge(Metric.BACKLOG) { error("queue unreachable") }
        telemetry.gauge(Metric.BACKLOG_AGE) { 7.0 }
        val collected = reader.collectAllMetrics()
        assertEquals(7.0, collected.single { it.name == Metric.BACKLOG_AGE }.doubleGaugeData.points.single().value)
    }

    @Test
    fun `a span carries its attributes, its outcome and its failure`() {
        val ok = telemetry.startSpan(Metric.RUN_SPAN, mapOf("run.id" to "r1"))
        ok.set("status", "done")
        ok.end()
        val failed = telemetry.startSpan(Metric.RUN_SPAN, mapOf("run.id" to "r2"))
        failed.fail(IllegalStateException("boom"))
        failed.end()

        val (first, second) = spans.finishedSpanItems
        assertEquals("durable.run", first.name)
        assertEquals("r1", first.attributes.get(AttributeKey.stringKey("run.id")))
        assertEquals("done", first.attributes.get(AttributeKey.stringKey("status")))
        assertEquals(StatusCode.UNSET, first.status.statusCode)
        assertEquals(StatusCode.ERROR, second.status.statusCode)
        assertEquals("boom", second.status.description)
    }
}
