package refunds

import durable.Telemetry
import durable.otel.OpenTelemetryTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.metrics.InstrumentType
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.AggregationTemporality
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.data.MetricDataType
import io.opentelemetry.sdk.metrics.export.MetricExporter
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.export.SpanExporter
import java.time.Duration

/**
 * The library's metrics and spans through the OpenTelemetry SDK, printed here. A real
 * desk would give the SDK an OTLP exporter instead, and look at a dashboard.
 */
class Metrics(every: Duration, print: (String) -> Unit) : AutoCloseable {
    private val sdk = OpenTelemetrySdk.builder()
        .setMeterProvider(
            SdkMeterProvider.builder()
                .registerMetricReader(PeriodicMetricReader.builder(Printed(print)).setInterval(every).build())
                .build(),
        )
        .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(PrintedSpans(print))).build())
        .build()

    val telemetry: Telemetry = OpenTelemetryTelemetry(sdk)

    override fun close() = sdk.close()
}

/** One line for each series: counts, times as count and average, and gauges. */
internal fun line(metric: MetricData): List<String> {
    fun name(attributes: Any) = metric.name + attributes.toString().takeUnless { it == "{}" }.orEmpty()
    // Appends are reported for every kind of event; saving a checkpoint is the one to watch.
    fun shown(attributes: String) = !metric.name.startsWith("durable.append") || "checkpoint_saved" in attributes
    return when (metric.type) {
        MetricDataType.LONG_SUM -> metric.longSumData.points.filter { shown(it.attributes.toString()) }
            .map { "${name(it.attributes)} ${it.value}" }
        MetricDataType.DOUBLE_GAUGE -> metric.doubleGaugeData.points.map { "${name(it.attributes)} ${it.value}" }
        MetricDataType.HISTOGRAM -> metric.histogramData.points.filter { shown(it.attributes.toString()) }.map {
            "${name(it.attributes)} ${it.count} times, average ${"%.1f".format(it.sum / it.count)} ${metric.unit}"
        }
        else -> emptyList()
    }
}

private class Printed(private val print: (String) -> Unit) : MetricExporter {
    override fun export(metrics: Collection<MetricData>): CompletableResultCode {
        print("--- metrics so far")
        metrics.sortedBy { it.name }.flatMap(::line).forEach { print("  $it") }
        return CompletableResultCode.ofSuccess()
    }

    override fun getAggregationTemporality(instrumentType: InstrumentType) = AggregationTemporality.CUMULATIVE
    override fun flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
    override fun shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
}

private class PrintedSpans(private val print: (String) -> Unit) : SpanExporter {
    override fun export(spans: Collection<SpanData>): CompletableResultCode {
        spans.forEach { span ->
            val attributes = span.attributes.asMap().entries.joinToString(" ") { "${it.key.key}=${it.value}" }
            print("span ${span.name} $attributes took ${(span.endEpochNanos - span.startEpochNanos) / 1_000_000} ms")
        }
        return CompletableResultCode.ofSuccess()
    }

    override fun flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
    override fun shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
}
