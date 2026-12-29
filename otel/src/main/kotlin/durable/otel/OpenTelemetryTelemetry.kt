package durable.otel

import durable.Metric
import durable.Span
import durable.Telemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.api.trace.Tracer
import java.util.concurrent.ConcurrentHashMap

/**
 * Reports the library's [Metric]s and spans to [otel]. Pass it as `telemetry` to
 * the runner and the stores. Instruments are created on first use; durations are
 * in milliseconds, as [Metric.units] says. Gauges are read when the SDK collects, and one
 * that throws is skipped for that collection.
 */
public class OpenTelemetryTelemetry @JvmOverloads constructor(otel: OpenTelemetry, scope: String = "durable-graph") : Telemetry {
    private val meter = otel.getMeter(scope)
    private val tracer: Tracer = otel.getTracer(scope)
    private val counters = ConcurrentHashMap<String, LongCounter>()
    private val histograms = ConcurrentHashMap<String, DoubleHistogram>()
    private val keys = ConcurrentHashMap<String, AttributeKey<String>>()

    override fun count(name: String, attributes: Map<String, String>, by: Long) {
        counters.computeIfAbsent(name) { meter.counterBuilder(it).build() }.add(by, attributes(attributes))
    }

    override fun record(name: String, value: Double, attributes: Map<String, String>) {
        histograms.computeIfAbsent(name) { n ->
            meter.histogramBuilder(n).apply { Metric.units[n]?.let { setUnit(it) } }.build()
        }.record(value, attributes(attributes))
    }

    override fun gauge(name: String, read: () -> Double) {
        meter.gaugeBuilder(name).apply { Metric.units[name]?.let { setUnit(it) } }
            .buildWithCallback { measurement -> runCatching { read() }.onSuccess { measurement.record(it) } }
    }

    override fun startSpan(name: String, attributes: Map<String, String>): Span {
        val span = tracer.spanBuilder(name).setAllAttributes(attributes(attributes)).startSpan()
        return object : Span {
            override fun set(key: String, value: String) {
                span.setAttribute(key, value)
            }

            override fun fail(cause: Throwable) {
                span.recordException(cause)
                span.setStatus(StatusCode.ERROR, cause.message ?: cause.javaClass.simpleName)
            }

            override fun end() = span.end()
        }
    }

    private fun attributes(map: Map<String, String>): Attributes {
        if (map.isEmpty()) return Attributes.empty()
        val builder = Attributes.builder()
        map.forEach { (k, v) -> builder.put(keys.computeIfAbsent(k) { AttributeKey.stringKey(it) }, v) }
        return builder.build()
    }
}
