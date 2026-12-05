package durable.testkit

import durable.Span
import durable.Telemetry

import java.util.concurrent.ConcurrentLinkedQueue

/** Keeps what it is given. */
class RecordingTelemetry : Telemetry {
    data class Point(val name: String, val value: Double, val attributes: Map<String, String>)

    val counts = ConcurrentLinkedQueue<Point>()
    val records = ConcurrentLinkedQueue<Point>()
    /** A span as it ended, or as it is still. */
    class Recorded(val name: String, val attributes: MutableMap<String, String>) {
        @Volatile var failure: Throwable? = null
        @Volatile var ended = false
    }

    val spans = ConcurrentLinkedQueue<Recorded>()
    val gauges = java.util.concurrent.ConcurrentHashMap<String, () -> Double>()

    fun count(name: String, attributes: Map<String, String> = emptyMap()) =
        counts.filter { it.name == name && it.attributes == attributes }.sumOf { it.value }.toLong()

    fun total(name: String) = counts.filter { it.name == name }.sumOf { it.value }.toLong()
    fun values(name: String) = records.filter { it.name == name }.map { it.value }

    override fun count(name: String, attributes: Map<String, String>, by: Long) {
        counts.add(Point(name, by.toDouble(), attributes))
    }

    override fun record(name: String, value: Double, attributes: Map<String, String>) {
        records.add(Point(name, value, attributes))
    }

    override fun gauge(name: String, read: () -> Double) {
        gauges[name] = read
    }

    override fun startSpan(name: String, attributes: Map<String, String>): Span {
        val recorded = Recorded(name, java.util.concurrent.ConcurrentHashMap(attributes)).also { spans.add(it) }
        return object : Span {
            override fun set(key: String, value: String) {
                recorded.attributes[key] = value
            }

            override fun fail(cause: Throwable) {
                recorded.failure = cause
            }

            override fun end() {
                recorded.ended = true
            }
        }
    }
}
