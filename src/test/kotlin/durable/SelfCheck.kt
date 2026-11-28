package durable

/**
 * Dependency-free checks (no JUnit needed): run main(), non-zero exit on failure.
 * Wrap these in kotlin.test once the build can resolve dependencies.
 */
private var failures = 0

private fun check(cond: Boolean, msg: String) {
    if (cond) println("ok    $msg") else { println("FAIL  $msg"); failures++ }
}

private inline fun <reified T : Throwable> throws(msg: String, block: () -> Unit) {
    val ok = try { block(); false } catch (e: Throwable) { e is T }
    check(ok, msg)
}

// A -> (B, C) -> D : fan-out then fan-in
private val diamond = GraphDef(
    mapOf(START to listOf("A"), "A" to listOf("B", "C"), "B" to listOf("D"), "C" to listOf("D")),
)

fun main() {
    // --- optimistic concurrency
    run {
        val store = InMemoryHistoryStore()
        store.append("r", 0, listOf(NewEvent(Kind.SIGNAL)))
        throws<ConcurrencyException>("second writer at a stale seq is rejected") {
            store.append("r", 0, listOf(NewEvent(Kind.SIGNAL)))
        }
        check(store.nextSeq("r") == 1L, "rejected append leaves the log untouched")
    }

    // --- fan-out / fan-in, completion, parents
    val store = InMemoryHistoryStore()
    val run = DurableRun("run-1", diamond, store)
    run.start("hello")
    check(run.ready() == listOf("A"), "only A is ready after start")
    run.schedule("A"); run.complete("A", "a-out")
    check(run.ready() == listOf("B", "C"), "B and C become ready together (fan-out)")
    run.schedule("B"); run.schedule("C")
    check(run.ready().isEmpty(), "nothing ready while B and C are in flight")
    run.complete("C", "c-out")
    check(run.ready().isEmpty(), "D waits for both parents (fan-in)")
    run.complete("B", "b-out")
    check(run.ready() == listOf("D"), "D ready once B and C both completed")
    throws<IllegalArgumentException>("cannot schedule a node whose parents are unfinished") {
        DurableRun("run-x", diamond, InMemoryHistoryStore()).apply { start() }.schedule("D")
    }

    // --- crash recovery: new worker, same log
    val restarted = DurableRun("run-1", diamond, store)
    restarted.schedule("D")
    val key1 = restarted.idempotencyKey("D")
    val key2 = DurableRun("run-1", diamond, store).idempotencyKey("D")
    check(key1 == key2, "idempotency key is stable across worker restarts")
    check("D" in DurableRun("run-1", diamond, store).state().scheduled, "interrupted node shows as in flight after restart")

    // --- failure trace
    restarted.fail("D", "boom")
    val trace = Trace.of(store, "run-1")
    val failure = trace.lastFailure()!!
    val seqOfB = restarted.state().completed.getValue("B")
    val seqOfC = restarted.state().completed.getValue("C")
    check(failure.parents.sorted() == listOf(seqOfB, seqOfC).sorted(), "failure points at both of its parents")
    val names = trace.ancestors(failure.seq).map { it.node ?: "start" }.toSet()
    check(names == setOf("start", "A", "B", "C", "D"), "trace of the failure reaches the whole DAG")
    println(trace.render(failure.seq))

    // --- retry after failure, then run completes
    restarted.schedule("D")
    restarted.complete("D", "d-out")
    check(restarted.state().finished, "run is finished when every node has completed")

    // --- snapshot hydration equals full fold
    run {
        val s2 = InMemoryHistoryStore()
        val r = DurableRun("run-2", diamond, s2)
        r.start()
        r.schedule("A"); r.complete("A")
        r.snapshot()
        r.schedule("B"); r.schedule("C"); r.complete("B")
        val viaSnapshot = r.state()
        val fullFold = s2.read("run-2").fold(RunState.empty()) { st, e -> st.apply(e) }
        check(viaSnapshot == fullFold, "hydrating from a snapshot equals folding the whole log")
        check(RunState.decode(viaSnapshot.encode()) == viaSnapshot.copy(nextSeq = 0), "state encode/decode round-trips")
    }

    // --- graph changed under a running run
    run {
        val other = GraphDef(mapOf(START to listOf("A"), "A" to listOf("B")))
        throws<GraphMismatchException>("a run refuses to hydrate against a different graph") {
            DurableRun("run-1", other, store).state()
        }
    }

    println(if (failures == 0) "\nALL CHECKS PASSED" else "\n$failures CHECK(S) FAILED")
    if (failures > 0) kotlin.system.exitProcess(1)
}
