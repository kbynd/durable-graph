package trips

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil

/**
 * The outside world of the planner: what can be searched, what can be booked, and the
 * chat with the customer. None of it is part of the library. They are fakes with the one
 * property that matters: asked twice with the same key, they do it once. Make one and
 * give it to every [Concierge] of a test, as every worker of a real deployment would
 * reach the same airlines.
 */
class Providers {
    /** What to make go wrong, to see what the library does about it. */
    val knobs = Knobs()

    class Knobs {
        /** Searches that fail, one after another, before the hotel search works. */
        val hotelSearchFailures = AtomicInteger(0)

        /** Hotels with no rooms: a hold on a plan that includes one is refused. */
        val soldOut: MutableSet<String> = ConcurrentHashMap.newKeySet()

        /** Plans whose payment goes through and then times out, the first time. */
        val timeoutAfterCharge: MutableSet<String> = ConcurrentHashMap.newKeySet()
    }

    /** How many times each search was made, whoever asked. */
    val searches: MutableMap<String, AtomicInteger> = ConcurrentHashMap()

    private fun searched(kind: String) = searches.computeIfAbsent(kind) { AtomicInteger() }.incrementAndGet()

    private val fares = mapOf(
        "Lisbon" to 120, "Rome" to 110, "Prague" to 90, "Athens" to 150,
        "Paris" to 70, "Amsterdam" to 60, "London" to 65, "Berlin" to 75,
    )
    private val hotelFactor = mapOf(
        "Lisbon" to 1.0, "Rome" to 1.2, "Prague" to 0.8, "Athens" to 0.9,
        "Paris" to 1.5, "Amsterdam" to 1.4, "London" to 1.6, "Berlin" to 1.1,
    )

    val cities: Set<String> get() = fares.keys

    /** A direct flight costs more than one with a stop. Prices are for one traveller. */
    fun flights(from: String, to: String): List<Offer> {
        searched("flights")
        val fare = fares.getValue(to) + fares.getValue(from) / 2
        return listOf(Offer("direct flight", fare * 8 / 5), Offer("flight with a stop", fare))
    }

    /** Prices are for one night in one room. */
    fun hotels(city: String): List<Offer> {
        searched("hotels")
        if (knobs.hotelSearchFailures.getAndUpdate { if (it > 0) it - 1 else 0 } > 0) {
            throw TimeoutException("the hotel search timed out")
        }
        val factor = hotelFactor.getValue(city)
        return listOf("budget hotel" to 55, "central hotel" to 95, "boutique hotel" to 170)
            .map { (name, price) -> Offer("$name in $city", (price * factor).toInt()) }
    }

    /** Prices are for one traveller. */
    fun activities(city: String, wants: List<String>): List<Offer> {
        searched("activities")
        return wants.map { Offer("$it in $city", 45) }
    }

    fun rooms(travellers: Int) = ceil(travellers / 2.0).toInt()

    // Bookings. Keys are the library's idempotency keys, so that a step run again is one request.

    private val held = ConcurrentHashMap.newKeySet<String>()
    private val charged = ConcurrentHashMap<String, Int>()
    private val timedOutAlready = ConcurrentHashMap.newKeySet<String>()

    /** Holds the seats and rooms of [plan]. False if the hotel has no room left. */
    fun hold(key: String, plan: Plan): Boolean {
        if (plan.hotel.name in knobs.soldOut) return false
        held += key
        return true
    }

    /**
     * Takes the money for [plan]. A repeated [key] takes it once. A plan in
     * [Knobs.timeoutAfterCharge] takes it and then never answers: nobody can tell
     * from outside whether it was paid.
     */
    fun charge(key: String, plan: Plan, customer: String) {
        charged.putIfAbsent(key, plan.price)
        if (plan.id in knobs.timeoutAfterCharge && timedOutAlready.add(plan.id + ":" + customer)) {
            throw TimeoutException("the payment provider did not answer")
        }
    }

    /** What was charged: the plan's price, once per key. */
    fun charges(): Collection<Int> = charged.values.toList()

    fun chargeKeys(): Set<String> = charged.keys.toSet()

    // The chat.

    private val outbox = ConcurrentHashMap<String, String>()
    private val order = CopyOnWriteArrayList<Pair<String, String>>()

    /** Sends [body] to [customer]. The same [key] again sends nothing. */
    fun send(customer: String, key: String, body: String) {
        if (outbox.putIfAbsent(key, body) == null) order += customer to body
    }

    /** What [customer] has been sent, oldest first. */
    fun messagesTo(customer: String): List<String> = order.filter { it.first == customer }.map { it.second }
}
