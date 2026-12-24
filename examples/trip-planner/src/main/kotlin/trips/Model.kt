package trips

import java.io.Serializable

/** What the customer has told us so far. Every field is optional until the customer says it. */
data class Brief(
    val to: String? = null,
    val from: String? = null,
    /** An ISO date. */
    val departs: String? = null,
    val nights: Int? = null,
    val travellers: Int? = null,
    /** In euros, for the whole trip. */
    val budget: Int? = null,
    val wants: List<String> = emptyList(),
) : Serializable {
    /** What we still need to ask. Where the customer lives is not asked of one who told us before. */
    fun missing(): List<String> = buildList {
        if (to == null) add("where you want to go")
        if (from == null) add("where you start from")
        if (departs == null) add("your departure date (like 2027-05-10)")
        if (nights == null) add("how many nights")
        if (travellers == null) add("how many travellers")
        if (budget == null) add("your budget in euros")
    }
}

/** One thing that can be bought: a flight, a night's stay type, an activity. */
data class Offer(val name: String, val price: Int) : Serializable

/** A complete proposal, with a price that holds until [validUntil] (epoch milliseconds). */
data class Plan(
    val id: String,
    val label: String,
    val flight: Offer,
    val hotel: Offer,
    val activities: List<Offer>,
    val price: Int,
    val validUntil: Long,
) : Serializable {
    fun describe(): String = "$id ($label): ${flight.name}, ${hotel.name}" +
        (if (activities.isEmpty()) "" else ", ${activities.joinToString { it.name }}") + " — €$price"
}

/** The classes that the graph keeps in state, which the checkpoint saver must be told it may read back. */
val STATE_CLASSES = listOf("trips.Brief", "trips.Offer", "trips.Plan")
