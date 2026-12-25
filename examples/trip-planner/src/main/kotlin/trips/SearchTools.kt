package trips

import dev.langchain4j.agent.tool.P
import dev.langchain4j.agent.tool.Tool

/**
 * What the interpreter may look up while it reads a message: flights, hotels and things to
 * do. They only read. A price a model quotes from here is information for the customer; the
 * plans, their prices and every booking still come from the graph's own search and rules,
 * so a model that misquotes cannot change what is charged. Looking up twice is harmless, so
 * they are ordinary tools: `effectTools` is for a tool that must not run twice.
 */
class SearchTools(private val providers: Providers) {
    @Tool(name = "search_flights", value = ["Looks up flight options between two cities. Prices are in euros for one traveller."])
    fun searchFlights(
        @P(name = "from", value = "The departure city") from: String,
        @P(name = "to", value = "The arrival city") to: String,
    ): String {
        val a = city(from) ?: return unknown(from)
        val b = city(to) ?: return unknown(to)
        return list(providers.flights(a, b), "for one traveller")
    }

    @Tool(name = "search_hotels", value = ["Looks up hotels in a city. Prices are in euros for one night in one room."])
    fun searchHotels(@P(name = "city", value = "The city") city: String): String {
        val c = city(city) ?: return unknown(city)
        return list(providers.hotels(c), "for one night in one room")
    }

    @Tool(name = "search_activities", value = ["Looks up things to do in a city for an interest. Prices are in euros for one traveller."])
    fun searchActivities(
        @P(name = "city", value = "The city") city: String,
        @P(name = "interest", value = "One of: beach, museums, food, hiking, nightlife") interest: String,
    ): String {
        val c = city(city) ?: return unknown(city)
        return list(providers.activities(c, listOf(interest.lowercase())), "for one traveller")
    }

    private fun list(offers: List<Offer>, per: String) = offers.joinToString("; ") { "${it.name}: €${it.price} $per" }

    private fun city(name: String) = providers.cities.firstOrNull { it.equals(name.trim(), ignoreCase = true) }

    private fun unknown(name: String) = "no results for '$name'; the cities we serve are ${providers.cities.sorted().joinToString()}"
}
