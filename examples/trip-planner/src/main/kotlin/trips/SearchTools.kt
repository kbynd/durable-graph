package trips

import com.google.adk.tools.Annotations.Schema
import com.google.adk.tools.BaseTool
import com.google.adk.tools.FunctionTool

/**
 * What the interpreter may look up while it reads a message: flights, hotels and things to
 * do. They only read. A price a model quotes from here is information for the customer; the
 * plans, their prices and every booking still come from the graph's own search and rules,
 * so a model that misquotes cannot change what is charged. Looking up twice is harmless, so
 * a rerun of the reading needs no key.
 */
class SearchTools(private val providers: Providers) {
    @Schema(name = "search_flights", description = "Looks up flight options between two cities. Prices are in euros for one traveller.")
    fun searchFlights(
        @Schema(name = "from", description = "The departure city") from: String,
        @Schema(name = "to", description = "The arrival city") to: String,
    ): Map<String, Any> {
        val a = city(from) ?: return unknown(from)
        val b = city(to) ?: return unknown(to)
        return mapOf("options" to providers.flights(a, b).map { mapOf("what" to it.name, "price" to it.price) })
    }

    @Schema(name = "search_hotels", description = "Looks up hotels in a city. Prices are in euros for one night in one room.")
    fun searchHotels(@Schema(name = "city", description = "The city") city: String): Map<String, Any> {
        val c = city(city) ?: return unknown(city)
        return mapOf("options" to providers.hotels(c).map { mapOf("what" to it.name, "price" to it.price) })
    }

    @Schema(name = "search_activities", description = "Looks up things to do in a city for an interest. Prices are in euros for one traveller.")
    fun searchActivities(
        @Schema(name = "city", description = "The city") city: String,
        @Schema(name = "interest", description = "One of: beach, museums, food, hiking, nightlife") interest: String,
    ): Map<String, Any> {
        val c = city(city) ?: return unknown(city)
        return mapOf("options" to providers.activities(c, listOf(interest.lowercase())).map { mapOf("what" to it.name, "price" to it.price) })
    }

    private fun city(name: String) = providers.cities.firstOrNull { it.equals(name.trim(), ignoreCase = true) }

    private fun unknown(name: String): Map<String, Any> =
        mapOf("error" to "no results for '$name'", "cities we serve" to providers.cities.sorted())

    fun tools(): List<BaseTool> =
        listOf("searchFlights", "searchHotels", "searchActivities").map { FunctionTool.create(this, it) }
}
