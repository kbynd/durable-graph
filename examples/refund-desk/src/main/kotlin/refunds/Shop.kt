package refunds

import javax.sql.DataSource

/**
 * The shop around the refund desk: its orders and a payment provider. Neither is
 * part of the library. They live in the same database only so that every worker
 * process sees them.
 */
class Shop(private val ds: DataSource, private val knobs: Knobs = Knobs()) {

    /** What to make go wrong, to see what the library does about it. */
    data class Knobs(
        /** How long the payment provider takes to answer, after it has moved the money or given a voucher. */
        val paymentDelayMillis: Long = System.getenv("PAYMENT_DELAY_MS")?.toLong() ?: 0,
    )

    data class Order(val id: String, val customer: String, val amount: Int, val item: String, val flakyFraudCheck: Boolean)

    fun migrate() = ds.connection.use { c ->
        c.createStatement().use { st ->
            st.execute("CREATE TABLE IF NOT EXISTS shop_orders (id TEXT PRIMARY KEY, customer TEXT NOT NULL, amount INT NOT NULL, item TEXT NOT NULL, flaky BOOLEAN NOT NULL)")
            st.execute("CREATE TABLE IF NOT EXISTS shop_payments (idempotency_key TEXT PRIMARY KEY, order_id TEXT NOT NULL, amount INT NOT NULL)")
            st.execute("CREATE TABLE IF NOT EXISTS shop_fraud_calls (order_id TEXT PRIMARY KEY, calls INT NOT NULL)")
            st.execute("CREATE TABLE IF NOT EXISTS shop_messages (idempotency_key TEXT PRIMARY KEY, customer TEXT NOT NULL, body TEXT NOT NULL)")
            st.execute("CREATE TABLE IF NOT EXISTS shop_vouchers (order_id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL)")
            st.execute("CREATE TABLE IF NOT EXISTS shop_settings (name TEXT PRIMARY KEY, value TEXT NOT NULL)")
            st.execute(
                """
                INSERT INTO shop_orders VALUES
                    ('A-100', 'ana', 25, 'phone case', FALSE),
                    ('B-200', 'ben', 900, 'laptop', FALSE),
                    ('C-300', 'chi', 40, 'headphones', TRUE),
                    ('D-400', 'dee', 30, 'kettle', FALSE),
                    ('A-101', 'ana', 30, 'charger', FALSE),
                    ('A-102', 'ana', 20, 'cable', FALSE)
                ON CONFLICT (id) DO NOTHING
                """.trimIndent(),
            )
        }
    }

    /** The value of [name], which the first process to ask sets to [orElse], so that all of them agree. */
    fun setting(name: String, orElse: String): String {
        update("INSERT INTO shop_settings VALUES (?, ?) ON CONFLICT (name) DO NOTHING", name, orElse)
        return ds.connection.use { c ->
            c.prepareStatement("SELECT value FROM shop_settings WHERE name = ?").use { ps ->
                ps.setString(1, name)
                ps.executeQuery().use { it.next(); it.getString(1) }
            }
        }
    }

    /** How many rows the event log holds, and how large they are together. */
    fun logSize(): String = rows("SELECT count(*) || ' rows, ' || COALESCE(sum(length(payload)), 0) || ' characters, longest ' || COALESCE(max(length(payload)), 0) FROM workflow_events").single()

    fun order(id: String): Order = ds.connection.use { c ->
        c.prepareStatement("SELECT * FROM shop_orders WHERE id = ?").use { ps ->
            ps.setString(1, id)
            ps.executeQuery().use { rs ->
                require(rs.next()) { "there is no order $id" }
                Order(id, rs.getString("customer"), rs.getInt("amount"), rs.getString("item"), rs.getBoolean("flaky"))
            }
        }
    }

    fun orders(customer: String): List<Order> =
        rows("SELECT id FROM shop_orders WHERE customer = ? ORDER BY id", customer).map(::order)

    /**
     * Gives a voucher for [orderId], one at most whoever asks and however often. True if it is this
     * request's, also when a request with the same [key] is made again. The delay is as in [refund].
     */
    fun giveVoucher(orderId: String, key: String): Boolean {
        update("INSERT INTO shop_vouchers VALUES (?, ?) ON CONFLICT (order_id) DO NOTHING", orderId, key)
        Thread.sleep(knobs.paymentDelayMillis)
        return rows("SELECT idempotency_key FROM shop_vouchers WHERE order_id = ?", orderId).single() == key
    }

    /** The orders for which [customer] was given a voucher. */
    fun vouchers(customer: String): List<String> =
        rows("SELECT order_id FROM shop_vouchers JOIN shop_orders ON id = order_id WHERE customer = ? ORDER BY 1", customer)

    /** A fraud service that, for some orders, fails the first time it is asked. */
    fun fraudScore(order: Order): Int {
        val calls = ds.connection.use { c ->
            c.prepareStatement(
                "INSERT INTO shop_fraud_calls VALUES (?, 1) ON CONFLICT (order_id) DO UPDATE SET calls = shop_fraud_calls.calls + 1 RETURNING calls",
            ).use { ps ->
                ps.setString(1, order.id)
                ps.executeQuery().use { it.next(); it.getInt(1) }
            }
        }
        if (order.flakyFraudCheck && calls == 1) error("the fraud service timed out")
        return if (order.amount > 500) 40 else 5
    }

    /**
     * Moves money. Like a good provider it treats a repeated [key] as one request.
     * The delay comes after the money has moved: a worker killed during it leaves
     * a payment that happened and that no record of the run knows about.
     */
    fun refund(order: Order, key: String) {
        update("INSERT INTO shop_payments VALUES (?, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING", key, order.id, order.amount)
        Thread.sleep(knobs.paymentDelayMillis)
    }

    fun message(customer: String, key: String, body: String) =
        update("INSERT INTO shop_messages VALUES (?, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING", key, customer, body)

    fun payments(): List<String> = rows("SELECT order_id || '  ' || amount || '  key ' || idempotency_key FROM shop_payments ORDER BY 1")

    fun messages(): List<String> = rows("SELECT customer || ': ' || body FROM shop_messages ORDER BY 1")

    private fun update(sql: String, vararg values: Any) {
        ds.connection.use { c ->
            c.prepareStatement(sql).use { ps ->
                values.forEachIndexed { i, v -> ps.setObject(i + 1, v) }
                ps.executeUpdate()
            }
        }
    }

    private fun rows(sql: String, vararg values: String): List<String> = ds.connection.use { c ->
        c.prepareStatement(sql).use { ps ->
            values.forEachIndexed { i, v -> ps.setString(i + 1, v) }
            ps.executeQuery().use { rs -> generateSequence { if (rs.next()) rs.getString(1) else null }.toList() }
        }
    }
}
