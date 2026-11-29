package durable.testkit

import durable.HistoryStore
import durable.InMemoryHistoryStore

// Here rather than in core, because core cannot depend on the test kit that depends on it.
class InMemoryHistoryStoreTest : HistoryStoreContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}
