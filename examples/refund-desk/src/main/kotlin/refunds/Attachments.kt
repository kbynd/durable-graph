package refunds

import java.nio.file.Files
import java.nio.file.Path
import javax.sql.DataSource

/**
 * Stands for a document service: it stores files, keeps versions of them and gives each a
 * reference. It is the application's, not the library's. Files do not belong in a run's
 * state, since every checkpoint keeps its own copy of the state.
 *
 * The graph keeps only the reference, which names one version, so that a case that waited
 * for a manager goes on about the file the manager saw. Files are filed under the case, so
 * that all of a case's can be deleted when it is erased.
 */
class Attachments(private val ds: DataSource, private val directory: Path) {

    fun migrate() = ds.connection.use { c ->
        c.createStatement().use {
            it.execute(
                "CREATE TABLE IF NOT EXISTS shop_attachments (" +
                    "case_id TEXT NOT NULL, version INT NOT NULL, upload_key TEXT NOT NULL UNIQUE, " +
                    "name TEXT NOT NULL, bytes INT NOT NULL, PRIMARY KEY (case_id, version))",
            )
        }
    }

    /** Stores a new version for [caseId] and returns its reference. With the same [key] again, the first one's. */
    fun put(caseId: String, key: String, name: String, content: ByteArray): String {
        one("SELECT case_id || '@' || version FROM shop_attachments WHERE upload_key = ?", key)?.let { return it }
        val version = one("SELECT (COALESCE(MAX(version), 0) + 1)::text FROM shop_attachments WHERE case_id = ?", caseId)!!.toInt()
        // The file before the row, so that a row never names a file that is not there.
        val file = file(caseId, version)
        Files.createDirectories(file.parent)
        Files.write(file, content)
        ds.connection.use { c ->
            c.prepareStatement("INSERT INTO shop_attachments VALUES (?, ?, ?, ?, ?)").use { ps ->
                listOf(caseId, version, key, name, content.size).forEachIndexed { i, v -> ps.setObject(i + 1, v) }
                ps.executeUpdate()
            }
        }
        return "$caseId@$version"
    }

    fun get(reference: String): ByteArray {
        val (caseId, version) = parse(reference)
        return Files.readAllBytes(file(caseId, version))
    }

    /** What the file is, for someone who need not read it. */
    fun describe(reference: String): String {
        val (caseId, version) = parse(reference)
        return one(
            "SELECT name || ' (' || bytes || ' bytes, version ' || version || ')' FROM shop_attachments WHERE case_id = ? AND version = ?::int",
            caseId, version.toString(),
        ) ?: error("there is no attachment $reference")
    }

    /** Deletes every version of every file of [caseId]. Harmless if there are none. */
    fun deleteAll(caseId: String) {
        val folder = folder(caseId)
        if (Files.isDirectory(folder)) {
            Files.list(folder).use { files -> files.toList() }.forEach(Files::delete)
            Files.delete(folder)
        }
        // The rows last: a deletion cut short is finished by the next.
        ds.connection.use { c ->
            c.prepareStatement("DELETE FROM shop_attachments WHERE case_id = ?").use { ps ->
                ps.setString(1, caseId)
                ps.executeUpdate()
            }
        }
    }

    // Conversations that are not cases, such as ADK sessions, have ids with slashes; they have no files.
    private fun folder(caseId: String) = directory.resolve(caseId.replace("%", "%25").replace("/", "%2F"))

    private fun file(caseId: String, version: Int) = folder(caseId).resolve("v$version")

    private fun parse(reference: String) =
        reference.substringBeforeLast('@') to reference.substringAfterLast('@').toInt()

    private fun one(sql: String, vararg values: String): String? = ds.connection.use { c ->
        c.prepareStatement(sql).use { ps ->
            values.forEachIndexed { i, v -> ps.setString(i + 1, v) }
            ps.executeQuery().use { if (it.next()) it.getString(1) else null }
        }
    }
}
