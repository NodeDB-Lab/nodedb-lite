package com.nodedb.lite

import java.io.Closeable

/**
 * NodeDB-Lite — embedded edge database for Android.
 *
 * Provides vector search, graph traversal, and document CRUD
 * entirely offline. Syncs to NodeDB Origin when connectivity is available.
 *
 * Usage:
 * ```kotlin
 * val db = NodeDbLite.open("/data/data/com.myapp/databases/nodedb.db")
 * db.vectorInsert("embeddings", "v1", floatArrayOf(1.0f, 0.0f, 0.0f))
 * val results = db.vectorSearch("embeddings", floatArrayOf(1.0f, 0.0f, 0.0f), k = 5)
 * db.close()
 * ```
 */
class NodeDbLite private constructor(private var handle: Long) : Closeable {

    companion object {
        init {
            System.loadLibrary("nodedb_lite_ffi")
        }

        /**
         * Open or create a database at the given path.
         *
         * @param path Filesystem path to the database, or `:memory:`.
         * @param passphrase Encryption passphrase. Null opens the store unencrypted.
         * @throws NodeDbException if the database cannot be opened.
         */
        @JvmOverloads
        fun open(path: String, passphrase: String? = null): NodeDbLite {
            val handle = nativeOpen(path, passphrase)
            if (handle == 0L) {
                throw NodeDbException("Failed to open database at $path${detail()}")
            }
            return NodeDbLite(handle)
        }

        /**
         * Open an existing database for reads and writes.
         *
         * A missing store fails the open and creates nothing: no directory,
         * no file, no salt sidecar. `:memory:` is refused.
         *
         * @param path Filesystem path to the database.
         * @param passphrase Encryption passphrase. Null opens the store unencrypted.
         * @throws NodeDbException if the store is missing or cannot be opened.
         */
        @JvmOverloads
        fun openExisting(path: String, passphrase: String? = null): NodeDbLite {
            val handle = nativeOpenExisting(path, passphrase)
            if (handle == 0L) {
                throw NodeDbException("Failed to open existing database at $path${detail()}")
            }
            return NodeDbLite(handle)
        }

        /**
         * Open an existing database for reads only.
         *
         * The open writes nothing to the store, and a writer in this process
         * or another can keep the store open. The view is fixed at open. No
         * background flush, compaction or sync starts, and every write call
         * fails as read-only. A missing store fails the open and creates
         * nothing. `:memory:` is refused.
         *
         * @param path Filesystem path to the database.
         * @param passphrase Encryption passphrase. Null opens the store unencrypted.
         * @throws NodeDbException if the store is missing or cannot be opened.
         */
        @JvmOverloads
        fun openReadOnly(path: String, passphrase: String? = null): NodeDbLite {
            val handle = nativeOpenReadOnly(path, passphrase)
            if (handle == 0L) {
                throw NodeDbException("Failed to open read-only database at $path${detail()}")
            }
            return NodeDbLite(handle)
        }

        /**
         * The reason for the most recent failure on this thread, formatted for
         * appending to an exception message. Empty when nothing was recorded.
         *
         * Read it before making another call: the next call clears the slot.
         */
        internal fun detail(): String {
            val msg = nativeLastError()
            return if (msg.isNullOrEmpty()) "" else ": $msg"
        }

        /**
         * Generate a UUIDv7 — time-sortable, the recommended primary key.
         *
         * Use it to mint a document id before the write, so optimistic UI has
         * the id it will store under.
         */
        fun generateId(): String =
            nativeGenerateId() ?: throw NodeDbException("generateId failed${detail()}")

        /**
         * Generate an id of a named type.
         *
         * @param idType one of `uuidv7`, `uuidv4`, `ulid`, `cuid2`, `nanoid`.
         * @throws NodeDbException if the type is not one of those.
         */
        fun generateId(idType: String): String =
            nativeGenerateIdTyped(idType)
                ?: throw NodeDbException("generateId($idType) failed${detail()}")

        @JvmStatic private external fun nativeOpen(path: String, passphrase: String?): Long
        @JvmStatic private external fun nativeOpenExisting(path: String, passphrase: String?): Long
        @JvmStatic private external fun nativeOpenReadOnly(path: String, passphrase: String?): Long
        @JvmStatic private external fun nativeLastError(): String?
        @JvmStatic private external fun nativeGenerateId(): String?
        @JvmStatic private external fun nativeGenerateIdTyped(idType: String): String?
    }

    // ── Lifecycle ───────────

    /**
     * Flush all in-memory state to disk.
     * Call before app backgrounding or shutdown.
     */
    fun flush() {
        checkOpen()
        val rc = nativeFlush(handle)
        if (rc != 0) throw NodeDbException("flush failed: error $rc${detail()}")
    }

    /**
     * Compact the backing store, reclaiming dead pages and truncating the
     * database file to bound on-disk growth.
     *
     * Useful for one-commit-per-entry workloads where the file would otherwise
     * grow without bound. No-ops while a reader pins the reclaimable range.
     *
     * @return the number of bytes truncated from the database file.
     */
    fun compact(): Long {
        checkOpen()
        val freed = nativeCompact(handle)
        if (freed < 0) throw NodeDbException("compact failed${detail()}")
        return freed
    }

    /**
     * Close the database and release all resources.
     * Safe to call multiple times.
     */
    override fun close() {
        if (handle != 0L) {
            nativeClose(handle)
            handle = 0L
        }
    }

    // ── Vector Operations ───

    /**
     * Insert a vector with an ID into a collection.
     *
     * @param collection Collection name (created automatically if new).
     * @param id Unique identifier for this vector.
     * @param embedding The vector data (float array).
     */
    fun vectorInsert(collection: String, id: String, embedding: FloatArray) {
        checkOpen()
        val rc = nativeVectorInsert(handle, collection, id, embedding, embedding.size)
        if (rc != 0) throw NodeDbException("vectorInsert failed: error $rc${detail()}")
    }

    /**
     * Search for the k nearest vectors to a query.
     *
     * @return JSON string: `[{"id":"...","distance":0.123}, ...]`
     */
    fun vectorSearch(collection: String, query: FloatArray, k: Int): String {
        checkOpen()
        return nativeVectorSearch(handle, collection, query, query.size, k)
            ?: throw NodeDbException("vectorSearch failed${detail()}")
    }

    /**
     * Delete a vector by ID.
     */
    fun vectorDelete(collection: String, id: String) {
        checkOpen()
        val rc = nativeVectorDelete(handle, collection, id)
        if (rc != 0) throw NodeDbException("vectorDelete failed: error $rc${detail()}")
    }

    // ── Graph Operations ────

    /**
     * Insert a directed edge.
     *
     * An edge is keyed by `(from, to, edgeType)`. Re-inserting the same triple
     * returns the same id and creates no second edge.
     *
     * @return The created edge id. Pass it to [graphDeleteEdge] to remove the edge.
     */
    fun graphInsertEdge(collection: String, from: String, to: String, edgeType: String): String {
        checkOpen()
        return nativeGraphInsertEdge(handle, collection, from, to, edgeType)
            ?: throw NodeDbException("graphInsertEdge failed${detail()}")
    }

    /**
     * Delete a graph edge by the id from [graphInsertEdge].
     *
     * Deletion is idempotent: an id naming no live edge succeeds.
     * A malformed id throws.
     */
    fun graphDeleteEdge(collection: String, edgeId: String) {
        checkOpen()
        val rc = nativeGraphDeleteEdge(handle, collection, edgeId)
        if (rc != 0) throw NodeDbException("graphDeleteEdge failed: error $rc${detail()}")
    }

    /**
     * Traverse the graph from a start node.
     *
     * @return JSON string: `{"nodes":[...],"edges":[...]}`
     */
    fun graphTraverse(collection: String, start: String, depth: Int): String {
        checkOpen()
        return nativeGraphTraverse(handle, collection, start, depth)
            ?: throw NodeDbException("graphTraverse failed${detail()}")
    }

    // ── Document Operations ─

    /**
     * Get a document by ID.
     *
     * @return JSON string, or null if not found.
     */
    fun documentGet(collection: String, id: String): String? {
        checkOpen()
        return nativeDocumentGet(handle, collection, id)
    }

    /**
     * Put (insert or update) a document.
     *
     * @param jsonBody JSON string with `{"id":"...","fields":{...}}` format.
     */
    fun documentPut(collection: String, jsonBody: String) {
        checkOpen()
        val rc = nativeDocumentPut(handle, collection, jsonBody)
        if (rc != 0) throw NodeDbException("documentPut failed: error $rc${detail()}")
    }

    /**
     * Delete a document by ID.
     */
    fun documentDelete(collection: String, id: String) {
        checkOpen()
        val rc = nativeDocumentDelete(handle, collection, id)
        if (rc != 0) throw NodeDbException("documentDelete failed: error $rc${detail()}")
    }

    // ── Array Operations ────

    // Coordinates, cell payloads and slice ranges cross this boundary as
    // MessagePack, the same encoding the C API uses. Encode and decode them
    // with a MessagePack library; this binding passes the bytes through
    // untouched and does not interpret them.

    /**
     * Create an ND sparse array.
     *
     * @param schemaMsgpack MessagePack-encoded array schema.
     */
    fun arrayCreate(name: String, schemaMsgpack: ByteArray) {
        checkOpen()
        val rc = nativeArrayCreate(handle, name, schemaMsgpack)
        if (rc != 0) throw NodeDbException("arrayCreate failed: error $rc${detail()}")
    }

    /**
     * Write a cell at a coordinate.
     *
     * @param coordMsgpack MessagePack-encoded coordinate tuple.
     * @param payloadMsgpack MessagePack-encoded attribute values.
     * @param validFromMs valid-time start, in milliseconds since the epoch.
     * @param validUntilMs valid-time end, or [Long.MAX_VALUE] for open-ended.
     */
    fun arrayPutCell(
        name: String,
        coordMsgpack: ByteArray,
        payloadMsgpack: ByteArray,
        validFromMs: Long,
        validUntilMs: Long,
    ) {
        checkOpen()
        val rc = nativeArrayPutCell(
            handle, name, coordMsgpack, payloadMsgpack, validFromMs, validUntilMs
        )
        if (rc != 0) throw NodeDbException("arrayPutCell failed: error $rc${detail()}")
    }

    /**
     * Read every live cell in a slice.
     *
     * @param rangesMsgpack MessagePack-encoded per-dimension ranges.
     * @param asOfMs system time to read at, or [Long.MAX_VALUE] for the latest.
     * @return MessagePack-encoded cells.
     */
    fun arraySlice(name: String, rangesMsgpack: ByteArray, asOfMs: Long): ByteArray {
        checkOpen()
        return nativeArraySlice(handle, name, rangesMsgpack, asOfMs)
            ?: throw NodeDbException("arraySlice failed${detail()}")
    }

    /**
     * Read one cell by coordinate.
     *
     * @param asOfMs system time to read at, or [Long.MAX_VALUE] for the latest.
     * @return MessagePack-encoded cell, or null when no live cell is there.
     */
    fun arrayReadCoord(name: String, coordMsgpack: ByteArray, asOfMs: Long): ByteArray? {
        checkOpen()
        return nativeArrayReadCoord(handle, name, coordMsgpack, asOfMs)
    }

    /**
     * Tombstone the cell at a coordinate. Earlier versions stay readable at an
     * earlier `asOfMs`.
     */
    fun arrayDeleteCell(name: String, coordMsgpack: ByteArray) {
        checkOpen()
        val rc = nativeArrayDeleteCell(handle, name, coordMsgpack)
        if (rc != 0) throw NodeDbException("arrayDeleteCell failed: error $rc${detail()}")
    }

    /**
     * Erase a cell's content permanently, including its history.
     *
     * Unlike [arrayDeleteCell] this is not recoverable at any `asOfMs`.
     */
    fun arrayGdprEraseCell(name: String, coordMsgpack: ByteArray) {
        checkOpen()
        val rc = nativeArrayGdprEraseCell(handle, name, coordMsgpack)
        if (rc != 0) throw NodeDbException("arrayGdprEraseCell failed: error $rc${detail()}")
    }

    // ── Sync Operations ─────

    /**
     * Start background CRDT sync to an Origin server.
     *
     * @param url WebSocket sync endpoint URL.
     * @param jwtToken JWT bearer token for authentication.
     */
    fun startSync(url: String, jwtToken: String) {
        checkOpen()
        val rc = nativeStartSync(handle, url, jwtToken)
        if (rc != 0) throw NodeDbException("startSync failed: error $rc${detail()}")
    }

    /**
     * Stop background sync started by [startSync].
     */
    fun stopSync() {
        checkOpen()
        val rc = nativeStopSync(handle)
        if (rc != 0) throw NodeDbException("stopSync failed: error $rc${detail()}")
    }

    /**
     * Stage a refreshed JWT token on the active sync session.
     *
     * @param jwtToken Non-empty JWT bearer token.
     */
    fun updateSyncToken(jwtToken: String) {
        checkOpen()
        val rc = nativeUpdateSyncToken(handle, jwtToken)
        if (rc != 0) throw NodeDbException("updateSyncToken failed: error $rc${detail()}")
    }

    /**
     * Return the current sync connection state ([SyncState.DISCONNECTED] when sync is not active).
     */
    fun syncState(): SyncState {
        checkOpen()
        val code = nativeSyncState(handle)
        if (code < 0) throw NodeDbException("syncState failed: error $code${detail()}")
        return SyncState.fromCode(code)
    }

    /**
     * Return recorded sync faults as a JSON array (`"[]"` when none or inactive).
     */
    fun syncFaults(): String {
        checkOpen()
        return nativeSyncFaults(handle)
            ?: throw NodeDbException("syncFaults failed${detail()}")
    }

    /**
     * Subscribe to a sync shape defined by [shapeJson] (`ShapeDefinition` JSON).
     */
    fun syncSubscribeShape(shapeJson: String) {
        checkOpen()
        val rc = nativeSyncSubscribeShape(handle, shapeJson)
        if (rc != 0) throw NodeDbException("syncSubscribeShape failed: error $rc${detail()}")
    }

    /**
     * Unsubscribe from a sync shape by [shapeId].
     *
     * @return `true` if the shape was subscribed and removed, `false` if it was not subscribed.
     */
    fun syncUnsubscribeShape(shapeId: String): Boolean {
        checkOpen()
        val rc = nativeSyncUnsubscribeShape(handle, shapeId)
        return when (rc) {
            0 -> true
            -4 -> false
            else -> throw NodeDbException("syncUnsubscribeShape failed: error $rc${detail()}")
        }
    }

    // ── Internal ────────────

    private fun checkOpen() {
        if (handle == 0L) throw IllegalStateException("NodeDbLite is closed")
    }

    protected fun finalize() {
        close()
    }

    // ── JNI Native Methods ──

    private external fun nativeFlush(handle: Long): Int
    private external fun nativeCompact(handle: Long): Long
    private external fun nativeClose(handle: Long)
    private external fun nativeVectorInsert(
        handle: Long, collection: String, id: String,
        embedding: FloatArray, dim: Int
    ): Int
    private external fun nativeVectorSearch(
        handle: Long, collection: String, query: FloatArray,
        dim: Int, k: Int
    ): String?
    private external fun nativeVectorDelete(handle: Long, collection: String, id: String): Int
    private external fun nativeGraphInsertEdge(
        handle: Long, collection: String, from: String, to: String, edgeType: String
    ): String?
    private external fun nativeGraphDeleteEdge(
        handle: Long, collection: String, edgeId: String
    ): Int
    private external fun nativeGraphTraverse(
        handle: Long, collection: String, start: String, depth: Int
    ): String?
    private external fun nativeDocumentGet(handle: Long, collection: String, id: String): String?
    private external fun nativeDocumentPut(handle: Long, collection: String, jsonBody: String): Int
    private external fun nativeDocumentDelete(handle: Long, collection: String, id: String): Int
    private external fun nativeArrayCreate(
        handle: Long, name: String, schemaMsgpack: ByteArray
    ): Int
    private external fun nativeArrayPutCell(
        handle: Long, name: String, coordMsgpack: ByteArray,
        payloadMsgpack: ByteArray, validFromMs: Long, validUntilMs: Long
    ): Int
    private external fun nativeArraySlice(
        handle: Long, name: String, rangesMsgpack: ByteArray, asOfMs: Long
    ): ByteArray?
    private external fun nativeArrayReadCoord(
        handle: Long, name: String, coordMsgpack: ByteArray, asOfMs: Long
    ): ByteArray?
    private external fun nativeArrayDeleteCell(
        handle: Long, name: String, coordMsgpack: ByteArray
    ): Int
    private external fun nativeArrayGdprEraseCell(
        handle: Long, name: String, coordMsgpack: ByteArray
    ): Int
    private external fun nativeStartSync(
        handle: Long, url: String, jwtToken: String
    ): Int
    private external fun nativeStopSync(handle: Long): Int
    private external fun nativeUpdateSyncToken(handle: Long, jwtToken: String): Int
    private external fun nativeSyncState(handle: Long): Int
    private external fun nativeSyncFaults(handle: Long): String?
    private external fun nativeSyncSubscribeShape(handle: Long, shapeJson: String): Int
    private external fun nativeSyncUnsubscribeShape(handle: Long, shapeId: String): Int
    private external fun nativeSetAuthContext(handle: Long, authJson: String): Int
    private external fun nativeClearAuthContext(handle: Long): Int
    private external fun nativeSetRlsPolicy(
        handle: Long, collection: String, policyJson: String
    ): Int
    private external fun nativeRemoveRlsPolicy(handle: Long, collection: String): Int
}

/**
 * Sync connection state reported by [NodeDbLite.syncState].
 */
enum class SyncState(val code: Int) {
    DISCONNECTED(0),
    CONNECTING(1),
    CONNECTED(2),
    RECONNECTING(3);

    companion object {
        internal fun fromCode(code: Int): SyncState =
            values().firstOrNull { it.code == code }
                ?: throw NodeDbException("Unknown sync state code: $code")
    }
}

/**
 * Exception thrown by NodeDB-Lite operations.
 */
class NodeDbException(message: String) : RuntimeException(message)
