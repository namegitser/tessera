package io.tessera.securitymaster.outbox

import org.apache.avro.Schema
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.json.JsonMapper
import tools.jackson.databind.node.ObjectNode
import java.time.Clock
import java.util.UUID

/**
 * Publishes outbox rows to Kafka (P01 deep dive §4). One batch = one Postgres transaction:
 *
 *  1. pg_try_advisory_xact_lock: only one relay in the whole system works at a time. A second
 *     instance (e.g. during a rolling deploy) gets `false` and publishes nothing, so per-security
 *     order is kept. The lock is released automatically at commit, rollback or crash.
 *  2. Read up to [batchSize] unpublished rows in id order (FOR UPDATE).
 *  3. Send them all with one idempotent producer, then WAIT for every acknowledgement.
 *  4. Only then set published_at and commit.
 *
 * A failure anywhere before the commit (Kafka down, process killed) leaves the rows unpublished,
 * so they are sent again: at-least-once, a duplicate is possible but a gap is not. Duplicates
 * are harmless because each record is the security's full, versioned state.
 */
class OutboxRelay(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val producer: Producer<String, GenericRecord>,
    private val topic: String,
    private val batchSize: Int,
    private val clock: Clock,
) {
    private val schema: Schema =
        javaClass.getResourceAsStream("/reference/security_state.v1.avsc").use { Schema.Parser().parse(it) }
    private val json = JsonMapper.builder().build()

    /** Test seam: runs after Kafka acknowledged the batch and before the rows are marked. */
    var afterSend: () -> Unit = {}

    @Scheduled(fixedDelayString = "\${tessera.relay.poll-millis:500}")
    fun poll() {
        publishBatch()
    }

    /** Publishes one batch. Returns the number of rows published; 0 if another relay holds the lock. */
    fun publishBatch(): Int =
        tx.execute {
            val locked =
                jdbc
                    .sql("SELECT pg_try_advisory_xact_lock(:key)")
                    .param("key", LOCK_KEY)
                    .query(Boolean::class.java)
                    .single()
            if (!locked) return@execute 0

            // Housekeeping (blueprint §4): published rows are kept 7 days for debugging, then dropped.
            jdbc.sql("DELETE FROM outbox WHERE published_at < now() - interval '7 days'").update()

            val rows =
                jdbc
                    .sql(
                        """
                        SELECT id, aggregate_id, payload::text AS payload FROM outbox
                         WHERE published_at IS NULL ORDER BY id LIMIT :n FOR UPDATE
                        """,
                    ).param("n", batchSize)
                    .query { rs, _ -> Row(rs.getLong("id"), rs.getObject("aggregate_id", UUID::class.java), rs.getString("payload")) }
                    .list()
            if (rows.isEmpty()) return@execute 0

            val publishedAt = clock.millis()
            val acks = rows.map { producer.send(ProducerRecord(topic, it.securityId.toString(), toAvro(it.payload, publishedAt))) }
            acks.forEach { it.get() } // blocks until Kafka has the record (acks=all); throws on failure -> rollback
            afterSend()

            jdbc
                .sql("UPDATE outbox SET published_at = now() WHERE id IN (:ids)")
                .param("ids", rows.map { it.id })
                .update()
            rows.size
        }

    private fun toAvro(
        payload: String,
        publishedAt: Long,
    ): GenericRecord {
        val node = json.readTree(payload) as ObjectNode
        node.put("event_time", publishedAt) // the one field the relay, not the writer, fills in
        return AvroPayload.toRecord(schema, node)
    }

    private data class Row(
        val id: Long,
        val securityId: UUID,
        val payload: String,
    )

    companion object {
        /** Any fixed number works; every relay instance must use the same one. */
        const val LOCK_KEY = 7_001_001L
    }
}
