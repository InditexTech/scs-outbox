package dev.inditex.scsoutbox.mongodb;

import static dev.inditex.scsoutbox.OutboxMessageRepository.UNLIMITED;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.mongodb.config.MongoDbProperties;
import dev.inditex.scsoutbox.serialization.JavaSerialization;
import dev.inditex.scsoutbox.serialization.JsonHeadersMapper;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;
import dev.inditex.scsoutbox.test.ContainerImages;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.UuidRepresentation;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

@Testcontainers
class CompactingMongoDbOutboxMessageRepositoryIT {

  @Container
  public static MongoDBContainer mongoDBContainer =
      new MongoDBContainer(ContainerImages.MONGO);

  private static final Instant BASE_TIME = Instant.parse("2026-01-01T10:00:00Z");

  private static final String DATABASE_NAME = "compaction_it";

  private MongoClient mongoClient;

  private MongoTemplate mongoTemplate;

  private CompactingMongoDbOutboxMessageRepository repository;

  private MongoDbOutboxMessageRepository legacyRepository;

  @BeforeAll
  static void startContainer() {
    mongoDBContainer.start();
  }

  @AfterAll
  static void stopContainer() {
    mongoDBContainer.stop();
  }

  @BeforeEach
  void setup() {
    final String uri = mongoDBContainer.getConnectionString() + "/" + DATABASE_NAME;
    final ConnectionString connectionString = new ConnectionString(uri);
    final MongoClientSettings settings = MongoClientSettings.builder()
        .uuidRepresentation(UuidRepresentation.STANDARD)
        .applyConnectionString(connectionString)
        .build();
    this.mongoClient = MongoClients.create(settings);
    final MongoDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(
        this.mongoClient, connectionString.getDatabase());
    this.mongoTemplate = new MongoTemplate(factory);

    final OutboxMessageSerializer serializer = new OutboxMessageSerializer(new JavaSerialization(), new JsonHeadersMapper());
    final MongoDbProperties properties = new MongoDbProperties();
    this.repository = new CompactingMongoDbOutboxMessageRepository(this.mongoTemplate, serializer, properties);
    this.legacyRepository = new MongoDbOutboxMessageRepository(this.mongoTemplate, serializer, properties);
  }

  @AfterEach
  void cleanup() {
    this.mongoClient.getDatabase(DATABASE_NAME).drop();
    this.mongoClient.close();
  }

  @Test
  void compacts_multiple_messages_for_same_key_and_deletes_all_superseded_documents() {
    final OutboxMessage m1 = message("orders", "order-1", "v1", BASE_TIME);
    final OutboxMessage m2 = message("orders", "order-1", "v2", BASE_TIME.plusSeconds(1));
    final OutboxMessage m3 = message("orders", "order-1", "v3", BASE_TIME.plusSeconds(2));

    this.repository.save(m1);
    this.repository.save(m2);
    this.repository.save(m3);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending).hasSize(1);
    assertThat(pending.get(0).getId()).isEqualTo(m3.getId());
    assertThat(pending.get(0).getPayload()).isEqualTo("v3");
    assertThat(pending.get(0).getCompactionKey()).isEqualTo("order-1");

    this.repository.delete(pending.get(0));

    assertThat(this.repository.count()).isZero();
    assertThat(this.repository.findAllOrderByCapturedAt(UNLIMITED)).isEmpty();
  }

  @Test
  void compacts_globally_across_more_documents_than_batch_size() {
    OutboxMessage latestKeyA = null;
    OutboxMessage latestKeyB = null;
    for (int i = 1; i <= 8; i++) {
      latestKeyA = message("orders", "key-A", "A-" + i, BASE_TIME.plusSeconds(i * 2L));
      this.repository.save(latestKeyA);
      if (i <= 7) {
        latestKeyB = message("orders", "key-B", "B-" + i, BASE_TIME.plusSeconds(i * 2L + 1));
        this.repository.save(latestKeyB);
      }
    }

    // 15 pending documents, batch-size = 2 -> returns the 2 globally latest messages (no batch window boundary)
    final List<OutboxMessage> batch = this.repository.findAllOrderByCapturedAt(2);
    assertThat(batch)
        .extracting(OutboxMessage::getId)
        .containsExactly(latestKeyB.getId(), latestKeyA.getId());

    batch.forEach(this.repository::delete);
    assertThat(this.repository.count()).isZero();
  }

  @Test
  void preserves_cross_key_causal_ordering() {
    final OutboxMessage m1 = message("orders", "key-A", "A-1", BASE_TIME);
    final OutboxMessage m2 = message("orders", "key-B", "B-1", BASE_TIME.plusSeconds(1));
    final OutboxMessage m3 = message("orders", "key-A", "A-2", BASE_TIME.plusSeconds(2));

    this.repository.save(m1);
    this.repository.save(m2);
    this.repository.save(m3);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending)
        .extracting(OutboxMessage::getId)
        .containsExactly(m2.getId(), m3.getId());
  }

  @Test
  void preserves_keyless_and_pre_existing_legacy_documents_without_compacting_them() {
    // Legacy document written without compactionKey field at all
    final OutboxMessage legacyDoc = message("orders", null, "legacy", BASE_TIME);
    this.legacyRepository.save(legacyDoc);

    final OutboxMessage keyed1 = message("orders", "key-A", "A-1", BASE_TIME.plusSeconds(1));
    final OutboxMessage keyless = message("orders", null, "keyless", BASE_TIME.plusSeconds(2));
    final OutboxMessage keyed2 = message("orders", "key-A", "A-2", BASE_TIME.plusSeconds(3));
    this.repository.save(keyed1);
    this.repository.save(keyless);
    this.repository.save(keyed2);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending)
        .extracting(OutboxMessage::getId)
        .containsExactly(legacyDoc.getId(), keyless.getId(), keyed2.getId());

    this.repository.delete(pending.get(0));
    assertThat(this.repository.count()).isEqualTo(3L);
  }

  @Test
  void isolates_compaction_groups_by_destination() {
    final OutboxMessage d1Old = message("dest-1", "shared-key", "d1-v1", BASE_TIME);
    final OutboxMessage d1New = message("dest-1", "shared-key", "d1-v2", BASE_TIME.plusSeconds(1));
    final OutboxMessage d2Old = message("dest-2", "shared-key", "d2-v1", BASE_TIME.plusSeconds(2));
    final OutboxMessage d2New = message("dest-2", "shared-key", "d2-v2", BASE_TIME.plusSeconds(3));

    this.repository.save(d1Old);
    this.repository.save(d1New);
    this.repository.save(d2Old);
    this.repository.save(d2New);

    final List<OutboxMessage> pending = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(pending)
        .extracting(OutboxMessage::getId)
        .containsExactly(d1New.getId(), d2New.getId());

    this.repository.delete(pending.get(0));
    assertThat(this.repository.count()).isEqualTo(2L);
    assertThat(this.repository.findAllOrderByCapturedAt(UNLIMITED))
        .extracting(OutboxMessage::getId)
        .containsExactly(d2New.getId());
  }

  @Test
  void concurrent_newer_document_inserted_after_fetch_is_not_deleted_by_winner_delete() {
    final OutboxMessage m1 = message("orders", "order-1", "v1", BASE_TIME);
    final OutboxMessage m2 = message("orders", "order-1", "v2", BASE_TIME.plusSeconds(1));
    this.repository.save(m1);
    this.repository.save(m2);

    final List<OutboxMessage> fetched = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(fetched).hasSize(1);
    assertThat(fetched.get(0).getId()).isEqualTo(m2.getId());

    // Concurrent insert with even the exact same timestamp -> snapshot-exact delete must NOT touch m3
    final OutboxMessage m3 = message("orders", "order-1", "v3", BASE_TIME.plusSeconds(1));
    this.repository.save(m3);

    this.repository.delete(fetched.get(0));

    final List<OutboxMessage> remaining = this.repository.findAllOrderByCapturedAt(UNLIMITED);
    assertThat(remaining).hasSize(1);
    assertThat(remaining.get(0).getId()).isEqualTo(m3.getId());
    assertThat(remaining.get(0).getPayload()).isEqualTo("v3");
  }

  @Test
  void excludes_paused_destinations_before_compacting_and_respects_limit() {
    this.repository.save(message("paused", "k1", "p1", BASE_TIME));
    this.repository.save(message("paused", "k1", "p2", BASE_TIME.plusSeconds(1)));
    this.repository.save(message("active", "k1", "a1", BASE_TIME.plusSeconds(2)));
    final OutboxMessage activeLatest = message("active", "k1", "a2", BASE_TIME.plusSeconds(3));
    final OutboxMessage activeKeyless = message("active", null, "ak", BASE_TIME.plusSeconds(4));
    this.repository.save(activeLatest);
    this.repository.save(activeKeyless);

    final List<OutboxMessage> limited = this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of("paused"), 1);
    assertThat(limited).extracting(OutboxMessage::getId).containsExactly(activeLatest.getId());

    final List<OutboxMessage> allActive =
        this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of("paused"), UNLIMITED);
    assertThat(allActive).extracting(OutboxMessage::getId).containsExactly(activeLatest.getId(), activeKeyless.getId());
  }

  private static OutboxMessage message(
      final String destination,
      final String compactionKey,
      final String payload,
      final Instant capturedAt) {
    return OutboxMessage.builder()
        .id(UUID.randomUUID())
        .capturedAt(capturedAt)
        .destination(destination)
        .bindingName("output")
        .payload(payload)
        .headers(Map.of("contentType", "text/plain"))
        .compactionKey(compactionKey)
        .build();
  }
}
