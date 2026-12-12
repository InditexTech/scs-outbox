package dev.inditex.scsoutbox.mongodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import dev.inditex.scsoutbox.OutboxMessage;
import dev.inditex.scsoutbox.mongodb.config.MongoDbProperties;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer;
import dev.inditex.scsoutbox.serialization.OutboxMessageSerializer.SerializedOutboxMessage;

import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.query.Query;

class CompactingMongoDbOutboxMessageRepositoryTest {

  private MongoTemplate mongoTemplate;

  private MongoConverter mongoConverter;

  private OutboxMessageSerializer serializer;

  private MongoDbProperties properties;

  private CompactingMongoDbOutboxMessageRepository repository;

  @BeforeEach
  void setUp() {
    this.mongoTemplate = mock(MongoTemplate.class);
    this.mongoConverter = mock(MongoConverter.class);
    when(this.mongoTemplate.getConverter()).thenReturn(this.mongoConverter);
    this.serializer = mock(OutboxMessageSerializer.class);
    this.properties = new MongoDbProperties();
    this.repository = new CompactingMongoDbOutboxMessageRepository(this.mongoTemplate, this.serializer, this.properties);
  }

  @Test
  void map_to_document_and_back_preserves_compaction_key() {
    final UUID id = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "body".getBytes(StandardCharsets.UTF_8);
    final OutboxMessage message = OutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers(Map.of())
        .payload(payload)
        .compactionKey("order-1")
        .build();
    final SerializedOutboxMessage serialized = SerializedOutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .build();
    when(this.serializer.serialize(message)).thenReturn(serialized);
    when(this.serializer.deserialize(serialized)).thenReturn(message.toBuilder().compactionKey(null).build());

    final OutboxMessageDocument document = this.repository.map(message);
    assertThat(document.getCompactionKey()).isEqualTo("order-1");

    final OutboxMessage roundTripped = this.repository.map(document);
    assertThat(roundTripped.getCompactionKey()).isEqualTo("order-1");
  }

  @Test
  @SuppressWarnings("unchecked")
  void find_all_executes_compaction_aggregation_and_attaches_superseded_ids_token() {
    final UUID id1 = UUID.randomUUID();
    final UUID id2 = UUID.randomUUID();
    final Instant now = Instant.parse("2026-01-01T10:00:00Z");
    final byte[] payload = "v2".getBytes(StandardCharsets.UTF_8);

    final Document latestRaw = new Document("_id", id2.toString());
    final Document aggRow = new Document()
        .append("latest", latestRaw)
        .append("supersededIds", List.of(id2.toString(), id1.toString()));

    final OutboxMessageDocument latestDoc = OutboxMessageDocument.builder()
        .id(id2.toString())
        .bindingName("output")
        .capturedAt(now)
        .destination("orders")
        .headers("{}")
        .payload(payload)
        .compactionKey("order-1")
        .build();

    final AggregationResults<Document> aggResults = mock(AggregationResults.class);
    when(aggResults.getMappedResults()).thenReturn(List.of(aggRow));
    when(this.mongoTemplate.aggregate(any(Aggregation.class), eq("SCS_OUTBOX"), eq(Document.class)))
        .thenReturn(aggResults);
    when(this.mongoConverter.read(OutboxMessageDocument.class, latestRaw)).thenReturn(latestDoc);
    when(this.serializer.deserialize(any(SerializedOutboxMessage.class))).thenReturn(
        OutboxMessage.builder()
            .id(id2)
            .bindingName("output")
            .capturedAt(now)
            .destination("orders")
            .headers(Map.of())
            .payload(payload)
            .build());

    final List<OutboxMessage> result = this.repository.findAllOrderByCapturedAtExcludingDestinations(Set.of("paused"), 10);

    assertThat(result).hasSize(1);
    assertThat(result.get(0).getId()).isEqualTo(id2);
    assertThat(result.get(0).getCompactionKey()).isEqualTo("order-1");
    assertThat(result.get(0).getCompactionToken()).isEqualTo(List.of(id2.toString(), id1.toString()));
  }

  @Test
  void delete_with_compaction_token_removes_all_superseded_ids() {
    final UUID id1 = UUID.randomUUID();
    final UUID id2 = UUID.randomUUID();
    final OutboxMessage winner = OutboxMessage.builder()
        .id(id2)
        .bindingName("output")
        .capturedAt(Instant.now())
        .destination("orders")
        .headers(Map.of())
        .payload("v2")
        .compactionKey("order-1")
        .compactionToken(List.of(id2.toString(), id1.toString()))
        .build();

    this.repository.delete(winner);

    final ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(this.mongoTemplate).remove(queryCaptor.capture(), eq(OutboxMessageDocument.class), eq("SCS_OUTBOX"));
    assertThat(queryCaptor.getValue().getQueryObject().toJson())
        .contains(id1.toString())
        .contains(id2.toString());
  }

  @Test
  void delete_without_compaction_key_deletes_single_document_by_id() {
    final UUID id = UUID.randomUUID();
    final OutboxMessage message = OutboxMessage.builder()
        .id(id)
        .bindingName("output")
        .capturedAt(Instant.now())
        .destination("orders")
        .headers(Map.of())
        .payload("keyless")
        .build();

    this.repository.delete(message);

    final ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
    verify(this.mongoTemplate).remove(queryCaptor.capture(), eq(OutboxMessageDocument.class), eq("SCS_OUTBOX"));
    assertThat(queryCaptor.getValue().getQueryObject().get("id")).isEqualTo(id.toString());
  }
}
