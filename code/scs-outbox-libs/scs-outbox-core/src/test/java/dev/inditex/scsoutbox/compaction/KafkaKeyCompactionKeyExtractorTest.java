package dev.inditex.scsoutbox.compaction;

import static dev.inditex.scsoutbox.OutboxMessageMother.anOutboxMessageBuilder;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import dev.inditex.scsoutbox.OutboxMessage;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;

class KafkaKeyCompactionKeyExtractorTest {

  private final KafkaKeyCompactionKeyExtractor extractor = new KafkaKeyCompactionKeyExtractor();

  @Test
  void returns_empty_when_kafka_key_header_is_absent() {
    final OutboxMessage message = anOutboxMessageBuilder().headers(Map.of()).build();

    assertThat(this.extractor.extractKey(message)).isEmpty();
  }

  @Test
  void returns_empty_when_kafka_key_header_is_null() {
    final Map<String, Object> headers = new HashMap<>();
    headers.put(KafkaHeaders.KEY, null);
    final OutboxMessage message = anOutboxMessageBuilder().headers(headers).build();

    assertThat(this.extractor.extractKey(message)).isEmpty();
  }

  @Test
  void returns_string_key_as_is() {
    final OutboxMessage message = anOutboxMessageBuilder()
        .headers(Map.of(KafkaHeaders.KEY, "order-123"))
        .build();

    assertThat(this.extractor.extractKey(message)).contains("order-123");
  }

  @Test
  void returns_empty_string_as_valid_key() {
    final OutboxMessage message = anOutboxMessageBuilder()
        .headers(Map.of(KafkaHeaders.KEY, ""))
        .build();

    assertThat(this.extractor.extractKey(message)).contains("");
  }

  @Test
  void encodes_byte_array_key_with_base64() {
    final byte[] rawKey = "binary-key".getBytes(StandardCharsets.UTF_8);
    final OutboxMessage message = anOutboxMessageBuilder()
        .headers(Map.of(KafkaHeaders.KEY, rawKey))
        .build();

    assertThat(this.extractor.extractKey(message))
        .contains(Base64.getEncoder().encodeToString(rawKey));
  }

  @Test
  void converts_non_string_key_using_value_of() {
    final OutboxMessage message = anOutboxMessageBuilder()
        .headers(Map.of(KafkaHeaders.KEY, 42L))
        .build();

    assertThat(this.extractor.extractKey(message)).contains("42");
  }
}
