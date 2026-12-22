package dev.inditex.scsoutbox;

import static dev.inditex.scsoutbox.OutboxMessageRepository.UNLIMITED;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;

import dev.inditex.scsoutbox.compaction.CompactionKeyResolver;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

class MessageCaptureTxServiceTest {

  private MessageCaptureTxService messageCaptureTxService;

  private InMemoryOutboxMessageRepository repository;

  private OutboxServiceProperties outboxServiceProperties;

  private final String destination = "topicName";

  private final String bindingName = "bindingName";

  @BeforeEach
  void setUp() {
    this.repository = new InMemoryOutboxMessageRepository();
    this.outboxServiceProperties = mock(OutboxServiceProperties.class);
    when(this.outboxServiceProperties.getDestination(this.bindingName)).thenReturn(this.destination);
    this.messageCaptureTxService = new MessageCaptureTxService(
        this.repository, this.outboxServiceProperties);
  }

  @Test
  void when_message_is_captured_then_message_is_saved_in_repository() {
    final Message<Object> capturedMessage = MessageBuilder.withPayload(new Object()).build();

    this.messageCaptureTxService.capture(this.bindingName, capturedMessage);

    final OutboxMessage outboxMessage = this.repository.findAllOrderByCapturedAt(UNLIMITED).stream().findFirst().get();
    assertThat(outboxMessage.getPayload()).isEqualTo(capturedMessage.getPayload());
    assertThat(outboxMessage.getHeaders()).isEqualTo(capturedMessage.getHeaders());
    assertThat(outboxMessage.getDestination()).isEqualTo(this.destination);
    assertThat(outboxMessage.getBindingName()).isEqualTo(this.bindingName);
  }

  @Test
  void when_native_encoding_is_enabled_then_original_payload_is_saved() {
    when(this.outboxServiceProperties.useNativeEncoding(this.bindingName)).thenReturn(true);
    final Message<Object> message = MessageBuilder.withPayload(new Object()).build();

    this.messageCaptureTxService.capture(this.bindingName, message);

    final OutboxMessage outboxMessage = this.repository.findAllOrderByCapturedAt(UNLIMITED).stream().findFirst().get();
    assertThat(outboxMessage.getPayload()).isEqualTo(message.getPayload());
    assertThat(outboxMessage.getHeaders()).isEqualTo(message.getHeaders());
    assertThat(outboxMessage.getDestination()).isEqualTo(this.destination);
    assertThat(outboxMessage.getBindingName()).isEqualTo(this.bindingName);
  }

  @Test
  void when_scs_encoding_is_enabled_then_original_payload_is_saved() {
    final Message<Object> message = MessageBuilder.withPayload(new Object()).build();

    this.messageCaptureTxService.capture(this.bindingName, message);

    final OutboxMessage outboxMessage = this.repository.findAllOrderByCapturedAt(UNLIMITED).stream().findFirst().get();
    assertThat(outboxMessage.getPayload()).isEqualTo(message.getPayload());
    assertThat(outboxMessage.getHeaders()).isEqualTo(message.getHeaders());
    assertThat(outboxMessage.getDestination()).isEqualTo(this.destination);
    assertThat(outboxMessage.getBindingName()).isEqualTo(this.bindingName);
    assertThat(outboxMessage.getCompactionKey()).isNull();
  }

  @Test
  void when_compaction_key_resolver_is_present_and_resolves_key_then_compaction_key_is_saved() {
    final CompactionKeyResolver resolver = new CompactionKeyResolver(
        msg -> true,
        msg -> Optional.ofNullable((String) msg.getHeaders().get(KafkaHeaders.KEY)));
    final MessageCaptureTxService compactingCaptureService = new MessageCaptureTxService(
        this.repository, this.outboxServiceProperties, resolver);
    final Message<String> message = MessageBuilder.withPayload("payload")
        .setHeader(KafkaHeaders.KEY, "entity-42")
        .build();

    compactingCaptureService.capture(this.bindingName, message);

    final OutboxMessage outboxMessage = this.repository.findAllOrderByCapturedAt(UNLIMITED).stream().findFirst().get();
    assertThat(outboxMessage.getCompactionKey()).isEqualTo("entity-42");
  }

  @Test
  void when_compaction_key_resolver_returns_null_then_compaction_key_is_null() {
    final CompactionKeyResolver resolver = new CompactionKeyResolver(msg -> false, msg -> Optional.of("ignored"));
    final MessageCaptureTxService compactingCaptureService = new MessageCaptureTxService(
        this.repository, this.outboxServiceProperties, resolver);
    final Message<String> message = MessageBuilder.withPayload("payload").build();

    compactingCaptureService.capture(this.bindingName, message);

    final OutboxMessage outboxMessage = this.repository.findAllOrderByCapturedAt(UNLIMITED).stream().findFirst().get();
    assertThat(outboxMessage.getCompactionKey()).isNull();
  }
}
