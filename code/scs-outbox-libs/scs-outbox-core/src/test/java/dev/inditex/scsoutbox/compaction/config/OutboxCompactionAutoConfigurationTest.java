package dev.inditex.scsoutbox.compaction.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.util.Optional;

import dev.inditex.scsoutbox.MessageCaptureTxService;
import dev.inditex.scsoutbox.OutboxMessageRepository;
import dev.inditex.scsoutbox.compaction.CompactionFilter;
import dev.inditex.scsoutbox.compaction.CompactionKeyExtractor;
import dev.inditex.scsoutbox.compaction.CompactionKeyResolver;
import dev.inditex.scsoutbox.compaction.CompactionProperties;
import dev.inditex.scsoutbox.compaction.KafkaKeyCompactionKeyExtractor;
import dev.inditex.scsoutbox.compaction.PropertyBasedCompactionFilter;
import dev.inditex.scsoutbox.config.OutboxAutoConfiguration;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.autoconfigure.RefreshAutoConfiguration;
import org.springframework.cloud.stream.config.BindingServiceProperties;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.converter.CompositeMessageConverter;

class OutboxCompactionAutoConfigurationTest {

  private final ApplicationContextRunner baseContextRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(
          OutboxCompactionAutoConfiguration.class,
          OutboxAutoConfiguration.class,
          RefreshAutoConfiguration.class))
      .withBean("outboxMessageRepository", OutboxMessageRepository.class, () -> mock(OutboxMessageRepository.class))
      .withBean("publishingOutboxMessageRepository", OutboxMessageRepository.class, () -> mock(OutboxMessageRepository.class))
      .withBean(BindingServiceProperties.class, () -> mock(BindingServiceProperties.class))
      .withBean(CompositeMessageConverter.class, () -> mock(CompositeMessageConverter.class))
      .withBean(StreamBridge.class, () -> mock(StreamBridge.class));

  @Nested
  class Disabled {

    @Test
    void creates_no_compaction_beans_when_property_is_missing() {
      OutboxCompactionAutoConfigurationTest.this.baseContextRunner
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(CompactionProperties.class);
            assertThat(context).doesNotHaveBean(CompactionFilter.class);
            assertThat(context).doesNotHaveBean(CompactionKeyExtractor.class);
            assertThat(context).doesNotHaveBean(CompactionKeyResolver.class);
            assertThat(context.getBean(MessageCaptureTxService.class))
                .extracting("compactionKeyResolver")
                .isNull();
          });
    }

    @Test
    void creates_no_compaction_beans_when_property_is_false() {
      OutboxCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=false")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(CompactionProperties.class);
            assertThat(context).doesNotHaveBean(CompactionFilter.class);
            assertThat(context).doesNotHaveBean(CompactionKeyExtractor.class);
            assertThat(context).doesNotHaveBean(CompactionKeyResolver.class);
          });
    }
  }

  @Nested
  class Enabled {

    @Test
    void creates_default_compaction_beans_and_injects_resolver_into_capture_service() {
      OutboxCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues(
              "scs-outbox.publishing.compaction.enabled=true",
              "scs-outbox.publishing.compaction.inclusions=orders")
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(CompactionProperties.class).isEnabled()).isTrue();
            assertThat(context).hasSingleBean(CompactionFilter.class);
            assertThat(context.getBean(CompactionFilter.class)).isInstanceOf(PropertyBasedCompactionFilter.class);
            assertThat(context).hasSingleBean(CompactionKeyExtractor.class);
            assertThat(context.getBean(CompactionKeyExtractor.class)).isInstanceOf(KafkaKeyCompactionKeyExtractor.class);
            assertThat(context).hasSingleBean(CompactionKeyResolver.class);
            assertThat(context.getBean(MessageCaptureTxService.class))
                .extracting("compactionKeyResolver")
                .isSameAs(context.getBean(CompactionKeyResolver.class));
          });
    }

    @Test
    void backs_off_default_filter_when_custom_compaction_filter_provided() {
      final CompactionFilter customFilter = message -> true;

      OutboxCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .withBean(CompactionFilter.class, () -> customFilter)
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(CompactionFilter.class);
            assertThat(context.getBean(CompactionFilter.class)).isSameAs(customFilter);
            assertThat(context.getBean(CompactionKeyResolver.class))
                .extracting("compactionFilter")
                .isSameAs(customFilter);
          });
    }

    @Test
    void backs_off_default_extractor_when_custom_compaction_key_extractor_provided() {
      final CompactionKeyExtractor customExtractor = message -> Optional.of("custom-key");

      OutboxCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .withBean(CompactionKeyExtractor.class, () -> customExtractor)
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(CompactionKeyExtractor.class);
            assertThat(context.getBean(CompactionKeyExtractor.class)).isSameAs(customExtractor);
            assertThat(context.getBean(CompactionKeyResolver.class))
                .extracting("compactionKeyExtractor")
                .isSameAs(customExtractor);
          });
    }

    @Test
    void backs_off_default_resolver_when_custom_compaction_key_resolver_provided() {
      final CompactionKeyResolver customResolver = new CompactionKeyResolver(m -> true, m -> Optional.of("k"));

      OutboxCompactionAutoConfigurationTest.this.baseContextRunner
          .withPropertyValues("scs-outbox.publishing.compaction.enabled=true")
          .withBean(CompactionKeyResolver.class, () -> customResolver)
          .run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(CompactionKeyResolver.class);
            assertThat(context.getBean(CompactionKeyResolver.class)).isSameAs(customResolver);
            assertThat(context.getBean(MessageCaptureTxService.class))
                .extracting("compactionKeyResolver")
                .isSameAs(customResolver);
          });
    }
  }
}
