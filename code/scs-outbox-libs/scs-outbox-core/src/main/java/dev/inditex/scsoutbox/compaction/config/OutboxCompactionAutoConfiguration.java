package dev.inditex.scsoutbox.compaction.config;

import dev.inditex.scsoutbox.compaction.CompactionFilter;
import dev.inditex.scsoutbox.compaction.CompactionKeyExtractor;
import dev.inditex.scsoutbox.compaction.CompactionKeyResolver;
import dev.inditex.scsoutbox.compaction.CompactionProperties;
import dev.inditex.scsoutbox.compaction.KafkaKeyCompactionKeyExtractor;
import dev.inditex.scsoutbox.compaction.PropertyBasedCompactionFilter;
import dev.inditex.scsoutbox.config.OutboxAutoConfiguration;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Opt-in auto-configuration for outbox message compaction.
 *
 * <p>None of the beans declared here are created unless {@code scs-outbox.publishing.compaction.enabled=true} is configured.
 */
@Slf4j
@AutoConfiguration(before = OutboxAutoConfiguration.class)
@ConditionalOnProperty(value = "scs-outbox.publishing.compaction.enabled", havingValue = "true", matchIfMissing = false)
@EnableConfigurationProperties(CompactionProperties.class)
public class OutboxCompactionAutoConfiguration {

  @Bean
  @ConditionalOnMissingBean
  public CompactionFilter compactionFilter(final CompactionProperties compactionProperties) {
    if (compactionProperties.getInclusions().isEmpty() && compactionProperties.getExclusions().isEmpty()) {
      log.warn("Outbox compaction is enabled for ALL destinations (no inclusions/exclusions configured). "
          + "Ensure all compacted topics only carry compatible state-replacement events to avoid data loss.");
    }
    return new PropertyBasedCompactionFilter(compactionProperties);
  }

  @Bean
  @ConditionalOnMissingBean
  public CompactionKeyExtractor compactionKeyExtractor() {
    return new KafkaKeyCompactionKeyExtractor();
  }

  @Bean
  @ConditionalOnMissingBean
  public CompactionKeyResolver compactionKeyResolver(
      final CompactionFilter compactionFilter,
      final CompactionKeyExtractor compactionKeyExtractor) {
    log.info("Outbox compaction enabled with filter [{}] and key extractor [{}]",
        compactionFilter.getClass().getSimpleName(),
        compactionKeyExtractor.getClass().getSimpleName());
    return new CompactionKeyResolver(compactionFilter, compactionKeyExtractor);
  }
}
