package com.amith.webhooks.worker.metrics;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.config.MeterFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

/**
 * Prevents unbounded Prometheus label cardinality on outbound {@code WebClient} timers.
 *
 * <p>Collapses subscriber-supplied {@code uri} and {@code client.name} tags to
 * {@code "subscriber"} across both {@code http.client.requests} and
 * {@code http.client.requests.active}, while preserving bounded tags ({@code status},
 * {@code outcome}, {@code method}, {@code exception}, {@code error}).
 */
@Configuration
public class OutboundMetricsConfig {

    private static final String OUTBOUND_TIMER_PREFIX = "http.client.requests";
    private static final String COLLAPSED = "subscriber";
    private static final List<String> UNBOUNDED_TAGS = List.of("uri", "client.name");

    private static String normalise(String tagKey) {
        return tagKey.replace('.', '_');
    }

    @Bean
    MeterFilter outboundDeliveryCardinalityFilter() {
        return new MeterFilter() {
            @Override
            public Meter.Id map(Meter.Id id) {
                if (!id.getName().startsWith(OUTBOUND_TIMER_PREFIX)) {
                    return id;
                }
                List<Tag> rewritten = new ArrayList<>();
                for (Tag tag : id.getTags()) {
                    boolean unbounded = UNBOUNDED_TAGS.stream()
                            .map(OutboundMetricsConfig::normalise)
                            .anyMatch(normalise(tag.getKey())::equals);
                    rewritten.add(unbounded ? Tag.of(tag.getKey(), COLLAPSED) : tag);
                }
                return id.replaceTags(Tags.of(rewritten));
            }
        };
    }
}
