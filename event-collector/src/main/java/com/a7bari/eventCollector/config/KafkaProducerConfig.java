package com.a7bari.eventCollector.config;

import com.a7bari.eventCollector.model.RawEvent;
import com.a7bari.eventCollector.model.RawSession;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.SessionStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@EnableKafkaStreams
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.producer.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Value("${app.kafka.topic.events:raw-events}")
    private String EVENT_TOPIC;

    @Value("${app.kafka.topic.session:session-events}")
    private String SESSION_TOPIC;

    @Bean
    public NewTopic rawEventsTopic() {
        return TopicBuilder.name(EVENT_TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic sessionEventsTopic() {
        return TopicBuilder.name(SESSION_TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }

    /**
     * Producer factory producing <String, RawEvent> records.
     */
    @Bean
    public ProducerFactory<String, RawEvent> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, RawEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public KStream<String, RawEvent> sessions(StreamsBuilder builder) {
        KStream<String, RawEvent> raw = builder.stream(EVENT_TOPIC,
                Consumed.with(Serdes.String(), new JsonSerde<>(RawEvent.class)));

        KTable<Windowed<String>, RawSession> aggregated =  raw
                .groupBy((key, evt) -> evt.getVisitorId(), Grouped.with(Serdes.String(), new JsonSerde<>(RawEvent.class)))
                .windowedBy(SessionWindows.ofInactivityGapAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(60)))
                .<RawSession>aggregate(
                        RawSession::new,
                        (String s, RawEvent rawEvent, RawSession sessions) -> {
                            if (sessions.getEvents() == null) sessions.setEvents(new ArrayList<>());
                            if (rawEvent.getEventId() != null) sessions.getEvents().add(rawEvent.getEventId().toString());
                            return sessions;
                        },
                        (String s, RawSession left, RawSession right) -> {
                            if (left.getEvents() == null) left.setEvents(new ArrayList<>());
                            if (right.getEvents() != null) left.getEvents().addAll(right.getEvents());
                            return left;
                        },
                        Materialized.<String, RawSession, SessionStore<Bytes, byte[]>>as("session-event-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new JsonSerde<>(RawSession.class))
                );

                aggregated
                        .toStream()
                        .filter((winKey, s) -> s != null)
                        .map((winKey, s) -> {
                        String sessionId = winKey.key() + "-" + winKey.window().start();
                        String visitorId = winKey.key();
                        long startTs = winKey.window().start();

                        s.setSessionId(sessionId);
                        s.setVisitorId(visitorId);
                        s.setStartTs(startTs);
                        s.setDisplayTime(Instant.ofEpochMilli(startTs)
                                .atZone(ZoneId.systemDefault()) // or use ZoneId.of("UTC")
                                .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));

                        return KeyValue.pair(sessionId, s);
                    })
                    .peek(new ForeachAction<String, RawSession>() {
                        @Override
                        public void apply(String key, RawSession s) {
                            System.out.println(" ### session : " + s.getSessionId() + " | started " + s.getDisplayTime());
                        }
                    })
                    .to(SESSION_TOPIC, Produced.with(Serdes.String(), new JsonSerde<>(RawSession.class)));

        return raw;
    }
}
