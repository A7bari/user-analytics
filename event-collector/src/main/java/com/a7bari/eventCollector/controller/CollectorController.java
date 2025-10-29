package com.a7bari.eventCollector.controller;

import com.a7bari.eventCollector.model.RawEvent;
import com.a7bari.eventCollector.model.RawEventDto;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.sql.Time;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@RestController
@RequestMapping("/collect")
@RequiredArgsConstructor
@CrossOrigin(
        origins = {"http://localhost:5500", "http://127.0.0.1:5500"},
        allowedHeaders = {"Content-Type", "X-API-Key"},
        methods = {RequestMethod.POST, RequestMethod.OPTIONS},
        allowCredentials = "true",
        maxAge = 3600
)
public class CollectorController {

    private final KafkaTemplate<String, RawEvent> kafkaTemplate;
    private static final String TOPIC = "raw-events";

    @PostMapping(consumes = "application/json")
    public Mono<ResponseEntity<Object>> collect(@Valid @RequestBody Mono<RawEvent> body,
                                                ServerHttpRequest request,
                                                @RequestHeader(name = "X-API-Key", required = false) String apiKey) {


        return body
                .map(dto -> EnricheRawEvent(dto, request))
                .flatMap(event ->
                        Mono.fromFuture(kafkaTemplate.send(TOPIC, String.valueOf(event.getEventId()), event))
                                .doOnSuccess(result -> log.debug(
                                        "Sent event {} to topic={} partition={} offset={}",
                                        event.getEventId(),
                                        result.getRecordMetadata().topic(),
                                        result.getRecordMetadata().partition(),
                                        result.getRecordMetadata().offset()
                                ))
                                .thenReturn(event)
                )
                .thenReturn(ResponseEntity.accepted().build())
                .onErrorResume(ex -> {
                    log.error("Failed to send event to Kafka", ex);
                    // 502: upstream (broker) issue from API perspective
                    return Mono.just(ResponseEntity.status(HttpStatus.BAD_GATEWAY).build());
                });

    }

    private RawEvent EnricheRawEvent( RawEvent event,  ServerHttpRequest req) {
        event.setEventId(UUID.randomUUID().toString());
        event.setCollectorIp(Objects.requireNonNull(req.getRemoteAddress()).getHostString());
        event.setUserAgent(req.getHeaders().getFirst("User-Agent"));

        return event;
    }
}