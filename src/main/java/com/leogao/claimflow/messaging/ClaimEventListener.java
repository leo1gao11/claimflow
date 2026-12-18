package com.leogao.claimflow.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.claimflow.processing.ClaimProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ClaimEventListener {

    private final ObjectMapper mapper;
    private final ClaimProcessor processor;

    public ClaimEventListener(ObjectMapper mapper, ClaimProcessor processor) {
        this.mapper = mapper;
        this.processor = processor;
    }

    @KafkaListener(id = "claim-processor", topics = "${claimflow.kafka.topic}",
            concurrency = "${claimflow.kafka.partitions}")
    public void onClaimEvent(ConsumerRecord<String, String> record) {
        processor.process(parse(record.value()).claimId());
    }

    private ClaimEvent parse(String payload) {
        try {
            ClaimEvent event = mapper.readValue(payload, ClaimEvent.class);
            if (event.claimId() == null) {
                throw new InvalidClaimEventException("Event has no claimId");
            }
            return event;
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new InvalidClaimEventException("Malformed claim event", e);
        }
    }
}
