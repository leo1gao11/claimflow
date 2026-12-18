package com.leogao.claimflow.deadletter;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DeadLetterListener {

    private final DeadLetterService service;

    public DeadLetterListener(DeadLetterService service) {
        this.service = service;
    }

    @KafkaListener(id = "dead-letter-recorder", groupId = "claimflow-dlt", topics = "${claimflow.kafka.dlt-topic}")
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        service.record(record);
    }
}
