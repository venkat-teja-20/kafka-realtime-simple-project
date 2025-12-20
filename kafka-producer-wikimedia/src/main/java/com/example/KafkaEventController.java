package com.example;

import com.launchdarkly.eventsource.StreamException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping(value = "/api/v1/event/kafka")
public class KafkaEventController {

    @Autowired
    KafkaEventProducer kafkaEventProducer;

    @GetMapping("/publish")
    public ResponseEntity<Map> publishWikimediaEvents() throws InterruptedException, StreamException {
        kafkaEventProducer.publish();
        return ResponseEntity.ok().body(Map.of("status","SUCCESS"));
    }
}
