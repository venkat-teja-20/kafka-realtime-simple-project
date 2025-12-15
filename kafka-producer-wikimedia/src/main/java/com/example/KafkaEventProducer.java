package com.example;

import com.launchdarkly.eventsource.EventSource;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaEventProducer {

    @Autowired
    private KafkaTemplate<String,String> kafkaTemplate;

    public void publish() throws InterruptedException {
        String topic="wikimedia_recentchange";
        BackgroundEventHandler backgroundEventHandler=new WikiMediaEventHandler(kafkaTemplate,topic);
        EventSource.Builder eventSourceBuilder=new EventSource.Builder(URI.create("https://stream.wikimedia.org/v2/stream/recentchange"));
        BackgroundEventSource.Builder builder=new BackgroundEventSource.Builder(backgroundEventHandler,eventSourceBuilder);

        BackgroundEventSource backgroundEventSource=builder.build();
        backgroundEventSource.start();

        TimeUnit.MINUTES.sleep(10);
    }
}
