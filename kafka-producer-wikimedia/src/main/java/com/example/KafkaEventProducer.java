package com.example;

import com.launchdarkly.eventsource.EventSource;
import com.launchdarkly.eventsource.StreamException;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaEventProducer {

    private KafkaTemplate<String,String> kafkaTemplate;

    public KafkaEventProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish() throws InterruptedException, StreamException {
        String topic="wikimedia_recentchange";
        BackgroundEventHandler backgroundEventHandler=new WikiMediaEventHandler(kafkaTemplate,topic);
//        EventSource.Builder eventSourceBuilder =
//                new EventSource.Builder(
//                        URI.create("https://stream.wikimedia.org/v2/stream/recentchange")
//                )
//                        .retryDelay(1, TimeUnit.SECONDS)
//                        .readBufferSize(10_000);
//
//         BackgroundEventSource backgroundEventSource=new BackgroundEventSource.Builder(backgroundEventHandler, eventSourceBuilder)
//                .threadBaseName("wikimedia-sse")
//                .maxEventTasksInFlight(1000) // backpressure
//                .build();
//
//         backgroundEventSource.start();

        BackgroundEventSource.Builder builder = new BackgroundEventSource.Builder(backgroundEventHandler, new EventSource.Builder(URI.create("https://stream.wikimedia.org/v2/stream/recentchange")));
        BackgroundEventSource eventSource = builder.build();
        eventSource.start();

        TimeUnit.MINUTES.sleep(10);

//        EventSource eventSource=builder.build();
//        eventSource.start();

//         TimeUnit.MINUTES.sleep(10);
    }
}
