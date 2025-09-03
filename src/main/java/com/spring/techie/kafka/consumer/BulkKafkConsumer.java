package com.spring.techie.kafka.consumer;

import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.util.List;

/// This class demonstrates how to consume from only one partition
@Service
public class BulkKafkConsumer {
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(topics = "bulk_topic", groupId = "myGroup", topicPartitions = {
            @TopicPartition(topic = "bulk_topic", partitions = {"4"})
    })
    public void readMessages(String message, @Header(KafkaHeaders.RECEIVED_PARTITION) String partition,
                             @Header(KafkaHeaders.OFFSET) String offSet
    ) {
        System.out.println("mesage from partition" + message);
    }

    // to get more meta data about each batch or record add some paramters as arguments to method.

    @KafkaListener(topics = "bulkmsgTopic", groupId = "myGroup", batch = "true")
    public void readMessagess(List<String> msgs) {
        System.out.println("size of each batch == " + msgs.size());
        System.out.println("message from batch of recods" + msgs);

    }



    @KafkaListener(topics = "bulkmsgTopic", groupId = "myGroup", batch = "true")
    public void readMessagess(
            List<String> msgs,
            @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
            @Header(KafkaHeaders.OFFSET) List<Long> offsets,
            Acknowledgment ack,
            Consumer<?, ?> consumer,           // Raw Kafka consumer instance
            MessageHeaders messageHeaders      // Access all headers
    ) {
        try {
            System.out.println("partitions== " + partitions);
            System.out.println("offsets" + offsets);
            System.out.println("size of each batch == " + msgs.size());
            System.out.println("message from batch of recods" + msgs);
            // here we are commiting the msg
            ack.acknowledge(); // // manually commit offset
        }
        catch (Exception e) {
             // No ack means offsets won't move forward; message will be retried
            System.out.println("Error processing: " + e.getMessage());
        }


    }
}
