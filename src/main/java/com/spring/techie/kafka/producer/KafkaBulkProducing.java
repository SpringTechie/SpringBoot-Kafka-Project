package com.spring.techie.kafka.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/// This class demonstrates how to send the data particular to one partition.
@Service
public class KafkaBulkProducing {


    @Autowired
    private KafkaTemplate<String,String> kafkaTemplate;


    public String sendMessage(String msg) {
        for (int i = 0; i < 10000; i++) {
            kafkaTemplate.send("bulk_topic",4,null,msg +" == " + i);
        }
        return "done";
    }

    public void sendMessagee(String msg) {

        for (int i = 0; i < 1000; i++) {
            kafkaTemplate.send("bulkmsgTopic",String.format("message to kafka - %s",i));
        }

    }
}
