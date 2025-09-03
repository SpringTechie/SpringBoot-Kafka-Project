package com.spring.techie.kafka.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service

public class KafkaProducer {

    @Autowired
    private KafkaTemplate<String,String> kafkaTemplate;

    public String sensMessage(String message) {

        kafkaTemplate.send("springtechie",message);
        return "send Successfully";
    }
}
