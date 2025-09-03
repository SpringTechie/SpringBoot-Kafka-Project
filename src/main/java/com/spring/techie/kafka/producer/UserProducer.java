package com.spring.techie.kafka.producer;

import com.spring.techie.kafka.model.User;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

@Service
public class UserProducer {

    @Autowired
    private KafkaTemplate<String, User> kafkaTemplate;

    public String sendMessage(User user) {
        Message<User> msg = MessageBuilder.withPayload(user)
                .setHeader(KafkaHeaders.TOPIC,"springtechie_user")
                .build();
        kafkaTemplate.send(msg);
        return "send Successfully";
    }
}
