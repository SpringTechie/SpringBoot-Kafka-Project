package com.spring.techie.kafka.consumer;

import com.spring.techie.kafka.model.User;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class UserConsumer {

    @KafkaListener(topics = "springtechie_user",groupId = "myGroup")
    public void readUser(User user){
        System.out.println(user);;
    }
}
