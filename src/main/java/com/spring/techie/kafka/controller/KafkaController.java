package com.spring.techie.kafka.controller;

import com.spring.techie.kafka.model.User;
import com.spring.techie.kafka.producer.KafkaBulkProducing;
import com.spring.techie.kafka.producer.KafkaProducer;
import com.spring.techie.kafka.producer.UserProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/kafka")
public class KafkaController {

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private UserProducer userProducer;
    @Autowired
    private KafkaBulkProducing kafkaBulkProducing;

    @PostMapping("/send")
    public String createMessage(@RequestBody String msg) {
       return kafkaProducer.sensMessage(msg);
    }

    @PostMapping("/send/user")
    public String createMessage(@RequestBody User user) {
        return userProducer.sendMessage(user);
    }
    @PostMapping("/send/bulk")
    public String createMessages(@RequestBody String data ) {
        return kafkaBulkProducing.sendMessage(data);
    }

    @PostMapping("/send/msg/bulk")
    public String createMessagess(@RequestBody String data ) {
         kafkaBulkProducing.sendMessagee(data);
         return "done";
    }

}
