package com.spring.techie.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopic {

    @Bean
    public NewTopic topic() {
        return TopicBuilder.name("springtechie")
                .build();

    }

    @Bean
    public NewTopic jsonTopic() {
        return TopicBuilder.name("springtechie_user")
                .build();

    }

    @Bean
    public NewTopic bulkTopic() {
        return TopicBuilder.name("bulk_topic")
                .partitions(5)
                .build();

    }

    @Bean
    public NewTopic bulkmsgTopic() {
        return TopicBuilder.name("bulkmsgTopic")
                .build();

    }




}
