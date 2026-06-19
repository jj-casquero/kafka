package com.cybersecurity.detector;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;


public class BruteForceConsumer implements Runnable {
    private final String topic;
    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper objectMapper;    
    private final Map<String, Integer> failureMap;
    private static final int BLOCK_THRESHOLD = 10; 

    public BruteForceConsumer(String topic) {
        this.topic = topic;
        this.objectMapper = new ObjectMapper();
        this.failureMap = new HashMap<>();      
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");         
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "security-analysis-group");        
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());             
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        this.consumer = new KafkaConsumer<>(props);
    }

    @Override
    public void run() {
        consumer.subscribe(Collections.singletonList(topic));
        System.out.println("[CONSUMER] Online threat analyzer. Listening for events...");

        try {
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                
                for (ConsumerRecord<String, String> record : records) {
                    LoginEvent event = objectMapper.readValue(record.value(), LoginEvent.class);
                    String ip = event.getIpAddress();
                    if (event.isSuccess()) {                                               
                        failureMap.put(ip, 0);
                        System.out.println("[CONSUMER] Login OK from: " + ip + " - Counter reset.");
                    } else {
                        int currentFailures = failureMap.getOrDefault(ip, 0) + 1;
                        failureMap.put(ip, currentFailures);                        
                        System.out.println("[CONSUMER] Failure detected from IP: " + ip + " | Consecutive total: " + currentFailures);
                        if (currentFailures >= BLOCK_THRESHOLD) {
                            System.out.println("\n=======================================================");
                            System.out.println(" [CRITICAL ALERT] BRUTE FORCE ATTACK DETECTED! 🚨");
                            System.out.println(" SIMULATING FIREWALL BLOCK FOR IP: " + ip);
                            System.out.println("=======================================================\n");                          
                            failureMap.put(ip, 0);
                        }
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("[CONSUMER] Network or parsing error: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
}
