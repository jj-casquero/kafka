package com.cybersecurity.detector;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

public class LoginProducer implements Runnable {
    private final String topic;
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final Random random;

    public LoginProducer(String topic) {
        this.topic = topic;
        this.objectMapper = new ObjectMapper();
        this.random = new Random();       
        Properties props = new Properties();              
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");             
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());        
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());    
        props.put(ProducerConfig.ACKS_CONFIG, "all");        
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void run() {
        System.out.println("[PRODUCER] Engine started. Generating authentication traffic...");
        String[] users = {"admin", "root", "ceo", "devops"};
        String[] legitimateIps = {"192.168.1.100", "10.0.0.50"};
        String attackerIp = "203.0.113.42"; 
        try {
            while (!Thread.currentThread().isInterrupted()) {
                if (random.nextInt(10) < 2) { 
                    System.out.println("[PRODUCER] INITIATING BRUTE FORCE ATTACK FROM: " + attackerIp);
                    
                    for (int i = 0; i < 12; i++) {
                        LoginEvent attackEvent = new LoginEvent(attackerIp, users[random.nextInt(users.length)], false, System.currentTimeMillis());
                        sendEvent(attackEvent);
                        Thread.sleep(100); 
                    }
                } else {
                    String ip = legitimateIps[random.nextInt(legitimateIps.length)];
                    boolean isSuccess = random.nextBoolean(); 
                    
                    LoginEvent normalEvent = new LoginEvent(ip, users[random.nextInt(users.length)], isSuccess, System.currentTimeMillis());
                    sendEvent(normalEvent);
                    Thread.sleep(1000 + random.nextInt(2000)); 
                }
            }
        } catch (InterruptedException e) {
            System.out.println("[PRODUCER] Thread interrupted. Stopping...");
        } finally {
            producer.close();
        }
    }

    private void sendEvent(LoginEvent event) {
        try {
            String jsonValue = objectMapper.writeValueAsString(event);             
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, event.getIpAddress(), jsonValue);        
            producer.send(record);
        } catch (Exception e) {
            System.err.println("[PRODUCER] Error serializing or sending event: " + e.getMessage());
        }
    }
}