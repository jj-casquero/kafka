package com.cybersecurity.detector;


public class App {
    public static void main(String[] args) {
        String topicName = "auth-logs-stream";
        System.out.println("Starting Kafka Cybersecurity Platform...");
        LoginProducer producer = new LoginProducer(topicName);
        BruteForceConsumer consumer = new BruteForceConsumer(topicName);
        Thread producerThread = new Thread(producer);
        Thread consumerThread = new Thread(consumer);
        consumerThread.start();
        producerThread.start();
     
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nStopping services safely...");
            producerThread.interrupt();
            consumerThread.interrupt();
        }));
    }
}
