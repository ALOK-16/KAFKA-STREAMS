package com.lab;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;

public class BankTransactionsProducer
{
    public static void main(String[] args) {
        Properties properties=new Properties();

        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,StringSerializer.class.getName()
        );
        /// producer acks
        properties.setProperty(ProducerConfig.ACKS_CONFIG,"all");
        properties.setProperty(ProducerConfig.RETRIES_CONFIG,"3");
        ///leverage idempotent
        properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,"true");//ensure we don't push duplicates

        Producer<String,String> producer=new KafkaProducer<>(properties);

        int i=0;

        while (true)
        {
            System.out.println("Producing batch :" + i);
            try {
                producer.send(newRandomTransaction("John"));
                Thread.sleep(100);
                producer.send(newRandomTransaction("Stephane"));
                Thread.sleep(100);
                producer.send(newRandomTransaction("alice"));
                Thread.sleep(100);

                i +=1;

            }
            catch (InterruptedException e)
            {
                break;
            }

        }
        producer.close();

    }

    //ProducerRecord is like envelope that contains a message
    public static ProducerRecord<String,String> newRandomTransaction(String name)
    {
        ObjectNode transaction= JsonNodeFactory.instance.objectNode();
        Integer amount = ThreadLocalRandom.current().nextInt(0,100);
        Instant now = Instant.now();
        transaction.put("name",name);
        transaction.put("amount",amount);
        transaction.put("time",now.toString());
        return new ProducerRecord<>("bank-transactions",name,transaction.toString());
    }
}
