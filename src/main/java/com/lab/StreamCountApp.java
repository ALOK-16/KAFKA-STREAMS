package com.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;


import java.util.Arrays;
import java.util.Properties;

public class StreamCountApp
{
    public static void main(String[] args) {
        Properties config =new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG,"words-count-application");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.String().getClass());

        StreamsBuilder builder=new StreamsBuilder();
        // 1 - stream from Kafka
       KStream<String,String> wordCountInput= builder.stream("word-count-input");
        // 2 - map values to lowercase
        KTable<String,Long> wordCounts=wordCountInput.mapValues(value->value.toLowerCase())
        // can be alternatively written as:
        // mapValues (String: :toLowerCase)
        .flatMapValues(value-> Arrays.asList(value.split(" ")))
        // 4 - select key to apply a key (we discard the old key)
        .selectKey((key,value)->value)
        // 5 - group by key before aggregation
        .groupByKey()
        // 6 - count occurences
        .count();
        // 7 - to in order to write the results back it kafka
        wordCounts.toStream().to("word-count-output");

        KafkaStreams streams=new KafkaStreams(builder.build(),config);
        streams.start();
        //printed the topology
        System.out.println(streams.toString());

        //shutdown hook to correctly close the stream application
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
