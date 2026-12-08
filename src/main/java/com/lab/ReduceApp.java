package com.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;

import java.util.Properties;

public class ReduceApp
{
    public static void main(String[] args)
    {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "reduce-app");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());


        StreamsBuilder builder = new StreamsBuilder();

        KStream<String,String> orderAmounts = builder.stream("order-amounts");


        KStream<String,Long >order=orderAmounts.mapValues((String value)->Long.parseLong(value));


       KTable<String,Long> runningTotal= order.groupByKey().reduce((aggregatedValue, newValue)->aggregatedValue+newValue);

       runningTotal.toStream().to("customer-totals");

        KafkaStreams streams=new KafkaStreams(builder.build(),config);

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));


        streams.start();


    }
}
