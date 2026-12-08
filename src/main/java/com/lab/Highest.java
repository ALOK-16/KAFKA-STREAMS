package com.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;

import java.util.Properties;

public class Highest {
    public static void main(String[] args) {


        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "highest-amount-paid-app");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());


        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> order = builder.stream("paid-highest");
        KStream<Long, Long> countAndOrder = order.map((key, value) -> KeyValue.pair(Long.parseLong(key), Long.parseLong(value)));

        KTable<Long, TotalCountAndHighest> result = countAndOrder.groupByKey().aggregate(() -> new TotalCountAndHighest(0L, 0L),
                (key, value, highest) -> {
                    highest.setCount(highest.getCount()+1);
                    highest.setHighest(Math.max(highest.getHighest(), value)

                    );

                    return highest;
                }
        );


        result.toStream().to("get-result");

        KafkaStreams streams=new KafkaStreams(builder.build(),config);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}