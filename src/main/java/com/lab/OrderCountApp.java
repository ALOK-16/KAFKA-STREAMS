//package com.lab;
//
//import org.apache.kafka.common.serialization.Serdes;
//import org.apache.kafka.streams.KafkaStreams;
//import org.apache.kafka.streams.StreamsBuilder;
//import org.apache.kafka.streams.StreamsConfig;
//import org.apache.kafka.streams.kstream.*;
//
//import java.time.Duration;
//import java.util.Properties;
//
//public class OrderCountApp {}
//
//    public static void main(String[] args)
//    {
//        Properties props = new Properties();
//        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-count-app");
//        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
//        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
//        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
//
//        StreamsBuilder builder = new StreamsBuilder();
//
//        KStream<String, String> orders = builder.stream("orders");
//
//        //count the order per customer forever
////        KTable<String, Long> countsPerCustomer = orders.groupByKey().count();
//
////        count the order per customer per minute and start fresh every new minute
//        KTable<Windowed<String>, Long> countsPerCustomer = orders.groupByKey().windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1))).count();
//
//        countsPerCustomer.toStream()
//                .to("order-counts", Produced.with(WindowedSerdes.timeWindowedSerdeFrom(String.class,Duration.ofMinutes(1).toMillis()), Serdes.Long()));
//
//        KafkaStreams streams = new KafkaStreams(builder.build(), props);
//
//        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
//
//        System.out.println("Starting OrderCountApp... watching 'orders', writing to 'order-counts'");
//        streams.start();
//    }
//   }
//



package com.lab;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;

import java.time.Duration;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;

public class OrderCountApp {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-count-windowed-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> orders = builder.stream("orders");

        KTable<Windowed<String>, Long> countsPerCustomer = orders
                .groupByKey()
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
                .count();

        countsPerCustomer.toStream()
                .map((windowedKey, count) -> {
                    String customerId = windowedKey.key();
                    ZonedDateTime start = windowedKey.window().startTime().atZone(ZoneId.of("Asia/Kolkata"));
                    ZonedDateTime end = windowedKey.window().endTime().atZone(ZoneId.of("Asia/Kolkata"));
                    DateTimeFormatter fmt = DateTimeFormatter.ofPattern("HH:mm:ss");
                    String readableKey = customerId + " [" + start.format(fmt) + " - " + end.format(fmt) + " IST]";
                    return org.apache.kafka.streams.KeyValue.pair(readableKey, count);
                })
                .to("order-counts", Produced.with(Serdes.String(), Serdes.Long()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("Starting OrderCountApp... watching 'orders', writing to 'order-counts'");
        streams.start();
    }
}