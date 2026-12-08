package com.lab;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.StreamJoined;

import java.time.Duration;
import java.util.Properties;

public class OrderPaymentOuterJoinApp {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-payment-outer-join-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put("auto.offset.reset", "earliest");

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> orders = builder.stream("orders-v2");
        KStream<String, String> payments = builder.stream("payments-v2");

        KStream<String, String> orderStatus = orders.outerJoin(
                payments,
                (orderValue, paymentValue) -> {
                    if (orderValue != null && paymentValue != null) {
                        return "CONFIRMED -> order=[" + orderValue + "] payment=[" + paymentValue + "]";
                    } else if (orderValue != null) {
                        return "PENDING -> order=[" + orderValue + "] (no payment yet)";
                    } else {
                        return "ORPHAN PAYMENT -> payment=[" + paymentValue + "] (no matching order found)";
                    }
                },
                JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)),
                StreamJoined.with(Serdes.String(), Serdes.String(), Serdes.String())
        );

        orderStatus.to("order-status-outer");

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("Starting OUTER join app... watching 'orders-v2' + 'payments-v2', writing to 'order-status-outer'");
        streams.start();
    }
}