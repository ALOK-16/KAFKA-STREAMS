package com.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;

import java.util.Properties;

public class AggregateApp
{
    public static void main(String[] args)
    {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "aggregate-app");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> order = builder.stream("order-amounts-agg");

        KStream<String, Long> orderAmount = order.mapValues((String value) -> Long.parseLong(value));

        KTable<String, OrderSummary> summaries = orderAmount.groupByKey().<OrderSummary>aggregate(
                () -> new OrderSummary(0L, 0L),
                new org.apache.kafka.streams.kstream.Aggregator<String, Long, OrderSummary>() {
                    @Override
                    public OrderSummary apply(String key, Long newAmount, OrderSummary currentSummary) {
                        return new OrderSummary(
                                currentSummary.getCount() + 1,
                                currentSummary.getTotal() + newAmount
                        );
                    }
                }
        );

        summaries.toStream()
                .mapValues((OrderSummary summary) -> "count=" + summary.getCount() + ",total=" + summary.getTotal())
                .to("customer-summaries");

        KafkaStreams streams = new KafkaStreams(builder.build(), config);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}