package com.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;

public class KstreamAndGlobalKTable {
    public static void main(String[] args) {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "user-event-enricher-app");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());


        StreamsBuilder builder = new StreamsBuilder();


        //we get a global table out of Kafka. This table will be replicated on each Kafka Streams application
        // the key of our globalkTable is the user ID
        GlobalKTable<String, String> userGlobalTable = builder.globalTable("user-table");

        //we get stream of user purchases
        KStream<String, String> userPurchases = builder.stream("user-purchases");

        KStream<String, String> userPurchaseEnrichedJoin = userPurchases.join(userGlobalTable,
                (key, value) -> key,
                (userPurchase, userInfo) -> "Purchase" + userPurchase + ",UserInfo[" + userInfo + "]");

        userPurchaseEnrichedJoin.to("user-purchases-enriched-inner-join");


        KStream<String, String> userPurchasesEnrichedleftJoin = userPurchases.leftJoin(userGlobalTable,
                (key, value) -> key,
                (userPurchase, userInfo) ->
                {
                    if (userInfo != null) {
                        return "Purchase" + userPurchase + ",userInfo [" + userInfo + "]";
                    } else {
                        return "Purchase" + userPurchase + ",UserInfo=null";
                    }

                }
        );

        userPurchasesEnrichedleftJoin.to( "user-purchases-enriched-left-join");

        KafkaStreams streams = new KafkaStreams(builder.build(),config);
        streams.cleanUp();
        streams.start();

        System.out.println(streams.toString());

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));


    }
}
