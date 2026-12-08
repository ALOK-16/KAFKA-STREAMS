package com.lab;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

import java.util.Properties;

public class FavouriteColour
{
    public static void main(String[] args)
    {
        Properties config =new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG,"Favourite-Colour-Count-V1");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"localhost:9092");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.String().getClass());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        config.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG,0);


        StreamsBuilder builder=new StreamsBuilder();

        KStream<String,String> colors= builder.stream("colour-producer-v1");


        KTable<String, String> colourCount = colors.filter((user, color) -> color.equals("red") || color.equals("blue") || color.equals("green")).toTable();

        KTable<String,Long> currentColourCount=colourCount.groupBy((user,color)-> KeyValue.pair(color,user)).count(Materialized.with(Serdes.String(),Serdes.Long()));


        currentColourCount.toStream().to("colour-count-consumer-v1", Produced.with(Serdes.String(), Serdes.Long()));

        KafkaStreams streams=new KafkaStreams(builder.build(),config);
        
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));










    }

}


/// we disable the cache to demonstrate all the "steps" involved in the transformation - not recommended in prod
//config.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, "0");

//KStreamBuilder builder = new KStreamBuilder();
/// Step 1: We create the topic of users keys to colours
//KStream<String, String> textLines = builder. stream ...topics: "favourite-colour-input");
//KStream<String, String> usersAndColours = textLines
        /// 1 - we ensure that a comma is here as we will split on it
// filter( (key, value) → value. contains(","))
/// 2 - we select a key that will be the user id (lowercase for safety)
        // selectKey (key, value) → value.split regex: ",")[0].toLowerCase())
/// 3 - we get the colour from the value (lowercase for safety)
        // mapValues (value -> value. split regex: ",") [1]. toLowerCase())
/// 4 - we filter undesired colours (could be a data sanitization step
        // filter((user, colour) → Arrays.asList ..a: "green","blue", 'red"). contains (colour)) ;
       // usersAndColours.to( topic: "user-keys-and-colours");
/// step 2 - we read that topic as a KTable so that updates are read correctly
//KTable<String, String> usersAndColoursTable = builder. table( topic: "user-keys-and-colours");
        /// step 3 - we count the occurences of colours
//KTable<String, Long> favouriteColours = usersAndColoursTable
/// 5 - we group by colour within the KTable
//.groupBy((user, colour) →> new KeyValue(colour, colour))
//.count (queryableStoreName: "CountsByColours");
/// 6 - we output the results to a Kafka Topic - don't forget the serializers
//favouriteColours.to(Serdes.String(), Serdes. Long(), topic: "favourite-colour-output"');
//KafkaStreams streams = new KafkaStreams (builder, config);
//streams. start ();
/// print the topology
//System.out.println(streams.toString());
        /// shutdown hook to correctly close the streams application
//Runtime.getRuntime(). addShutdownHook(new Thread(streams:: close)) ;

