package com.lab;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.Properties;

/**
 * Demonstrates Punctuator: a callback scheduled on REAL WALL-CLOCK TIME,
 * independent of whether any new messages ever arrive.
 *
 * Logic:
 *  - When an "order" record arrives -> remember it in a state store as "pending", with its arrival time.
 *  - When a "payment" record arrives for the same key -> remove it from the store (no longer pending).
 *  - Every 15 seconds of REAL time, scan the store for anything that's been pending
 *    longer than 1 minute (short for demo purposes) and print an alert -- even if
 *    absolutely no new messages have arrived on that partition since.
 */
public class PendingOrderPunctuatorApp {

    private static final String STORE_NAME = "pending-orders-store";
    private static final Duration STALE_THRESHOLD = Duration.ofMinutes(1); // short for demo
    private static final Duration CHECK_INTERVAL = Duration.ofSeconds(15);  // short for demo

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "pending-order-punctuator-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put("auto.offset.reset", "earliest");

        StreamsBuilder builder = new StreamsBuilder();

        // register a simple key-value state store: orderId -> "value|timestampPlaced"
        KeyValueBytesStoreSupplier storeSupplier = Stores.persistentKeyValueStore(STORE_NAME);
        builder.addStateStore(Stores.keyValueStoreBuilder(storeSupplier, Serdes.String(), Serdes.String()));

        // tag payments with a marker so one processor can tell them apart from orders after merging
        KStream<String, String> rawOrders = builder.stream("orders-v3");
        KStream<String, String> orders = rawOrders.mapValues((String v) -> "ORDER|" + v);

        KStream<String, String> rawPayments = builder.stream("payments-v3");
        KStream<String, String> payments = rawPayments.mapValues((String v) -> "PAYMENT|" + v);

        KStream<String, String> merged = orders.merge(payments);

        merged.process(new ProcessorSupplier<String, String, String, String>() {
            @Override
            public Processor<String, String, String, String> get() {
                return new PendingOrderProcessor();
            }
        }, STORE_NAME);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("Starting Punctuator demo... watching 'orders-v3' + 'payments-v3'");
        System.out.println("Will check every " + CHECK_INTERVAL + " for orders pending longer than " + STALE_THRESHOLD);
        streams.start();
    }

    static class PendingOrderProcessor implements Processor<String, String, String, String> {

        private KeyValueStore<String, String> store;
        private ProcessorContext<String, String> context;

        @Override
        public void init(ProcessorContext<String, String> context) {
            this.context = context;
            this.store = context.getStateStore(STORE_NAME);

            // schedule a callback on REAL WALL-CLOCK TIME -- fires regardless of new messages arriving
            context.schedule(CHECK_INTERVAL, PunctuationType.WALL_CLOCK_TIME, new org.apache.kafka.streams.processor.Punctuator() {
                @Override
                public void punctuate(long timestamp) {
                    System.out.println("[PUNCTUATOR TICK] Checking for stale pending orders at wall-clock time " + timestamp);
                    try (var iterator = store.all()) {
                        while (iterator.hasNext()) {
                            var entry = iterator.next();
                            String orderId = entry.key;
                            String[] parts = entry.value.split("\\|");
                            long placedAt = Long.parseLong(parts[1]);
                            long ageMs = timestamp - placedAt;

                            if (ageMs > STALE_THRESHOLD.toMillis()) {
                                System.out.println("  -> ALERT: order " + orderId + " has been pending for "
                                        + (ageMs / 1000) + "s with no payment. Value: " + parts[0]);
                            }
                        }
                    }
                }
            });
        }

        @Override
        public void process(Record<String, String> record) {
            String key = record.key();
            String taggedValue = record.value();

            if (taggedValue.startsWith("ORDER|")) {
                String actualValue = taggedValue.substring("ORDER|".length());
                store.put(key, actualValue + "|" + record.timestamp());
                System.out.println("[ORDER] Stored as pending: " + key + " -> " + actualValue);
            } else if (taggedValue.startsWith("PAYMENT|")) {
                String existing = store.get(key);
                if (existing != null) {
                    store.delete(key);
                    System.out.println("[PAYMENT] Matched and cleared pending order: " + key);
                } else {
                    System.out.println("[PAYMENT] No pending order found for: " + key + " (orphan payment)");
                }
            }
        }

        @Override
        public void close() {
            // no-op
        }
    }
}