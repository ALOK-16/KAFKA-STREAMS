package com.lab;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.Punctuator;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.Stores;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;

/**
 * Same pending-order tracking as PendingOrderPunctuatorApp, but also exposes
 * an Interactive Query REST endpoint: GET /order/{orderId}
 * so an external caller (like a support dashboard) can directly ask
 * "is this order pending right now?" without consuming any Kafka topic.
 */
public class PendingOrderQueryApp {

    private static final String STORE_NAME = "pending-orders-store-iq";
    private static final Duration STALE_THRESHOLD = Duration.ofMinutes(1);
    private static final Duration CHECK_INTERVAL = Duration.ofSeconds(15);

    public static void main(String[] args) throws IOException {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "pending-order-query-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put("auto.offset.reset", "earliest");
        // required for Interactive Queries: tells this instance how to advertise itself
        props.put(StreamsConfig.APPLICATION_SERVER_CONFIG, "localhost:8090");

        StreamsBuilder builder = new StreamsBuilder();

        KeyValueBytesStoreSupplier storeSupplier = Stores.persistentKeyValueStore(STORE_NAME);
        builder.addStateStore(Stores.keyValueStoreBuilder(storeSupplier, Serdes.String(), Serdes.String()));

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
        streams.setUncaughtExceptionHandler(exception -> {
            System.out.println("!!! STREAMS UNCAUGHT EXCEPTION: " + exception);
            exception.printStackTrace();
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        streams.setStateListener((newState, oldState) ->
                System.out.println("[STATE CHANGE] " + oldState + " -> " + newState));
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("Starting query app... watching 'orders-v3' + 'payments-v3'");
        streams.start();

        // --- Interactive Query REST endpoint ---
        HttpServer server = HttpServer.create(new InetSocketAddress(8090), 0);
        server.createContext("/order/", exchange -> {
            try {
                handleOrderQuery(exchange, streams);
            } catch (Exception e) {
                System.out.println("!!! ERROR handling request: " + e);
                e.printStackTrace();
                String errorResponse = "{\"error\":\"" + e.getMessage() + "\"}";
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(500, errorResponse.getBytes(StandardCharsets.UTF_8).length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(errorResponse.getBytes(StandardCharsets.UTF_8));
                }
            }
        });
        server.start();
        System.out.println("REST endpoint ready: http://localhost:8090/order/{orderId}");
    }

    private static void handleOrderQuery(HttpExchange exchange, KafkaStreams streams) throws IOException {
        String path = exchange.getRequestURI().getPath(); // e.g. /order/555
        String orderId = path.substring("/order/".length());

        // fetch a read-only handle to the LOCAL copy of our state store
        ReadOnlyKeyValueStore<String, String> store = streams.store(
                StoreQueryParameters.fromNameAndType(STORE_NAME, QueryableStoreTypes.keyValueStore())
        );

        String value = store.get(orderId);
        String response;
        if (value != null) {
            response = "{\"orderId\":\"" + orderId + "\",\"status\":\"PENDING\",\"details\":\"" + value + "\"}";
        } else {
            response = "{\"orderId\":\"" + orderId + "\",\"status\":\"NOT_PENDING_OR_UNKNOWN\"}";
        }

        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, response.getBytes(StandardCharsets.UTF_8).length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(response.getBytes(StandardCharsets.UTF_8));
        }
    }

    static class PendingOrderProcessor implements Processor<String, String, String, String> {

        private KeyValueStore<String, String> store;

        @Override
        public void init(ProcessorContext<String, String> context) {
            this.store = context.getStateStore(STORE_NAME);

            context.schedule(CHECK_INTERVAL, PunctuationType.WALL_CLOCK_TIME, new Punctuator() {
                @Override
                public void punctuate(long timestamp) {
                    try (var iterator = store.all()) {
                        while (iterator.hasNext()) {
                            var entry = iterator.next();
                            String[] parts = entry.value.split("\\|");
                            long placedAt = Long.parseLong(parts[1]);
                            long ageMs = timestamp - placedAt;
                            if (ageMs > STALE_THRESHOLD.toMillis()) {
                                System.out.println("  -> ALERT: order " + entry.key + " pending for "
                                        + (ageMs / 1000) + "s. Value: " + parts[0]);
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

            if (key == null) {
                System.out.println("[SKIPPED] Record with null key encountered, ignoring: " + taggedValue);
                return;
            }

            if (taggedValue.startsWith("ORDER|")) {
                String actualValue = taggedValue.substring("ORDER|".length());
                store.put(key, actualValue + "|" + record.timestamp());
                System.out.println("[ORDER] Stored as pending: " + key);
            } else if (taggedValue.startsWith("PAYMENT|")) {
                if (store.get(key) != null) {
                    store.delete(key);
                    System.out.println("[PAYMENT] Cleared pending order: " + key);
                } else {
                    System.out.println("[PAYMENT] Orphan payment: " + key);
                }
            }
        }

        @Override
        public void close() {
            // no-op
        }
    }
}