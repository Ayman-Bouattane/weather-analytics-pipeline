package mr;


import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.file.*;
import java.util.Properties;
import java.util.stream.Stream;

public class GsodProducer {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: GsodProducer <dataDir> <topic> [ratePerSec]");
            System.exit(1);
        }
        String dataDir = args[0];
        String topic = args[1];
        int rate = args.length > 2 ? Integer.parseInt(args[2]) : 5000;
        long delayNs = rate > 0 ? 1_000_000_000L / rate : 0;

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092"));
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "1");
        p.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);

        long sent = 0;
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p);
             Stream<Path> files = Files.walk(Paths.get(dataDir))) {
            for (Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".csv"))::iterator) {
                try (BufferedReader br = new BufferedReader(new FileReader(file.toFile()))) {
                    String line;
                    boolean first = true;
                    while ((line = br.readLine()) != null) {
                        if (first) { first = false; continue; }      // skip header
                        if (line.isEmpty()) continue;
                        String station = line.substring(0, Math.min(11, line.indexOf(',') < 0 ? 11 : line.indexOf(',')));
                        producer.send(new ProducerRecord<>(topic, station, line));
                        sent++;
                        if (delayNs > 0 && (sent % rate == 0)) Thread.sleep(1000); // coarse throttle
                        if (sent % 100000 == 0) System.out.println("Sent " + sent);
                    }
                }
            }
            producer.flush();
        }
        System.out.println("DONE. Total sent: " + sent);
    }
}