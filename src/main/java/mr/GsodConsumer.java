package mr;


import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

public class GsodConsumer {
    public static void main(String[] args) throws Exception {
        String topic = args.length > 0 ? args[0] : "gsod-measurements";

        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092"));
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "gsod-hdfs-writer");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(conf);
        long runId = System.currentTimeMillis();
        Map<String, FSDataOutputStream> streams = new HashMap<>();
        long written = 0;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(Collections.singletonList(topic));
            int idle = 0;
            while (idle < 10) {  // ~10s of silence = caught up
                ConsumerRecords<String, String> recs = consumer.poll(Duration.ofMillis(1000));
                if (recs.isEmpty()) { idle++; continue; }
                idle = 0;
                for (ConsumerRecord<String, String> r : recs) {
                    String[] f = GsodParser.parseLine(r.value());
                    if (f.length < 25) continue;
                    String date = f[1];
                    if (date.length() < 4) continue;
                    String year = date.substring(0, 4);
                    double lat = GsodParser.num(f[2]);
                    double lon = GsodParser.num(f[3]);
                    if (Double.isNaN(lat) || Double.isNaN(lon)) continue;
                    String region = GsodParser.region(lat, lon);

                    String key = region + "|" + year;
                    FSDataOutputStream out = streams.get(key);
                    if (out == null) {
                        Path dir = new Path("/noaagsod/region=" + region + "/year=" + year);
                        fs.mkdirs(dir);
                        out = fs.create(new Path(dir, "data-" + runId + ".csv"), true);
                        streams.put(key, out);
                    }
                    out.writeBytes(r.value() + "\n");
                    written++;
                    if (written % 100000 == 0) System.out.println("Written " + written);
                }
            }
        } finally {
            for (FSDataOutputStream out : streams.values()) { out.hflush(); out.close(); }
            System.out.println("DONE. Rows written to HDFS: " + written + " across " + streams.size() + " files.");
        }
    }
}