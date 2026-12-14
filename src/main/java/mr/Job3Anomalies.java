package mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;
import java.util.*;

public class Job3Anomalies {

    public static class M extends Mapper<LongWritable, Text, Text, Text> {
        private final Text k = new Text(), v = new Text();
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            // Job1 line: station \t year \t region \t mean \t min \t max \t prcp \t rainy \t count
            String[] f = value.toString().split("\t");
            if (f.length < 9) return;
            String year = f[1], region = f[2], mean = f[3], count = f[8];
            if (mean.equals("NaN")) return;
            k.set(region);
            v.set(year + "," + mean + "," + count);
            ctx.write(k, v);
        }
    }

    public static class R extends Reducer<Text, Text, Text, Text> {
        private final Text out = new Text();
        public void reduce(Text key, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
            int targetYear = ctx.getConfiguration().getInt("anomaly.year", 2024);
            Map<Integer, double[]> agg = new HashMap<>(); // year -> {weightedSum, totalCount}
            for (Text t : vals) {
                String[] p = t.toString().split(",");
                int y = Integer.parseInt(p[0]);
                double mean = Double.parseDouble(p[1]);
                long c = Long.parseLong(p[2]);
                if (c <= 0) continue;
                double[] a = agg.computeIfAbsent(y, z -> new double[2]);
                a[0] += mean * c; a[1] += c;
            }
            // region-year means
            Map<Integer, Double> ym = new TreeMap<>();
            for (Map.Entry<Integer, double[]> e : agg.entrySet())
                if (e.getValue()[1] > 0) ym.put(e.getKey(), e.getValue()[0] / e.getValue()[1]);

            Double current = ym.remove(targetYear);
            if (current == null || ym.isEmpty()) {
                out.set("INSUFFICIENT_DATA");
                ctx.write(key, out); return;
            }
            double sum = 0; for (double m : ym.values()) sum += m;
            double histMean = sum / ym.size();
            double var = 0; for (double m : ym.values()) var += (m - histMean) * (m - histMean);
            double histStd = Math.sqrt(var / ym.size());
            String flag; double z;
            if (histStd == 0) { z = 0; flag = "NO_VARIANCE"; }
            else { z = (current - histMean) / histStd; flag = Math.abs(z) > 2 ? "ANOMALY" : "normal"; }
            out.set(String.format("y%d_mean=%.2f\thist_mean=%.2f\thist_std=%.2f\tz=%.2f\t%s",
                    targetYear, current, histMean, histStd, z, flag));
            ctx.write(key, out);
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.setInt("anomaly.year", args.length > 2 ? Integer.parseInt(args[2]) : 2024);
        Job job = Job.getInstance(conf, "Job3-Anomalies");
        job.setJarByClass(Job3Anomalies.class);
        job.setMapperClass(M.class);
        job.setReducerClass(R.class);
        job.setNumReduceTasks(1);   // few regions; one reducer is fine
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, new Path(args[0]));   // = Job1 output dir
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}