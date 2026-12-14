package mr;


import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

public class Job1StationStats {

    public static class M extends Mapper<LongWritable, Text, Text, StationStatsWritable> {
        private final Text k = new Text();
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.startsWith("STATION")) return;            // header
            String[] f = GsodParser.parseLine(line);
            if (f.length < 25 || f[1].length() < 4) return;
            String station = f[0];
            String year = f[1].substring(0, 4);
            double lat = GsodParser.num(f[2]), lon = GsodParser.num(f[3]);
            double temp = GsodParser.num(f[6]), prcp = GsodParser.num(f[24]);

            StationStatsWritable s = new StationStatsWritable();
            s.region = GsodParser.region(lat, lon);
            if (!Double.isNaN(temp) && temp != GsodParser.TEMP_MISSING) {
                s.tempCount = 1; s.tempSum = temp; s.tempMin = temp; s.tempMax = temp;
            }
            if (!Double.isNaN(prcp) && prcp != GsodParser.PRCP_MISSING) {
                s.prcpSum = prcp; if (prcp > 0) s.rainyDays = 1;
            }
            k.set(station + "\t" + year);
            ctx.write(k, s);
        }
    }

    // Combiner: merge partials, emit same type
    public static class C extends Reducer<Text, StationStatsWritable, Text, StationStatsWritable> {
        public void reduce(Text key, Iterable<StationStatsWritable> vals, Context ctx) throws IOException, InterruptedException {
            StationStatsWritable acc = new StationStatsWritable();
            for (StationStatsWritable v : vals) acc.merge(v);
            ctx.write(key, acc);
        }
    }

    // Reducer: merge then format the final line
    public static class R extends Reducer<Text, StationStatsWritable, Text, Text> {
        private final Text out = new Text();
        public void reduce(Text key, Iterable<StationStatsWritable> vals, Context ctx) throws IOException, InterruptedException {
            StationStatsWritable acc = new StationStatsWritable();
            for (StationStatsWritable v : vals) acc.merge(v);
            double mean = acc.tempCount > 0 ? acc.tempSum / acc.tempCount : Double.NaN;
            double min = acc.tempCount > 0 ? acc.tempMin : Double.NaN;
            double max = acc.tempCount > 0 ? acc.tempMax : Double.NaN;
            out.set(String.format("%s\t%.2f\t%.2f\t%.2f\t%.2f\t%d\t%d",
                    acc.region, mean, min, max, acc.prcpSum, acc.rainyDays, acc.tempCount));
            ctx.write(key, out);
        }
    }

    public static void main(String[] args) throws Exception {
        // args: <input> <output> [nocombiner]
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Job1-StationYearStats");
        job.setJarByClass(Job1StationStats.class);
        job.setMapperClass(M.class);
        job.setReducerClass(R.class);
        boolean useCombiner = !(args.length > 2 && args[2].equalsIgnoreCase("nocombiner"));
        if (useCombiner) job.setCombinerClass(C.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StationStatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.out.println("Combiner enabled: " + useCombiner);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}