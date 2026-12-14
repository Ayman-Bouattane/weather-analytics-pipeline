package mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

public class Job2SeasonalTrends {

    public static class M extends Mapper<LongWritable, Text, Text, VarStatsWritable> {
        private final Text k = new Text();
        public void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.startsWith("STATION")) return;
            String[] f = GsodParser.parseLine(line);
            if (f.length < 25 || f[1].length() < 7) return;
            double lat = GsodParser.num(f[2]), lon = GsodParser.num(f[3]);
            double temp = GsodParser.num(f[6]);
            if (Double.isNaN(temp) || temp == GsodParser.TEMP_MISSING) return;
            if (Double.isNaN(lat) || Double.isNaN(lon)) return;
            int month = Integer.parseInt(f[1].substring(5, 7));
            String region = GsodParser.region(lat, lon);
            String season = GsodParser.season(month, GsodParser.isNorth(lat));
            k.set(region + "\t" + season);
            ctx.write(k, new VarStatsWritable(temp));
        }
    }

    public static class C extends Reducer<Text, VarStatsWritable, Text, VarStatsWritable> {
        public void reduce(Text key, Iterable<VarStatsWritable> vals, Context ctx) throws IOException, InterruptedException {
            VarStatsWritable acc = new VarStatsWritable();
            for (VarStatsWritable v : vals) acc.merge(v);
            ctx.write(key, acc);
        }
    }

    public static class R extends Reducer<Text, VarStatsWritable, Text, Text> {
        private final Text out = new Text();
        public void reduce(Text key, Iterable<VarStatsWritable> vals, Context ctx) throws IOException, InterruptedException {
            VarStatsWritable acc = new VarStatsWritable();
            for (VarStatsWritable v : vals) acc.merge(v);
            out.set(String.format("%.2f\t%.2f\t%d", acc.mean(), acc.std(), acc.count));
            ctx.write(key, out);  // region \t season \t mean \t std \t count
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Job2-SeasonalTrends");
        job.setJarByClass(Job2SeasonalTrends.class);
        job.setMapperClass(M.class);
        job.setReducerClass(R.class);
        boolean useCombiner = !(args.length > 2 && args[2].equalsIgnoreCase("nocombiner"));
        if (useCombiner) job.setCombinerClass(C.class);
        job.setPartitionerClass(RegionPartitioner.class);
        job.setNumReduceTasks(4);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(VarStatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.out.println("Combiner enabled: " + useCombiner);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}