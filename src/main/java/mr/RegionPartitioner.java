package mr;


import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class RegionPartitioner extends Partitioner<Text, VarStatsWritable> {
    @Override
    public int getPartition(Text key, VarStatsWritable val, int numPartitions) {
        String region = key.toString().split("\t")[0];   // key = "region\tseason"
        return (region.hashCode() & Integer.MAX_VALUE) % numPartitions;
    }
}