package mr;


import org.apache.hadoop.io.Writable;
import java.io.*;

public class VarStatsWritable implements Writable {
    public long count = 0;
    public double sum = 0;
    public double sumSq = 0;

    public VarStatsWritable() {}
    public VarStatsWritable(double x) { count = 1; sum = x; sumSq = x * x; }

    public void write(DataOutput o) throws IOException {
        o.writeLong(count); o.writeDouble(sum); o.writeDouble(sumSq);
    }
    public void readFields(DataInput i) throws IOException {
        count = i.readLong(); sum = i.readDouble(); sumSq = i.readDouble();
    }
    public void merge(VarStatsWritable o) { count += o.count; sum += o.sum; sumSq += o.sumSq; }
    public double mean() { return count > 0 ? sum / count : Double.NaN; }
    public double std()  {
        if (count == 0) return Double.NaN;
        double m = mean();
        double v = sumSq / count - m * m;
        return Math.sqrt(Math.max(0, v));
    }
}