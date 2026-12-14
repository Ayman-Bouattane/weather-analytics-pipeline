package mr;

import org.apache.hadoop.io.Writable;
import java.io.*;

public class StationStatsWritable implements Writable {
    public long tempCount = 0;
    public double tempSum = 0;
    public double tempMin = Double.POSITIVE_INFINITY;
    public double tempMax = Double.NEGATIVE_INFINITY;
    public double prcpSum = 0;
    public long rainyDays = 0;
    public String region = "OTHER";

    public void write(DataOutput o) throws IOException {
        o.writeLong(tempCount); o.writeDouble(tempSum);
        o.writeDouble(tempMin); o.writeDouble(tempMax);
        o.writeDouble(prcpSum); o.writeLong(rainyDays);
        o.writeUTF(region);
    }
    public void readFields(DataInput i) throws IOException {
        tempCount = i.readLong(); tempSum = i.readDouble();
        tempMin = i.readDouble(); tempMax = i.readDouble();
        prcpSum = i.readDouble(); rainyDays = i.readLong();
        region = i.readUTF();
    }
    public void merge(StationStatsWritable o) {
        tempCount += o.tempCount; tempSum += o.tempSum;
        tempMin = Math.min(tempMin, o.tempMin);
        tempMax = Math.max(tempMax, o.tempMax);
        prcpSum += o.prcpSum; rainyDays += o.rainyDays;
        if (o.region != null && !o.region.equals("OTHER")) region = o.region;
    }
}