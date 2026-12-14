package mr;


import java.util.ArrayList;
import java.util.List;

public class GsodParser {
    public static final double TEMP_MISSING = 9999.9;
    public static final double PRCP_MISSING = 99.99;

    // Quote-aware CSV split (NAME field can contain a comma inside quotes)
    public static String[] parseLine(String line) {
        List<String> out = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inQ = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') inQ = !inQ;
            else if (c == ',' && !inQ) { out.add(cur.toString()); cur.setLength(0); }
            else cur.append(c);
        }
        out.add(cur.toString());
        return out.toArray(new String[0]);
    }

    public static double num(String s) {
        if (s == null) return Double.NaN;
        s = s.trim().replace("*", "");
        if (s.isEmpty()) return Double.NaN;
        try { return Double.parseDouble(s); } catch (Exception e) { return Double.NaN; }
    }

    // Coarse continental buckets from lat/lon -> your HDFS region partition
    public static String region(double lat, double lon) {
        if (lat >= 35 && lon >= -25 && lon <= 60) return "EUROPE";
        if (lat < 35 && lat >= -35 && lon >= -20 && lon <= 55) return "AFRICA";
        if (lon > 60 && lat >= 0) return "ASIA";
        if (lon > 110 && lat < 0) return "OCEANIA";
        if (lon < -25 && lat >= 15) return "N_AMERICA";
        if (lon < -25 && lat < 15) return "S_AMERICA";
        return "OTHER";
    }

    public static boolean isNorth(double lat) { return lat >= 0; }

    // Meteorological season, corrected for hemisphere -> semantic name
    public static String season(int month, boolean north) {
        String nh;
        if (month == 12 || month <= 2) nh = "WINTER";
        else if (month <= 5) nh = "SPRING";
        else if (month <= 8) nh = "SUMMER";
        else nh = "AUTUMN";
        if (north) return nh;
        switch (nh) {
            case "WINTER": return "SUMMER";
            case "SUMMER": return "WINTER";
            case "SPRING": return "AUTUMN";
            default:       return "SPRING";
        }
    }
}