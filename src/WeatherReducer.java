import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;

public class WeatherReducer extends Reducer<Text, Text, Text, Text> {

    public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
        float sumTemp = 0, sumHumidity = 0, sumPrecip = 0;
        float maxWind = Float.MIN_VALUE;
        int rainyDays = 0;
        int count = 0;

        for(Text val : values) {
            String[] parts = val.toString().split(",");
            float temp = Float.parseFloat(parts[0]);
            float humidity = Float.parseFloat(parts[1]);
            float precip = Float.parseFloat(parts[2]);
            float wind = Float.parseFloat(parts[3]);
            int rain = Integer.parseInt(parts[4]);

            sumTemp += temp;
            sumHumidity += humidity;
            sumPrecip += precip;
            if(wind > maxWind) maxWind = wind;
            rainyDays += rain;
            count++;
        }

        if(count > 0) {
            float avgTemp = sumTemp / count;
            float avgHumidity = sumHumidity / count;

            String result = "AvgTemp=" + avgTemp
                    + ", AvgHumidity=" + avgHumidity
                    + ", TotalPrecip=" + sumPrecip
                    + ", MaxWind=" + maxWind
                    + ", RainyDays=" + rainyDays;

            context.write(key, new Text(result));
        }
    }
}
