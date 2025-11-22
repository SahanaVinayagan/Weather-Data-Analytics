import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

public class WeatherMapper extends Mapper<LongWritable, Text, Text, Text> {

    private Text year = new Text();
    private Text metrics = new Text();

    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        // Skip header
        if(line.startsWith("Formatted Date")) return;

        String[] parts = line.split(","); // CSV is comma-separated
        try {
            String date = parts[0]; // Formatted Date
            float temp = Float.parseFloat(parts[3]); // Temperature (C)
            float humidity = Float.parseFloat(parts[5]); // Humidity
            float windSpeed = Float.parseFloat(parts[6]); // Wind Speed (km/h)
            float precip = 0;
            String precipType = parts[2].toLowerCase();
            
            // If precipitation column is numeric, parse it
            try {
                precip = Float.parseFloat(parts[3]); // Adjust if numeric column exists
            } catch(Exception e) {
                precip = 0;
            }

            int rainyDay = precipType.contains("rain") ? 1 : 0;

            String yearStr = date.split("-")[0];
            year.set(yearStr);

            // Send metrics as comma-separated string: temp,humidity,precip,wind,maxRain
            metrics.set(temp + "," + humidity + "," + precip + "," + windSpeed + "," + rainyDay);

            context.write(year, metrics);

        } catch(Exception e) {
            // skip malformed lines
        }
    }
}
