package io.confluent.developer.connect;
import java.net.URL;
import java.net.URI;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import io.github.cdimascio.dotenv.Dotenv;

public class SlackAlert {
    static String slack_webhook_url;
    static {
        Dotenv dotenv = Dotenv.load();
        slack_webhook_url = dotenv.get("SLACK_WEBHOOK_URL");
    }
    private static final String WEBHOOK_URL = slack_webhook_url;

    public static void sendSlackMessage(String message) {
        try {
            URL url = new URI(WEBHOOK_URL).toURL();
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setDoOutput(true);
            conn.setRequestMethod("POST");
            conn.setRequestProperty("Content-Type", "application/json");

            String payload = String.format("{\"text\":\"%s\"}", message);

            try (OutputStream os = conn.getOutputStream()) {
                os.write(payload.getBytes());
                os.flush();
            }

            int responseCode = conn.getResponseCode();
            if (responseCode == 200) {
                
            } else {
                System.out.println("Failed to send message to Slack. Response code: " + responseCode);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}