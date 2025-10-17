package io.confluent.developer.connect;
import java.util.Set;
import java.util.Map;
import java.util.HashMap;
import java.util.Objects;
import java.util.LinkedHashSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ConcurrentHashMap;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import io.github.cdimascio.dotenv.Dotenv;
import javax.security.auth.login.LoginException;
import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.*;
import net.dv8tion.jda.api.utils.ChunkingFilter;
import net.dv8tion.jda.api.sharding.ShardManager;
import net.dv8tion.jda.api.utils.cache.CacheFlag;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.MemberCachePolicy;
import net.dv8tion.jda.api.sharding.DefaultShardManagerBuilder;
import net.dv8tion.jda.api.events.user.update.UserUpdateActivitiesEvent;
import org.json.JSONArray;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import io.github.cdimascio.dotenv.Dotenv;
import io.confluent.developer.connect.SpotifySchema;


public class SpotifyPresences extends ListenerAdapter {
    int count = 1;
    int batchSize = 10000;
    TopicToSend kafka_object = new TopicToSend(); 
    static String discordToken;
    static int shardcount;
    static int time;
    static String env;
    static JDA jda;
    static {
        Dotenv dotenv = Dotenv.load();
        
        env = dotenv.get("ENV");
        shardcount = Integer.parseInt(dotenv.get("SHARD_COUNT"));
        time = Integer.parseInt(dotenv.get("TIME_SLEEP"));
        if (env.equals("prod") || env.equals("stage")) {
            discordToken = dotenv.get("DISCORD_TOKEN");
            SlackAlert.sendSlackMessage("Spotify Producer logged in "+env+"!");
        } else {
            discordToken = dotenv.get("DISCORD_TOKEN");
            System.out.println("Spotify producer logged in dev...");
            
        }
    }

    private final ConcurrentHashMap<UserTuple, String> songTracker;
    ConcurrentHashMap<String, SpotifySchema> recordsBuffer = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Set<String>, LocalDateTime> activityStartTime;
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    private final ExecutorService executorService = Executors.newSingleThreadExecutor();

    public SpotifyPresences() {
        

        this.songTracker = new ConcurrentHashMap<>();
        this.activityStartTime = new ConcurrentHashMap<>();
    }

    public String getSongTracker(UserTuple userTuple) {
        return songTracker.computeIfAbsent(userTuple, k -> "");
    }

    public LocalDateTime getActivityStartTime(Set<String> key) {
        return activityStartTime.computeIfAbsent(key, k -> LocalDateTime.now());
    }

    private static class UserTuple {
        final String userId;
        final String guildId;

        UserTuple(String userId, String guildId) {
            this.userId = userId;
            this.guildId = guildId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;
            if (o == null || getClass() != o.getClass())
                return false;
            UserTuple userTuple = (UserTuple) o;
            return Objects.equals(userId, userTuple.userId) &&
                    Objects.equals(guildId, userTuple.guildId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(userId, guildId);
        }
    }

    public static void onReady(JDA bot) {
        try {
            CompletableFuture<ApplicationInfo> future = bot.retrieveApplicationInfo().submit();
            ApplicationInfo appInfo = future.get(10, TimeUnit.SECONDS);

            SlackAlert.sendSlackMessage(appInfo.getName() + " Bot is Ready to Collect Spotify Data in  " + env + "...");
        } 
        catch(InterruptedException | ExecutionException | TimeoutException e)
        {
            System.err.println("Failed to get bot name  " + e.getMessage());
            
        }

    }

    @Override
    public void onUserUpdateActivities(UserUpdateActivitiesEvent event) {

        System.out.println("inside on user update activities ");

        try {

            if (event.getUser().isBot()) {
                return;
            }

            String userId = event.getUser().getId();
            String guildId = event.getGuild().getId();

            UserTuple userTuple = new UserTuple(userId, guildId);
            String previous_song = "Null";
            String previous_id = "";

            for (Activity activity : event.getOldValue()) {
                if (activity.getType() == Activity.ActivityType.LISTENING) {
                    previous_id = activity.asRichPresence().getSyncId();
                    try {
                        if (activity.asRichPresence().getDetails() != null) {
                            previous_song = activity.asRichPresence().getDetails();
                        }
                    } catch (NullPointerException e) {

                    }

                }
            }

            if (event.getMember().getOnlineStatus().equals(net.dv8tion.jda.api.OnlineStatus.OFFLINE)) {
                songTracker.put(userTuple, "");
                return;
            }

            String current_song = "Null";
            String current_song_id = "";

            for (Activity activity : event.getNewValue()) {

                if (activity.getType() == Activity.ActivityType.LISTENING) {

                    current_song_id = activity.asRichPresence().getSyncId();
                    try {
                        if (activity.asRichPresence().getDetails() != null) {
                            current_song = activity.asRichPresence().getDetails();
                        }
                    } catch (NullPointerException e) {

                    }

                }
            }

            // End song

            if (!getSongTracker(userTuple).equals(current_song_id) || !previous_song.equals(current_song)) {
                if (previous_song == null || previous_song.isEmpty()) {
                    previous_id = getSongTracker(userTuple);
                }
                if (userTuple != null && current_song_id != null) {
                    songTracker.put(userTuple, current_song_id);
                }
                Set<String> u_id_s_id_p_s = new LinkedHashSet<>();
                u_id_s_id_p_s.add(userId);
                u_id_s_id_p_s.add(guildId);
                u_id_s_id_p_s.add(previous_id);

                if (activityStartTime.containsKey(u_id_s_id_p_s)) {
                    LocalDateTime startTime = activityStartTime.get(u_id_s_id_p_s);
                    String time_start = startTime.format(formatter);
                    activityStartTime.remove(u_id_s_id_p_s);
                    LocalDateTime time_ed = LocalDateTime.ofInstant(Instant.now(),ZoneOffset.UTC);
                    String time_end = time_ed.format(formatter);
                    if (previous_id != null && !previous_id.isEmpty() && time_start != null) {         
                        // long guildIdLong = Long.parseLong(guildId);
                        // long userIdLong = Long.parseLong(userId);
                        SpotifySchema spotifySchema = new SpotifySchema(
                                userId,
                                guildId,
                                previous_id,
                                time_start,
                                time_end);
                        System.out.println("Final data added to buffer "+count);
                        recordsBuffer.put(Integer.toString(count), spotifySchema);
                        count = count + 1;
                    }
                    if (recordsBuffer.size() >= batchSize) {
                        sendRecordsToKafka();
                    }

                }
            }

            // add song

            if ((current_song != null && !current_song.isEmpty() && !current_song.equals(previous_song)) ||
                    (current_song != null && !current_song.isEmpty()
                            && !current_song_id.equals(getSongTracker(userTuple)))) {

                Set<String> u_id_s_id_c_s_id = new LinkedHashSet<>();
                u_id_s_id_c_s_id.add(userId);
                u_id_s_id_c_s_id.add(guildId);
                u_id_s_id_c_s_id.add(current_song_id);
                activityStartTime.put(u_id_s_id_c_s_id, LocalDateTime.ofInstant(Instant.now(), ZoneOffset.UTC));
                if (userTuple != null && current_song_id != null) {
                    songTracker.put(userTuple, current_song_id);
                }
            }

        } catch (Exception e) {
            // e.printStackTrace();
        }

    }

    private void sendRecordsToKafka() {
        executorService.submit(() -> {
            try {

                System.out.println("Sending " + recordsBuffer.size() + " records to Kafka topic.");

                Map<String, SpotifySchema> recordsBuffers_send = new HashMap<>(recordsBuffer);
                recordsBuffer.clear();
                kafka_object.sendToKafka(recordsBuffers_send);
                recordsBuffers_send.clear();
                count = 1;
            } catch (Exception e) {
                System.out.println("Error while sending batch data to topic function  "+ e.getMessage());
                // e.printStackTrace();
            }
        });
    }

    public static void main(String[] args) throws LoginException{
        DefaultShardManagerBuilder builder = DefaultShardManagerBuilder.create(
                discordToken,
                GatewayIntent.GUILD_MEMBERS, GatewayIntent.GUILD_PRESENCES);

        builder.setShardsTotal(shardcount);
        builder.enableCache(
            CacheFlag.ACTIVITY, 
            CacheFlag.CLIENT_STATUS, 
            CacheFlag.ONLINE_STATUS
        );
        builder.disableCache(CacheFlag.EMOJI, CacheFlag.ROLE_TAGS, CacheFlag.STICKER, CacheFlag.VOICE_STATE);
        builder.setChunkingFilter(ChunkingFilter.ALL);
        builder.setMemberCachePolicy(MemberCachePolicy.ALL);
        builder.setEventPassthrough(true);
        try {

            ShardManager bot = builder.build();
            Thread.sleep(time);
            JDABuilder builders = JDABuilder
                    .createDefault(discordToken);
            JDA start = builders.build();
            start.awaitReady();
            onReady(start);
            bot.addEventListener(new SpotifyPresences());

        } catch (LoginException e) {

        } catch (Exception e) {
            System.out.println(e);

        }

    }
    
    public void shutdown() {
        executorService.shutdown();
    }
}
