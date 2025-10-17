package io.confluent.developer.connect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class SpotifySchema {

    @JsonProperty("discord_user_id")
    private String discordUserId;

    @JsonProperty("discord_server_id")
    private String discordServerId;

    @JsonProperty("track_id")
    private String trackId;

    @JsonProperty("time_start")
    private String timeStart;

    @JsonProperty("time_end")
    private String timeEnd;

    // Constructor
    public SpotifySchema(String discordUserId, String discordServerId, String trackId,
            String timeStart, String timeEnd) {
        this.discordUserId = discordUserId;
        this.discordServerId = discordServerId;
        this.trackId = trackId;
        this.timeStart = timeStart;
        this.timeEnd = timeEnd;
    }


    public String getTrackId() {
        return trackId;
    }
    public void setTrackId(String trackId) {
        this.trackId = trackId;
    }
    public String getTimeStart() {
        return timeStart;
    }
    public void setTimeStart(String timeStart) {
        this.timeStart = timeStart;
    }
    public String getTimeEnd() {
        return timeEnd;
    }
    public void setTimeEnd(String timeEnd) {
        this.timeEnd = timeEnd;
    }

    public String getDiscordUserId() {
        return discordUserId;
    }

    public void setDiscordUserId(String discordUserId) {
        this.discordUserId = discordUserId;
    }

    public String getDiscordServerId() {
        return discordServerId;
    }

    public void setDiscordServerId(String discordServerId) {
        this.discordServerId = discordServerId;
    }

}
