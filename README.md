## 🎧 SPOTIFY PIPELINE:
   -  Spotify Data Producer (Discord → Kafka)
   -  Spotify Data Enrichment (Kafka → Transforming → Database)

## Spotify Producer (Discord → Kafka)

This component is responsible for capturing real-time Spotify presence updates from Discord users and publishing them to a Kafka topic for downstream enrichment and analytics.
It acts as the entry point of the Spotify data pipeline, ensuring reliable delivery of user listening activity.

### 🔧 Key Components

1.  **Discord Gateway (JDA)**
      – Listens to user presence updates such as when a user starts or stops a Spotify track.
2. **SpotifyPresences**
    – Core listener that detects presence changes and extracts relevant Spotify data.
3.  **Kafka Producer**
      – Sends serialized presence messages to a Kafka topic in structured batches.
4.  **Batch Processing**
      – Groups multiple presence events before sending to reduce overhead and improve performance.

5.  **Logging & Monitoring** – Provides visibility into which users are listening, what track changed, and when updates are sent.

### ⚙️ How It Works

**Initialization**
 - The bot connects to Discord using the JDA (Java Discord API).
 - It subscribes to presence update events for all connected users.

**Presence Detection**
  - Whenever a Discord user’s Spotify activity changes, the listener captures:
    - Track ID
    - Start and End Timestamps
    - Discord User ID
    - Discord Server ID

**Data Handling**
 - Presence events are buffered in memory until the batch size is reached.
 - Once the buffer fills or a timeout occurs, the data is published to Kafka.

**Kafka Publishing**
- Messages are serialized as JSON and pushed to a Kafka topic (e.g., spotify_presences).
- Each message contains metadata about the Spotify session for further enrichment.



## Spotify Data Enrichment Pipeline

This module is responsible for collecting, enriching, and storing **Spotify presence data** using Kafka, Spotify APIs, and a relational database.  
It continuously listens to user presence events (such as tracks being played), enriches them with Spotify metadata (track, artist, album details), and saves the processed results into the database for analytics.

---

### 🔧 Key Components

- **AWS** – Securely fetches Spotify API credentials from AWS Secrets Manager.  
- **Kafka** – Used for real-time ingestion of Spotify presence events.  
- **Database** – Stores tracks, artists, albums, and enriched listening data.  
- **Spotify API** – Provides metadata such as track duration, artist ID, and album details.  
- **Slack** – Sends alerts when the pipeline encounters errors.

---

### ⚙️ How It Works

1. **Environment Setup**
   - Loads environment variables for Spotify credentials, Kafka connection, and configuration.
   - In production or staging environments, credentials are fetched securely from AWS.

2. **Initialization**
   - When started, the script creates instances of:
     - `Database` → handles DB operations  
     - `Kafka` → consumes and produces messages  
     - `Spotify` → interacts with the Spotify API  
   - Kafka topics are created dynamically based on the bot name:
     - `<bot_name>_spotify_presences` → input topic for raw presence data  
     - `<bot_name>_spotify_api_topic` → topic for enriched data processing  

3. **Main Loop (Spotify Enabled Mode)**
   - Consumes messages from the Spotify API Kafka topic.
   - Extracts track IDs and calls the Spotify API in bulk to fetch metadata.
   - Computes listening duration and listening type (e.g., `FULL_LISTEN`, `PARTIAL_LISTEN`, `SKIP`).
   - Inserts:
     - Tracks, artists, and albums into their respective tables.
     - Enriched listening data into both relational and time-series databases.
   - Sends Slack notifications if any errors occur.

4. **No-Spotify Loop (Offline Mode)**
   - Used when Spotify API integration is disabled.
   - Fetches track metadata from the local database instead of the API.
   - Enriches presence data and stores results in the database.
   - Any missing tracks are requeued into Kafka for later reprocessing.

---

### 🧮 Listen Duration Classification

The pipeline determines how a song was listened to based on the playback time:

| Listening Condition       | Type             |
|----------------------------|------------------|
| Duration > Song length     | `FULL_LISTEN`    |
| Duration < 30 seconds      | `SKIP`           |
| Duration < 50% of song     | `PARTIAL_LISTEN` |
| Otherwise                  | `FULL_LISTEN`    |

---

