CREATE TYPE music_listens_platform AS ENUM ('spotify');
CREATE TYPE music_listens_listen_types AS ENUM ('FULL_LISTEN', 'PARTIAL_LISTEN', 'SKIP');

CREATE TABLE music_listens(
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
    discord_user_id BIGINT NOT NULL,
    discord_server_id BIGINT NOT NULL,
    platform music_listens_platform NOT NULL,
    spotify_track_id TEXT,
    spotify_artist_id TEXT,
    spotify_album_id TEXT,
    featured_spotify_artist_ids TEXT[],
    listen_duration INTEGER,
    listen_type music_listens_listen_types,
    presence_id INTEGER
);

-- Indices -------------------------------------------------------

CREATE INDEX idx_music_listens_spotify_album_id ON music_listens(spotify_album_id);
CREATE INDEX idx_music_listens_spotify_artist_id ON music_listens(spotify_artist_id);
CREATE INDEX idx_music_listens_spotify_track_id ON music_listens(spotify_track_id);
CREATE INDEX idx_music_listens_discord_user_id ON music_listens(discord_user_id);
CREATE INDEX idx_music_listens_discord_server_id ON music_listens(discord_server_id);

CREATE INDEX idx_music_listens_platform ON music_listens(platform);
-- Gin is good for arrays
CREATE INDEX idx_music_listens_featured_spotify_artist_ids ON music_listens USING GIN(featured_spotify_artist_ids);
CREATE INDEX idx_music_listens_listen_type ON music_listens(listen_type);

SELECT create_hypertable('music_listens', 'occurred_at');

------------------------------------------------------------------
CREATE TABLE music_skips(
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
    discord_user_id BIGINT NOT NULL,
    discord_server_id BIGINT NOT NULL,
    platform music_listens_platform NOT NULL,
    spotify_track_id TEXT,
    spotify_artist_id TEXT,
    spotify_album_id TEXT,
    featured_spotify_artist_ids TEXT[],
    listen_duration INTEGER,
    listen_type music_listens_listen_types,
    presence_id INTEGER
);

-- Indices -------------------------------------------------------

CREATE INDEX idx_music_listens_spotify_album_id ON music_skips(spotify_album_id);
CREATE INDEX idx_music_listens_spotify_artist_id ON music_skips(spotify_artist_id);
CREATE INDEX idx_music_listens_spotify_track_id ON music_skips(spotify_track_id);
CREATE INDEX idx_music_listens_discord_user_id ON music_skips(discord_user_id);
CREATE INDEX idx_music_listens_discord_server_id ON music_skips(discord_server_id);

CREATE INDEX idx_music_listens_platform ON music_skips(platform);
-- Gin is good for arrays
CREATE INDEX idx_music_listens_featured_spotify_artist_ids ON music_skips USING GIN(featured_spotify_artist_ids);
CREATE INDEX idx_music_listens_listen_type ON music_skips(listen_type);

SELECT create_hypertable('music_skips', 'occurred_at');
--------------------------------------------------------------

CREATE TABLE spotify_tracks(
    spotify_track_id TEXT,
    spotify_artist_id TEXT,
    spotify_album_id TEXT,
    track_name TEXT,
    featured_spotify_artist_ids TEXT[],
    popularity_score INTEGER,
    duration INTEGER,
    rehydrated_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

ALTER TABLE spotify_tracks ADD CONSTRAINT unique_spotify_track_id UNIQUE (spotify_track_id);

CREATE INDEX idx_spotify_tracks_spotify_track_id ON spotify_tracks(spotify_track_id);
CREATE INDEX idx_spotify_tracks_spotify_artist_id ON spotify_tracks(spotify_artist_id);
CREATE INDEX idx_spotify_tracks_spotify_album_id ON spotify_tracks(spotify_album_id);
-- We'll use a GIN index w tsvector here so we can do full text searches better
CREATE INDEX idx_spotify_tracks_track_name ON spotify_tracks USING GIN(to_tsvector('english', track_name));
CREATE INDEX idx_spotify_tracks_featured_spotify_artist_ids ON spotify_tracks USING GIN(featured_spotify_artist_ids);
CREATE INDEX idx_spotify_tracks_rehydrated_at ON spotify_tracks(rehydrated_at timestamptz_ops);


CREATE TABLE spotify_artists(
    spotify_artist_id TEXT,
    artist_name TEXT,
    primary_genre TEXT,
    other_genres TEXT[],
    popularity_score INTEGER,
    followers INTEGER,
    rehydrated_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

ALTER TABLE spotify_artists ADD COLUMN image_url TEXT;
ALTER TABLE spotify_artists ADD CONSTRAINT unique_spotify_artist_id UNIQUE (spotify_artist_id);

CREATE INDEX idx_spotify_artists_spotify_artist_id ON spotify_artists(spotify_artist_id);
CREATE INDEX idx_spotify_artists_spotify_artist_name ON spotify_artists USING GIN(to_tsvector('english', artist_name));
CREATE INDEX idx_spotify_artists_spotify_primary_genre ON spotify_artists(primary_genre);
CREATE INDEX idx_spotify_artists_spotify_other_genres ON spotify_artists USING GIN(other_genres);
CREATE INDEX idx_spotify_artists_rehydrated_at ON spotify_artists(rehydrated_at timestamptz_ops);


CREATE TABLE spotify_albums(
    spotify_album_id TEXT,
    album_name TEXT,
    spotify_artist_id TEXT,
    primary_genre TEXT,
    other_genres TEXT[],
    release_date TIMESTAMP WITH TIME ZONE,
    popularity_score INTEGER NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

ALTER TABLE spotify_albums ADD COLUMN image_url TEXT;
ALTER TABLE spotify_albums ADD CONSTRAINT unique_spotify_album_id UNIQUE (spotify_album_id);

CREATE INDEX idx_albums_spotify_album_id ON spotify_albums(spotify_album_id);
CREATE INDEX idx_albums_spotify_artist_id ON spotify_albums(spotify_artist_id);

SELECT create_hypertable('spotify_albums', 'updated_at');

CREATE TABLE spotify_artist_popularity_scores(
    spotify_artist_id TEXT,
    popularity_score INTEGER,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_spotify_artist_popularity_scores_spotify_artist_id ON spotify_artist_popularity_scores(spotify_artist_id);

SELECT create_hypertable('spotify_artist_popularity_scores', 'occurred_at');


CREATE TABLE spotify_track_popularity_scores(
    spotify_track_id TEXT,
    popularity_score INTEGER,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_spotify_track_popularity_scores_spotify_artist_id ON spotify_track_popularity_scores(spotify_track_id);

SELECT create_hypertable('spotify_track_popularity_scores', 'occurred_at');

