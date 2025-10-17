from sqlalchemy import ARRAY, BOOLEAN, Column, Integer, String, VARCHAR, TIMESTAMP
from sqlalchemy.orm import declarative_base, Session
import os

Base = declarative_base()

class ALBUM(Base):
    __tablename__ = 'spotify_albums'
    spotify_album_id = Column(String, primary_key=True)
    album_name = Column(String)
    spotify_artist_id = Column(String)
    release_date = Column(TIMESTAMP(timezone=True))
    popularity_score = Column(Integer)
    primary_genre = Column(String)
    other_genres = Column(String)
    updated_at = Column(TIMESTAMP(timezone=True))
    image_url = Column(String)

class ARTIST(Base):
    __tablename__ = 'spotify_artists'
    spotify_artist_id = Column(String, primary_key=True)
    artist_name = Column(String)
    primary_genre = Column(String)
    other_genres = Column(String)
    popularity_score = Column(Integer)
    followers = Column(Integer)
    updated_at = Column(TIMESTAMP(timezone=True))
    rehydrated_at = Column(TIMESTAMP(timezone=True))
    created_at = Column(TIMESTAMP(timezone=True))
    image_url = Column(String)

class ARTIST_POPULARITY_SCORE(Base):
    __tablename__ = 'spotify_artist_popularity_scores'
    occurred_at = Column(TIMESTAMP(timezone=True), primary_key=True)
    spotify_artist_id = Column(String, primary_key=True)
    popularity_score = Column(Integer)

class ENRICHED_MUSIC(Base):
    __tablename__ = f"{os.environ.get('BOT_NAME', '').lower()}_music_listens"
    occurred_at = Column(TIMESTAMP(timezone=True), primary_key=True)
    discord_user_id = Column(String, primary_key=True)
    discord_server_id = Column(String)
    platform = Column(String)
    spotify_track_id = Column(String)
    spotify_artist_id = Column(String)
    spotify_album_id = Column(String)
    featured_spotify_artist_ids = Column(String)
    listen_duration = Column(Integer)
    listen_type = Column(String)
    presence_id = Column(Integer)

class ENRICHED_MUSIC_SKIP(Base):
    __tablename__ = f"{os.environ.get('BOT_NAME', '').lower()}_music_skips"
    occurred_at = Column(TIMESTAMP(timezone=True), primary_key=True)
    discord_user_id = Column(String, primary_key=True)
    discord_server_id = Column(String)
    platform = Column(String)
    spotify_track_id = Column(String)
    spotify_artist_id = Column(String)
    spotify_album_id = Column(String)
    featured_spotify_artist_ids = Column(String)
    listen_duration = Column(Integer)
    listen_type = Column(String)
    presence_id = Column(Integer)

class TRACK(Base):
    __tablename__ = 'spotify_tracks'
    spotify_track_id = Column(String, primary_key=True)
    spotify_artist_id = Column(String)
    spotify_album_id = Column(String)
    track_name = Column(String)
    featured_spotify_artist_ids = Column(String)
    popularity_score = Column(Integer)
    duration = Column(Integer)
    rehydrated_at = Column(TIMESTAMP(timezone=True))
    updated_at = Column(TIMESTAMP(timezone=True))
    created_at = Column(TIMESTAMP(timezone=True))

class TRACK_POPULARITY_SCORE(Base):
    __tablename__ = 'spotify_track_popularity_scores'
    occurred_at = Column(TIMESTAMP(timezone=True), primary_key=True)
    spotify_track_id = Column(String)
    popularity_score = Column(Integer)
