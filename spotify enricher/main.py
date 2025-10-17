from aws import AWS
from datetime import datetime
from db.db import Database
from distutils.util import strtobool
from dateutil.parser import parse
import json
import logging
import os
from popularity_score import POPULARITY_SCORE
from slack import send_slack_message
import re
import schedule
import sentry_sdk
from spotify import Spotify
import time
import traceback
from kafka import Kafka
from dateutil import parser
import random
import string

env = os.environ.get('ENV', 'dev')
aws = AWS()
group_id = os.environ.get('GROUP_ID')
bootstrap_servers = os.environ.get("BOOTSTRAP_SERVERS")
kafka_username = os.environ.get("KAFKA_USERNAME")
kafka_password = os.environ.get("KAFKA_PASSWORD")
client_id = os.environ.get("CLIENT_ID")
spotify_secrets = aws.get_spotify_secrets()

if env == "prod" or env == "stage":
    os.environ['SPOTIPY_CLIENT_ID'] = spotify_secrets['SPOTIPY_CLIENT_ID']
    os.environ['SPOTIPY_CLIENT_SECRET'] = spotify_secrets['SPOTIPY_CLIENT_SECRET']
    os.environ['SPOTIPY_REDIRECT_URI'] = spotify_secrets['SPOTIPY_REDIRECT_URI']
else :
    os.environ['SPOTIPY_CLIENT_ID'] = os.environ.get('SPOTIPY_CLIENT_ID')
    os.environ['SPOTIPY_CLIENT_SECRET'] = os.environ.get('SPOTIPY_CLIENT_SECRET')
    os.environ['SPOTIPY_REDIRECT_URI'] = os.environ.get('SPOTIPY_REDIRECT_URI')


class SpotifyMain():
    def __init__(self, db, spotify, kafka):
        self.aws = AWS()
        self.db = db
        self.spotify = spotify
        self.kafka = kafka
        self.bot_name = os.environ.get('BOT_NAME', '')

        self.main_spotify_topic = f'{self.bot_name}_spotify_presences'
        self.spotify_api_topic = f'{self.bot_name}_spotify_api_topic'
        self.kafka.create_topic(self.spotify_api_topic)
        spotify_enabled = strtobool(os.environ.get('SPOTIFY_ENABLED', True))
        if spotify_enabled:
            print("SPOTIFY ENABLED", flush=True)
            self.main_loop()
        else:
            print("SPOTIFY NOT ENABLED", flush=True)
            self.no_spotify_loop()

    def main_loop(self):
        print('main loop starts')
        while True:
            try:
                spotify_presences = self.kafka.get_message_from_spotify_api_topic(self.spotify_api_topic)
                song_list = []
                artist_set = set()
                album_set = set()
                for track in spotify_presences:
                    song_list.append(track.get('track_id'))
                enriched_data = {}
                tsdb_enriched_data = {}
                spotify_track_info, tsdb_spotify_track_info = self.spotify.spotify_optimized_get_and_insert_bulk_songs(song_list)
                
                count = 1
                for song in spotify_presences:
                    track_id = song.get('track_id')

                    artist_set.add(spotify_track_info.get(track_id, {}).get('spotify_artist_id'))
                    album_set.add(spotify_track_info.get(track_id, {}).get('spotify_album_id'))
                    listen_duration, listen_type = self.get_listen_duration_and_type(
                        song, spotify_track_info.get(track_id, {}).get('duration'))
                    
                    enriched_data[track_id + str(count)] = {
                        'occurred_at': song.get('time_start'),
                        'discord_user_id': song.get('discord_user_id'),
                        'discord_server_id': song.get('discord_server_id'),
                        'platform': "spotify",
                        'spotify_track_id': track_id,
                        'spotify_artist_id': spotify_track_info.get(track_id, {}).get('spotify_artist_id'),
                        'spotify_album_id': spotify_track_info.get(track_id, {}).get('spotify_album_id'),
                        'featured_spotify_artist_ids': str(spotify_track_info.get(track_id, {}).get('featured_spotify_artist_ids')),
                        'listen_duration': listen_duration,
                        'listen_type': listen_type,
                        'presence_id': song.get('id')
                    }
                    tsdb_enriched_data[track_id + str(count)] = {
                        'occurred_at': song.get('time_start'),
                        'discord_user_id': song.get('discord_user_id'),
                        'discord_server_id': song.get('discord_server_id'),
                        'platform': "spotify",
                        'spotify_track_id': track_id,
                        'spotify_artist_id': tsdb_spotify_track_info.get(track_id, {}).get('spotify_artist_id'),
                        'spotify_album_id': tsdb_spotify_track_info.get(track_id, {}).get('spotify_album_id'),
                        'featured_spotify_artist_ids': tsdb_spotify_track_info.get(track_id, {}).get('featured_spotify_artist_ids'),
                        'listen_duration': listen_duration,
                        'listen_type': listen_type,
                        'presence_id': song.get('id')
                    }
                    count += 1

                self.db.tracks_bulk_insert(spotify_track_info, tsdb_spotify_track_info)
                self.db.enriched_music_insert(enriched_data, tsdb_enriched_data)
                print('Main loop : Data inserted in Enriched tables ')

                artists, tsdb_artists = self.spotify.get_bulk_spotify_artist_info(artist_set)
                self.db.artist_bulk_insert(artists, tsdb_artists)
                print('Main loop : Data inserted to  Artists table')

                albums = self.spotify.get_bulk_spotify_album_info(album_set)
                print('Main loop : Data inserted to Album table')
                
                print("End of main loop")

            except Exception as e:
                traceback.print_exc()
                logging.error("An error has occurred in the main loop {}".format(e))
                send_slack_message("❌ Alert!: {}\nAn error has occurred in the main loop: {}".format(self.bot_name, e))

    def no_spotify_loop(self):
        try:
            print(' no spotify loop Starts')
            while True:
                spotify_presences = self.kafka.get_message_from_kafka_topic(self.main_spotify_topic)
                song_list = []

                for track in spotify_presences:
                    song_list.append(track.get('track_id'))
            
                tracks = self.db.tracks_from_spotify_ids(song_list)
                enriched_data = {}
                tsdb_enriched_data = {}
                count = 1
                for song in spotify_presences:
                    track_id = song.get('track_id')
                    if track_id in tracks:
                        listen_duration, listen_type = self.get_listen_duration_and_type(
                            song, tracks[track_id].get('duration'))
                        
                        enriched_data[track_id + str(count)] = {
                            'occurred_at': song.get('time_start'),
                            'discord_user_id': song.get('discord_user_id'),
                            'discord_server_id': song.get('discord_server_id'),
                            'platform': "spotify",
                            'spotify_track_id': track_id,
                            'spotify_artist_id': tracks[track_id].get('spotify_artist_id'),
                            'spotify_album_id': tracks[track_id].get('spotify_album_id'),
                            'featured_spotify_artist_ids': str(tracks.get(track_id, {}).get('featured_spotify_artist_ids')),
                            'listen_duration': listen_duration,
                            'listen_type': listen_type,
                            'presence_id': song.get('id')
                        }
                        tsdb_enriched_data[track_id + str(count)] = {
                            'occurred_at': song.get('time_start'),
                            'discord_user_id': song.get('discord_user_id'),
                            'discord_server_id': song.get('discord_server_id'),
                            'platform': "spotify",
                            'spotify_track_id': track_id,
                            'spotify_artist_id': tracks[track_id].get('spotify_artist_id'),
                            'spotify_album_id': tracks[track_id].get('spotify_album_id'),
                            'featured_spotify_artist_ids': tracks.get(track_id, {}).get('featured_spotify_artist_ids'),
                            'listen_duration': listen_duration,
                            'listen_type': listen_type,
                            'presence_id': song.get('id')
                        }
                        count += 1
                self.db.enriched_music_insert(enriched_data, tsdb_enriched_data)
                print('No spotify loop: Data inserted into enriched tables ')

                requeue_tracks = []
                for song in spotify_presences:
                    if song.get('track_id') not in tracks:
                        requeue_tracks.append(song)

                print("Requeueing {} tracks".format(len(requeue_tracks)), flush=True)
                for track_batch in requeue_tracks:
                    self.kafka.send_message(self.spotify_api_topic, track_batch)

        except Exception as e:
            traceback.print_exc()
            logging.error("An error has occurred in the side loop {}".format(e))
            send_slack_message("❌ Alert!: {}\nAn error has occurred in the side loop: {}".format(self.bot_name, e))

    def get_listen_duration_and_type(self, song, song_duration):
        time_end_str = song.get('time_end')
        time_start_str = song.get('time_start')

        if not time_end_str or not time_start_str:
            return None, None

        time_end_str = time_end_str.replace('[UTC]', '')
        time_start_str = time_start_str.replace('[UTC]', '')

        time_end = parse(time_end_str)
        time_start = parse(time_start_str)

        listen_delta = time_end - time_start
        time_in_seconds = listen_delta.total_seconds()
        if not song_duration:
            return time_in_seconds, None
        if time_in_seconds > song_duration:
            return song_duration, "FULL_LISTEN"
        elif time_in_seconds < 30:
            return time_in_seconds, "SKIP"
        elif time_in_seconds < song_duration / 2:
            return time_in_seconds, "PARTIAL_LISTEN"
        else:
            return time_in_seconds, "FULL_LISTEN"


if __name__ == "__main__":
    spotify_enabled = strtobool(os.environ.get('SPOTIFY_ENABLED'))
    if spotify_enabled:
        print("SPOTIFY ENABLED", flush=True)
        print("Sleeping 5 minutes...")
        time.sleep(300)

    db = Database()
    kafka_ins = Kafka(bootstrap_servers=bootstrap_servers,grp_id=group_id,client_id = client_id,username=kafka_username,password=kafka_password)
    spotify = Spotify(db)
    SpotifyMain(db, spotify, kafka_ins)