from collections import defaultdict
from datetime import datetime, timedelta, timezone
import logging
import requests
import spotipy
from spotipy.oauth2 import SpotifyClientCredentials
import time
import urllib3
from http.client import RemoteDisconnected
import requests
from requests.exceptions import HTTPError, ConnectionError, Timeout

import os

SPOTIFY_BULK_LIMIT = 50
SPOTIFY_ALBUM_LIMIT = 20


class Spotify:
    def __init__(self, db):
        self.spotify = self.init_spotify()
        self.db = db

    def init_spotify(self):
        session = requests.Session()

        retry = urllib3.Retry(
            total=0,
            connect=None,
            read=0,
            allowed_methods=frozenset(['GET', 'POST', 'PUT', 'DELETE']),
            status=0,
            backoff_factor=0.3,
            status_forcelist=(429, 500, 502, 503, 504),
            respect_retry_after_header=False
        )

        adapter = requests.adapters.HTTPAdapter(max_retries=retry)
        session.mount('http://', adapter)
        session.mount('https://', adapter)

        return spotipy.Spotify(
            requests_session=session,
            client_credentials_manager=SpotifyClientCredentials()
        )

    def spotify_optimized_get_and_insert_bulk_songs(self, songs):  # 50
        existing_tracks = self.db.tracks_from_spotify_ids(songs)  # 30

        # Get all new songs to get from spotify that we dont have in DB
        new_song_set = set()  # 20
        for song in songs:
            if song not in existing_tracks:
                new_song_set.add(song)

        # Check songs already in the database that are stale
        existing_song_stale = set()  # 20
        for song in existing_tracks:
            rehydrated_at = existing_tracks[song]['rehydrated_at']

            # Ensure that rehydrated_at is timezone-aware, defaulting to UTC if not
            if rehydrated_at.tzinfo is None:
                rehydrated_at = rehydrated_at.replace(tzinfo=timezone.utc)

            # Now the subtraction should work correctly
            days_old = (datetime.now(timezone.utc) - rehydrated_at).days
            # days_old = (datetime.now(timezone.utc) - existing_tracks[song]['rehydrated_at']).days
            if days_old >= 7:
                existing_song_stale.add(song)

        # Fill payload with stale songs from DB
        spots_left = SPOTIFY_BULK_LIMIT - \
            len(new_song_set)-len(existing_song_stale)
        stale_tracks = self.db.tracks_get_stale_set(spots_left)
        # Union all the sets together for spotify call
        songs_to_get = new_song_set.union(
            stale_tracks).union(existing_song_stale)
        spotify_data, tsdb_spotify_data = self.get_spotify_bulk_song_info(
            songs_to_get)

        tracks = {}
        tsdb_tracks = {}
        rehydrated_tracks = {}
        rehydrated_tracks_ts = {}

        for song in songs:
            if song in new_song_set:
                if song not in spotify_data:
                    print("Song {} found in spotify".format(song), flush=True)
                else:
                    tracks[song] = spotify_data.get(song)
                    tsdb_tracks[song] = tsdb_spotify_data.get(song)

            elif song in existing_tracks:
                tracks[song] = existing_tracks[song]
                tsdb_tracks[song] = existing_tracks[song]
            elif song in existing_song_stale:
                tracks[song] = spotify_data[song]
                tsdb_tracks[song] = tsdb_spotify_data[song]
                rehydrated_tracks[song] = spotify_data[song]
                rehydrated_tracks_ts[song] = tsdb_spotify_data[song]
            else:
                print("Song {} not found in any set".format(song), flush=True)

        for song in stale_tracks:
            rehydrated_tracks[song] = spotify_data[song]
            rehydrated_tracks_ts[song] = tsdb_spotify_data[song]
        self.db.tracks_bulk_insert(tracks, tsdb_tracks)
        self.db.track_bulk_update(rehydrated_tracks, rehydrated_tracks_ts)
        return tracks, tsdb_tracks

    def get_spotify_bulk_song_info(self, songs):
        try:
            if not songs:
                return {}, {}
            songs = self.spotify.tracks(songs)
            tracks = defaultdict(dict)
            tsdb_tracks = defaultdict(dict)
            for song in songs['tracks']:
                if not song:
                    continue

                tracks[song['id']] = {
                    'spotify_track_id': song['id'],
                    'spotify_artist_id': song['artists'][0]['id'],
                    'spotify_album_id': song['album']['id'],
                    'featured_spotify_artist_ids': str([artist['id'] for artist in song['artists'][1:]]),
                    'track_name': song['name'],
                    'popularity_score': song['popularity'],
                    'duration': song['duration_ms']/1000,
                    'updated_at': datetime.utcnow(),
                    'rehydrated_at': datetime.utcnow(),
                    'created_at': datetime.utcnow()
                }
                tsdb_tracks[song['id']] = {
                    'spotify_track_id': song['id'],
                    'spotify_artist_id': song['artists'][0]['id'],
                    'spotify_album_id': song['album']['id'],
                    'featured_spotify_artist_ids': [artist['id'] for artist in song['artists'][1:]],
                    'track_name': song['name'],
                    'popularity_score': song['popularity'],
                    'duration': song['duration_ms']/1000,
                    'updated_at': datetime.utcnow(),
                    'rehydrated_at': datetime.utcnow(),
                    'created_at': datetime.utcnow()
                }
            return tracks, tsdb_tracks
        
        except (HTTPError, ConnectionError, Timeout, RemoteDisconnected) as e:
            # Handle rate limiting specifically
            if isinstance(e, HTTPError) and e.response is not None and e.response.status_code == 429:
                print("Rate limit hit, sleeping 30s...", flush=True)
                time.sleep(30)
            else:
                print(f"Spotify fetch error: {e}, sleeping 5s before retry...", flush=True)
                time.sleep(5)

            # Recursive call after sleep
            return self.get_spotify_bulk_song_info(songs)
        except Exception as e:
            print('Error...', e)
            if e.args[0] == 429:
                print("Time to go zzzzz in tracks for 30 seconds", flush=True)
                time.sleep(30)
                return self.get_spotify_bulk_song_info(songs)
            else:
                logging.error(
                    "Failed to get tracks from spotify ids: {}".format(e))
                

    def get_bulk_spotify_artist_info(self, artists):
        try:
            if None in artists:
                artists.remove(None)
            artists = list(artists)
            if not artists:
                return [], []
            artists = self.spotify.artists(artists)
            artist_list = []
            tsdb_artist_list = []
            for artist in artists['artists']:
                if not artist:
                    continue
                artist_list.append({
                    'spotify_artist_id': artist['id'],
                    'artist_name': artist['name'],
                    'popularity_score': artist['popularity'],
                    'followers': artist['followers']['total'],
                    'primary_genre': artist['genres'][0] if artist['genres'] else None,
                    'other_genres': str(artist['genres'][1:] if artist['genres'] else None),
                    'updated_at': datetime.utcnow(),
                    'rehydrated_at': datetime.utcnow(),
                    'created_at': datetime.utcnow(),
                    'image_url': artist['images'][0]['url'] if artist['images'] else None

                })
                tsdb_artist_list.append({
                    'spotify_artist_id': artist['id'],
                    'artist_name': artist['name'],
                    'popularity_score': artist['popularity'],
                    'followers': artist['followers']['total'],
                    'primary_genre': artist['genres'][0] if artist['genres'] else None,
                    'other_genres': artist['genres'][1:] if artist['genres'] else None,
                    'updated_at': datetime.utcnow(),
                    'rehydrated_at': datetime.utcnow(),
                    'created_at': datetime.utcnow(),
                    'image_url': artist['images'][0]['url'] if artist['images'] else None

                })

            return artist_list, tsdb_artist_list
        
        except (HTTPError, ConnectionError, Timeout, RemoteDisconnected) as e:
            # Handle rate limiting specifically
            if isinstance(e, HTTPError) and e.response is not None and e.response.status_code == 429:
                print("Rate limit hit, sleeping 30s...", flush=True)
                time.sleep(30)
            else:
                print(f"Spotify fetch error: {e}, sleeping 5s before retry...", flush=True)
                time.sleep(5)

            # Recursive call after sleep
            return self.get_bulk_spotify_artist_info(artists)
        
        except Exception as e:
            if e.args[0] == 429:
                print("Time to go zzzzz in artists for 30 seconds", flush=True)
                time.sleep(30)
                return self.get_bulk_spotify_artist_info(artists)
            else :
                logging.error("Failed to get artists: {}".format(e))
                

    def get_bulk_spotify_album_info(self, albums_set):
        try:
            if None in albums_set:
                albums_set.remove(None)

            remaining_slots = len(albums_set) % SPOTIFY_ALBUM_LIMIT
            stale_albums = self.db.albums_get_stale_set(remaining_slots)
            albums = list(albums_set) + list(stale_albums)
            album_chunks = [albums[x:x+SPOTIFY_ALBUM_LIMIT]
                            for x in range(0, len(albums), SPOTIFY_ALBUM_LIMIT)]

            while album_chunks:
                album_list = []
                tsdb_album_list = []
                album_chunk = album_chunks.pop(0)
                albums = self.spotify.albums(album_chunk)
                for album in albums['albums']:
                    if not album:
                        continue
                    album_list.append({
                        'spotify_album_id': album['id'],
                        'album_name': album['name'],
                        'spotify_artist_id': album['artists'][0]['id'],
                        'popularity_score': album['popularity'],
                        'release_date': self.get_date(album['release_date']),
                        'primary_genre': album['genres'][0] if album['genres'] else None,
                        'other_genres': str(album['genres'][1:] if album['genres'] else None),
                        'updated_at': datetime.utcnow(),
                        'image_url': album['images'][0]['url'] if album['images'] else None
                    })
                    tsdb_album_list.append({
                        'spotify_album_id': album['id'],
                        'album_name': album['name'],
                        'spotify_artist_id': album['artists'][0]['id'],
                        'popularity_score': album['popularity'],
                        'release_date': self.get_date(album['release_date']),
                        'primary_genre': album['genres'][0] if album['genres'] else None,
                        'other_genres': album['genres'][1:] if album['genres'] else None,
                        'updated_at': datetime.utcnow(),
                        'image_url': album['images'][0]['url'] if album['images'] else None
                    })

                new_albums = []
                update_albums = []

                for album in album_list:
                    if album.get('spotify_album_id') in albums_set:
                        new_albums.append(album)
                    else:
                        update_albums.append(album)

                tsdb_new_albums = []
                tsdb_update_albums = []

                for album in tsdb_album_list:
                    if album.get('spotify_album_id') in albums_set:
                        tsdb_new_albums.append(album)
                    else:
                        tsdb_update_albums.append(album)

                self.db.albums_bulk_insert(new_albums, tsdb_new_albums)
                self.db.albums_bulk_update(update_albums, tsdb_update_albums)

        except Exception as e:
            if e.args[0] == 429:
                print("Time to go zzzzz in albums for 30 seconds", flush=True)
                time.sleep(30)
                albums_set = set()
                for chunk in album_chunks:
                    albums_set.update(chunk)
                self.get_bulk_spotify_album_info(albums_set)
            import traceback
            traceback.print_exc()
            logging.error("Failed to get albums: {}".format(e))

    def get_date(self, date):
        try:
            return datetime.strptime(date, '%Y-%m-%d').date()
        except:
            return None
