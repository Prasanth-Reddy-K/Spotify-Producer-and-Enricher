from aws import AWS
from collections import defaultdict
from datetime import datetime, timedelta
from db.db_objects import *
import json
import logging
import os
import ast
import copy 
from sqlalchemy import create_engine,dialects, insert, update, inspect

from sqlalchemy.orm import Session
from slack import send_slack_message
import sys
from traceback import print_exc
from psycopg2.errors import UniqueViolation
from sqlalchemy.exc import ProgrammingError

class Database:
    def __init__(self):
        self.rdb = None
        self.tdb = None
        self.bot_name = os.environ.get('BOT_NAME', '')
        self.dual_feeding = os.environ.get("DUAL_FEEDING", "false").lower() == "true"
        print(f"Dual feeding is set to {self.dual_feeding}")
        self.connect()
        self.game_tracker = defaultdict(set)

        # Ensure required tables exist
        self._ensure_tables(self.rdb, "Redshift")

        if self.dual_feeding:
            self._ensure_tables(self.tdb, "TimescaleDB")

    def connect(self, db_info={}):
        try:
            db_info = AWS().get_db_info()
            redshift_secret_name = os.environ.get("REDSHIFT_SECRET_NAME", "stage/redshift")
            secrets = AWS().load_secrets(redshift_secret_name)
            red_db = "redshift+psycopg2://{user}:{password}@{host}:{port}/{discord_bot}".format(
                user=secrets['username'],
                password=secrets['password'],
                host=secrets['host'],
                port=int(secrets['port']),
                discord_bot=secrets['dbname']
            )

            if self.dual_feeding:
                ts_db = "postgresql://{user}:{password}@{host}:{port}/{discord_bot}?sslmode={ssl_require}".format(
                    user=db_info.get('username'),
                    password=db_info.get('password'),
                    host=db_info.get('host'),
                    port=db_info.get('port'),
                    discord_bot=db_info.get('dbname'),
                    ssl_require=os.environ['POSTGRES_SSL_REQUIRE']
                    
                )

            self.rdb = create_engine(red_db, pool_size=20, max_overflow=5, pool_pre_ping=True)

            if self.dual_feeding :
                self.tdb = create_engine(ts_db, pool_size=20, max_overflow=5, pool_pre_ping=True)
        
        except Exception as e:
            logging.error("Failed to connect to database: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to connect to database: {}".format(self.bot_name, e))
            sys.exit(1)
        
    def _ensure_tables(self, engine, engine_name):
        """
        Check and create required tables in the given DB engine.
        If engine_name contains 'redshift', uses Redshift-compatible CREATE TABLE SQL.
        Otherwise, uses SQLAlchemy ORM table creation.
        """
        inspector = inspect(engine)
        existing_tables = [t.lower() for t in inspector.get_table_names()]
        is_redshift = "redshift" in engine_name.lower()

        for table_cls in [ENRICHED_MUSIC_SKIP, ENRICHED_MUSIC]:
            table_name = table_cls.__tablename__.lower()

            if table_name not in existing_tables:
                try:
                    if is_redshift:
                        sql = self._get_redshift_table_sql(table_name)
                        with engine.connect() as conn:
                            conn.execute(sql)
                        print(f"✅ Created Redshift table {table_name} in {engine_name}")
                    else:
                        table_cls.__table__.create(bind=engine)
                        print(f"✅ Created timescale table {table_cls.__tablename__} in {engine_name}")
                except ProgrammingError as e:
                    print(f"❌ Failed creating table {table_name} in {engine_name}: {e}")
                except Exception as e:
                    print(f"❌ Failed creating table {table_name} in {engine_name}: {e}")
            else:
                print(f"⚠️ Table {table_name} already exists in {engine_name}, skipping.")

            
    def _get_redshift_table_sql(self, table_name):
        """
        Returns a Redshift-compatible CREATE TABLE statement
        """
        if "music_listens" in table_name:
            return f"""
            CREATE TABLE {table_name}(
                occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
                discord_user_id BIGINT NOT NULL,
                discord_server_id BIGINT NOT NULL DISTKEY,
                platform character varying(255) NOT NULL,
                spotify_track_id character varying(255),
                spotify_artist_id character varying(255),
                spotify_album_id character varying(255),
                featured_spotify_artist_ids character varying(65535),
                listen_duration INTEGER,
                listen_type character varying(255),
                presence_id BIGINT
            )
            DISTSTYLE KEY
            SORTKEY (occurred_at);
            ;
            """
        elif "music_skips" in table_name:
            return f"""
            CREATE TABLE {table_name}(
                occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
                discord_user_id BIGINT NOT NULL,
                discord_server_id BIGINT NOT NULL DISTKEY,
                platform character varying(255) NOT NULL,
                spotify_track_id character varying(255),
                spotify_artist_id character varying(255),
                spotify_album_id character varying(255),
                featured_spotify_artist_ids character varying(65535),
                listen_duration INTEGER,
                listen_type character varying(255),
                presence_id BIGINT
            )
            DISTSTYLE KEY
            SORTKEY (occurred_at);
            ;
            """


    def red_execute_expression(self, expression):
        return self.rdb.execute(expression)

    def ts_execute_expression(self, expression):
        if self.dual_feeding:
            return self.tdb.execute(expression)

    def get_opt_out_discord_user_ids(self):
        query = "SELECT discord_user_id FROM blacklist_users;"
        try:
            # Use your helper method to execute the SQL
            # rows = self.red_execute_expression(query)
            rows = list(self.red_execute_expression(query))
            print(f"Opt-out user IDs fetched fron table : {[row[0] for row in rows]}")
            # Convert results to a set of strings for fast lookup
            return [row[0] for row in rows]

        except Exception as e:
            logging.error(f"Database query failed: {e}")
            return []

    def albums_bulk_insert(self, albums, tsdb_albums):
        try:
            if not albums:
                return
            db_album_id = []
            album_id_from_data = []
            final_album_data_insert = []
            for album_id in albums:
                album_id_from_data.append(album_id.get('spotify_album_id'))
            red_session = Session(self.rdb)
            db_data = red_session.query(ALBUM).filter(ALBUM.spotify_album_id.in_(album_id_from_data)).all()
            red_session.close()
            for album_id_db in db_data:
                db_album_id.append(album_id_db.spotify_album_id)
            for data in albums:
                if data.get('spotify_album_id') not in db_album_id:
                    final_album_data_insert.append(data)
            if final_album_data_insert:
                red_stmt = insert(ALBUM).values(final_album_data_insert)
                self.red_execute_expression(red_stmt)
            ts_stmt = dialects.postgresql.insert(ALBUM).values(tsdb_albums)
            do_nothing = ts_stmt.on_conflict_do_nothing(index_elements=['spotify_album_id'])
            self.ts_execute_expression(do_nothing)
            
            print('Data Successfully inserted in album tables')
        except Exception as e:
            logging.error("Failed to insert albums: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to insert albums: {}".format(self.bot_name, e))
    
    def albums_bulk_update(self, albums,ts_albums):
        try:
            if not (albums and ts_albums):
                return
            red_session = Session(self.rdb)
            
            for album in albums:
                red_session.query(ALBUM).filter(
                        ALBUM.spotify_album_id == album.get('spotify_album_id')
                    ).update({'popularity_score': album.get('popularity_score'), 
                              'updated_at': datetime.utcnow(),
                              'image_url': album.get('image_url')})
            
            red_session.commit()
            red_session.close()
            
            if self.dual_feeding :
                ts_session = Session(self.tdb)
                for album in ts_albums:
                    ts_session.query(ALBUM).filter(
                            ALBUM.spotify_album_id == album.get('spotify_album_id')
                        ).update({'popularity_score': album.get('popularity_score'), 
                                'updated_at': datetime.utcnow(),
                                'image_url': album.get('image_url')})
                
                ts_session.commit()
                ts_session.close()

            print('Data Successfully updated in album tables')

        except Exception as e:
            print_exc()
            logging.error("Failed to update albums: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to update albums: {}".format(self.bot_name, e))

    def albums_get_stale_set(self, remaining_slots):
        try:
            if remaining_slots == 0:
                return []

            one_week_ago = datetime.now() - timedelta(days=7)
            session = Session(self.rdb)
            res = session.query(ALBUM).filter(ALBUM.updated_at < one_week_ago).limit(remaining_slots).all()
            session.close()

            return_set = set()
            for album in res:
                return_set.add(album.spotify_album_id)
            
            return return_set
        except Exception as e:
            logging.error("Failed to get stale albums: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to get stale albums: {}".format(self.bot_name, e))
            return []
    
    def artist_bulk_insert(self, artists, tsdb_artists):
        try:
            if not artists:
                return
            db_artist_id = []
            checking_artist_id = []
            final_artist_id_insert = []
            for artist_id in artists:
                checking_artist_id.append(artist_id.get('spotify_artist_id'))
            red_session = Session(self.rdb)
            res = red_session.query(ARTIST).filter(ARTIST.spotify_artist_id.in_(checking_artist_id)).all()
            red_session.close()
            for db_res in res:
                db_artist_id.append(db_res.spotify_artist_id)
            for data in artists:
                if data.get('spotify_artist_id') not in db_artist_id:
                    final_artist_id_insert.append(data)
            if final_artist_id_insert:
                red_stmt = insert(ARTIST).values(final_artist_id_insert)
                self.red_execute_expression(red_stmt)
            ts_stmt = dialects.postgresql.insert(ARTIST).values(tsdb_artists)
            do_nothing = ts_stmt.on_conflict_do_nothing(index_elements=['spotify_artist_id'])
            self.ts_execute_expression(do_nothing)
            
            print('Data Successfully inserted in artist tables')
            
            
        except Exception as e:
            logging.error("Failed to insert artists: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to insert artists: {}".format(self.bot_name, e))

    def artist_bulk_update(self, artists):
        try:
            if not artists:
                logging.info("No artists to update.")
                return
            red_session = Session(self.rdb)
            ts_session = None
            if self.dual_feeding :
                ts_session = Session(self.tdb)

            bulk_insert = []
            
            for artist in artists:
                bulk_insert.append({
                    'spotify_artist_id': artist.get('spotify_artist_id'),
                    'popularity_score': artist.get('popularity_score'),
                    'occurred_at': datetime.utcnow()
                })
                red_session.query(ARTIST).filter(
                        ARTIST.spotify_artist_id == artist.get('spotify_artist_id')
                    ).update({'popularity_score': artist.get('popularity_score'), 
                              'followers': artist.get('followers'),
                              'rehydrated_at': datetime.utcnow(),
                              'image_url': artist.get('image_url'),
                              'updated_at': datetime.utcnow()})
                
                if ts_session:
                    ts_session.query(ARTIST).filter(
                            ARTIST.spotify_artist_id == artist.get('spotify_artist_id')
                        ).update({'popularity_score': artist.get('popularity_score'), 
                                'followers': artist.get('followers'),
                                'rehydrated_at': datetime.utcnow(),
                                'image_url': artist.get('image_url'),
                                'updated_at': datetime.utcnow()})
                
            red_session.commit()
            red_session.close()

            if ts_session:
                ts_session.commit()
                ts_session.close()

            logging.info(f"Inserting popularity scores for {len(bulk_insert)} artists.")
            self.red_execute_expression(insert(ARTIST_POPULARITY_SCORE).values(bulk_insert))
            self.ts_execute_expression(insert(ARTIST_POPULARITY_SCORE).values(bulk_insert))

            print('Data Successfully updated in artist and inserted artist popularity score tables')

        except Exception as e:
            logging.error("Failed to update artists: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to update artists: {}".format(self.bot_name, e))

    def artists_get_stale(self):
        try:
            one_week_ago = datetime.now() - timedelta(days=30)
            session = Session(self.rdb)
            res = session.query(ARTIST).filter(ARTIST.rehydrated_at < one_week_ago).limit(50).all()
            session.close()

            return res
        except Exception as e:
            logging.error("Failed to get stale artists: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to get stale artists: {}".format(self.bot_name, e))
            return []

    def get_missing_artist_cover_image_ids(self):
        try:
            session = Session(self.rdb)
            res = session.query(ARTIST).filter(ARTIST.image_url == None).order_by(ARTIST.popularity_score.desc()).limit(50).all()
            session.close()

            ret = []
            for artist in res:
                ret.append(artist.spotify_artist_id)
            return ret

        except Exception as e:
            logging.error("Failed to get missing artist cover image: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to get missing artist cover image: {}".format(self.bot_name, e))
            return []

    def get_artists_dict(self, artists_list):
        try:
            session = Session(self.rdb)
            res = session.query(ARTIST).filter(ARTIST.spotify_artist_id.in_(artists_list)).all()
            session.close()

            return res
        except Exception as e:
            logging.error("Failed to get artists: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to get artists: {}".format(self.bot_name, e))
            return []

    def tracks_from_spotify_ids(self, spotify_ids):
        try:
            red_session = Session(self.rdb)
            res = red_session.query(TRACK).filter(TRACK.spotify_track_id.in_(spotify_ids)).all()
            red_session.close()
            track_dict = {}
            for song in res:
                track_dict[song.spotify_track_id] = {
                    'spotify_track_id': song.spotify_track_id,
                    'spotify_artist_id': song.spotify_artist_id,
                    'spotify_album_id': song.spotify_album_id,
                    'track_name': song.track_name,
                    'featured_spotify_artist_ids': eval(song.featured_spotify_artist_ids),
                    'popularity_score': song.popularity_score,
                    'duration': song.duration,
                    'rehydrated_at': song.rehydrated_at,
                    'updated_at': song.updated_at,
                    'created_at': song.created_at
                }
            return track_dict
        except Exception as e:
            logging.error("Failed to get tracks from spotify ids: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to get tracks from spotify ids: {}".format(self.bot_name, e))
            return []
        
    def enriched_music_insert(self, data, tsdb_data):
        try:
            if not (data and tsdb_data):
                return
            insert_list = []
            skip_list = []
            spotifty_presence_list = []
            for id, track in data.items():
                spotifty_presence_list.append(track['presence_id'])
                if track.get('listen_type') == "SKIP":
                    skip_list.append(track)
                else:
                    insert_list.append(track)
            
            tsdb_insert_list = []
            tsdb_skip_list = []
            tsdb_spotifty_presence_list = []
            for id, track in tsdb_data.items():
                tsdb_spotifty_presence_list.append(track['presence_id'])
                if track.get('listen_type') == "SKIP":
                    tsdb_skip_list.append(track)
                else:
                    tsdb_insert_list.append(track)
            if insert_list and tsdb_insert_list:
                self.red_execute_expression(insert(ENRICHED_MUSIC).values(insert_list))
                self.ts_execute_expression(dialects.postgresql.insert(ENRICHED_MUSIC).values(tsdb_insert_list))
                print('Data Successfully inserted in music listens tables')


            if skip_list and tsdb_skip_list:
                self.red_execute_expression(insert(ENRICHED_MUSIC_SKIP).values(skip_list))
                self.ts_execute_expression(dialects.postgresql.insert(ENRICHED_MUSIC_SKIP).values(tsdb_skip_list))
                print('Data Successfully inserted in music skips tables')

        except Exception as e:
            logging.error("Failed to insert enriched music: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to insert enriched music: {}".format(self.bot_name, e))
            return []
        
    def tracks_bulk_insert(self, tracks, tsdb_tracks):
        try:
            if not (tracks and tsdb_tracks):
                return
            insert_list = []
            popularity_score = []
            popularity_score_ts = []
            checking_track_id = []
            db_track_id = []
            final_insert_list = []
            for track_id, data in tracks.items():
                checking_track_id.append(track_id)
                popularity_score.append({
                    'spotify_track_id': track_id,
                    'popularity_score': data.get('popularity_score'),
                    'occurred_at': datetime.utcnow()
                })
            for track_id, data in tsdb_tracks.items():
                insert_list.append(data)
                popularity_score_ts.append({
                    'spotify_track_id': track_id,
                    'popularity_score': data.get('popularity_score'),
                    'occurred_at': datetime.utcnow()
                })
                
            red_session = Session(self.rdb)
            res = red_session.query(TRACK).filter(
                TRACK.spotify_track_id.in_(checking_track_id)).all()
            red_session.close()
            for obj in res:
                db_track_id.append(obj.spotify_track_id)
            for r_track_id, r_data in tracks.items():
                if r_track_id not in db_track_id:
                    final_insert_list.append(r_data)
            if final_insert_list:
                red_stmt = insert(TRACK).values(final_insert_list)
                self.red_execute_expression(red_stmt)
                print('Data Successfully inserted in tracks  tables')

            self.red_execute_expression(insert(TRACK_POPULARITY_SCORE).values(popularity_score))
            print('Data Successfully inserted in track popularity score tables')
            
            ts_stmt = dialects.postgresql.insert(TRACK).values(insert_list)
            print('Data Successfully inserted in track   tables')
            
            # TO DO - CHANGE TO UPSERT, ON CONFLICT DO UPDATE
            do_nothing = ts_stmt.on_conflict_do_nothing(
                index_elements=['spotify_track_id'])
            self.ts_execute_expression(do_nothing)
            self.ts_execute_expression(insert(TRACK_POPULARITY_SCORE).values(popularity_score_ts))
            print('Data Successfully inserted in track popularity score tables')

        except Exception as e:
            logging.error("Failed to bulk insert tracks: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to bulk insert tracks: {}".format(self.bot_name, e))
            return []

    def tracks_get_stale_set(self, amount=50):
        try:
            if amount <= 0:
                return set()

            one_week_ago = datetime.now() - timedelta(days=7)
            red_session = Session(self.rdb)
            res = red_session.query(TRACK).filter(TRACK.rehydrated_at < one_week_ago) \
                         .limit(amount).all()
            red_session.close()

            stale_set = set()
            for track in res:
                stale_set.add(track.spotify_track_id)

            return stale_set
        except Exception as e:
            logging.error("Failed to get stale artists: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to get stale artists: {}".format(self.bot_name, e))
            return []
      
    def track_bulk_update(self, tracks,tracks_ts):
        try:
            if not (tracks or tracks_ts) :
                return
            red_session = Session(self.rdb)
            ts_session = None
            if self.dual_feeding:
                ts_session = Session(self.tdb)
        
            bulk_insert = []
            for track_id, data in tracks.items():
                bulk_insert.append({
                    "spotify_track_id": track_id,
                    "popularity_score": data.get("popularity_score"),
                    "occurred_at": datetime.utcnow(),
                })

                # Always update Redshift
                red_session.query(TRACK).filter(
                    TRACK.spotify_track_id == track_id
                ).update({
                    "popularity_score": data.get("popularity_score"),
                    "updated_at": datetime.utcnow(),
                    "rehydrated_at": datetime.utcnow(),
                })

                # Update Timescale only if enabled
                if ts_session:
                    ts_session.query(TRACK).filter(
                        TRACK.spotify_track_id == track_id
                    ).update({
                        "popularity_score": data.get("popularity_score"),
                        "updated_at": datetime.utcnow(),
                        "rehydrated_at": datetime.utcnow(),
                    })

            red_session.commit()
            red_session.close()

            if ts_session:
                ts_session.commit()
                ts_session.close()

            self.red_execute_expression(insert(TRACK_POPULARITY_SCORE).values(bulk_insert))
            self.ts_execute_expression(insert(TRACK_POPULARITY_SCORE).values(bulk_insert))
            print('Data Successfully updated in tracks and inserted track popularity score  tables')
            
        except Exception as e:
            logging.error("Failed to update tracks: {}".format(e))
            send_slack_message("❌ Alert!: {}\nFailed to update tracks: {}".format(self.bot_name, e))
