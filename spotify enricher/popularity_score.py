import logging
import schedule
import time
import threading


class POPULARITY_SCORE:
    def __init__(self, db, spotify):
        self.db = db
        self.spotify = spotify
        schedule.every(60).seconds.do(self.artist_update)
        self.run_scheduler()

    def artist_update(self):
        try:
            artists = self.db.artists_get_stale()

            # Returning if under 50 to optimize API calls
            if len(artists) < 50:
                return

            # Splits the list into chunks of 50
            artists_list = [artists[i:i + 50]
                            for i in range(0, len(artists), 50)]

            for artist_chunk in artists_list:
                artist_ids = []
                for artist in artist_chunk:
                    artist_ids.append(artist.spotify_artist_id)
                artist_info = self.spotify.get_bulk_spotify_artist_info(
                    artist_ids)
                self.db.artist_bulk_update(artist_info)
        except Exception as e:
            logging.error("Failed to update stale artists: {}".format(e))

    def run_scheduler(self):
        # Start the scheduler in a separate thread
        scheduler_thread = threading.Thread(target=self._scheduler_loop)
        # Allows the thread to exit when the main program does
        scheduler_thread.daemon = True
        scheduler_thread.start()

    def _scheduler_loop(self):
        while True:
            schedule.run_pending()
            time.sleep(1)
