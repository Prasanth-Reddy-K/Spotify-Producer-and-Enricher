from db.db import Database
from spotify import Spotify
db = Database()
spotify = Spotify(db)
while True:
    artist_ids = db.get_missing_artist_cover_image_ids()

    artists = spotify.get_bulk_spotify_artist_info(artist_ids)

    db.artist_bulk_update(artists)
