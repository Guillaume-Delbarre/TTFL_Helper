from nba_api.stats.endpoints import playerindex
from nba_api.stats.static import players
from src.utils.cache import save_to_cache, load_from_cache


print(playerindex.PlayerIndex().get_data_frames())