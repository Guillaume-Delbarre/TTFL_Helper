from nba_api.stats.endpoints import scheduleleaguev2
from src.utils.cache import save_to_cache, load_from_cache


schedule = scheduleleaguev2.ScheduleLeagueV2(
                season="2026-27",
                league_id="00"  # NBA
            ).get_data_frames()[0]

schedule = schedule.select("homeTeam_teamId", "homeTeam_teamTricode", "awayTeam_teamId",
                            "awayTeam_teamTricode", "gameDate", "gameId")
print(schedule)

save_to_cache(schedule, "schedule_test.json")
