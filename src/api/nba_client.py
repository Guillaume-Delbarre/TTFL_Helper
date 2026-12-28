import pandas as pd
from datetime import datetime

from src.utils.logger import logger
from src.utils.config import NBA_SEASON, PLAYERS_JSON_PATH, GAMES_JSON_PATH, GAME_STATS_DIR, LAST_UPDATE_GAMES_FILE
from src.utils.cache import save_to_cache, load_from_cache
from nba_api.stats.endpoints import leaguegamelog, boxscoretraditionalv3, scheduleleaguev2, playerindex

class NBAClient:
    """Client pour récupérer les données NBA"""

    def __init__(self, season: str = NBA_SEASON):
        """Initialise le client NBA avec une saison spécifique.

        Args:
            season: Saison NBA (ex: "2023-24").
        """
        self.season = season
        logger.info(f"Initialisation du client NBA pour la saison {self.season}")

    def get_all_players_from_api(self) -> List[Dict]:
        """Récupère tous les joueurs actifs de la saison via l'API PlayerIndex.

        Returns:
            List[Dict]: Liste des joueurs avec leurs informations (id, nom, équipe, etc.).
        """
        logger.info("Récupération de la liste des joueurs via l'API PlayerIndex.")
        try:
            # Récupère les données des joueurs
            player_index_df = playerindex.PlayerIndex().get_data_frames()[0]

            # Convertit en liste de dictionnaires
            players_list = player_index_df.to_dict(orient="records")

            # Filtre les joueurs actifs (ROSTER_STATUS = 'Active')
            active_players = [
                {
                    "id": player["PERSON_ID"],
                    "full_name": f"{player['PLAYER_FIRST_NAME']} {player['PLAYER_LAST_NAME']}",
                    "first_name": player["PLAYER_FIRST_NAME"],
                    "last_name": player["PLAYER_LAST_NAME"],
                    "team_id": player["TEAM_ID"],
                    "team_abbreviation": player["TEAM_ABBREVIATION"],
                    "team_name": player["TEAM_NAME"],
                    "position": player["POSITION"],
                    "jersey_number": player["JERSEY_NUMBER"],
                }
                for player in players_list
                if player["ROSTER_STATUS"] == 1 and pd.notna(player["TEAM_ID"])
            ]

            return active_players
        except Exception as e:
            logger.error(f"Erreur lors de la récupération des joueurs: {e}")
            return []

    def get_all_players(self) -> List[Dict]:
        """Récupère tous les joueurs actifs de la saison (avec cache).

        Returns:
            List[Dict]: Liste des joueurs avec leurs informations (id, nom, équipe, etc.).
        """
        logger.info("Récupération de la liste des joueurs.")

        # Vérification si les joueurs sont déjà en cache
        cached_players = load_from_cache(PLAYERS_JSON_PATH)
        if cached_players is not None:
            logger.info("Joueurs chargés depuis le cache.")
            return cached_players

        # Sinon, récupère depuis l'API
        players_dict = self.get_all_players_from_api()
        save_to_cache(players_dict, PLAYERS_JSON_PATH)
        return players_dict


    def get_all_played_games_from_api(self) -> pd.DataFrame:
        """Récupère tous les matchs de la saison via l'api.
        Schéma du retour : voir src/api/schemas.py (GAME_SCHEMA).

        Returns:
            pd.DataFrame: DataFrame avec les informations sur les matchs.
        """
        logger.info("Récupération de tous les matchs de la saison via l'api")
        try :
            game_logs = leaguegamelog.LeagueGameLog(
                season=self.season,
                season_type_all_star="Regular Season"
            ).get_data_frames()[0]
            return game_logs
        except Exception as e:
            logger.error(f"Erreur lors de la récupération des joueurs: {e}")
            return pd.DataFrame()
    
    def get_all_played_games(self) -> pd.DataFrame:
        """Récupère tous les matchs de la saison (avec cache).

        Returns:
            pd.DataFrame: DataFrame avec les informations sur les matchs.
        """
        games_file = GAMES_JSON_PATH.parent / f"played_games_{self.season.replace('-', '_')}.json"
        logger.info("Récupération de tous les matchs de la saison")

        # Vérifie si le cache est à jour
        today = datetime.now().strftime("%Y-%m-%d")
        last_update = None

        if LAST_UPDATE_GAMES_FILE.exists():
            with open(LAST_UPDATE_GAMES_FILE, "r") as f:
                last_update = f.read().strip()

        # Si le cache n'est pas à jour, le supprime
        if last_update != today:
            if games_file.exists():
                games_file.unlink()
            if LAST_UPDATE_GAMES_FILE.exists():
                LAST_UPDATE_GAMES_FILE.unlink()

        # Vérification si les matchs sont déjà en cache
        cached_games = load_from_cache(games_file, as_dataframe=True)
        if cached_games is not None:
            logger.info("Matchs chargés depuis le cache.")
            return cached_games

        # Sinon, récupère depuis l'API
        else :
            games = self.get_all_played_games_from_api()
            save_to_cache(games, games_file)
            # Met à jour la date de dernière mise à jour
            with open(LAST_UPDATE_GAMES_FILE, "w") as f:
                f.write(today)
            return games

    def get_game_stats_from_api(self, game_id: str) -> Optional[pd.DataFrame]:
        """Récupère les statistiques des joueurs pour un match spécifique via l'api.
        Schéma du retour : voir src/api/schemas.py (PLAYER_GAME_STATS_SCHEMA).

        Args:
            game_id: ID du match (ex: "0022600153").

        Returns:
            Optional[pd.DataFrame]: DataFrame avec les stats des joueurs pour le match.
        """
        logger.info(f"Récupération des stats pour le match {game_id} via l'api")
        try :
            box_score = boxscoretraditionalv3.BoxScoreTraditionalV3(
                game_id=game_id
            ).get_data_frames()[0]
            return box_score
        except Exception as e:
            logger.error(f"Erreur lors de la récupération des stats pour le match {game_id}: {e}")
            return None

    def get_game_stats(self, game_id: str) -> Optional[pd.DataFrame]:
        """Récupère les statistiques des joueurs pour un match spécifique.

        Args:
            game_id: ID du match (ex: "0022600153").

        Returns:
            Optional[pd.DataFrame]: DataFrame avec les stats des joueurs pour le match.
        """
        game_stats_file = str(GAME_STATS_DIR / f"game_stats_{game_id}.json")
        logger.info(f"Récupération des stats pour le match {game_id}")

        # Vérifie si les stats sont déjà en cache
        cached_stats = load_from_cache(game_stats_file, as_dataframe=True)
        if cached_stats is not None:
            logger.info(f"Stats du match {game_id} chargées depuis le cache.")
            return cached_stats

        # Sinon, récupère depuis l'API
        else :
            box_score = self.get_game_stats_from_api(game_id=game_id)
            save_to_cache(box_score, game_stats_file)
            return box_score

    def get_all_games_from_api(self) -> pd.DataFrame:
        """Récupère tous les matchs de la saison via l'API ScheduleLeagueV2.

        Returns:
            pd.DataFrame: DataFrame avec les informations sur tous les matchs de la saison.
        """
        logger.info("Récupération de tous les matchs de la saison via l'API ScheduleLeagueV2.")

        try:
            schedule = scheduleleaguev2.ScheduleLeagueV2(
                season=self.season,
                league_id="00"  # NBA
            ).get_data_frames()[0]

            # Sélectionne uniquement les colonnes utiles
            games = schedule[["homeTeam_teamId", "homeTeam_teamTricode", "awayTeam_teamId", "awayTeam_teamTricode", "gameDate", "gameId"]]
 
            return games
        except Exception as e:
            logger.error(f"Erreur lors de la récupération des matchs: {e}")
            return pd.DataFrame()

    def get_all_games(self) -> pd.DataFrame:
        """Récupère tous les matchs de la saison (avec cache).

        Returns:
            pd.DataFrame: DataFrame avec les informations sur tous les matchs de la saison.
        """
        games_file = GAMES_JSON_PATH.parent / f"games_{self.season.replace('-', '_')}.json"
        logger.info("Récupération de tous les matchs à venir de la saison.")

        # Vérifie si les matchs sont déjà en cache
        cached_games = load_from_cache(games_file, as_dataframe=True)
        if cached_games is not None:
            logger.info("Matchs à venir chargés depuis le cache.")
            return cached_games

        # Sinon, récupère depuis l'API
        else:
            games = self.get_all_games_from_api()
            save_to_cache(games, games_file)
            return games