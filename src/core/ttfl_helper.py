import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Optional

from src.utils.config import NBA_SEASON
from src.api.nba_client import NBAClient
from src.models.player import Player
from src.utils.logger import logger

class TTFLHelper:
    """Classe principale pour gérer la logique TTFL : récupération des données, calcul des scores, et affichage."""

    def __init__(self, season: str = NBA_SEASON):
        """
        Initialise le helper TTFL.

        Args:
            season: Saison NBA (ex: "2023-24").
        """
        self.season = season
        self.client = NBAClient(season=season)
        self.players: Dict[int, Player] = {}  # {player_id: Player}
        self._is_data_loaded = False

    def load_data(self) -> None:
        """Charge les joueurs, les matchs et les stats depuis l'API ou le cache."""
        if self._is_data_loaded:
            logger.info("Données déjà chargées, saut du rechargement.")
            return

        # Récupère les joueurs actifs
        logger.info("Chargement des joueurs...")
        players_data = self.client.get_all_players()
        logger.info(f"Nombre de joueurs récupérés : {len(players_data)}")

        # Initialise les joueurs
        for player_data in players_data:
            player_id = player_data["id"]
            name = player_data.get("full_name", "")
            team_id = player_data.get("team_id")
            team_abbreviation = player_data.get("team_abbreviation", "")
            team_name = player_data.get("team_name", "")
            position = player_data.get("position", "")
            jersey_number = player_data.get("jersey_number", "")

            self.players[player_id] = Player(
                player_id=player_id,
                name=name,
                team_id=team_id,
                team_abbreviation=team_abbreviation,
                team_name=team_name,
                position=position,
                jersey_number=jersey_number,
            )
            logger.debug(f"Joueur {player_id} ({name}) initialisé avec l'équipe {team_id}.")

        # Récupère tous les matchs joués
        logger.info("Chargement des matchs...")
        games_df = self.client.get_all_played_games()
        logger.info(f"Nombre de matchs récupérés : {len(games_df)}")

        # Crée un dictionnaire pour mapper les team_id aux dates des matchs
        team_games = {}
        for _, game in games_df.iterrows():
            game_date = game["GAME_DATE"]
            home_team_id = game["TEAM_ID"]  # TEAM_ID est l'équipe à domicile

            # Ajoute la date du match pour l'équipe à domicile
            if home_team_id not in team_games:
                team_games[home_team_id] = set()
            team_games[home_team_id].add(game_date)

            # Pour l'équipe à l'extérieur, on utilise la colonne MATCHUP pour extraire l'abréviation
            # Exemple : "LAL @ DEN" -> l'équipe à l'extérieur est "LAL"
            matchup = game["MATCHUP"]
            if " @ " in matchup:
                away_team_abbreviation = matchup.split(" @ ")[0]
                # On doit convertir l'abréviation en team_id
                # Pour cela, on peut utiliser un dictionnaire de correspondance abréviation -> team_id
                # ou récupérer les team_id depuis l'API teams.get_teams()
                pass  # On va gérer cela plus bas

        # Récupère la liste des équipes pour mapper les abréviations aux team_id
        from nba_api.stats.static import teams
        nba_teams = teams.get_teams()
        team_abbreviation_to_id = {team["abbreviation"]: team["id"] for team in nba_teams}

        # Re-parcourir les matchs pour ajouter les dates des matchs pour les équipes à l'extérieur
        for _, game in games_df.iterrows():
            game_date = game["GAME_DATE"]
            matchup = game["MATCHUP"]
            if " @ " in matchup:
                away_team_abbreviation = matchup.split(" @ ")[0]
                away_team_id = team_abbreviation_to_id.get(away_team_abbreviation)
                if away_team_id:
                    if away_team_id not in team_games:
                        team_games[away_team_id] = set()
                    team_games[away_team_id].add(game_date)

        # Ajoute les dates des matchs de l'équipe pour chaque joueur
        for player_id, player in self.players.items():
            if player.team_id in team_games:
                player.team_games_dates = team_games[player.team_id]
                logger.debug(f"Joueur {player_id} : {len(player.team_games_dates)} matchs d'équipe enregistrés.")

        # Ajoute les stats des joueurs pour chaque match
        for _, game in games_df.iterrows():
            game_id = game["GAME_ID"]
            game_date = game["GAME_DATE"]
            logger.debug(f"Traitement du match {game_id}...")

            # Récupère les stats du match
            stats_df = self.client.get_game_stats(game_id)
            if stats_df is None:
                logger.warning(f"Aucune stat trouvée pour le match {game_id}.")
                continue

            # Ajoute les stats aux joueurs
            for _, player_stats in stats_df.iterrows():
                player_id = player_stats["personId"]
                if player_id in self.players:
                    # Ajoute l'ID du match et la date aux stats pour le tri
                    player_stats_dict = player_stats.to_dict()
                    player_stats_dict["GAME_DATE"] = game_date
                    player_stats_dict["GAME_ID"] = game_id
                    self.players[player_id].add_ttfl_score(player_stats_dict)
                    logger.debug(f"Stats ajoutées pour le joueur {player_id} (match {game_id}).")

        self._is_data_loaded = True
        logger.info("Données chargées avec succès.")

    def get_top_players(self, n_games: int = -1, top_n: int = 10) -> List[Dict]:
        """
        Récupère les meilleurs joueurs classés par moyenne TTFL sur les N derniers matchs.

        Args:
            n_games: Nombre de matchs à considérer pour la moyenne.
            top_n: Nombre de joueurs à retourner.

        Returns:
            List[Dict]: Liste de dictionnaires avec les infos des joueurs et leur moyenne TTFL.
        """
        if not self._is_data_loaded:
            self.load_data()

        # Calcule la moyenne TTFL pour chaque joueur
        players_with_avg = []
        for player_id, player in self.players.items():
            avg_ttfl = player.calculate_moving_average_ttfl(n_games=n_games)
            players_with_avg.append({
                "player_id": player_id,
                "avg_ttfl": avg_ttfl,
                "player": player,
            })

        # Trie par moyenne TTFL décroissante
        players_with_avg.sort(key=lambda x: x["avg_ttfl"], reverse=True)

        # Retourne les top N joueurs
        return players_with_avg[:top_n]

    def display_top_players(self, n_games: int = -1, top_n: int = 10) -> None:
        """
        Affiche les meilleurs joueurs classés par moyenne TTFL.

        Args:
            n_games: Nombre de matchs à considérer pour la moyenne.
            top_n: Nombre de joueurs à afficher.
        """
        top_players = self.get_top_players(n_games=n_games, top_n=top_n)

        if not top_players:
            print("Aucun joueur trouvé.")
            return

        if n_games == -1:
            detail = "(sur tous les matchs de la saison)"
        else:
            detail = f"(sur les {n_games} derniers matchs)"
        print(f"\n🏀 Top {top_n} joueurs par moyenne TTFL {detail} 🏀\n")
        print(f"{'Rang':<5} | {'Joueur':<25} | {'Équipe':<10} | {'Moyenne TTFL':<12}")
        print("-" * 65)

        for idx, player_data in enumerate(top_players, 1):
            player = player_data["player"]
            avg_ttfl = player_data["avg_ttfl"]
            player_name = f"{player.name}"
            team_abbreviation = player.team_abbreviation if player.team_abbreviation else "N/A"

            print(f"{idx:<5} | {player_name:<25} | {team_abbreviation:<10} | {avg_ttfl:<12.2f}")

    def get_players_for_date(self, date: str) -> List[Dict]:
        """Récupère les joueurs des équipes qui jouent à une date donnée, triés par moyenne TTFL.
        Inclut également l'équipe adverse pour chaque joueur.

        Args:
            date: Date au format YYYY-MM-DD.

        Returns:
            List[Dict]: Liste de dictionnaires avec les infos des joueurs, leur moyenne TTFL et l'équipe adverse.
        """
        if not self._is_data_loaded:
            self.load_data()

        # Récupère tous les matchs à venir
        upcoming_games_df = self.client.get_all_games()

        # Convertit la colonne gameDate en format YYYY-MM-DD
        upcoming_games_df["gameDate"] = pd.to_datetime(upcoming_games_df["gameDate"]).dt.strftime("%Y-%m-%d")

        # Filtre les matchs pour la date spécifiée
        games_on_date = upcoming_games_df[upcoming_games_df["gameDate"] == date]

        if games_on_date.empty:
            logger.warning(f"Aucun match trouvé pour la date {date}.")
            return []

        # Crée un dictionnaire pour mapper les team_id aux matchs
        # Chaque entrée contient : {team_id: {"home_or_away": "home" ou "away", "opponent_id": team_id_adverse}}
        team_to_match = {}
        for _, game in games_on_date.iterrows():
            home_team_id = game["homeTeam_teamId"]
            away_team_id = game["awayTeam_teamId"]
            home_team_abbreviation = game["homeTeam_teamTricode"]
            away_team_abbreviation = game["awayTeam_teamTricode"]

            # Pour l'équipe à domicile, l'adversaire est l'équipe à l'extérieur
            team_to_match[home_team_id] = {
                "home_or_away": "home",
                "opponent_id": away_team_id,
                "opponent_abbreviation": away_team_abbreviation,
            }

            # Pour l'équipe à l'extérieur, l'adversaire est l'équipe à domicile
            team_to_match[away_team_id] = {
                "home_or_away": "away",
                "opponent_id": home_team_id,
                "opponent_abbreviation": home_team_abbreviation,
            }

        # Récupère les joueurs des équipes qui jouent ce jour-là
        players_for_date = []
        for player_id, player in self.players.items():
            if player.team_id in team_to_match:
                match_info = team_to_match[player.team_id]
                avg_ttfl = player.calculate_moving_average_ttfl(n_games=-1)  # Moyenne sur toute la saison
                players_for_date.append({
                    "player_id": player_id,
                    "player": player,
                    "avg_ttfl": avg_ttfl,
                    "opponent_id": match_info["opponent_id"],
                    "opponent_abbreviation": match_info["opponent_abbreviation"],
                    "home_or_away": match_info["home_or_away"],
                })

        # Trie par moyenne TTFL décroissante
        players_for_date.sort(key=lambda x: x["player"].last_10_avg, reverse=True)

        return players_for_date

    def display_top_players(self, n_games: int = -1, top_n: int = 10) -> None:
        """
        Affiche les meilleurs joueurs classés par moyenne TTFL.
        Inclut les moyennes sur les 5 et 10 derniers matchs.

        Args:
            n_games: Nombre de matchs à considérer pour la moyenne.
            top_n: Nombre de joueurs à afficher.
        """
        top_players = self.get_top_players(n_games=n_games, top_n=top_n)

        if not top_players:
            print("Aucun joueur trouvé.")
            return

        if n_games == -1:
            detail = "(sur tous les matchs de la saison)"
        else:
            detail = f"(sur les {n_games} derniers matchs)"

        print(f"\n🏀 Top {top_n} joueurs par moyenne TTFL {detail} 🏀\n")
        print(f"{'Rang':<5} | {'Joueur':<25} | {'Équipe':<6} | {'5 derniers':<10} | {'10 derniers':<10} | {'Moyenne TTFL':<12}")
        print("-" * 90)

        for idx, player_data in enumerate(top_players, 1):
            player = player_data["player"]
            avg_ttfl = player_data["avg_ttfl"]
            player_name = f"{player.name}"
            team_abbreviation = player.team_abbreviation if player.team_abbreviation else "N/A"
            last_5_avg = f"{player.last_5_avg:.2f}" if player.last_5_avg else "N/A"
            last_10_avg = f"{player.last_10_avg:.2f}" if player.last_10_avg else "N/A"

            print(f"{idx:<5} | {player_name:<25} | {team_abbreviation:<6} | {last_5_avg:<10} | {last_10_avg:<10} | {avg_ttfl:<12.2f}")
    
    def display_players_for_date(self, date: str = None, n_days: int = 7) -> None:
        """Affiche les 10 meilleurs joueurs pour chaque jour dans une plage de dates.
        Inclut l'équipe du joueur, l'équipe adverse et les moyennes sur les 5 et 10 derniers matchs.

        Args:
            date: Date de début au format YYYY-MM-DD. Par défaut, aujourd'hui.
            n_days: Nombre de jours à considérer (par défaut, 7).
        """
        if date is None:
            date = datetime.now().strftime("%Y-%m-%d")

        end_date = (datetime.strptime(date, "%Y-%m-%d") + timedelta(days=n_days - 1)).strftime("%Y-%m-%d")

        logger.info(f"Affichage des joueurs pour la période du {date} au {end_date}.")

        # Récupère tous les matchs à venir
        upcoming_games_df = self.client.get_all_games()
        upcoming_games_df["gameDate"] = pd.to_datetime(upcoming_games_df["gameDate"]).dt.strftime("%Y-%m-%d")

        # Filtre les dates uniques dans la période
        dates_in_period = upcoming_games_df[
            (upcoming_games_df["gameDate"] >= date) &
            (upcoming_games_df["gameDate"] <= end_date)
        ]["gameDate"].unique()

        if len(dates_in_period) == 0:
            print(f"Aucun match trouvé entre le {date} et le {end_date}.")
            return

        # Pour chaque date, récupère les joueurs et affiche les 10 meilleurs
        for game_date in sorted(dates_in_period):
            players_for_date = self.get_players_for_date(game_date)

            if not players_for_date:
                print(f"\n📅 Aucun joueur trouvé pour le {game_date}.")
                continue

            # Prend les 10 meilleurs joueurs
            top_10_players = players_for_date[:10]

            print(f"\n📅 Top 10 joueurs pour le {game_date} 📅\n")
            print(f"{'Rang':<5} | {'Joueur':<25} | {'Équipe':<6} | {'vs':<3} | {'Adversaire':<10} | {'5 derniers':<10} | {'10 derniers':<11} | {'Moyenne TTFL':<12}")
            print("-" * 110)

            for idx, player_data in enumerate(top_10_players, 1):
                player = player_data["player"]
                avg_ttfl = player_data["avg_ttfl"]
                player_name = f"{player.name}"
                team_abbreviation = player.team_abbreviation if player.team_abbreviation else "N/A"
                opponent_abbreviation = player_data["opponent_abbreviation"]
                home_or_away = player_data["home_or_away"]
                last_5_avg = f"{player.last_5_avg:.2f}" if player.last_5_avg else "N/A"
                last_10_avg = f"{player.last_10_avg:.2f}" if player.last_10_avg else "N/A"

                # Affiche "vs" ou "@" en fonction de si le joueur est à domicile ou à l'extérieur
                vs_symbol = "vs" if home_or_away == "home" else "@"

                print(f"{idx:<5} | {player_name:<25} | {team_abbreviation:<6} | {vs_symbol:<3} | {opponent_abbreviation:<10} | {last_5_avg:<10} | {last_10_avg:<11} | {avg_ttfl:<12.2f}")

def main():
    import argparse

    parser = argparse.ArgumentParser(description="TTFL Helper - Optimiseur de choix de joueurs pour la TTFL.")
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Date de début au format YYYY-MM-DD (par défaut, aujourd'hui)."
    )
    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help="Nombre de jours à considérer (par défaut, 7)."
    )
    parser.add_argument(
        "--top",
        type=int,
        default=10,
        help="Nombre de joueurs à afficher pour la moyenne saisonnière (par défaut, 10)."
    )

    args = parser.parse_args()

    logger.info("Démarrage de TTFL Helper...")
    helper = TTFLHelper()

    if args.date or args.days != 7:
        helper.display_players_for_date(date=args.date, n_days=args.days)
    else:
        helper.display_top_players(top_n=args.top)

    logger.info("Fin de l'exécution.")

if __name__ == "__main__":
    main()