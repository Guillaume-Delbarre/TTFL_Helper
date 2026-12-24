import pandas as pd
from datetime import datetime, timedelta

from src.utils.config import NBA_SEASON
from src.api.nba_client import NBAClient
from src.models.player import Player
from src.utils.logger import logger

class TTFLHelper:
    """Classe principale pour gérer la logique TTFL : récupération des données, calcul des scores, et affichage."""

    def __init__(self,season: str = NBA_SEASON):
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

        for player_data in players_data:
            player_id = player_data["id"]
            name = player_data.get("full_name", "") 
            self.players[player_id] = Player(player_id=player_id, name=name)
            logger.debug(f"Joueur {player_id} ({name}) initialisé.")

        # Récupère les matchs et les stats
        logger.info("Chargement des matchs...")
        games_df = self.client.get_all_played_games()
        logger.info(f"Nombre de matchs récupérés : {len(games_df)}")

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

    def get_top_players(self, n_games: int = -1, top_n: int = 10) -> List[Dict] :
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

        if n_games == -1 :
            detail = "(sur tous les matchs de la saison)"
        else :
            detail = f"(sur les {n_games} derniers matchs)"
        print(f"\n🏀 Top {top_n} joueurs par moyenne TTFL {detail} 🏀\n")
        print(f"{'Rang':<5} | {'Joueur':<25} | {'Moyenne TTFL':<12}")
        print("-" * 55)

        for idx, player_data in enumerate(top_players, 1):
            player = player_data["player"]
            avg_ttfl = player_data["avg_ttfl"]
            player_name = f"{player.name}"

            print(f"{idx:<5} | {player_name:<25} | {avg_ttfl:<12.2f}")

    def get_players_for_date(self, date: str) -> List[Dict]:
        """Récupère les joueurs des équipes qui jouent à une date donnée, triés par moyenne TTFL.

        Args:
            date: Date au format YYYY-MM-DD.

        Returns:
            List[Dict]: Liste de dictionnaires avec les infos des joueurs et leur moyenne TTFL.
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

        # Récupère les IDs des équipes qui jouent ce jour-là
        team_ids = set()
        for _, game in games_on_date.iterrows():
            team_ids.add(game["homeTeam_teamId"])
            team_ids.add(game["awayTeam_teamId"])

        # Récupère les joueurs des équipes qui jouent ce jour-là
        players_for_date = []
        for player_id, player in self.players.items():
            if player.team_id in team_ids:
                avg_ttfl = player.calculate_moving_average_ttfl(n_games=-1)  # Moyenne sur toute la saison
                players_for_date.append({
                    "player_id": player_id,
                    "player": player,
                    "avg_ttfl": avg_ttfl,
                })

        # Trie par moyenne TTFL décroissante
        players_for_date.sort(key=lambda x: x["avg_ttfl"], reverse=True)

        return players_for_date

    def display_players_for_date(self, date: str = None, n_days: int = 7) -> None:
        """Affiche les 10 meilleurs joueurs pour chaque jour dans une plage de dates.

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
            print(f"{'Rang':<5} | {'Joueur':<25} | {'Moyenne TTFL':<12}")
            print("-" * 55)

            for idx, player_data in enumerate(top_10_players, 1):
                player = player_data["player"]
                avg_ttfl = player_data["avg_ttfl"]
                player_name = f"{player.name}"

                print(f"{idx:<5} | {player_name:<25} | {avg_ttfl:<12.2f}")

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