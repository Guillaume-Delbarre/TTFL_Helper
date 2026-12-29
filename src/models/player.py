from datetime import datetime
from typing import Dict, List, Optional, Set

class Player:
    def __init__(
        self,
        player_id: int,
        name: str = "",
        team_id: Optional[int] = None,
        team_abbreviation: str = "",
        team_name: str = "",
        position: str = "",
        jersey_number: str = "",
    ):
        """Initialise un joueur avec son id, son nom, son équipe et d'autres informations."""
        self.player_id = player_id
        self.name = name
        self.team_id = team_id
        self.team_abbreviation = team_abbreviation
        self.team_name = team_name
        self.position = position
        self.jersey_number = jersey_number
        self.stats: List[Dict] = []  # Stats du joueur pour chaque match
        self.scores: List[float] = []  # Scores TTFL du joueur pour chaque match
        self.team_games_dates: Set[str] = set()  # Dates des matchs de l'équipe
        self.is_sorted = True
        self.last_5_avg: float = 0.0  # Moyenne TTFL sur les 5 derniers matchs de l'équipe
        self.last_10_avg: float = 0.0  # Moyenne TTFL sur les 10 derniers matchs de l'équipe

    def add_ttfl_score(self, game_stats: Dict) -> None:
        """Calcule le score TTFL pour un match donné et l'ajoute au score du joueur.

        Args:
            game_stats: Dictionnaire des stats du joueur pour le match.
                Doit contenir "GAME_DATE" pour la date du match.
        """
        game_date = game_stats.get("GAME_DATE")
        if game_date:
            self.team_games_dates.add(game_date)

        score = (
            game_stats.get("points", 0) +
            game_stats.get("reboundsTotal", 0) +
            game_stats.get("assists", 0) +
            game_stats.get("steals", 0) +
            game_stats.get("blocks", 0) +
            2 * game_stats.get("fieldGoalsMade", 0) +
            2 * game_stats.get("threePointersMade", 0) +
            2 * game_stats.get("freeThrowsMade", 0) -
            (game_stats.get("turnovers", 0) +
             game_stats.get("fieldGoalsAttempted", 0) +
             game_stats.get("threePointersAttempted", 0) +
             game_stats.get("freeThrowsAttempted", 0))
        )
        self.stats.append(game_stats)
        self.scores.append(score)
        self.is_sorted = False

        # Met à jour les moyennes après l'ajout d'un nouveau score
        self._update_moving_averages()

    def _update_moving_averages(self) -> None:
        """Met à jour les moyennes glissantes (5 et 10 derniers matchs de l'équipe)."""
        if not self.is_sorted:
            self.sort_scores()

        # Trie les dates des matchs de l'équipe par ordre chronologique
        sorted_team_games = sorted(self.team_games_dates)

        # Crée un dictionnaire pour mapper les dates des matchs aux scores du joueur
        date_to_score = {}
        for game_stats, score in zip(self.stats, self.scores):
            game_date = game_stats.get("GAME_DATE")
            if game_date:
                date_to_score[game_date] = score

        # Calcul de la moyenne sur les 5 derniers matchs de l'équipe
        last_5_games = sorted_team_games[-5:] if len(sorted_team_games) >= 5 else sorted_team_games
        total_5 = 0.0
        for game_date in last_5_games:
            total_5 += date_to_score.get(game_date, 0.0)  # 0 si le joueur n'a pas joué ce match
        self.last_5_avg = total_5 / len(last_5_games) if last_5_games else 0.0

        # Calcul de la moyenne sur les 10 derniers matchs de l'équipe
        last_10_games = sorted_team_games[-10:] if len(sorted_team_games) >= 10 else sorted_team_games
        total_10 = 0.0
        for game_date in last_10_games:
            total_10 += date_to_score.get(game_date, 0.0)  # 0 si le joueur n'a pas joué ce match
        self.last_10_avg = total_10 / len(last_10_games) if last_10_games else 0.0

    def sort_scores(self) -> None:
        """Trie les listes `stats` et `scores` par ordre chronologique (date du match)."""
        if self.is_sorted or not self.stats:
            return

        # Extraire les dates et les indices associés
        date_index_pairs = []
        for idx, game_stats in enumerate(self.stats):
            game_date_str = game_stats.get("GAME_DATE", None)
            if game_date_str:
                try:
                    game_date = datetime.strptime(game_date_str, "%Y-%m-%d")
                    date_index_pairs.append((game_date, idx))
                except ValueError:
                    continue

        # Trier les paires (date, index) par date
        date_index_pairs.sort(key=lambda x: x[0])

        # Extraire les indices triés
        sorted_indices = [idx for (_, idx) in date_index_pairs]

        # Réorganiser `stats` et `scores` selon les indices triés
        self.stats = [self.stats[i] for i in sorted_indices]
        self.scores = [self.scores[i] for i in sorted_indices]

        # Marquer comme trié
        self.is_sorted = True

        # Met à jour les moyennes après le tri
        self._update_moving_averages()

    def calculate_moving_average_ttfl(self, n_games: int = 5) -> float:
        """Calcule la moyenne TTFL sur les N derniers matchs joués par le joueur.

        Args:
            n_games: Nombre de matchs à prendre en compte.
                Si n_games = -1, prendre tous les matchs joués.

        Returns:
            float: Moyenne des scores TTFL.
        """
        if not self.scores:
            return 0.0
        elif n_games == -1:
            return sum(self.scores) / len(self.scores)
        else:
            if not self.is_sorted:
                self.sort_scores()
            return sum(self.scores[-n_games:]) / min(len(self.scores), n_games)