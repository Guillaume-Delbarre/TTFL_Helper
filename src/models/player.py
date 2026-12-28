from datetime import datetime
from typing import Dict, List, Optional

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
        """Initialise un joueur avec son id, son nom, son équipe et d'autres informations.

        Args:
            player_id: ID unique du joueur utilisé par l'API.
            name: Nom complet du joueur.
            team_id: ID de l'équipe du joueur.
            team_abbreviation: Abréviation de l'équipe (ex: "LAL").
            team_name: Nom complet de l'équipe (ex: "Los Angeles Lakers").
            position: Poste du joueur (ex: "F", "G", "C").
            jersey_number: Numéro de maillot du joueur.
        """
        self.player_id = player_id
        self.name = name
        self.team_id = team_id
        self.team_abbreviation = team_abbreviation
        self.team_name = team_name
        self.position = position
        self.jersey_number = jersey_number
        self.stats: List[Dict] = []
        self.scores: List[float] = []
        self.is_sorted = True


    def add_ttfl_score(self, game_stats: Dict):
        """Calcule le score TTFL pour un match donné, et l'ajoute au score du joueur

        Args:
            game_stats: Dictionnaire des stats du joueur pour le match
                Ex: {"points": 25, "reboundsTotal": 2, "assists": 11, "steals": 1, ...}
        """
        score = (
            game_stats.get("points", 0) +
            game_stats.get("reboundsTotal", 0) +
            game_stats.get("assists", 0) +
            game_stats.get("steals", 0) +
            game_stats.get("blocks", 0) +
            2*game_stats.get("fieldGoalsMade", 0) +
            2*game_stats.get("threePointersMade", 0) +
            2*game_stats.get("freeThrowsMade", 0) -
            (game_stats.get("turnovers", 0) +
             game_stats.get("fieldGoalsAttempted", 0) +
             game_stats.get("threePointersAttempted", 0) +
             game_stats.get("freeThrowsAttempted", 0))
        )
        self.stats.append(game_stats)
        self.scores.append(score)
        self.is_sorted = False

    def sort_scores(self):
        """Trie les listes `stats` et `scores` par ordre chronologique (date du match)."""
        if self.is_sorted or not self.stats:
            return

        # Extraire les dates et les indices associés
        date_index_pairs = []
        for idx, game_stats in enumerate(self.stats):
            game_date_str = game_stats.get("GAME_DATE", None)
            if game_date_str:
                try:
                    # Convertir la date en objet datetime pour le tri
                    game_date = datetime.strptime(game_date_str, "%Y-%m-%d")
                    date_index_pairs.append((game_date, idx))
                except ValueError:
                    # Si la date n'est pas au bon format, on ignore ce match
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

    def calculate_moving_average_ttfl(self, n_games: int = 5) -> float:
        """Calcule la moyenne TTFL sur les N derniers matchs.

        Args:
            n_games: Nombre de matchs à prendre en compte
                Si n_games = -1 alors prendre tous les matchs joués
        
        Returns:
            float: Moyenne des scores TTFL
        """

        if not self.scores:
            return 0.0
        elif n_games == -1:
            return sum(self.scores) / len(self.scores)
        else:
            if not self.is_sorted :
                self.sort_scores()
            return sum(self.scores[-n_games:]) / min(len(self.scores), n_games)