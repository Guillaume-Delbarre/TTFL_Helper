import pytest
from src.models.player import Player
from src.api.nba_client import NBAClient
from src.utils.logger import logger

@pytest.fixture
def player():
    return Player(player_id=1643411)

@pytest.fixture
def client():
    return NBAClient(season="2026-27")

def test_player_initialization():
    """Vérification de l'initialisation d'un joueur"""
    player = Player(player_id=123)
    assert player.player_id == 123
    assert player.stats == []
    assert player.scores == []
    assert player.is_sorted is True

def test_add_ttfl_score(player, client):
    """Test de la fonction d'ajout de score TTFL"""
    game_stat = client.get_game_stats(game_id="0022600005")
    assert len(player.scores) == 0
    player.add_ttfl_score(game_stats=[game for game in game_stat.to_dict(orient="records") if game["personId"] == 1629656][0])
    assert len(player.scores) == 1
    assert player.scores[0] == 19

    logger.info(player.stats)

def test_sort_scores(player):
    """Test de la fonction sort_scores"""
    # Ajout de stats avec des dates non triées
    game_stats_1 = {"points": 20, "reboundsTotal": 5, "assists": 3, "GAME_DATE": "2023-10-01"}
    game_stats_2 = {"points": 30, "reboundsTotal": 8, "assists": 5, "GAME_DATE": "2023-09-01"}
    game_stats_3 = {"points": 25, "reboundsTotal": 6, "assists": 4, "GAME_DATE": "2023-09-15"}

    player.add_ttfl_score(game_stats_1)
    player.add_ttfl_score(game_stats_2)
    player.add_ttfl_score(game_stats_3)

    # Tri des scores
    player.sort_scores()

    # Vérification de l'ordre des dates
    assert player.stats[0]["GAME_DATE"] == "2023-09-01"
    assert player.stats[1]["GAME_DATE"] == "2023-09-15"
    assert player.stats[2]["GAME_DATE"] == "2023-10-01"
    assert player.is_sorted is True
