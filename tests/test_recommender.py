from common.recommender import recommend


def test_shared_preferences_rank_unseen_items_and_duplicates_do_not_bias():
    interactions = [("a", "p1"), ("b", "p1"), ("b", "p2"), ("c", "p3")]
    result = recommend(interactions + [("b", "p2")] * 5, ["p1", "p2", "p3"], 2)
    assert result["a"] == ["p2", "p3"]
    assert "p1" not in result["a"]
    assert result == recommend(interactions, ["p1", "p2", "p3"], 2)


def test_empty_and_fully_seen_catalog():
    assert recommend([], ["p1"]) == {}
    assert recommend([("a", "p1")], ["p1"]) == {"a": []}


def test_popularity_and_id_provide_deterministic_fallback():
    result = recommend([("a", "p1"), ("b", "p3")], ["p4", "p3", "p2", "p1"])
    assert result["a"] == ["p3", "p2", "p4"]
