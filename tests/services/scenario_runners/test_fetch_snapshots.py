from pyetm.services.scenario_runners.fetch_snapshots import FetchSnapshotsRunner


def test_lists_the_snapshots_oldest_first(dummy_client):
    client = dummy_client({"data": [{"scenario_id": 101}, {"scenario_id": 102}], "meta": {}})

    result = FetchSnapshotsRunner.run(client, 3)

    assert result.data == [101, 102]
    assert client.calls == [("/saved_scenarios/3/snapshots", None)]


def test_lists_an_empty_history_as_an_empty_list(dummy_client):
    client = dummy_client({"data": [], "meta": {}})

    assert FetchSnapshotsRunner.run(client, 3).data == []


def test_fails_with_the_not_found_message(dummy_client):
    client = dummy_client(ValueError("404: scenario_not_found: Saved scenario not found"))

    result = FetchSnapshotsRunner.run(client, 3)

    assert result.errors == ["404: scenario_not_found: Saved scenario not found"]
