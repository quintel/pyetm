"""Runner for listing a saved scenario's Snapshots in MyETM."""

from typing import Any, Dict, List, cast

from pyetm.clients.base_client import BaseClient
from pyetm.services.scenario_runners.base_runner import BaseRunner
from ..service_result import ServiceResult


class FetchSnapshotsRunner(BaseRunner[List[int]]):
    """
    Lists the Sessions a saved scenario has saved as Snapshots, oldest first. The history is
    capped, so the listing has a single page.

    GET /api/v4/saved_scenarios/{id}/snapshots
    """

    @staticmethod
    def run(client: BaseClient, saved_scenario_id: int, **kwargs: Any) -> ServiceResult[List[int]]:
        result = FetchSnapshotsRunner._make_myetm_request(
            client, "get", f"/saved_scenarios/{saved_scenario_id}/snapshots", **kwargs
        )
        if not result.success:
            return result
        snapshots = cast(List[Dict[str, Any]], result.data)
        return ServiceResult.ok([snapshot["scenario_id"] for snapshot in snapshots])
