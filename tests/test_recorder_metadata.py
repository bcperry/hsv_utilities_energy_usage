"""Exercise the coordinator against the installed HA recorder validator.

Run in an environment with Home Assistant installed:
    python -m unittest discover -s tests -v
No credentials, network calls or real recorder writes are used.
"""
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from homeassistant.components.recorder.models import StatisticMeanType
from homeassistant.components.recorder import statistics as recorder_statistics
from custom_components.hsv_utilities_energy import coordinator as integration


class RecorderMetadataTests(unittest.IsolatedAsyncioTestCase):
    async def import_statistics(self, utility, data_type, unit=None, previous=None):
        start = datetime(2026, 12, 9, 12, tzinfo=timezone.utc)
        coordinator = object.__new__(integration.EnergyDataCoordinator)
        coordinator.hass = SimpleNamespace()
        coordinator._force_rebuild = False
        coordinator._cache = MagicMock()
        coordinator._cache.get_hourly_data_for_statistics.return_value = [
            {"hour_start": start, "value": 2.5}
        ]
        coordinator._cache.read_usage_data.return_value = (
            [{"unit_of_measure": unit}] if unit else []
        )
        recorder = MagicMock()
        recorder.async_add_executor_job = AsyncMock(return_value=previous or {})
        # Only the IO boundary is mocked: the real installed HA metadata and
        # timestamp validators execute before the recorder queue call.
        with (
            patch.object(integration, "get_instance", return_value=recorder),
            patch.object(recorder_statistics, "get_instance", return_value=recorder),
        ):
            await coordinator._import_utility_statistics(utility, data_type)
        recorder.async_import_statistics.assert_called_once()
        metadata, statistics, _table = recorder.async_import_statistics.call_args.args
        self.assertEqual(metadata["mean_type"], StatisticMeanType.NONE)
        self.assertTrue(metadata["has_sum"])
        self.assertEqual(metadata["source"], "hsv_utilities_energy")
        self.assertEqual(metadata["statistic_id"], f"hsv_utilities_energy:{utility.lower()}_{data_type.lower()}")
        self.assertEqual(statistics[0]["start"], start)
        return metadata, statistics

    async def test_electric_usage(self):
        metadata, rows = await self.import_statistics("ELECTRIC", "USAGE")
        self.assertEqual(metadata["unit_class"], "energy")
        self.assertEqual(metadata["unit_of_measurement"], "kWh")
        self.assertEqual(rows[0]["sum"], 2.5)

    async def test_gas_usage(self):
        metadata, _ = await self.import_statistics("GAS", "USAGE", "CCF")
        self.assertEqual(metadata["unit_class"], "volume")
        self.assertEqual(metadata["unit_of_measurement"], "CCF")

    async def test_electric_cost(self):
        metadata, _ = await self.import_statistics("ELECTRIC", "COST")
        self.assertIsNone(metadata["unit_class"])
        self.assertEqual(metadata["unit_of_measurement"], "USD")

    async def test_gas_cost(self):
        metadata, _ = await self.import_statistics("GAS", "COST")
        self.assertIsNone(metadata["unit_class"])
        self.assertEqual(metadata["unit_of_measurement"], "USD")

    async def test_unknown_gas_unit_stays_unconverted(self):
        metadata, _ = await self.import_statistics("GAS", "USAGE", "UNKNOWN")
        self.assertIsNone(metadata["unit_class"])
        self.assertEqual(metadata["unit_of_measurement"], "UNKNOWN")

    async def test_existing_cumulative_sum_is_preserved(self):
        start = datetime(2026, 12, 9, 12, tzinfo=timezone.utc)
        _, rows = await self.import_statistics(
            "ELECTRIC", "USAGE", previous={
                "hsv_utilities_energy:electric_usage": [
                    {"start": start, "sum": 100.0, "state": 2.0}
                ]
            }
        )
        self.assertEqual(rows[0]["state"], 2.5)
        self.assertEqual(rows[0]["sum"], 100.5)

    async def test_empty_cache_does_not_import(self):
        coordinator = object.__new__(integration.EnergyDataCoordinator)
        coordinator.hass = SimpleNamespace()
        coordinator._cache = MagicMock()
        coordinator._cache.get_hourly_data_for_statistics.return_value = []
        with patch.object(integration, "async_add_external_statistics") as add:
            await coordinator._import_utility_statistics("ELECTRIC", "USAGE")
        add.assert_not_called()


if __name__ == "__main__":
    unittest.main()
