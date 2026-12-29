import unittest
from unittest.mock import patch

from app.automations import auditoria_routing as routing


class AuditoriaRoutingTests(unittest.TestCase):
    def test_max_30_copel_celesc_routes_to_autoconsumo(self):
        with patch.multiple(
            routing,
            AUDITORIA_ROUTING_TRIGGER_STATUS="auditoria",
            AUDITORIA_RATEIO_TRIGGER_STATUS="enviado para rateio",
            AUDITORIA_ROUTING_ONBOARDING_BLACK_LIST_ID="onboarding-autoconsumo",
            AUDITORIA_RATEIO_BLACK_LIST_ID="planejamento-autoconsumo",
            AUDITORIA_ROUTING_ONBOARDING_LIST_ID="onboarding",
            AUDITORIA_RATEIO_ONGOING_LIST_ID="ongoing",
        ):
            plan = "MAX 30% (Copel/Celesc)"
            self.assertEqual(
                routing._resolve_target_for_trigger("auditoria", plan),
                ("auditoria", "onboarding-autoconsumo"),
            )
            self.assertEqual(
                routing._resolve_target_for_trigger("enviado para rateio", plan),
                ("rateio", "planejamento-autoconsumo"),
            )

    def test_other_plan_keeps_default_routes(self):
        with patch.multiple(
            routing,
            AUDITORIA_ROUTING_TRIGGER_STATUS="auditoria",
            AUDITORIA_RATEIO_TRIGGER_STATUS="enviado para rateio",
            AUDITORIA_ROUTING_ONBOARDING_LIST_ID="onboarding",
            AUDITORIA_RATEIO_ONGOING_LIST_ID="ongoing",
        ):
            self.assertEqual(
                routing._resolve_target_for_trigger("auditoria", "Outro plano"),
                ("auditoria", "onboarding"),
            )
            self.assertEqual(
                routing._resolve_target_for_trigger("enviado para rateio", "Outro plano"),
                ("rateio", "ongoing"),
            )


if __name__ == "__main__":
    unittest.main()
