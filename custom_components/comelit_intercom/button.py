"""Momentary actions for the local monitor."""

from homeassistant.components.button import ButtonEntity
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import ComelitConfigEntry
from .const import DOMAIN
from .coordinator import ComelitDataUpdateCoordinator
from .entity import ComelitEntity
from .opener import Opener, Outcome, openers


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ComelitConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Create a button per physical relay and one for inbound audio."""
    coordinator = entry.runtime_data
    async_add_entities([ComelitAnswerDoorbellButton(coordinator), *_buttons(coordinator)])


class OpenButton(ComelitEntity, ButtonEntity):
    """Request a pulse without claiming to know the gate position."""

    def __init__(self, coordinator: ComelitDataUpdateCoordinator, target: Opener, name: str) -> None:
        super().__init__(coordinator)
        self._target = target
        self._attr_unique_id = _identifier(coordinator, target)
        self._attr_translation_placeholders = {"name": name}

    _attr_translation_key = "open"

    @property
    def available(self) -> bool:
        """A renamed relay remains valid while a missing or ambiguous one does not."""
        return super().available and self._target in openers(self.coordinator.vip_config)

    async def async_press(self) -> None:
        """Report uncertainty so automations cannot mistake submission for success."""
        outcome = await self.coordinator.async_open(self._target)

        if outcome is not Outcome.ACKNOWLEDGED:
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key=outcome.value)


class ComelitAnswerDoorbellButton(ComelitEntity, ButtonEntity):
    """Start audio for an existing inbound call."""

    def __init__(self, coordinator: ComelitDataUpdateCoordinator) -> None:
        super().__init__(coordinator)
        self._attr_unique_id = f"{coordinator.entry.unique_id}_answer_doorbell"

    _attr_translation_key = "answer"

    async def async_press(self) -> None:
        """Request talk-back for the current caller."""
        await self.coordinator.async_answer_inbound()


def _buttons(coordinator: ComelitDataUpdateCoordinator) -> list[OpenButton]:
    return [OpenButton(coordinator, target, name) for target, name in openers(coordinator.vip_config).items()]


def _identifier(coordinator: ComelitDataUpdateCoordinator, target: Opener) -> str:
    return f"{coordinator.entry.unique_id}_{target.kind}_{target.address}_{target.output}"
