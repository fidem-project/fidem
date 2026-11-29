from logging import getLogger
from typing import Final

from examples.webapp.effects import SendEmailEffect
from fidem import effect_handler

__all__ = [
    "handle_send_email",
]

_logger: Final = getLogger(__name__)


# A stand-in for a mail service: the example logs the email instead of sending it.
@effect_handler
async def handle_send_email(effect: SendEmailEffect) -> None:
    _logger.info("Email to %s: %s. %s", effect.to, effect.subject, effect.text)
