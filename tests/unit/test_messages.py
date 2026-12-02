from fidem.core.effects import Effect
from tests.messages import TestCommand, TestEvent


class TestEventIter:
    def test_yields_event_itself(self) -> None:
        event = TestEvent()

        assert list(event) == [event]


class TestMessage:
    def test_is_not_effect(self) -> None:
        assert not isinstance(TestCommand(), Effect)
        assert not isinstance(TestEvent(), Effect)
