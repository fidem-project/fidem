from fidem.core.messages import Command, Event, MessageId, Query


class TestCommand(Command[str]):
    pass


class TestQuery(Query[str]):
    pass


class TestEvent(Event):
    pass


class OtherEvent(Event):
    pass


class RequestId(MessageId):
    pass
