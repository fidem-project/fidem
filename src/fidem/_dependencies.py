from collections.abc import AsyncGenerator

from fidem.core.di.core import DependencyName
from fidem.core.di.effects import EffectDependencyDef

__all__ = [
    "instance",
]


def instance[DependencyT](
    value: DependencyT,
    *,
    name: DependencyName = "",
    type: object = None,
) -> EffectDependencyDef[DependencyT]:
    """Declares a ready object as a dependency of the application, nothing closes it.

    The path of the class of the object is the name and the class is the type of the dependency unless they are set.
    """

    async def factory() -> AsyncGenerator[DependencyT]:
        yield value

    value_class = value.__class__
    return EffectDependencyDef(
        name=name or f"{value_class.__module__}.{value_class.__qualname__}",
        factory=factory,
        type=value_class if type is None else type,
    )
