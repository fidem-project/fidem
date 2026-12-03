from collections.abc import Mapping

from fidem.core import BoundFunction, DependencyKey


def bindings(function: BoundFunction) -> Mapping[str, DependencyKey]:
    """The keys of the dependencies the parameters of the function get, by the names of the parameters."""
    return {argument.parameter: argument.key for argument in function.arguments}
