from __future__ import annotations

from collections.abc import Callable, Hashable
from typing import Any, ClassVar, Self, cast

from scm.helpers import exec_provider_fn
from scm.types import ALL_INSTALLATION_PROTOCOLS, ALL_PROTOCOLS, ApiClient, InstallationProvider, Provider, Referrer


def _protocol_attrs(proto: object) -> tuple[str, ...]:
    """Return the runtime protocol attribute names used for capability detection."""
    return cast(tuple[str, ...], getattr(proto, "__protocol_attrs__", ()))


def _facade_type_for_provider_class(cls: type[BaseFacade], provider_cls: type[ApiClient]) -> type[BaseFacade]:
    """Build (and cache) one facade subclass per implementation class."""
    methods: dict[str, Any] = {}
    for proto in cls.protocols:
        protocol_attrs = _protocol_attrs(proto)
        if all(hasattr(provider_cls, attr) for attr in protocol_attrs):
            for attr in protocol_attrs:
                if attr not in methods:
                    method = cls.delegator(attr)
                    method.__name__ = attr
                    methods[attr] = method
    return type(f"FacadeFor{provider_cls.__name__}", (cls,), methods)


class BaseFacade[P: ApiClient]:
    # `Facade` itself declares no capability methods, so MyPy rejects direct
    # calls like `facade.create_issue_comment()` and forces `isinstance` guards.
    #
    # At construction time __new__ builds a private subclass that has exactly
    # the methods supported by `impl` as real class-body attributes.  Python
    # 3.12+ runtime_checkable isinstance() checks look at the class body, not
    # __getattr__, so this is what makes `isinstance(facade, protocol)` work.
    #
    # After the isinstance guard MyPy narrows `facade` to `Facade & Protocol`
    # and statically validates method calls.
    protocols: ClassVar[tuple[type, ...]]
    provider: P

    def __new__(
        cls,
        provider: P,
        *,
        referrer: Referrer = "shared",
        record_count: Callable[[str, int, dict[str, str]], None],
    ) -> Self:
        return cls.init_scoped_facade(provider)

    def __init__(
        self,
        provider: P,
        *,
        referrer: Referrer = "shared",
        record_count: Callable[[str, int, dict[str, str]], None],
    ) -> None:
        self.provider = provider
        self.referrer = referrer
        self.record_count = record_count

    @classmethod
    def init_scoped_facade(cls, provider):
        return object.__new__(_facade_type_for_provider_class(cast(Hashable, cls), cast(Hashable, type(provider))))

    @staticmethod
    def delegator(name: str) -> Callable[..., Any]:
        """Return a method that forwards calls to self.provider.<name>."""

        def method(self: BaseFacade[ApiClient], *args: Any, **kwargs: Any) -> Any:
            return exec_provider_fn(
                self.provider,
                referrer=self.referrer,
                provider_fn=lambda: getattr(self.provider, name)(*args, **kwargs),
                record_count=self.record_count,
            )

        return method


class Facade(BaseFacade[Provider]):
    protocols = ALL_PROTOCOLS


class InstallationFacade(BaseFacade[InstallationProvider]):
    """Dispatches to a provider that's scoped to an integration rather than one of its repositories."""

    protocols = ALL_INSTALLATION_PROTOCOLS
