"""Recommendation package.

Public names are exposed lazily (PEP 562 module __getattr__) instead of being
imported eagerly. The eager imports used to pull in the whole training stack
(implicit/scipy/boto3) on every import of this package — including from
shared.db.repo, which only needs recommendations.weights. That made simple
database code depend on the full ML/S3 runtime and created a fragile circular
import. Lazy loading keeps the public API while importing submodules only when
they are actually requested.
"""

__all__ = ["RecommendationService", "load_service", "train_and_save"]

_LAZY_EXPORTS = {
    "RecommendationService": ("recommendations.service", "RecommendationService"),
    "load_service": ("recommendations.load", "load_service"),
    "train_and_save": ("recommendations.train", "train_and_save"),
}


def __getattr__(name):
    if name in _LAZY_EXPORTS:
        import importlib

        module_name, attr = _LAZY_EXPORTS[name]
        module = importlib.import_module(module_name)
        value = getattr(module, attr)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__():
    return sorted(set(globals()) | set(__all__))
