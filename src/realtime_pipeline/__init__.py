from importlib.metadata import version

from realtime_pipeline.realtime_pipeline import Node, TypeCheckLevel

__all__ = ["Node", "TypeCheckLevel", "__version__"]
__version__ = version("realtime_pipeline")
