from feast import PushSource
from feast.types import String, Float64, Int64, Bool

ft_push_source = PushSource(
    name="ft_push_source",
    batch_source=None,
)
