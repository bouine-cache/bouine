`bouine config diff` no longer prints rows whose path is `-`.
Those rows compared the config loader's warnings, a field excluded
from serialization, and appeared whenever one side of the comparison
carried warnings (a file using deprecated keys, for example). They
named no configuration key and could not be mapped to a setting.
Fields excluded from serialization are now left out of the diff, as
the diff engine always documented.
