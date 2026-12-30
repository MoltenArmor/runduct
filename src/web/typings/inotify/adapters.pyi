from collections.abc import Callable, Generator, Sequence

type _Event = tuple[object, list[str], str, str]

class Inotify:
    def __init__(
        self,
        paths: Sequence[str] = ...,
        block_duration_s: float = ...,
    ) -> None: ...
    def add_watch(self, path_unicode: str | bytes, mask: int = ...) -> int: ...
    def remove_watch(self, path: str | bytes, superficial: bool = ...) -> None: ...
    def event_gen(
        self,
        timeout_s: float | None = ...,
        yield_nones: bool = ...,
        filter_predicate: Callable[[_Event], bool] | None = ...,
        terminal_events: Sequence[str] = ...,
    ) -> Generator[_Event | None]: ...
