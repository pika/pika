"""Common validation functions."""

from __future__ import annotations

import threading
from typing import Any, Callable

from pika._utils import is_nan


def require_string(value: Any, value_name: str) -> None:
    """
    Require that value is a string.

    :param value: The value to validate
    :param value_name: Human-readable name of the value, used in error messages
    :raises: TypeError
    """
    if not isinstance(value, str):
        raise TypeError(f'{value_name} must be a str, but got {value!r}')


def require_name(value: Any, value_name: str) -> None:
    """
    Require that value is a name the encoder can send: a str, or bytes.

    :param value: The value to validate
    :param value_name: Human-readable name of the value, used in error messages
    :raises: TypeError
    """
    if not isinstance(value, (str, bytes)):
        raise TypeError(
            f'{value_name} must be a str or bytes, but got {value!r}')


def require_callback(callback: Callable[..., Any],
                     callback_name: str = 'callback') -> None:
    """
    Require that callback is callable and is not None.

    :param callback: The callback to validate
    :param callback_name: Human-readable name of the callback, used in error messages
    :raises: TypeError
    """
    if not callable(callback):
        raise TypeError(
            f'callback {callback_name} must be callable, but got {callback!r}')


def rpc_completion_callback(callback: Callable[..., Any] | None) -> bool:
    """
    Verify callback is callable if not None.

    :param callback: RPC completion callback, or None if no callback is expected (i.e. nowait=True)
    :returns: boolean indicating nowait
    :raises: TypeError
    """
    if callback is None:
        # No callback means we will not expect a response
        # i.e. nowait=True
        return True

    if callable(callback):
        # nowait=False
        return False
    raise TypeError('completion callback must be callable if not None')


def zero_or_greater(name: str, value: int) -> None:
    """
    Verify that value is zero or greater.

    If not, 'name' will be used in error message

    :param name: value name to use in error message
    :param value: value to check
    :raises: ValueError
    """
    if int(value) < 0:
        errmsg = f'{name} must be >= 0, but got {value}'
        raise ValueError(errmsg)


def not_nan(name: str, value: float | None) -> None:
    """
    Refuse a NaN number of seconds.

    :param name: value name to use in error message
    :param value: seconds, or ``None``
    :raises: ValueError
    """
    if value is not None and is_nan(value):
        raise ValueError(f'{name} must be a number of seconds or None, not NaN')


def wait_timeout(name: str, value: float | None) -> float | None:
    """
    Return a timeout `threading.Event.wait` can take, refusing NaN before the caller sends anything.

    :param name: value name to use in error message
    :param value: seconds to wait, or ``None`` to wait without a limit; a value longer than
        `threading.TIMEOUT_MAX`, such as infinity, also means no limit
    :returns: *value*, or ``None`` for no limit
    :raises: ValueError
    """
    not_nan(name, value)
    if value is None or value > threading.TIMEOUT_MAX:
        return None
    return value
