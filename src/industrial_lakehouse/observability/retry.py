"""Bounded retry decisions for orchestration adapters."""
RETRYABLE = {"TIMEOUT", "CONNECTION_RESET", "HTTP_429", "HTTP_502", "HTTP_503", "HTTP_504"}


def retry_delay(error_code: str, attempt: int, *, max_attempts: int = 3) -> int | None:
    """Return deterministic seconds before next attempt; caller owns sleep and jitter."""
    if type(attempt) is not int or type(max_attempts) is not int:
        raise ValueError("attempts must be integers")
    if not 1 <= attempt <= max_attempts <= 10:
        raise ValueError("invalid attempt limits")
    if error_code not in RETRYABLE or attempt == max_attempts:
        return None
    return min(60, 2 ** (attempt - 1))
