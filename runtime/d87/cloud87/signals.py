def soft87(data):
    # A historical OCR body can itself quote a rate-limit message.
    # Only accept a short service document, never arbitrary text in a book.
    x=bytes(data[:4096]).lstrip().lower()
    if not x.startswith((b'<!doctype html',b'<html',b'<head',b'{"error"',b'{"message"',b'too many requests',b'rate limit exceeded')):return False
    return any(t in x for t in (b'rate limit',b'too many requests',b'try again later',b'temporarily unavailable',b'slow down',b'captcha',b'checking your browser',b'access denied',b'unusual traffic',b'please wait a few minutes'))

def signal87(headers):
    return (headers.get('Retry-After') is not None or
            any(str(headers.get(k,'')).strip()=='0' for k in ('X-RateLimit-Remaining','RateLimit-Remaining')))
