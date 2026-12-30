import requests
from contextlib import contextmanager
from contextvars import ContextVar

_browser = ContextVar("source_browser", default=None)


@contextmanager
def browser_transport(page):
    """APIのURLをChromiumで開き、生の応答を既存パーサーへ渡す。"""
    if page is None:
        raise ValueError("Playwright page がありません")
    token = _browser.set(page)
    try:
        yield
    finally:
        _browser.reset(token)


def get(url, *, params=None, headers=None, timeout=30, allow_redirects=True):
    page = _browser.get()
    if page is None:
        if params is None:
            return requests.get(url, headers=headers, timeout=timeout, allow_redirects=allow_redirects)
        return requests.get(url, params=params, headers=headers, timeout=timeout,
                            allow_redirects=allow_redirects)
    return browser_get(page, url, params, timeout)


def browser_get(page, url, params, timeout):
    target = requests.Request("GET", url, params=params).prepare().url
    def only_main(route):
        if route.request.is_navigation_request() and route.request.url == target:
            route.continue_()
        else:
            route.abort()

    try:
        page.route("**/*", only_main)
        raw = page.goto(target, wait_until="commit", timeout=timeout * 1000)
        if raw is None or raw.url != target or raw.request.redirected_from is not None:
            raise requests.RequestException("URL不一致/転送")
        response = requests.Response()
        response.url = raw.url
        response.status_code = raw.status
        response.headers.update(raw.headers)
        response.encoding = "utf-8"
        response._content = raw.body()
        return response
    except Exception as exc:
        raise requests.RequestException(f"ブラウザ取得失敗 {exc}") from exc
    finally:
        page.unroute("**/*", only_main)
