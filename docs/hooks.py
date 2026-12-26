"""MkDocs hook: a guide is called "Guide" in the menu of its level, but its
browser tab and the page's header should say which one it is."""

import re


def on_page_markdown(markdown, page, **_):
    heading = re.match(r"\s*# (.+)", markdown)
    if page.title == "Guide" and heading:
        page.meta["title"] = heading[1]
