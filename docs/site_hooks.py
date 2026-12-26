"""Links from the docs to code work on GitHub as they are; on the site they must point at GitHub."""
import posixpath
import re

BLOB = "https://github.com/Vartika222/chronos/blob/main/"


def on_page_markdown(markdown, page, **_):
    def fix(m):
        path = posixpath.normpath(posixpath.join("docs", posixpath.dirname(page.file.src_uri), m[1]))
        return m[0] if path.startswith("docs/") else f"]({BLOB}{path})"

    return re.sub(r"\]\((\.\./[^)]+)\)", fix, markdown)
