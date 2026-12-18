import html
import re

from .config import MODEL_NAME

# Корни учитывают падежные формы русских названий грейдов.
GRADES = (
    ("lead", r"(?<!\w)(?:lead|team[ -]?lead|tech[ -]?lead|лид\w*|тимлид\w*|техлид\w*|ведущ\w*)(?!\w)"),
    ("senior", r"(?<!\w)(?:senior|сень?ор\w*|старш\w*)(?!\w)"),
    ("middle", r"(?<!\w)(?:middle|mid[ -]?level|мидл\w*|средн\w*)(?!\w)"),
    ("junior", r"(?<!\w)(?:junior|jr\.?|джуниор\w*|младш\w*|стаж[её]р\w*|начинающ\w*)(?!\w)"),
)
FORMATS = (
    ("гибрид", r"(?<!\w)(?:гибрид\w*|hybrid\w*)(?!\w)"),
    ("удалённо", r"(?<!\w)(?:удал[её]н\w*|удал[её]нк\w*|дистанцион\w*|remote\w*)(?!\w)"),
    ("офис", r"(?<!\w)(?:офис\w*|office\w*|on[ -]?site)(?!\w)"),
)


def clean(value):
    return html.unescape(re.sub(r"<[^>]+>", " ", value or "")).casefold()


def match(text, rules, default):
    return next((label for label, pattern in rules if re.search(pattern, text)), default)


def classify(name, description):
    title = clean(name)
    body = clean(description)
    grade = match(title, GRADES, None) or match(body, GRADES, "unknown")
    work_format = match(title + " " + body, FORMATS, "не указано")
    return grade, work_format
