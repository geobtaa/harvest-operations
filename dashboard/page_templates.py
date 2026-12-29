"""Fill in the templates for pages that are saved in reports/ and copied to the public site."""

from pathlib import Path

from jinja2 import Environment, FileSystemLoader, StrictUndefined
from markupsafe import Markup

ROOT = Path(__file__).resolve().parents[1]
STYLES = ("static/dashboard.css", "static/task-pages.css")
_templates = Environment(
    loader=FileSystemLoader(ROOT / "templates"),
    autoescape=True,
    trim_blocks=True,
    lstrip_blocks=True,
    undefined=StrictUndefined,
)


def render_saved_page(template: str, **values) -> str:
    """Build a page with its styles inside it, so it also works away from the dashboard."""
    styles = "\n".join((ROOT / name).read_text(encoding="utf-8") for name in STYLES)
    return _templates.get_template(template).render(styles=Markup(styles), **values)
