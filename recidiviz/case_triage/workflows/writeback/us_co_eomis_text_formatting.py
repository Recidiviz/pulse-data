# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2026 Recidiviz, Inc.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
# =============================================================================
"""Formats free text the way Colorado's eOMIS Supervision Contact screen posts it.

Text is transliterated to ASCII first. A rich-text field, such as the note,
takes HTML paragraphs; a text input, such as an employer name, takes the plain
transliterated text without angle brackets, which eOMIS would read as HTML tags.
"""
import html
import re
import unicodedata

_ASCII_REPLACEMENTS = str.maketrans(
    {
        "\N{HYPHEN}": "-",
        "\N{NON-BREAKING HYPHEN}": "-",
        "\N{FIGURE DASH}": "-",
        "\N{EN DASH}": "-",
        "\N{EM DASH}": "-",
        "\N{HORIZONTAL BAR}": "-",
        "\N{MINUS SIGN}": "-",
        "\N{LEFT SINGLE QUOTATION MARK}": "'",
        "\N{RIGHT SINGLE QUOTATION MARK}": "'",
        "\N{SINGLE LOW-9 QUOTATION MARK}": "'",
        "\N{SINGLE HIGH-REVERSED-9 QUOTATION MARK}": "'",
        "\N{PRIME}": "'",
        "\N{LEFT DOUBLE QUOTATION MARK}": '"',
        "\N{RIGHT DOUBLE QUOTATION MARK}": '"',
        "\N{DOUBLE LOW-9 QUOTATION MARK}": '"',
        "\N{DOUBLE HIGH-REVERSED-9 QUOTATION MARK}": '"',
        "\N{DOUBLE PRIME}": '"',
        "\N{LINE SEPARATOR}": "\n",
        "\N{PARAGRAPH SEPARATOR}": "\n",
    }
)
_LINE_BREAK_RE = re.compile(r"\r\n|\r|\n")
_WHITESPACE_RUN_RE = re.compile(r"\s+")
# eOMIS strips anything in a text input that looks like an HTML tag, so on
# training "Sons <Test>" saved as "Sons" and "A<B" lost the "<B". Removing every
# angle bracket leaves it nothing to strip.
_ANGLE_BRACKET_REMOVALS = str.maketrans({"<": None, ">": None})
# How the screen's editor posts a blank line.
_BLANK_RICH_TEXT_PARAGRAPH = "<p><br></p>"


def format_rich_text(text: str) -> str:
    """Returns text in the form the screen's rich-text editor posts it: ASCII
    only, &, < and > HTML-escaped, each line its own <p> paragraph, and each
    blank line a <p><br></p>. Leading and trailing blank lines are dropped.

    For example, "Paid 50% + fees & fines.\n\nCafé – next week" gives:

        <p>Paid 50% + fees &amp; fines.</p><p><br></p><p>Cafe - next week</p>

    with no line break between paragraphs. eOMIS shows a line break inside one
    <p> as a space. Characters with no ASCII equivalent (an emoji, say) become
    "?" rather than vanishing.
    """
    lines = _LINE_BREAK_RE.split(
        html.escape(_transliterate_to_ascii(text), quote=False).strip()
    )
    return "".join(
        f"<p>{line}</p>" if line.strip() else _BLANK_RICH_TEXT_PARAGRAPH
        for line in lines
    )


def format_plain_text(text: str) -> str:
    """Returns text in the form a text input posts it: ASCII only, with < and >
    removed, each run of whitespace, line breaks included, collapsed to one
    space, and no HTML escaping, since eOMIS stores the rest of an input's value
    literally.

    For example, "  Café  –\nO’Brien & Sons <Main St>" gives
    "Cafe - O'Brien & Sons Main St".
    """
    ascii_text = _transliterate_to_ascii(text).translate(_ANGLE_BRACKET_REMOVALS)
    return _WHITESPACE_RUN_RE.sub(" ", ascii_text).strip()


def _transliterate_to_ascii(text: str) -> str:
    """Returns text with dashes, quotes and Unicode line separators replaced by
    their ASCII equivalents, accents dropped, and any other non-ASCII character
    replaced by "?"."""
    decomposed = unicodedata.normalize("NFKD", text.translate(_ASCII_REPLACEMENTS))
    return "".join(
        character
        if character.isascii()
        else ("" if unicodedata.combining(character) else "?")
        for character in decomposed
    )
