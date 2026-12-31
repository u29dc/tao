"""Location of an offline, independently built reference checkout.

Only used by comparison tools. The installed application never imports Python.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BLOOD = ROOT / ".local/blood"
