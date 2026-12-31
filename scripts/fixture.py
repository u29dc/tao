"""Recreate the exact Blood control corpus in a new, private directory."""

import sys
from pathlib import Path

from control import BLOOD

sys.path.insert(0, str(BLOOD / "scripts"))
import scale

if __name__ == "__main__":
    root = Path(sys.argv[1]).resolve()
    root.mkdir(mode=0o700, exist_ok=False)
    scale.generate(root, scale.names(int(sys.argv[2])))
