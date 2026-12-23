"""Keep pytest runs off the production /data volume.

Several modules default DATABASE_PATH to /data/agent.db. Test modules that set
their own temporary DATABASE_PATH before importing still win only if they are
imported first, so provide a temporary default for the whole session.
"""
import os
import tempfile

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.mkdtemp(prefix="kashi-pytest-")
    os.environ["DATABASE_PATH"] = os.path.join(_TMP, "agent.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP, "bounty"))
