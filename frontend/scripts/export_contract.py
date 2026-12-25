"""Write what the frontend relies on to standard output: the API and its roles.

Both are built from the code alone: no database, broker or environment file is
read, so the result depends only on the checked-out backend.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.core.config import Settings
from app.main import create_app
from app.security.permissions import ORGANIZATION_ROLE_PERMISSIONS

if __name__ == "__main__":
    settings = Settings(_env_file=None, app_env="development", log_level="ERROR")
    contract = {
        "openapi": create_app(settings).openapi(),
        "roles": {
            role.value: sorted(permission.value for permission in permissions)
            for role, permissions in ORGANIZATION_ROLE_PERMISSIONS.items()
        },
    }
    sys.stdout.write(json.dumps(contract, sort_keys=True))
