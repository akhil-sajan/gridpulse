"""P6.7: send one test e-mail through Gmail SMTP from serverless compute. Job script.

    email_check.py <repo_root>

Uses the same send_email() as the agent and prints which port worked or why not.
"""

from __future__ import annotations

import sys

repo_root = sys.argv[1]
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)
sys.argv = [sys.argv[0], repo_root, "gridpulse_dev", "0"]  # run_diagnosis reads argv

from databricks.sdk import WorkspaceClient  # noqa: E402

from src.agent.run_diagnosis import send_email  # noqa: E402

send_email(
    WorkspaceClient(),
    "[GridPulse TEST] ops agent e-mail check",
    "If you can read this, the ops agent can e-mail its diagnoses.\n",
)
print("test e-mail sent")
