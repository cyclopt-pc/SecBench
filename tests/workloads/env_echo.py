"""Prints environment variables for env_vars pass-through testing."""
import os
print(f"MY_VAR={os.environ.get('MY_VAR', 'MISSING')}")
print(f"MY_NUM={os.environ.get('MY_NUM', 'MISSING')}")
