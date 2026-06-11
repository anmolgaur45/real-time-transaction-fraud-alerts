"""Make the service packages importable without installation.

Each service directory is a flat module folder (mounted separately into its
container), so tests add them to sys.path directly.
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for sub in ("stream_processor", "data_generator", "ml_model"):
    sys.path.insert(0, os.path.join(ROOT, sub))
