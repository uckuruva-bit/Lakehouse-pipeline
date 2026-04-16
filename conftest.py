"""
conftest.py
-----------
Adds src/ to sys.path so all test imports resolve without installing the package.
pytest picks this file up automatically from the project root.
"""
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))
