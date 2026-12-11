#!/usr/bin/env python3
"""Root entry point for the Envoy outlier ejection validator."""

from envoy_outlier_ejection_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
