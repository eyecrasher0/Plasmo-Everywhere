#!/usr/bin/env python3
"""Ensure every standalone client and the backend use identical protocol sources."""
from pathlib import Path
import hashlib
import sys

root = Path(__file__).resolve().parent.parent
projects = sorted(p.parent for loader in ('fabric', 'forge', 'neoforge')
                  for p in (root / loader).glob('*/build.gradle'))
canonical = root / 'server/core/src/main'

def manifest(directory):
    return {p.relative_to(directory).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in directory.rglob('*') if p.is_file()}

expected = manifest(canonical)
errors = []
if not projects or not expected:
    errors.append('Missing standalone projects or canonical protocol sources')
for project in projects:
    actual = manifest(project / 'core/src/main')
    changed = sorted(name for name in expected.keys() | actual.keys()
                     if expected.get(name) != actual.get(name))
    if changed:
        errors.append(f'{project.relative_to(root)}: {", ".join(changed)}')
    if any((project / 'relay/src').rglob('*.java')):
        errors.append(f'{project.relative_to(root)}: stale backend sources')
if errors:
    print('\n'.join(errors), file=sys.stderr)
    sys.exit(1)
print(f'Shared protocol sources match across {len(projects)} clients and server/.')
