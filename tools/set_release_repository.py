"""Embed the repository of the actual GitHub Actions checkout in a release build."""
import argparse
from pathlib import Path
import re


def configure(root: Path, repository: str) -> None:
    if not re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?/ofd-ya-fiscal-docs', repository):
        raise ValueError('Expected the actual GitHub owner/ofd-ya-fiscal-docs repository')
    path = root / 'version.py'
    source = path.read_text(encoding='utf-8')
    source, count = re.subn(r'^RELEASE_REPOSITORY = "[^"\r\n]*"$',
                           f'RELEASE_REPOSITORY = "{repository}"', source, flags=re.M)
    if count != 1:
        raise ValueError('Expected exactly one release repository constant')
    path.write_text(source, encoding='utf-8')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repository', required=True)
    configure(Path(__file__).resolve().parents[1], parser.parse_args().repository)
