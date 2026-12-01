"""Check real local page, asset and fragment destinations before publication.

Run from the repository root with: python tools/validate_site.py
Uses only Python's standard library. External websites are not crawled.
"""
from collections import Counter
from html.parser import HTMLParser
import json
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit

ROOT = Path(__file__).resolve().parents[1]


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__(convert_charrefs=True)
        self.path = path
        self.ids = []
        self.links = []
        self.legacy_json = ''
        self.in_legacy = False
        self.feed(path.read_text(encoding='utf-8'))

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if 'id' in attrs:
            self.ids.append(attrs['id'])
        for attribute in ('href', 'src'):
            if attrs.get(attribute):
                self.links.append(attrs[attribute])
        if tag == 'script' and attrs.get('id') == 'legacy-routes':
            self.in_legacy = True

    def handle_endtag(self, tag):
        if tag == 'script':
            self.in_legacy = False

    def handle_data(self, data):
        if self.in_legacy:
            self.legacy_json += data


def main():
    paths = [ROOT / 'index.html', *sorted((ROOT / 'bigdata').rglob('index.html'))]
    pages = {p.resolve(): Page(p) for p in paths}
    errors = []
    local_count = 0
    legacy_count = 0
    for path, page in pages.items():
        relative = path.relative_to(ROOT)
        duplicates = [ident for ident, count in Counter(page.ids).items() if count > 1]
        if duplicates:
            errors.append(f'{relative}: duplicate IDs: {duplicates}')
        targets = list(page.links)
        if page.legacy_json:
            try:
                mapping = json.loads(page.legacy_json)
                targets += list(mapping.values())
                legacy_count += len(mapping)
            except (TypeError, ValueError) as error:
                errors.append(f'{relative}: invalid legacy map: {error}')
        for raw in targets:
            parts = urlsplit(raw)
            if parts.scheme or parts.netloc:
                continue
            resolved = urlsplit(urljoin('/' + relative.as_posix(), raw))
            destination = (ROOT / unquote(resolved.path).lstrip('/')).resolve()
            if not destination.is_relative_to(ROOT):
                errors.append(f'{relative}: destination outside site: {raw}')
                continue
            if destination.is_dir():
                destination /= 'index.html'
            local_count += 1
            if not destination.is_file():
                errors.append(f'{relative}: missing target: {raw}')
                continue
            if resolved.fragment and destination.suffix == '.html':
                if destination not in pages:
                    pages[destination] = Page(destination)
                if unquote(resolved.fragment) not in pages[destination].ids:
                    errors.append(f'{relative}: missing fragment: {raw}')
    if errors:
        print('\n'.join(errors))
        raise SystemExit(f'FAILED: {len(errors)} broken destinations or page errors')
    print(f'PASS: {len(pages)} pages; {local_count} local destinations; {legacy_count} preserved bookmarks.')


if __name__ == '__main__':
    main()
