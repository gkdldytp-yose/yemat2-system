"""Regression checks for shared and standalone Flask screens."""
import re
import unittest
from pathlib import Path

from app import create_app


class ScreenAssetsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = create_app()
        cls.app.config['TESTING'] = True

    def test_templates_compile_and_standalone_pages_allow_zoom(self):
        env = self.app.jinja_env
        for name in env.list_templates(extensions=['html']):
            with self.subTest(template=name):
                env.get_template(name)
                source = env.loader.get_source(env, name)[0]
                if '{% extends' not in source and '<html' in source.lower():
                    self.assertIn('width=device-width', source)
                    self.assertNotIn('maximum-scale=1', source)
                    self.assertNotIn('user-scalable=no', source)

    def test_local_styles_and_scripts_support_revalidation(self):
        client = self.app.test_client()
        urls = set()
        for template in (Path(self.app.root_path) / 'templates').glob('*.html'):
            source = template.read_text(encoding='utf-8')
            urls.update(re.findall(r'(?:href|src)="(/static/[^"?]+\.(?:css|js))"', source))
        self.assertIn('/static/base.js', urls)
        self.assertIn('/static/css/base.css', urls)
        for url in sorted(urls):
            with self.subTest(asset=url):
                with client.get(url) as response:
                    self.assertEqual(response.status_code, 200)
                    self.assertIn(response.mimetype, ('text/css', 'text/javascript', 'application/javascript'))
                    etag = response.headers['ETag']
                with client.get(url, headers={'If-None-Match': etag}) as cached:
                    self.assertEqual(cached.status_code, 304)


if __name__ == '__main__':
    unittest.main()
