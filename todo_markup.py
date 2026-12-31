"""Restricted rich text for the shared To-Do board."""
import re
from html import escape
from html.parser import HTMLParser
from urllib.parse import urlsplit


def _format_style(tag, raw):
    # Rebuild only formatting values produced by the toolbar.
    allowed = {}
    for rule in (raw or '').split(';'):
        prop, _, value = rule.partition(':')
        prop, value = prop.strip().lower(), value.strip()
        if tag in ('p','h2','h3','h4') and prop == 'text-align' and value in ('left','right','center'):
            allowed[prop] = value
        if tag != 'span':
            continue
        if prop == 'font-size' and re.fullmatch(r'(9|10|11|12|14|16|18|20|24|28|32|36)pt',value):
            allowed[prop] = value
        if prop == 'font-family':
            font = value.strip(chr(34) + chr(39))
            if font in ('Malgun Gothic','Batang','Gulim','Arial','Georgia'):
                allowed[prop] = font
        if prop == 'color':
            rgb = re.fullmatch(r'rgb\(\s*(\d{1,3}),\s*(\d{1,3}),\s*(\d{1,3})\s*\)',value)
            if rgb and max(map(int,rgb.groups())) <= 255:
                value = '#%02x%02x%02x' % tuple(map(int,rgb.groups()))
            if re.fullmatch(r'#[0-9a-fA-F]{6}',value):
                allowed[prop] = value
    return '; '.join(f'{k}: {v}' for k,v in allowed.items())


class TodoMarkup(HTMLParser):
    tags = {'span','b','strong','i','em','u','s','mark','code','p','div','br','ol','ul','li',
            'blockquote','h2','h3','h4','hr','a','table','thead','tbody','tr','th','td'}
    blocks = {'p','div','li','blockquote','h2','h3','h4','tr','br','hr'}

    def __init__(self):
        super().__init__()
        self.stack = []
        self.html = []
        self.text = []

    def handle_starttag(self, tag, attrs):
        if tag not in self.tags or len(self.stack) >= 30:
            raise ValueError('지원하지 않는 HTML 태그 또는 너무 깊은 중첩입니다.')
        if tag == 'a':
            url = (dict(attrs).get('href') or '').strip()
            try:
                parsed = urlsplit(url)
                safe = parsed.scheme in ('https','http') and parsed.hostname
            except ValueError:
                safe = False
            if not safe:
                raise ValueError('링크는 https:// 또는 http:// 주소를 입력해 주세요.')
            self.html.append(f'<a href="{escape(url, quote=True)}">')
        else:
            style = _format_style(tag, dict(attrs).get('style'))
            self.html.append(f'<{tag} style="{style}">' if style else f'<{tag}>')
        if tag in ('br','hr'):
            self.text.append('\n')
        else:
            self.stack.append(tag)

    def handle_endtag(self, tag):
        if tag in ('br','hr'):
            return
        if not self.stack or self.stack.pop() != tag:
            raise ValueError('HTML의 여는 태그와 닫는 태그 순서를 확인해 주세요.')
        self.html.append(f'</{tag}>')
        if tag in self.blocks:
            self.text.append('\n')
        elif tag in ('td','th'):
            self.text.append(' ')

    def handle_data(self, data):
        self.html.append(escape(data, quote=False))
        self.text.append(data)


def prepare_todo_detail(detail, rich):
    value = (detail or '').strip()
    if len(value) > (120000 if rich else 12000):
        raise ValueError('내용을 12,000자 이내로 입력해 주세요.')
    if not rich:
        return value, None
    parser = TodoMarkup()
    try:
        parser.feed(value)
        parser.close()
    except AssertionError as error:
        raise ValueError('HTML 형식을 확인해 주세요.') from error
    if parser.stack:
        raise ValueError('닫히지 않은 HTML 태그가 있습니다.')
    html = ''.join(parser.html)
    text = ''.join(parser.text).strip()
    if len(text) > 12000:
        raise ValueError('내용을 12,000자 이내로 입력해 주세요.')
    if len(html) > 120000:
        raise ValueError('서식이 너무 많습니다. 표 또는 서식을 줄여 주세요.')
    return text, html
