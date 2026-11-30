from flask import Blueprint, render_template, request, redirect, url_for, session, jsonify, flash
from datetime import datetime, date, timedelta
from collections import defaultdict
import calendar
import json
import math
import logging
import os
import re

from markupsafe import Markup, escape

from core import (
    admin_required,
    begin_db_transaction,
    close_db,
    commit_db,
    db_connection,
    db_transaction,
    get_db,
    get_effective_user_role,
    get_workplace,
    rows_to_dict,
    login_required,
    role_required,
    rollback_db,
    audit_log,
    WORKPLACES,
    SHARED_WORKPLACE,
    SHARED_MATERIAL_CATEGORIES,
    today_local,
    now_local,
    verify_password,
)

bp = Blueprint('production', __name__)
logger = logging.getLogger('yemat.waitress')
SCHEDULE_ADMIN_PERMISSION_MESSAGE = '해당 작업에 대한 권한이 없습니다. 관리자에게 문의 부탁드립니다.'
FIXED_PUBLIC_HOLIDAYS = {
    (1, 1): '\uC2E0\uC815',
    (3, 1): '\uC0BC\uC77C\uC808',
    (5, 5): '\uC5B4\uB9B0\uC774\uB0A0',
    (6, 6): '\uD604\uCDA9\uC77C',
    (8, 15): '\uAD11\uBCF5\uC808',
    (10, 3): '\uAC1C\uCC9C\uC808',
    (10, 9): '\uD55C\uAE00\uB0A0',
    (12, 25): '\uC131\uD0C4\uC808',
}


def _has_schedule_admin_permission(workplace=None, user=None):
    target_workplace = (workplace or get_workplace() or '').strip()
    return get_effective_user_role(user or session.get('user'), target_workplace) == 'admin'


def _require_schedule_admin_permission(workplace=None):
    if not _has_schedule_admin_permission(workplace=workplace):
        raise ValueError(SCHEDULE_ADMIN_PERMISSION_MESSAGE)


YEAR_SPECIFIC_PUBLIC_HOLIDAYS = {
    2024: {
        '2024-02-09': '\uC124\uB0A0 \uC5F0\uD734',
        '2024-02-10': '\uC124\uB0A0',
        '2024-02-11': '\uC124\uB0A0 \uC5F0\uD734',
        '2024-02-12': '\uC124\uB0A0 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2024-05-15': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0',
        '2024-09-16': '\uCD94\uC11D \uC5F0\uD734',
        '2024-09-17': '\uCD94\uC11D',
        '2024-09-18': '\uCD94\uC11D \uC5F0\uD734',
    },
    2025: {
        '2025-01-28': '\uC124\uB0A0 \uC5F0\uD734',
        '2025-01-29': '\uC124\uB0A0',
        '2025-01-30': '\uC124\uB0A0 \uC5F0\uD734',
        '2025-03-03': '\uC0BC\uC77C\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2025-05-06': '\uC5B4\uB9B0\uC774\uB0A0\u00B7\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2025-10-05': '\uCD94\uC11D \uC5F0\uD734',
        '2025-10-06': '\uCD94\uC11D',
        '2025-10-07': '\uCD94\uC11D \uC5F0\uD734',
        '2025-10-08': '\uCD94\uC11D \uB300\uCCB4\uACF5\uD734\uC77C',
    },
    2026: {
        '2026-02-16': '\uC124\uB0A0 \uC5F0\uD734',
        '2026-02-17': '\uC124\uB0A0',
        '2026-02-18': '\uC124\uB0A0 \uC5F0\uD734',
        '2026-03-02': '\uC0BC\uC77C\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2026-05-24': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0',
        '2026-05-25': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2026-08-17': '\uAD11\uBCF5\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2026-09-24': '\uCD94\uC11D \uC5F0\uD734',
        '2026-09-25': '\uCD94\uC11D',
        '2026-09-26': '\uCD94\uC11D \uC5F0\uD734',
        '2026-10-05': '\uAC1C\uCC9C\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
    },
    2027: {
        '2027-02-05': '\uC124\uB0A0 \uC5F0\uD734',
        '2027-02-06': '\uC124\uB0A0',
        '2027-02-07': '\uC124\uB0A0 \uC5F0\uD734',
        '2027-02-08': '\uC124\uB0A0 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2027-05-13': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0',
        '2027-08-16': '\uAD11\uBCF5\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2027-09-14': '\uCD94\uC11D \uC5F0\uD734',
        '2027-09-15': '\uCD94\uC11D',
        '2027-09-16': '\uCD94\uC11D \uC5F0\uD734',
        '2027-10-04': '\uAC1C\uCC9C\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
    },
    2028: {
        '2028-01-25': '\uC124\uB0A0 \uC5F0\uD734',
        '2028-01-26': '\uC124\uB0A0',
        '2028-01-27': '\uC124\uB0A0 \uC5F0\uD734',
        '2028-05-02': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0',
        '2028-10-02': '\uCD94\uC11D \uC5F0\uD734',
        '2028-10-03': '\uCD94\uC11D\u00B7\uAC1C\uCC9C\uC808',
        '2028-10-04': '\uCD94\uC11D \uC5F0\uD734',
        '2028-10-05': '\uCD94\uC11D\u00B7\uAC1C\uCC9C\uC808 \uB300\uCCB4\uACF5\uD734\uC77C',
    },
    2029: {
        '2029-02-12': '\uC124\uB0A0 \uC5F0\uD734',
        '2029-02-13': '\uC124\uB0A0',
        '2029-02-14': '\uC124\uB0A0 \uC5F0\uD734',
        '2029-05-21': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0',
        '2029-09-21': '\uCD94\uC11D \uC5F0\uD734',
        '2029-09-22': '\uCD94\uC11D',
        '2029-09-23': '\uCD94\uC11D \uC5F0\uD734',
        '2029-09-24': '\uCD94\uC11D \uB300\uCCB4\uACF5\uD734\uC77C',
    },
    2030: {
        '2030-02-02': '\uC124\uB0A0 \uC5F0\uD734',
        '2030-02-03': '\uC124\uB0A0',
        '2030-02-04': '\uC124\uB0A0 \uC5F0\uD734',
        '2030-02-05': '\uC124\uB0A0 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2030-05-06': '\uC5B4\uB9B0\uC774\uB0A0 \uB300\uCCB4\uACF5\uD734\uC77C',
        '2030-05-10': '\uBD80\uCC98\uB2D8\uC624\uC2E0\uB0A0',
        '2030-09-11': '\uCD94\uC11D \uC5F0\uD734',
        '2030-09-12': '\uCD94\uC11D',
        '2030-09-13': '\uCD94\uC11D \uC5F0\uD734',
    },
}


def _get_auto_holiday_name(target_date):
    reasons = []
    if target_date.weekday() == 5:
        reasons.append('\uD1A0\uC694\uC77C')
    elif target_date.weekday() == 6:
        reasons.append('\uC77C\uC694\uC77C')

    fixed_name = FIXED_PUBLIC_HOLIDAYS.get((target_date.month, target_date.day))
    if fixed_name:
        reasons.append(fixed_name)

    extra_name = YEAR_SPECIFIC_PUBLIC_HOLIDAYS.get(target_date.year, {}).get(target_date.isoformat())
    if extra_name and extra_name not in reasons:
        reasons.append(extra_name)

    if not reasons:
        return ''
    return ' / '.join(reasons)


def _get_holiday_caption(target_date, work_type=''):
    if (work_type or '').strip() != 'holiday':
        return ''
    fixed_name = FIXED_PUBLIC_HOLIDAYS.get((target_date.month, target_date.day))
    extra_name = YEAR_SPECIFIC_PUBLIC_HOLIDAYS.get(target_date.year, {}).get(target_date.isoformat())
    selected = []
    if fixed_name:
        selected.append(fixed_name)
    if extra_name and extra_name not in selected:
        selected.append(extra_name)
    if not selected:
        return ''
    caption = ' / '.join(selected[:2])
    return caption[:24]




def _ensure_auto_work_days_for_month(conn, cursor, year, month):
    month_start = date(year, month, 1)
    month_end = date(year, month, calendar.monthrange(year, month)[1])
    existing_dates = {
        row['date']
        for row in cursor.execute(
            '''
            SELECT date
            FROM work_days
            WHERE date BETWEEN ? AND ?
            ''',
            (month_start.isoformat(), month_end.isoformat()),
        ).fetchall()
    }

    inserted = False
    current_day = month_start
    while current_day <= month_end:
        current_key = current_day.isoformat()
        if current_key not in existing_dates:
            holiday_name = _get_auto_holiday_name(current_day)
            if holiday_name:
                cursor.execute(
                    '''
                    INSERT INTO work_days (date, type, overtime_hours, note)
                    VALUES (?, 'holiday', 0, ?)
                    ''',
                    (current_key, f'\uC790\uB3D9 \uB4F1\uB85D: {holiday_name}'),
                )
                inserted = True
        current_day += timedelta(days=1)

    if inserted:
        conn.commit()


def _parse_work_time_hours(work_time):
    text = str(work_time or '').strip()
    if not text:
        return 0.0
    normalized = text.replace('：', ':').replace('～', '~').replace('–', '-').replace('—', '-')
    range_match = re.search(r'(\d{1,2})(?::(\d{1,2}))?\s*[~-]\s*(\d{1,2})(?::(\d{1,2}))?', normalized)
    if range_match:
        start_hour = int(range_match.group(1))
        start_minute = int(range_match.group(2) or 0)
        end_hour = int(range_match.group(3))
        end_minute = int(range_match.group(4) or 0)
        start_total = start_hour * 60 + start_minute
        end_total = end_hour * 60 + end_minute
        if end_total < start_total:
            end_total += 24 * 60
        return max((end_total - start_total) / 60.0, 0.0)
    number_match = re.search(r'(\d+(?:\.\d+)?)', normalized)
    if number_match:
        try:
            return max(float(number_match.group(1)), 0.0)
        except ValueError:
            return 0.0
    return 0.0


def _format_work_hours(value):
    try:
        numeric = float(value or 0)
    except (TypeError, ValueError):
        numeric = 0.0
    if numeric.is_integer():
        return str(int(numeric))
    return f'{numeric:.1f}'.rstrip('0').rstrip('.')


def _sync_register_mode_work_day(cursor, production_date, work_time, production_id=None):
    work_date = _parse_iso_date(production_date)
    # 같은 날짜의 등록모드 생산건은 가장 긴 작업시간 한 건을 기준으로 본다.
    # 저장 순서에 따라 잔업 시간이 달라지지 않도록 DB의 당일 이력을 다시 읽는다.
    cursor.execute(
        '''
        SELECT work_time
        FROM productions
        WHERE production_date = ?
          AND LOWER(COALESCE(entry_mode, '')) = 'register'
        ''',
        (work_date.isoformat(),),
    )
    registered_hours = [_parse_work_time_hours(row['work_time']) for row in cursor.fetchall()]
    registered_hours.append(_parse_work_time_hours(work_time))
    worked_hours = max(registered_hours or [0.0])
    if worked_hours <= 0:
        return None

    cursor.execute('SELECT type, overtime_hours, note FROM work_days WHERE date = ?', (work_date.isoformat(),))
    existing = cursor.fetchone()
    existing_type = (existing['type'] if existing else '') or ''
    existing_note = (existing['note'] if existing else '') or ''
    existing_overtime = 0.0
    try:
        existing_overtime = float(existing['overtime_hours'] if existing else 0 or 0)
    except (TypeError, ValueError):
        existing_overtime = 0.0

    is_holiday = existing_type == 'holiday' or bool(_get_auto_holiday_name(work_date))
    overtime_over_base = max(round(worked_hours - 8, 2), 0.0)
    # 8시간을 넘기면 1~2시간 초과도 기본 2시간 잔업으로 기록한다.
    # 2시간을 초과한 경우에는 실제 초과 시간을 그대로 사용한다.
    overtime_hours = 2.0 if 0 < overtime_over_base <= 2 else overtime_over_base
    is_auto_register_day = '등록모드 생산건 자동' in existing_note
    if is_holiday:
        next_type = 'extra'
        # 특근은 기존처럼 실제 초과 시간만 기록한다. 기본 2시간 규칙은 평일 잔업에만 적용한다.
        next_overtime = overtime_over_base
        auto_note = f'등록모드 생산건 자동 특근 등록'
    elif overtime_hours > 0:
        next_type = 'overtime'
        # 기존 자동등록 값은 당일 최대 작업시간 기준으로 다시 계산한다.
        # 수동으로 입력된 잔업값은 의도치 않게 줄이지 않도록 보존한다.
        next_overtime = overtime_hours if is_auto_register_day else max(existing_overtime, overtime_hours)
        auto_note = (
            f'등록모드 생산건 자동 잔업 등록 '
            f'(작업시간 {_format_work_hours(worked_hours)}h / 잔업 {_format_work_hours(overtime_hours)}h)'
        )
    else:
        return None

    if production_id:
        auto_note += f': PROD-{production_id}'
    if work_time:
        auto_note += f' / 작업시간 {work_time}'
    next_note = existing_note.strip()
    if auto_note not in next_note:
        next_note = f'{next_note}\n{auto_note}'.strip() if next_note else auto_note

    if existing:
        if existing_type == 'extra' and next_type == 'overtime':
            next_type = 'extra'
        cursor.execute(
            '''
            UPDATE work_days
            SET type = ?, overtime_hours = ?, note = ?
            WHERE date = ?
            ''',
            (next_type, next_overtime, next_note, work_date.isoformat()),
        )
    else:
        cursor.execute(
            '''
            INSERT INTO work_days (date, type, overtime_hours, note)
            VALUES (?, ?, ?, ?)
            ''',
            (work_date.isoformat(), next_type, next_overtime, next_note),
        )
    return {'date': work_date.isoformat(), 'type': next_type, 'overtime_hours': next_overtime}


def _cleanup_register_mode_work_day(cursor, production_date, production_id):
    try:
        work_date = _parse_iso_date(production_date)
    except Exception:
        work_date = None
    if not work_date or not production_id:
        return

    date_key = work_date.isoformat()
    cursor.execute('SELECT type, overtime_hours, note FROM work_days WHERE date = ?', (date_key,))
    existing = cursor.fetchone()
    if not existing:
        return

    marker = f'PROD-{production_id}'
    note_lines = [
        line
        for line in (existing['note'] or '').splitlines()
        if not ('등록모드 생산건 자동' in line and marker in line)
    ]
    cleaned_note = '\n'.join(line for line in note_lines if line.strip()).strip()
    if cleaned_note:
        cursor.execute('UPDATE work_days SET note = ? WHERE date = ?', (cleaned_note, date_key))
        return

    holiday_name = _get_auto_holiday_name(work_date)
    if holiday_name:
        cursor.execute(
            '''
            UPDATE work_days
            SET type = 'holiday', overtime_hours = 0, note = ?
            WHERE date = ?
            ''',
            (f'자동 등록: {holiday_name}', date_key),
        )
    else:
        cursor.execute('DELETE FROM work_days WHERE date = ?', (date_key,))


def _parse_iso_date(raw_value):
    text = (raw_value or '').strip()
    if not text:
        return None
    return datetime.strptime(text, '%Y-%m-%d').date()


def _normalize_expiry_date_value(raw_value):
    """Normalize journal-style expiry dates while preserving an optional suffix.

    Production journals commonly contain dates such as ``26.5.31`` or
    ``2026/05/31A``.  The detail form is a text field, so accepting and
    normalizing those forms prevents a secondary expiry row from failing only
    at save time.
    """
    import re

    text = str(raw_value or '').strip()
    if not text:
        return ''
    suffix_match = re.search(r'([A-Za-z]+)$', text)
    suffix = suffix_match.group(1).upper() if suffix_match else ''
    date_text = text[:-len(suffix)].strip() if suffix else text
    parts = [part for part in re.split(r'[-./\s]+', date_text) if part]
    if len(parts) != 3 or not all(part.isdigit() for part in parts):
        raise ValueError('invalid expiry date format')
    year, month, day = (int(part) for part in parts)
    if year < 100:
        year += 2000
    normalized_date = date(year, month, day)
    return normalized_date.isoformat() + suffix


def _parse_positive_int(raw_value, label):
    text = str(raw_value or '').strip()
    if not text:
        raise ValueError(f'{label}??瑜? ?낅젰?댁＜?몄슂.')
    try:
        value = int(float(text))
    except ValueError as exc:
        raise ValueError(f'{label}?(?? ?レ옄濡??낅젰?댁＜?몄슂.') from exc
    if value <= 0:
        raise ValueError(f'{label}?(?? 1 ?댁긽?댁뼱???⑸땲??')
    return value


def _format_schedule_quantity(value):
    try:
        return f"{int(float(value or 0)):,}"
    except (TypeError, ValueError):
        return '0'


def _normalize_schedule_special_note_payload(row):
    data = dict(row)
    return {
        'id': int(data.get('id') or 0),
        'workplace': str(data.get('workplace') or '').strip(),
        'note_date': str(data.get('note_date') or '').strip(),
        'note_color': _normalize_schedule_special_note_color(data.get('note_color')),
        'title': str(data.get('title') or '').strip(),
        'content': str(data.get('content') or '').strip(),
        'created_by': str(data.get('created_by') or '').strip(),
        'updated_by': str(data.get('updated_by') or '').strip(),
        'created_at': str(data.get('created_at') or '').strip(),
        'updated_at': str(data.get('updated_at') or '').strip(),
    }


def _normalize_schedule_special_note_color(value):
    color = str(value or '').strip().lower()
    if color in {'amber', 'red'}:
        return 'rose' if color == 'red' else 'amber'
    if color not in {'blue', 'amber', 'rose'}:
        return 'blue'
    return color


def _get_schedule_special_note_color_meta(value):
    color = _normalize_schedule_special_note_color(value)
    meta = {
        'blue': {'label': '일반', 'class_name': 'note-color-blue'},
        'amber': {'label': '주의', 'class_name': 'note-color-amber'},
        'rose': {'label': '중요', 'class_name': 'note-color-rose'},
    }
    return meta.get(color, meta['blue'])


def _load_schedule_special_notes(cursor, workplace, start_date, end_date):
    rows = cursor.execute(
        '''
        SELECT id, workplace, note_date, note_color, title, content, created_by, updated_by, created_at, updated_at
        FROM schedule_special_notes
        WHERE workplace = ?
          AND note_date BETWEEN ? AND ?
        ORDER BY note_date ASC, created_at ASC, id ASC
        ''',
        (workplace, start_date, end_date),
    ).fetchall()
    notes = [_normalize_schedule_special_note_payload(row) for row in rows]
    grouped = defaultdict(list)
    for note in notes:
        grouped[note['note_date']].append(note)
    return notes, grouped


def _parse_schedule_special_note_dates(raw_dates):
    values = raw_dates if isinstance(raw_dates, list) else [raw_dates]
    parsed = []
    seen = set()
    for raw_value in values:
        text = str(raw_value or '').strip()
        if not text or text in seen:
            continue
        _parse_iso_date(text)
        parsed.append(text)
        seen.add(text)
    return parsed


def _get_schedule_work_status_meta(work_data):
    work_type = str((work_data or {}).get('type') or '').strip()
    overtime_hours = (work_data or {}).get('overtime_hours')
    try:
        overtime_hours = float(overtime_hours or 0)
    except (TypeError, ValueError):
        overtime_hours = 0.0
    if work_type == 'work':
        return {'text': '근무', 'class_name': 'tag-work', 'day_class': 'workday-work'}
    if work_type == 'holiday':
        return {'text': '휴무', 'class_name': 'tag-holiday', 'day_class': 'workday-holiday'}
    if work_type == 'overtime':
        text = f'잔업({int(overtime_hours)}h)' if overtime_hours.is_integer() and overtime_hours > 0 else (f'잔업({overtime_hours:g}h)' if overtime_hours > 0 else '잔업')
        return {'text': text, 'class_name': 'tag-overtime', 'day_class': 'workday-overtime'}
    if work_type == 'extra':
        return {'text': '특근', 'class_name': 'tag-extra', 'day_class': 'workday-extra'}
    return {'text': '', 'class_name': '', 'day_class': ''}


def _build_schedule_initial_calendar_html(year, month, schedules_list, work_days_data, special_notes_by_date=None):
    first_weekday, days_in_month = calendar.monthrange(year, month)
    first_weekday = (first_weekday + 1) % 7
    rows_by_date = defaultdict(list)
    for schedule in schedules_list:
        rows_by_date[str(schedule.get('scheduled_date') or '')].append(schedule)
    special_notes_by_date = special_notes_by_date or {}

    html_parts = []
    for _ in range(first_weekday):
        html_parts.append('<div class="calendar-day other-month"></div>')

    for day in range(1, days_in_month + 1):
        date_str = f'{year}-{month:02d}-{day:02d}'
        work_data = work_days_data.get(date_str) or {}
        status_meta = _get_schedule_work_status_meta(work_data)
        day_classes = ['calendar-day']
        if status_meta['day_class']:
            day_classes.append(status_meta['day_class'])
        html_parts.append(
            f'<div class="{" ".join(day_classes)}" onclick="openAddModal(\'{escape(date_str)}\')">'
        )
        html_parts.append('<div class="day-header" style="display:flex;justify-content:space-between;align-items:center;">')
        html_parts.append(f'<div class="day-number">{day}</div>')
        if status_meta['text']:
            html_parts.append(
                f'<span class="work-status-tag {escape(status_meta["class_name"])}">{escape(status_meta["text"])}</span>'
            )
        day_rows = rows_by_date.get(date_str, [])
        if day_rows:
            html_parts.append(f'<span class="schedule-count">{len(day_rows)}건</span>')
        html_parts.append('</div>')
        holiday_caption = str(work_data.get('holiday_caption') or '').strip()
        if holiday_caption:
            html_parts.append(f'<div class="holiday-caption">{escape(holiday_caption)}</div>')
        day_notes = special_notes_by_date.get(date_str) or []
        if day_notes:
            html_parts.append('<div class="day-special-notes">')
            for note in day_notes:
                note_id = int(note.get('id') or 0)
                color_meta = _get_schedule_special_note_color_meta(note.get('note_color'))
                html_parts.append(
                    f'<button type="button" class="special-note-item {escape(color_meta["class_name"])}" onclick="event.stopPropagation(); openSpecialNoteModalById({note_id});">'
                )
                html_parts.append(f'<span class="special-note-title">{escape(str(note.get("title") or ""))}</span>')
                html_parts.append(
                    f'<span class="special-note-delete-btn" title="삭제" onclick="event.stopPropagation(); deleteSpecialNote({note_id});">×</span>'
                )
                html_parts.append('</button>')
            html_parts.append('</div>')
        if day_rows:
            html_parts.append('<div class="day-schedules">')
            for schedule in day_rows:
                is_completed = bool(schedule.get('is_completed')) or str(schedule.get('status') or '').strip() == '완료'
                line_text = str(schedule.get('line') or '').strip()
                production_id = int(schedule.get('production_id') or 0)
                detail_url = f'/production/{production_id}' if production_id > 0 else f'/schedules/{date_str}'
                item_classes = 'schedule-item done' if is_completed else 'schedule-item'
                html_parts.append(
                    f'<div class="{item_classes}" style="position:relative;cursor:pointer;" onclick="event.stopPropagation(); window.location.href=\'{escape(detail_url)}\';">'
                )
                html_parts.append(f'<div class="schedule-name">{escape(str(schedule.get("product_name") or ""))}</div>')
                entry_meta = _get_production_entry_mode_meta(schedule.get('entry_mode'))
                if entry_meta['label']:
                    html_parts.append(
                        f'<span class="done-badge" style="background:#ede9fe;color:#5b21b6;">{escape(entry_meta["label"])}</span>'
                    )
                if str(schedule.get('source') or '') == 'export':
                    label = str(schedule.get('export_container_label') or '').strip()
                    badge_text = f'수출 {label}' if label else '수출'
                    html_parts.append(f'<span class="export-container-badge">{escape(badge_text)}</span>')
                elif str(schedule.get('source') or '') == 'set_assembly':
                    html_parts.append('<span class="done-badge" style="background:#dcfce7;color:#166534;">세트 조립</span>')
                if is_completed:
                    html_parts.append('<span class="done-badge">완료</span>')
                html_parts.append('<div class="schedule-info">')
                if is_completed:
                    html_parts.append(f'<span class="schedule-quantity actual-quantity">{_format_schedule_quantity(schedule.get("actual_boxes"))}{escape(str(schedule.get("quantity_unit") or "박스"))}</span>')
                else:
                    html_parts.append(f'<span class="schedule-quantity planned-quantity">{_format_schedule_quantity(schedule.get("planned_boxes"))}{escape(str(schedule.get("quantity_unit") or "박스"))}</span>')
                if line_text:
                    html_parts.append('<div class="line-container">')
                    for line_value in [item.strip() for item in line_text.split(',') if item.strip()]:
                        html_parts.append(f'<span class="line-tag">L{escape(line_value)}</span>')
                    html_parts.append('</div>')
                html_parts.append('</div>')
                tooltip = f'{str(schedule.get("product_name") or "")} - {_format_schedule_quantity(schedule.get("planned_boxes"))}{str(schedule.get("quantity_unit") or "박스")}'
                if line_text:
                    tooltip += f'&#10;라인: {line_text}'
                delete_title = '완료 건은 삭제할 수 없습니다.' if is_completed else ('수출 일정에서 이 날짜를 제외합니다.' if str(schedule.get('source') or '') == 'export' else '삭제')
                html_parts.append(
                    f'<button class="calendar-delete-btn" {"disabled" if is_completed else ""} title="{escape(delete_title)}" onclick="event.stopPropagation(); deleteScheduleFromCalendar({int(schedule.get("id") or 0)}, {str(is_completed).lower()}, {str(str(schedule.get("source") or "") == "export").lower()});">🗑</button>'
                )
                html_parts.append('</div>')
            html_parts.append('</div>')
        html_parts.append('</div>')

    total_rendered = first_weekday + days_in_month
    trailing_days = (7 - (total_rendered % 7)) % 7
    for _ in range(trailing_days):
        html_parts.append('<div class="calendar-day other-month"></div>')
    return Markup(''.join(html_parts))


def _build_schedule_initial_mobile_html(year, month, schedules_list, work_days_data, special_notes_by_date=None):
    special_notes_by_date = special_notes_by_date or {}
    month_key = f'{year}-{month:02d}'
    monthly_rows = [
        schedule for schedule in schedules_list
        if str(schedule.get('scheduled_date') or '').startswith(month_key)
    ]
    monthly_rows.sort(key=lambda row: (str(row.get('scheduled_date') or ''), str(row.get('product_name') or '')))
    note_dates = sorted(date_key for date_key in special_notes_by_date.keys() if str(date_key or '').startswith(month_key))
    if not monthly_rows and not note_dates:
        return Markup('<div class="mobile-empty-state">이번 달에 등록된 생산 일정이 없습니다.</div>')

    weekdays = ['월요일', '화요일', '수요일', '목요일', '금요일', '토요일', '일요일']
    grouped = defaultdict(list)
    for row in monthly_rows:
        grouped[str(row.get('scheduled_date') or '')].append(row)
    all_dates = sorted(set(grouped.keys()) | set(note_dates))

    html_parts = []
    for date_str in all_dates:
        current_date = datetime.strptime(date_str, '%Y-%m-%d')
        work_meta = _get_schedule_work_status_meta(work_days_data.get(date_str) or {})
        badge_class = f'work-status-tag {work_meta["class_name"]}'.strip() if work_meta['class_name'] else 'work-status-tag'
        html_parts.append('<section class="mobile-day-group">')
        html_parts.append('<div class="mobile-day-header">')
        html_parts.append(f'<div class="mobile-day-date"><strong>{current_date.month}월 {current_date.day}일</strong><span>{weekdays[current_date.weekday()]}</span></div>')
        html_parts.append(f'<span class="{escape(badge_class)}">{escape(work_meta["text"] or "미지정")}</span>')
        html_parts.append('</div><div class="mobile-day-schedules">')
        for note in special_notes_by_date.get(date_str) or []:
            color_meta = _get_schedule_special_note_color_meta(note.get('note_color'))
            html_parts.append(
                f'<button type="button" class="mobile-special-note-card {escape(color_meta["class_name"])}" onclick="openSpecialNoteModalById({int(note.get("id") or 0)})">'
            )
            html_parts.append(f'<div class="mobile-special-note-label">{escape(color_meta["label"])}</div>')
            html_parts.append(f'<div class="mobile-special-note-title">{escape(str(note.get("title") or ""))}</div>')
            html_parts.append('</button>')
        for schedule in grouped[date_str]:
            is_completed = bool(schedule.get('is_completed')) or str(schedule.get('status') or '').strip() == '완료'
            status_text = '완료' if is_completed else '예정'
            status_class = 'done' if is_completed else 'planned'
            line_text = str(schedule.get('line') or '').strip()
            detail_url = f'/production/{int(schedule.get("production_id") or 0)}' if int(schedule.get('production_id') or 0) > 0 else f'/schedules/{date_str}'
            html_parts.append(f'<div class="mobile-schedule-card{" done" if is_completed else ""}" data-detail-url="{escape(detail_url)}" onclick="window.location.href=\'{escape(detail_url)}\'">')
            html_parts.append('<div class="mobile-schedule-top">')
            html_parts.append(f'<div class="mobile-schedule-name">{escape(str(schedule.get("product_name") or ""))}')
            entry_meta = _get_production_entry_mode_meta(schedule.get('entry_mode'))
            if entry_meta['label']:
                html_parts.append(
                    f'<div class="req-muted" style="margin-top:0.2rem;color:#7c3aed;font-weight:800;">{escape(entry_meta["label"])}</div>'
                )
            if str(schedule.get('source') or '') == 'export':
                label = str(schedule.get('export_container_label') or '').strip()
                badge_text = f'수출 {label}' if label else '수출'
                html_parts.append(f'<div class="req-muted" style="margin-top:0.2rem;color:#1d4ed8;font-weight:700;">{escape(badge_text)}</div>')
            elif str(schedule.get('source') or '') == 'set_assembly':
                html_parts.append('<div class="req-muted" style="margin-top:0.2rem;color:#15803d;font-weight:700;">세트 조립</div>')
            html_parts.append('</div>')
            html_parts.append(f'<span class="mobile-status-badge {status_class}">{status_text}</span>')
            html_parts.append('</div><div class="mobile-schedule-meta">')
            html_parts.append(f'<div class="mobile-meta-item"><span class="mobile-meta-label">날짜</span><span class="mobile-meta-value">{current_date.month}월 {current_date.day}일</span></div>')
            html_parts.append(f'<div class="mobile-meta-item"><span class="mobile-meta-label">요일</span><span class="mobile-meta-value">{weekdays[current_date.weekday()]}</span></div>')
            quantity_unit = escape(str(schedule.get('quantity_unit') or '박스'))
            html_parts.append(f'<div class="mobile-meta-item"><span class="mobile-meta-label">계획수량</span><span class="mobile-meta-value">{_format_schedule_quantity(schedule.get("planned_boxes"))}{quantity_unit}</span></div>')
            html_parts.append(f'<div class="mobile-meta-item"><span class="mobile-meta-label">실제수량</span><span class="mobile-meta-value">{(_format_schedule_quantity(schedule.get("actual_boxes")) + quantity_unit) if is_completed else "-"}</span></div>')
            html_parts.append(f'<div class="mobile-meta-item"><span class="mobile-meta-label">라인</span><span class="mobile-meta-value">{escape("라인 " + line_text) if line_text else "-"}</span></div>')
            html_parts.append(f'<div class="mobile-meta-item"><span class="mobile-meta-label">상태</span><span class="mobile-meta-value">{status_text}</span></div>')
            html_parts.append('</div></div>')
        html_parts.append('</div></section>')
    return Markup(''.join(html_parts))


def _normalize_line_values(raw_lines):
    cleaned = []
    seen = set()
    for raw in raw_lines or []:
        value = str(raw or '').strip()
        if not value or value in seen:
            continue
        seen.add(value)
        cleaned.append(value)
    return cleaned


def _is_line_usage_disabled(value):
    return str(value or '').strip().lower() in {'1', 'true', 'yes', 'on'}


def _parse_line_usage_form(form):
    return _is_line_usage_disabled(form.get('line_usage_disabled'))


def _is_material_management_disabled(cursor, workplace):
    if not workplace:
        return False
    cursor.execute(
        '''
        CREATE TABLE IF NOT EXISTS production_workplace_settings (
            workplace TEXT PRIMARY KEY,
            material_management_disabled INTEGER NOT NULL DEFAULT 0,
            register_raw_stock_enabled INTEGER NOT NULL DEFAULT 0,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        '''
    )
    setting_columns = {
        row['name'] for row in cursor.execute('PRAGMA table_info(production_workplace_settings)').fetchall()
    }
    if 'register_raw_stock_enabled' not in setting_columns:
        cursor.execute(
            'ALTER TABLE production_workplace_settings '
            'ADD COLUMN register_raw_stock_enabled INTEGER NOT NULL DEFAULT 0'
        )
    row = cursor.execute(
        '''
        SELECT COALESCE(material_management_disabled, 0) AS material_management_disabled
        FROM production_workplace_settings
        WHERE workplace = ?
        ''',
        (workplace,),
    ).fetchone()
    return bool(row and int(row['material_management_disabled'] or 0))


def _get_register_raw_stock_enabled(cursor, workplace):
    if not workplace:
        return False
    _is_material_management_disabled(cursor, workplace)
    row = cursor.execute(
        'SELECT COALESCE(register_raw_stock_enabled, 0) AS enabled '
        'FROM production_workplace_settings WHERE workplace = ?',
        (workplace,),
    ).fetchone()
    return bool(row and int(row['enabled'] or 0))


def _normalize_po_values(raw_values):
    return [str(raw or '').strip() for raw in (raw_values or [])]


def _parse_export_container_box_quantities(raw_value):
    quantities = []
    for raw_item in str(raw_value or '').split(','):
        value = str(raw_item or '').strip()
        if not value:
            continue
        quantities.append(_parse_positive_int(value, '개별 컨테이너 박스 수량'))
    return quantities


def _serialize_export_container_box_quantities(quantities):
    normalized = [str(int(quantity)) for quantity in (quantities or []) if int(quantity or 0) > 0]
    return ','.join(normalized)


def _get_export_container_box_quantities(row):
    if not row:
        return []
    quantities = _parse_export_container_box_quantities(row.get('container_box_quantities'))
    if quantities:
        return quantities
    boxes_per_container = int(row.get('boxes_per_container') or 0)
    container_count = int(row.get('container_count') or 0)
    if boxes_per_container <= 0 or container_count <= 0:
        return []
    return [boxes_per_container for _ in range(container_count)]


def _normalize_export_unit_mode(raw_value):
    return 'pallet' if str(raw_value or '').strip().lower() == 'pallet' else 'container'


def _get_export_unit_suffix(unit_mode):
    return 'P' if _normalize_export_unit_mode(unit_mode) == 'pallet' else 'C'


def _get_export_unit_name(unit_mode):
    return '팔렛' if _normalize_export_unit_mode(unit_mode) == 'pallet' else '컨테이너'


def _build_export_unit_label(start_no, end_no, unit_mode):
    if start_no <= 0 or end_no <= 0 or end_no < start_no:
        return ''
    suffix = _get_export_unit_suffix(unit_mode)
    return ','.join(f'{number}{suffix}' for number in range(start_no, end_no + 1))


def _find_export_unit_no_by_total(box_total, unit_quantities):
    if box_total < 0:
        return None
    running_total = 0
    for index, quantity in enumerate(unit_quantities, start=1):
        normalized_qty = int(quantity or 0)
        if normalized_qty <= 0:
            continue
        running_total += normalized_qty
        if box_total < running_total:
            return index
    return None


def _get_export_unit_span(boxes_before, planned_boxes, unit_quantities):
    if planned_boxes <= 0 or not unit_quantities:
        return None, None
    start_no = _find_export_unit_no_by_total(int(boxes_before or 0), unit_quantities)
    end_no = _find_export_unit_no_by_total(int(boxes_before + planned_boxes - 1), unit_quantities)
    if start_no is None:
        start_no = len(unit_quantities) + 1
    if end_no is None:
        end_no = len(unit_quantities)
    return int(start_no), int(end_no)


def _parse_export_excluded_dates(raw_value):
    cleaned = []
    seen = set()
    for raw_item in str(raw_value or '').split(','):
        value = raw_item.strip()
        if not value or value in seen:
            continue
        try:
            _parse_iso_date(value)
        except Exception:
            continue
        seen.add(value)
        cleaned.append(value)
    return sorted(cleaned)


def _serialize_export_excluded_dates(raw_dates):
    return ','.join(_parse_export_excluded_dates(','.join(str(item or '').strip() for item in (raw_dates or []))))


def _parse_set_excluded_dates(raw_value):
    return _parse_export_excluded_dates(raw_value)


def _serialize_set_excluded_dates(raw_dates):
    return _serialize_export_excluded_dates(raw_dates)


def _ensure_auto_work_days_for_range(conn, cursor, start_date, end_date):
    month_cursor = date(start_date.year, start_date.month, 1)
    end_month = date(end_date.year, end_date.month, 1)
    while month_cursor <= end_month:
        _ensure_auto_work_days_for_month(conn, cursor, month_cursor.year, month_cursor.month)
        if month_cursor.month == 12:
            month_cursor = date(month_cursor.year + 1, 1, 1)
        else:
            month_cursor = date(month_cursor.year, month_cursor.month + 1, 1)


def _get_business_schedule_dates(conn, cursor, start_date, production_end_date):
    if start_date > production_end_date:
        raise ValueError('?앹궛 醫낅즺?쇱? ?앹궛 ?쒖옉?쇰낫??鍮좊? ???놁뒿?덈떎.')
    end_date = production_end_date
    _ensure_auto_work_days_for_range(conn, cursor, start_date, end_date)
    rows = cursor.execute(
        '''
        SELECT date, type
        FROM work_days
        WHERE date BETWEEN ? AND ?
        ''',
        (start_date.isoformat(), end_date.isoformat()),
    ).fetchall()
    work_type_map = {str(row['date']): (row['type'] or '').strip() for row in rows}

    business_dates = []
    current_day = start_date
    while current_day <= end_date:
        iso_date = current_day.isoformat()
        if work_type_map.get(iso_date) != 'holiday':
            business_dates.append(iso_date)
        current_day += timedelta(days=1)
    return business_dates


def _split_integer_quantity(total_quantity, slots):
    if slots <= 0:
        return []
    base_qty = total_quantity // slots
    remainder = total_quantity % slots
    quantities = [base_qty for _ in range(slots)]
    if quantities:
        quantities[-1] += remainder
    return quantities


def _load_schedule_set_finished_products(cursor, workplace):
    normalized_workplace = _normalize_schedule_product_workplace(workplace)
    rows = _load_schedule_selectable_products(
        cursor,
        workplace,
        include_box_quantity=True,
        include_set_finished=True,
    )
    product_ids = []
    product_map = {}
    for row in rows:
        if not _is_set_finished_product_row(row):
            continue
        product_id = int(row.get('id') or 0)
        if product_id <= 0:
            continue
        product_ids.append(product_id)
        product_map[product_id] = {
            'id': product_id,
            'name': str(row.get('name') or '').strip(),
            'code': str(row.get('code') or '').strip(),
            'workplace': _normalize_schedule_product_workplace(row.get('workplace')),
            'components': [],
        }
    if not product_ids:
        return []

    placeholders = ','.join(['?'] * len(product_ids))
    component_rows = cursor.execute(
        f'''
        SELECT
            b.product_id,
            b.component_product_id,
            COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
            COALESCE(cp.name, '') AS component_product_name,
            COALESCE(cp.code, '') AS component_product_code,
            COALESCE(cp.category, '') AS component_product_category,
            COALESCE(cp.set_item_type, '') AS component_set_item_type,
            COALESCE(cp.workplace, '') AS component_workplace,
            COALESCE(ps.current_stock, 0) AS current_stock
        FROM bom b
        JOIN products cp ON cp.id = b.component_product_id
        LEFT JOIN product_stocks ps
          ON ps.product_id = cp.id
         AND ps.workplace = ?
        WHERE b.product_id IN ({placeholders})
          AND b.component_product_id IS NOT NULL
        ORDER BY b.product_id, b.id
        ''',
        [normalized_workplace, *product_ids],
    ).fetchall()
    for raw_row in component_rows:
        row = dict(raw_row)
        product_id = int(row.get('product_id') or 0)
        component_product_id = int(row.get('component_product_id') or 0)
        if product_id <= 0 or component_product_id <= 0:
            continue
        if _normalize_set_item_type(row.get('component_set_item_type'), row.get('component_product_category')) != 'semi':
            continue
        product_entry = product_map.get(product_id)
        if not product_entry:
            continue
        product_entry['components'].append(
            {
                'component_product_id': component_product_id,
                'component_product_name': str(row.get('component_product_name') or '').strip(),
                'component_product_code': str(row.get('component_product_code') or '').strip(),
                'default_quantity': int(round(float(row.get('quantity_per_box') or 0))),
                'current_stock': float(row.get('current_stock') or 0),
                'workplace': _normalize_schedule_product_workplace(row.get('component_workplace')),
            }
        )
    products = sorted(
        product_map.values(),
        key=lambda item: (
            0 if _normalize_schedule_product_workplace(item.get('workplace')) == normalized_workplace else 1,
            str(item.get('name') or ''),
            int(item.get('id') or 0),
        ),
    )
    # A virtual choice for the two package sizes that share the same can semi-finished product.
    # The individual finished products remain in the list for their existing standalone workflow.
    shinan_3 = next(
        (item for item in products if '신안 1004 캔' in item['name'] and '3입' in item['name']),
        None,
    )
    shinan_6 = next(
        (item for item in products if '신안 1004 캔' in item['name'] and '6입' in item['name']),
        None,
    )
    if shinan_3 and shinan_6:
        products.append(
            {
                'id': -1004,
                'name': '신안 1004 캔 3입 & 6입',
                'code': '혼용 생산',
                'workplace': normalized_workplace,
                'components': [],
                'mixed_product_ids': [int(shinan_3['id']), int(shinan_6['id'])],
            },
        )
    return products


def _parse_set_schedule_items(form):
    component_ids = form.getlist('component_product_id[]')
    required_quantities = form.getlist('required_quantity[]')
    priorities = form.getlist('priority[]')
    lines = form.getlist('component_line[]')
    workplaces = form.getlist('component_workplace[]')
    included_component_ids = {
        int(value) for value in form.getlist('component_included_ids[]')
        if str(value or '').strip().isdigit()
    }
    max_len = max(len(component_ids), len(required_quantities), len(priorities), len(lines), len(workplaces), 0)
    items = []
    seen_component_ids = set()
    for index in range(max_len):
        component_raw = component_ids[index] if index < len(component_ids) else ''
        quantity_raw = required_quantities[index] if index < len(required_quantities) else ''
        priority_raw = priorities[index] if index < len(priorities) else ''
        line_raw = lines[index] if index < len(lines) else ''
        workplace_raw = workplaces[index] if index < len(workplaces) else ''
        if not str(component_raw or '').strip():
            continue
        component_product_id = _parse_positive_int(component_raw, f'{index + 1}번째 반제품')
        if component_product_id not in included_component_ids:
            continue
        component_workplace = str(workplace_raw or '').strip()
        if component_workplace and component_workplace not in WORKPLACES:
            raise ValueError(f'{index + 1}번째 반제품의 작업장을 확인해주세요.')
        if component_product_id in seen_component_ids:
            raise ValueError('같은 반제품을 중복으로 등록할 수 없습니다.')
        required_quantity = _parse_positive_int(quantity_raw, f'{index + 1}번째 반제품 수량')
        priority = _parse_positive_int(priority_raw, f'{index + 1}번째 우선순위')
        line_values = _normalize_line_values(str(line_raw or '').split(','))
        line = ','.join(line_values)
        seen_component_ids.add(component_product_id)
        items.append(
            {
                'component_product_id': component_product_id,
                'required_quantity': required_quantity,
                'priority': priority,
                'line': line,
                'workplace': component_workplace,
            }
        )
    if not items:
        raise ValueError('세트 일정에 포함할 반제품을 하나 이상 입력해주세요.')
    items.sort(key=lambda item: (int(item.get('priority') or 0), int(item.get('component_product_id') or 0)))
    return items


def _parse_set_finished_product_quantities(form, cursor, workplace, primary_product_id):
    """Return the selected set finished products and their planned box quantities."""
    product_ids = form.getlist('finished_product_id[]')
    quantities = form.getlist('finished_product_quantity[]')
    if not product_ids:
        return [{'product_id': int(primary_product_id), 'planned_boxes': 0}]

    targets = []
    seen_ids = set()
    for index, raw_product_id in enumerate(product_ids):
        product_id = _parse_positive_int(raw_product_id, f'{index + 1}번째 세트 완제품')
        if product_id in seen_ids:
            continue
        quantity_raw = quantities[index] if index < len(quantities) else '0'
        try:
            planned_boxes = int(float(quantity_raw or 0))
        except (TypeError, ValueError):
            raise ValueError(f'{index + 1}번째 세트 완제품 수량을 확인해주세요.')
        if planned_boxes < 0:
            raise ValueError('세트 완제품 수량은 0 이상이어야 합니다.')
        if not _find_set_finished_product(cursor, workplace, product_id):
            raise ValueError('선택한 세트 완제품을 찾을 수 없습니다.')
        seen_ids.add(product_id)
        targets.append({'product_id': product_id, 'planned_boxes': planned_boxes})

    targets = [target for target in targets if target['planned_boxes'] > 0]
    if not targets:
        raise ValueError('세트 완제품 수량을 1박스 이상 입력해주세요.')
    if int(primary_product_id) not in {target['product_id'] for target in targets}:
        primary_product_id = targets[0]['product_id']
    return targets


def _build_set_schedule_items_for_finished_products(cursor, targets, submitted_items):
    """Aggregate semi-finished quantities from all selected finished-product BOMs."""
    submitted_by_component = {
        int(item.get('component_product_id') or 0): item
        for item in submitted_items
        if int(item.get('component_product_id') or 0) > 0
    }
    required_by_component = defaultdict(int)
    for target in targets:
        product_id = int(target.get('product_id') or 0)
        planned_boxes = int(target.get('planned_boxes') or 0)
        if product_id <= 0 or planned_boxes <= 0:
            continue
        bom_rows = cursor.execute(
            '''
            SELECT b.component_product_id, COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
                   COALESCE(p.category, '') AS category, COALESCE(p.set_item_type, '') AS set_item_type
            FROM bom b
            JOIN products p ON p.id = b.component_product_id
            WHERE b.product_id = ? AND b.component_product_id IS NOT NULL
            ''',
            (product_id,),
        ).fetchall()
        for row in bom_rows:
            if _normalize_set_item_type(row['set_item_type'], row['category']) != 'semi':
                continue
            component_id = int(row['component_product_id'] or 0)
            per_box = float(row['quantity_per_box'] or 0)
            if component_id > 0 and per_box > 0:
                required_by_component[component_id] += int(round(planned_boxes * per_box))

    if not required_by_component:
        raise ValueError('선택한 세트 완제품에 연결된 반제품 BOM이 없습니다.')
    items = []
    for component_id, required_quantity in sorted(required_by_component.items()):
        submitted = submitted_by_component.get(component_id)
        if not submitted:
            # Unchecked components are intentionally excluded from this set schedule.
            continue
        items.append({
            'component_product_id': component_id,
            'required_quantity': required_quantity,
            'priority': int(submitted.get('priority') or 1),
            'line': str(submitted.get('line') or '').strip(),
            'workplace': str(submitted.get('workplace') or '').strip(),
        })
    if not items:
        raise ValueError('세트 일정에 포함할 반제품을 하나 이상 선택해주세요.')
    return items


def _build_set_finished_product_component_plans(cursor, targets):
    """Build display rows per finished product, without merging shared semi-finished products."""
    plans = []
    for target in targets:
        product_id = int(target.get('product_id') or 0)
        planned_boxes = int(target.get('planned_boxes') or 0)
        if product_id <= 0 or planned_boxes <= 0:
            continue
        rows = cursor.execute(
            '''
            SELECT
                b.component_product_id,
                COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
                COALESCE(cp.name, '') AS component_product_name,
                COALESCE(cp.code, '') AS component_product_code,
                COALESCE(cp.category, '') AS component_category,
                COALESCE(cp.set_item_type, '') AS component_set_item_type
            FROM bom b
            JOIN products cp ON cp.id = b.component_product_id
            WHERE b.product_id = ? AND b.component_product_id IS NOT NULL
            ORDER BY b.id
            ''',
            (product_id,),
        ).fetchall()
        for row in rows:
            if _normalize_set_item_type(row['component_set_item_type'], row['component_category']) != 'semi':
                continue
            quantity_per_box = float(row['quantity_per_box'] or 0)
            if quantity_per_box <= 0:
                continue
            plans.append(
                {
                    'finished_product_id': product_id,
                    'finished_product_name': str(target.get('name') or '').strip(),
                    'finished_product_code': str(target.get('code') or '').strip(),
                    'planned_boxes': planned_boxes,
                    'component_product_id': int(row['component_product_id'] or 0),
                    'component_product_name': str(row['component_product_name'] or '').strip(),
                    'component_product_code': str(row['component_product_code'] or '').strip(),
                    'required_quantity': int(round(planned_boxes * quantity_per_box)),
                }
            )
    return plans


def _get_set_finished_product_targets(set_schedule_row):
    """Read the multi-finished-product plan, while keeping old schedules compatible."""
    raw_value = str(set_schedule_row.get('finished_product_quantities') or '').strip()
    targets = []
    if raw_value:
        try:
            parsed = json.loads(raw_value)
            for item in parsed if isinstance(parsed, list) else []:
                product_id = int(item.get('product_id') or 0)
                planned_boxes = int(item.get('planned_boxes') or 0)
                if product_id > 0 and planned_boxes > 0:
                    targets.append({'product_id': product_id, 'planned_boxes': planned_boxes})
        except (TypeError, ValueError, json.JSONDecodeError):
            pass
    if not targets and int(set_schedule_row.get('finished_product_id') or 0) > 0:
        targets.append({'product_id': int(set_schedule_row['finished_product_id']), 'planned_boxes': 0})
    return targets


def _load_set_finished_product_target_details(cursor, set_schedule_row):
    targets = _get_set_finished_product_targets(set_schedule_row)
    if not targets:
        return []
    ids = [int(target['product_id']) for target in targets]
    placeholders = ','.join(['?'] * len(ids))
    rows = cursor.execute(
        f"SELECT id, COALESCE(name, '') AS name, COALESCE(code, '') AS code, COALESCE(workplace, '') AS workplace FROM products WHERE id IN ({placeholders})",
        ids,
    ).fetchall()
    products_by_id = {int(row['id']): dict(row) for row in rows}
    return [
        {
            **target,
            'name': products_by_id.get(int(target['product_id']), {}).get('name', ''),
            'code': products_by_id.get(int(target['product_id']), {}).get('code', ''),
            'workplace': products_by_id.get(int(target['product_id']), {}).get('workplace', ''),
        }
        for target in targets
    ]


def _load_set_schedule_items(cursor, set_schedule_id):
    rows = cursor.execute(
        '''
        SELECT
            ssi.id,
            ssi.set_schedule_id,
            ssi.component_product_id,
            ssi.required_quantity,
            ssi.priority,
            COALESCE(ssi.line, '') AS line,
            COALESCE(NULLIF(ssi.workplace, ''), p.workplace, '') AS workplace,
            COALESCE(p.name, '') AS component_product_name,
            COALESCE(p.code, '') AS component_product_code
        FROM set_schedule_items ssi
        LEFT JOIN products p ON p.id = ssi.component_product_id
        WHERE ssi.set_schedule_id = ?
        ORDER BY ssi.priority ASC, ssi.id ASC
        ''',
        (set_schedule_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _load_set_schedule_eligible_components(cursor, set_schedule_row):
    """Return every direct semi-finished BOM component eligible for a set record link."""
    saved_items = _load_set_schedule_items(cursor, int(set_schedule_row.get('id') or 0))
    saved_by_product = {int(item.get('component_product_id') or 0): item for item in saved_items}
    targets = _get_set_finished_product_targets(set_schedule_row)
    target_quantities = {int(target['product_id']): int(target.get('planned_boxes') or 0) for target in targets}
    component_totals = defaultdict(int)
    if target_quantities:
        placeholders = ','.join('?' for _ in target_quantities)
        rows = cursor.execute(
            f'''
            SELECT b.product_id, b.component_product_id, COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
                   COALESCE(p.workplace, '') AS workplace, COALESCE(p.category, '') AS category,
                   COALESCE(p.set_item_type, '') AS set_item_type
            FROM bom b
            JOIN products p ON p.id = b.component_product_id
            WHERE b.product_id IN ({placeholders}) AND b.component_product_id IS NOT NULL
            ''',
            list(target_quantities),
        ).fetchall()
        for raw_row in rows:
            row = dict(raw_row)
            if _normalize_set_item_type(row.get('set_item_type'), row.get('category')) != 'semi':
                continue
            component_id = int(row.get('component_product_id') or 0)
            if component_id > 0:
                component_totals[component_id] += int(round(target_quantities.get(int(row['product_id']), 0) * float(row.get('quantity_per_box') or 0)))
    result = {}
    for component_id, required_quantity in component_totals.items():
        product_row = cursor.execute('SELECT COALESCE(workplace, \'\') AS workplace FROM products WHERE id = ?', (component_id,)).fetchone()
        saved = saved_by_product.get(component_id) or {}
        result[component_id] = {
            'component_product_id': component_id,
            'required_quantity': int(saved.get('required_quantity') or required_quantity or 1),
            'priority': int(saved.get('priority') or (len(result) + 1)),
            'line': str(saved.get('line') or ''),
            'workplace': str(saved.get('workplace') or (product_row['workplace'] if product_row else '') or set_schedule_row.get('workplace') or '').strip(),
            'saved_item_id': int(saved.get('id') or 0),
        }
    # Keep legacy/saved components eligible even if a historical BOM was changed.
    for component_id, item in saved_by_product.items():
        result.setdefault(component_id, {**item, 'saved_item_id': int(item.get('id') or 0)})
    return result


def _replace_set_schedule_items(cursor, set_schedule_id, items):
    cursor.execute('DELETE FROM set_schedule_items WHERE set_schedule_id = ?', (set_schedule_id,))
    saved_items = []
    for item in items:
        cursor.execute(
            '''
            INSERT INTO set_schedule_items (set_schedule_id, component_product_id, required_quantity, priority, line, workplace)
            VALUES (?, ?, ?, ?, ?, ?)
            ''',
            (
                set_schedule_id,
                int(item.get('component_product_id') or 0),
                int(item.get('required_quantity') or 0),
                int(item.get('priority') or 0),
                str(item.get('line') or '').strip(),
                str(item.get('workplace') or '').strip(),
            ),
        )
        saved_items.append({**item, 'id': int(cursor.lastrowid or 0)})
    return saved_items


def _rebind_started_set_schedule_items(cursor, set_schedule_id, items):
    item_id_by_product = {
        int(item.get('component_product_id') or 0): int(item.get('id') or 0)
        for item in items
        if int(item.get('component_product_id') or 0) > 0 and int(item.get('id') or 0) > 0
    }
    rows = cursor.execute(
        '''
        SELECT ps.id, ps.product_id, ps.planned_boxes, pr.status AS production_status, ps.status AS schedule_status
        FROM production_schedules ps
        LEFT JOIN productions pr ON pr.id = ps.production_id
        WHERE ps.set_schedule_id = ?
          AND COALESCE(ps.schedule_source, '') = 'set'
        ''',
        (int(set_schedule_id or 0),),
    ).fetchall()
    for row in rows:
        row_dict = dict(row)
        if not _is_started_set_row(row_dict):
            continue
        component_product_id = int(row_dict.get('product_id') or 0)
        replacement_item_id = int(item_id_by_product.get(component_product_id) or 0)
        if replacement_item_id <= 0:
            raise ValueError('생산이 시작된 반제품은 일정에서 제거하거나 다른 반제품으로 변경할 수 없습니다.')
        cursor.execute(
            'UPDATE production_schedules SET set_schedule_item_id = ? WHERE id = ?',
            (replacement_item_id, int(row_dict['id'])),
        )


def _build_set_schedule_note(set_schedule_id, finished_product_name, component_product_name, priority, note=''):
    title = str(finished_product_name or '').strip() or '세트 일정'
    component = str(component_product_name or '').strip() or '반제품'
    extra = str(note or '').strip()
    prefix = f'[세트일정 #{int(set_schedule_id or 0)} / {title} / {priority}순위 / {component}]'
    return f'{prefix} {extra}'.strip()


def _get_set_component_display_unit(component_product_name):
    name = str(component_product_name or '').strip()
    if '낱캔' in name:
        return '캔'
    if '도시락' in name or '전장' in name:
        return '봉'
    return 'EA'


def _get_schedule_calendar_quantity_unit(schedule):
    """Return the user-facing quantity unit for a production-calendar row."""
    try:
        is_set_component = (
            int(schedule.get('set_schedule_id') or 0) > 0
            and int(schedule.get('set_schedule_item_id') or 0) > 0
        )
    except (AttributeError, TypeError, ValueError):
        is_set_component = False
    if is_set_component:
        return _get_set_component_display_unit(schedule.get('product_name') or '')
    return '박스'


def _get_set_component_display_type(component_product_name):
    name = str(component_product_name or '').strip()
    if '낱캔' in name:
        return {'key': 'can', 'label': '낱캔'}
    if '전장' in name:
        return {'key': 'sheet', 'label': '전장'}
    if '도시락' in name:
        return {'key': 'lunch', 'label': '도시락'}
    return {'key': 'other', 'label': '반제품'}


def _build_set_assembly_note(set_schedule_id, finished_product_name, note=''):
    title = str(finished_product_name or '').strip() or '세트 완제품'
    extra = str(note or '').strip()
    prefix = f'[세트조립 #{int(set_schedule_id or 0)} / {title}]'
    return f'{prefix} {extra}'.strip()


def _calculate_set_schedule_finished_quantity(cursor, finished_product_id, item_rows):
    rows = cursor.execute(
        '''
        SELECT component_product_id, COALESCE(quantity_per_box, 0) AS quantity_per_box
        FROM bom
        WHERE product_id = ?
          AND component_product_id IS NOT NULL
        ORDER BY id
        ''',
        (finished_product_id,),
    ).fetchall()
    bom_map = {
        int(row['component_product_id'] or 0): float(row['quantity_per_box'] or 0)
        for row in rows
        if int(row['component_product_id'] or 0) > 0 and float(row['quantity_per_box'] or 0) > 0
    }
    quantities = []
    for item in item_rows:
        component_product_id = int(item.get('component_product_id') or 0)
        required_quantity = float(item.get('required_quantity') or 0)
        bom_quantity = float(bom_map.get(component_product_id) or 0)
        if component_product_id <= 0 or required_quantity <= 0 or bom_quantity <= 0:
            continue
        quantities.append(required_quantity / bom_quantity)
    if not quantities:
        return 0
    rounded = int(min(quantities))
    if rounded <= 0:
        return 0
    return rounded


def _select_set_assembly_default_date(set_schedule_row):
    start_date = _parse_iso_date(set_schedule_row.get('production_start_date'))
    end_date = _parse_iso_date(set_schedule_row.get('production_end_date'))
    today = today_local()
    if start_date and today < start_date:
        return start_date.isoformat()
    if end_date and today > end_date:
        return end_date.isoformat()
    return today.isoformat()


def _load_set_assembly_production(cursor, set_schedule_id, finished_product_id=0):
    params = [int(set_schedule_id or 0)]
    product_filter = ''
    if int(finished_product_id or 0) > 0:
        product_filter = ' AND pr.product_id = ?'
        params.append(int(finished_product_id))
    row = cursor.execute(
        f'''
        SELECT
            pr.id,
            pr.product_id,
            COALESCE(p.name, '') AS product_name,
            COALESCE(p.code, '') AS product_code,
            pr.production_date,
            pr.planned_boxes,
            pr.actual_boxes,
            pr.status,
            pr.schedule_id,
            COALESCE(ps.schedule_source, '') AS schedule_source,
            COALESCE(ps.line_usage_disabled, pr.line_usage_disabled, 0) AS line_usage_disabled
        FROM productions pr
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        LEFT JOIN products p ON p.id = pr.product_id
        WHERE COALESCE(pr.set_schedule_id, 0) = ?
          AND COALESCE(pr.set_schedule_item_id, 0) = 0
          AND COALESCE(ps.schedule_source, '') = 'set_assembly'
          {product_filter}
        ORDER BY pr.id DESC
        LIMIT 1
        ''',
        params,
    ).fetchone()
    return dict(row) if row else None


def _load_set_assembly_productions(cursor, set_schedule_id, finished_product_id=0):
    params = [int(set_schedule_id or 0)]
    product_filter = ''
    if int(finished_product_id or 0) > 0:
        product_filter = ' AND pr.product_id = ?'
        params.append(int(finished_product_id))
    rows = cursor.execute(
        f'''
        SELECT
            pr.id,
            pr.product_id,
            COALESCE(p.name, '') AS product_name,
            COALESCE(p.code, '') AS product_code,
            pr.production_date,
            pr.planned_boxes,
            pr.actual_boxes,
            pr.status,
            pr.schedule_id,
            COALESCE(ps.schedule_source, '') AS schedule_source,
            COALESCE(ps.line_usage_disabled, pr.line_usage_disabled, 0) AS line_usage_disabled
        FROM productions pr
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        LEFT JOIN products p ON p.id = pr.product_id
        WHERE COALESCE(pr.set_schedule_id, 0) = ?
          AND COALESCE(pr.set_schedule_item_id, 0) = 0
          AND COALESCE(ps.schedule_source, '') = 'set_assembly'
          {product_filter}
        ORDER BY pr.production_date, pr.id
        ''',
        params,
    ).fetchall()
    return [dict(row) for row in rows]


def _calculate_set_assembly_available_quantity(cursor, finished_product_id, component_stock_map):
    bom_rows = cursor.execute(
        '''
        SELECT component_product_id, quantity_per_box
        FROM bom
        WHERE product_id = ?
          AND component_product_id IS NOT NULL
          AND COALESCE(quantity_per_box, 0) > 0
        ''',
        (int(finished_product_id or 0),),
    ).fetchall()
    quantities = []
    for row in bom_rows:
        component_product_id = int(row['component_product_id'] or 0)
        per_box = float(row['quantity_per_box'] or 0)
        if component_product_id <= 0 or per_box <= 0:
            continue
        quantities.append(float(component_stock_map.get(component_product_id, 0) or 0) / per_box)
    return max(int(min(quantities)), 0) if quantities else 0


def _get_set_schedule_completed_assembly_component_usage(
    cursor,
    set_schedule_id,
    exclude_assembly_production_id=0,
):
    """Return BOM-based semi-finished usage for completed set assemblies.

    The set inventory panel must follow the completed finished-product quantity.
    ``production_material_usage.actual_quantity`` can retain a previously saved
    value when the finished-product quantity is later edited, so using that
    value here makes the displayed assembly usage and remaining stock diverge.
    """
    rows = cursor.execute(
        '''
        SELECT
            b.component_product_id,
            b.quantity_per_box,
            pr.actual_boxes,
            pr.planned_boxes,
            pr.status
        FROM productions pr
        JOIN bom b ON b.product_id = pr.product_id
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        WHERE COALESCE(pr.set_schedule_id, 0) = ?
          AND COALESCE(pr.set_schedule_item_id, 0) = 0
          AND COALESCE(ps.schedule_source, '') = 'set_assembly'
          AND b.component_product_id IS NOT NULL
          AND COALESCE(b.quantity_per_box, 0) > 0
          AND (? <= 0 OR pr.id <> ?)
        ''',
        (
            int(set_schedule_id or 0),
            int(exclude_assembly_production_id or 0),
            int(exclude_assembly_production_id or 0),
        ),
    ).fetchall()
    done_status = _normalize_production_status('완료')
    usage_map = defaultdict(float)
    for row in rows:
        if _normalize_production_status(row['status']) != done_status:
            continue
        component_product_id = int(row['component_product_id'] or 0)
        if component_product_id <= 0:
            continue
        finished_quantity = float(row['actual_boxes'] or row['planned_boxes'] or 0)
        usage_map[component_product_id] += finished_quantity * float(row['quantity_per_box'] or 0)
    return usage_map


def _get_set_schedule_component_remaining_stock(cursor, set_schedule_id, exclude_assembly_production_id=0):
    """Return set-produced component stock, optionally before one assembly's usage.

    Completed assemblies retain their usage rows until a successful edit is
    saved.  When validating that same assembly again, its existing usage must
    be added back virtually; otherwise the production is compared against only
    the leftover stock and cannot be edited.
    """
    produced_rows = cursor.execute(
        '''
        SELECT
            pr.product_id AS component_product_id,
            pr.actual_boxes,
            pr.planned_boxes,
            pr.status
        FROM productions pr
        WHERE COALESCE(pr.set_schedule_id, 0) = ?
          AND COALESCE(pr.set_schedule_item_id, 0) > 0
        ''',
        (int(set_schedule_id or 0),),
    ).fetchall()
    done_status = _normalize_production_status('완료')
    produced_map = defaultdict(float)
    for row in produced_rows:
        component_product_id = int(row['component_product_id'] or 0)
        if component_product_id <= 0 or _normalize_production_status(row['status']) != done_status:
            continue
        produced_map[component_product_id] += float(row['actual_boxes'] or row['planned_boxes'] or 0)

    consumed_map = _get_set_schedule_completed_assembly_component_usage(
        cursor,
        set_schedule_id,
        exclude_assembly_production_id,
    )

    # 완제품 특이사항으로 반영한 수량은 출고가 아니라 세트 완제품 재고의
    # 추가분이다. 따라서 해당 완제품 BOM만큼의 반제품이 조립에 사용된 것으로
    # 계산해야, 반제품 잔량과 다음 조립 가능 수량이 실제와 맞는다.
    set_schedule_row = cursor.execute(
        'SELECT * FROM set_schedules WHERE id = ?', (int(set_schedule_id or 0),)
    ).fetchone()
    if set_schedule_row:
        finished_ids = {
            int(target.get('product_id') or 0)
            for target in _get_set_finished_product_targets(dict(set_schedule_row))
            if int(target.get('product_id') or 0) > 0
        }
        if finished_ids:
            placeholders = ','.join('?' for _ in finished_ids)
            addition_rows = cursor.execute(
                f'''
                SELECT product_id, COALESCE(SUM(quantity), 0) AS quantity
                FROM set_schedule_stock_deductions
                WHERE set_schedule_id = ? AND product_id IN ({placeholders})
                GROUP BY product_id
                ''',
                [int(set_schedule_id), *sorted(finished_ids)],
            ).fetchall()
            for addition in addition_rows:
                finished_product_id = int(addition['product_id'] or 0)
                added_quantity = float(addition['quantity'] or 0)
                if added_quantity <= 0:
                    continue
                bom_rows = cursor.execute(
                    '''
                    SELECT component_product_id, quantity_per_box
                    FROM bom
                    WHERE product_id = ?
                      AND component_product_id IS NOT NULL
                      AND COALESCE(quantity_per_box, 0) > 0
                    ''',
                    (finished_product_id,),
                ).fetchall()
                for bom in bom_rows:
                    component_product_id = int(bom['component_product_id'] or 0)
                    if component_product_id > 0:
                        consumed_map[component_product_id] += (
                            added_quantity * float(bom['quantity_per_box'] or 0)
                        )
    component_ids = set(produced_map.keys()) | set(consumed_map.keys())
    return {
        component_id: round(float(produced_map.get(component_id, 0)) - float(consumed_map.get(component_id, 0)), 4)
        for component_id in component_ids
    }


def _get_set_schedule_component_assembly_usage(cursor, set_schedule_id):
    usage_map = _get_set_schedule_completed_assembly_component_usage(cursor, set_schedule_id)
    # See _get_set_schedule_component_remaining_stock: completed finished-goods
    # additions consume the same BOM components as a normal assembly.
    set_schedule_row = cursor.execute(
        'SELECT * FROM set_schedules WHERE id = ?', (int(set_schedule_id or 0),)
    ).fetchone()
    if set_schedule_row:
        finished_ids = {
            int(target.get('product_id') or 0)
            for target in _get_set_finished_product_targets(dict(set_schedule_row))
            if int(target.get('product_id') or 0) > 0
        }
        if finished_ids:
            placeholders = ','.join('?' for _ in finished_ids)
            additions = cursor.execute(
                f'''
                SELECT product_id, COALESCE(SUM(quantity), 0) AS quantity
                FROM set_schedule_stock_deductions
                WHERE set_schedule_id = ? AND product_id IN ({placeholders})
                GROUP BY product_id
                ''',
                [int(set_schedule_id), *sorted(finished_ids)],
            ).fetchall()
            for addition in additions:
                quantity = float(addition['quantity'] or 0)
                if quantity <= 0:
                    continue
                bom_rows = cursor.execute(
                    '''SELECT component_product_id, quantity_per_box FROM bom
                       WHERE product_id = ? AND component_product_id IS NOT NULL
                         AND COALESCE(quantity_per_box, 0) > 0''',
                    (int(addition['product_id'] or 0),),
                ).fetchall()
                for bom in bom_rows:
                    component_product_id = int(bom['component_product_id'] or 0)
                    if component_product_id > 0:
                        usage_map[component_product_id] += quantity * float(bom['quantity_per_box'] or 0)
    return {component_id: round(quantity, 4) for component_id, quantity in usage_map.items()}


def _get_manual_set_component_planned_quantity(cursor, set_schedule_row, component_ids):
    """Return manually planned semi-product quantities within a set schedule period.

    Calendar schedules created separately from the set schedule have no
    ``set_schedule_id``.  They are still committed production plans when they
    target a semi-product in the same set schedule period, so regenerating the
    set schedule must not add the same quantity again.
    """
    component_ids = sorted({int(value or 0) for value in component_ids if int(value or 0) > 0})
    start_date = str(set_schedule_row.get('production_start_date') or '').strip()
    end_date = str(set_schedule_row.get('production_end_date') or '').strip()
    if not component_ids or not start_date or not end_date:
        return {}

    item_rows = _load_set_schedule_items(cursor, int(set_schedule_row.get('id') or 0))
    workplace_by_component = {
        int(item.get('component_product_id') or 0): str(item.get('workplace') or set_schedule_row.get('workplace') or '').strip()
        for item in item_rows
    }

    placeholders = ','.join('?' for _ in component_ids)
    rows = cursor.execute(
        f'''
        SELECT
            ps.product_id AS component_product_id,
            COALESCE(ps.workplace, pr.workplace, '') AS workplace,
            ps.planned_boxes AS schedule_planned_boxes,
            pr.planned_boxes AS production_planned_boxes,
            pr.actual_boxes,
            pr.status AS production_status,
            ps.status AS schedule_status
        FROM production_schedules ps
        LEFT JOIN productions pr ON pr.id = ps.production_id
        WHERE ps.product_id IN ({placeholders})
          AND COALESCE(ps.set_schedule_id, 0) = 0
          AND COALESCE(pr.set_schedule_id, 0) = 0
          AND COALESCE(ps.schedule_source, 'manual') = 'manual'
          AND ps.scheduled_date BETWEEN ? AND ?
        ''',
        [*component_ids, start_date, end_date],
    ).fetchall()

    done_status = _normalize_production_status('완료')
    quantities = defaultdict(float)
    for raw_row in rows:
        row = dict(raw_row)
        component_product_id = int(row['component_product_id'] or 0)
        if component_product_id <= 0:
            continue
        item_workplace = workplace_by_component.get(component_product_id, '')
        schedule_workplace = str(row.get('workplace') or '').strip()
        if item_workplace and schedule_workplace != item_workplace:
            continue
        status = _normalize_schedule_state(row['production_status'] or row['schedule_status'])
        if status == done_status:
            quantity = row['actual_boxes'] or row['production_planned_boxes'] or row['schedule_planned_boxes'] or 0
        else:
            quantity = row['production_planned_boxes'] or row['schedule_planned_boxes'] or 0
        if float(quantity or 0) > 0:
            quantities[component_product_id] += float(quantity)
    return {component_id: round(quantity, 4) for component_id, quantity in quantities.items()}


def _load_set_linked_rows(cursor, set_schedule_id, include_assembly=False):
    schedule_source_filter = '' if include_assembly else "AND COALESCE(ps.schedule_source, '') <> 'set_assembly'"
    rows = cursor.execute(
        f'''
        SELECT
            ps.id AS schedule_id,
            ps.scheduled_date,
            ps.planned_boxes,
            ps.status AS schedule_status,
            COALESCE(ps.schedule_source, '') AS schedule_source,
            ps.note,
            ps.production_id,
            ps.set_schedule_item_id,
            COALESCE(ssi.priority, 0) AS item_priority,
            COALESCE(ssi.required_quantity, 0) AS item_required_quantity,
            COALESCE(cp.id, 0) AS component_product_id,
            COALESCE(cp.name, '') AS component_product_name,
            COALESCE(cp.code, '') AS component_product_code,
            pr.id AS linked_production_id,
            pr.actual_boxes,
            pr.expiry_date,
            pr.status AS production_status
        FROM production_schedules ps
        LEFT JOIN productions pr ON pr.id = ps.production_id
        LEFT JOIN set_schedule_items ssi ON ssi.id = ps.set_schedule_item_id
        LEFT JOIN products cp ON cp.id = COALESCE(ssi.component_product_id, ps.product_id)
        WHERE ps.set_schedule_id = ?
          {schedule_source_filter}
        ORDER BY COALESCE(ssi.priority, 9999), ps.scheduled_date, ps.id
        ''',
        (set_schedule_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _is_started_set_row(row):
    status_value = _normalize_schedule_state(row.get('production_status') or row.get('schedule_status'))
    return status_value in {'진행중', '완료'}


def _link_existing_completed_set_component_records(cursor, set_schedule_row, item_rows, production_ids=None):
    """Attach completed component records already made in the set period.

    A set may be registered after its semi-finished products were produced.  Those
    records are part of the set, not new work to schedule.  Records without a
    calendar schedule receive a lightweight linked schedule so they remain visible
    in the set schedule table and calendar.
    """
    set_schedule_id = int(set_schedule_row.get('id') or 0)
    start_date = str(set_schedule_row.get('production_start_date') or '').strip()
    end_date = str(set_schedule_row.get('production_end_date') or '').strip()
    if set_schedule_id <= 0 or not start_date or not end_date:
        return 0

    done_status = _normalize_production_status('완료')
    selected_production_ids = {int(value) for value in (production_ids or []) if int(value or 0) > 0}
    linked_count = 0
    for item in item_rows:
        component_product_id = int(item.get('component_product_id') or 0)
        item_id = int(item.get('id') or 0)
        item_workplace = str(item.get('workplace') or set_schedule_row.get('workplace') or '').strip()
        if component_product_id <= 0 or item_id <= 0 or not item_workplace:
            continue
        id_filter = ''
        params = [component_product_id, item_workplace, start_date, end_date]
        if selected_production_ids:
            placeholders = ','.join('?' for _ in selected_production_ids)
            id_filter = f' AND pr.id IN ({placeholders})'
            params.extend(sorted(selected_production_ids))
        rows = cursor.execute(
            '''
            SELECT pr.id, pr.schedule_id, pr.production_date, pr.planned_boxes,
                   pr.actual_boxes, pr.status, COALESCE(ps.line, '') AS line
            FROM productions pr
            LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
            WHERE pr.product_id = ?
              AND pr.workplace = ?
              AND pr.production_date BETWEEN ? AND ?
              AND COALESCE(pr.set_schedule_id, 0) = 0
              AND COALESCE(ps.set_schedule_id, 0) = 0
            ''' + id_filter + '''
            ORDER BY pr.production_date, pr.id
            ''',
            params,
        ).fetchall()
        for raw_row in rows:
            row = dict(raw_row)
            if _normalize_production_status(row.get('status')) != done_status:
                continue
            production_id = int(row.get('id') or 0)
            if production_id <= 0:
                continue
            schedule_id = int(row.get('schedule_id') or 0)
            if schedule_id > 0:
                cursor.execute(
                    '''
                    UPDATE production_schedules
                    SET set_schedule_id = ?, set_schedule_item_id = ?
                    WHERE id = ? AND COALESCE(set_schedule_id, 0) = 0
                    ''',
                    (set_schedule_id, item_id, schedule_id),
                )
            else:
                planned_boxes = int(float(row.get('actual_boxes') or row.get('planned_boxes') or 0))
                cursor.execute(
                    '''
                    INSERT INTO production_schedules (
                        product_id, scheduled_date, planned_boxes, note, status, line, workplace,
                        production_id, schedule_source, set_schedule_id, set_schedule_item_id, line_usage_disabled
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'set_existing', ?, ?, ?)
                    ''',
                    (
                        component_product_id,
                        row.get('production_date') or start_date,
                        planned_boxes,
                        f'[세트기록 #{set_schedule_id}] 기존 생산기록 연동',
                        done_status,
                        str(row.get('line') or ''),
                        item_workplace,
                        production_id,
                        set_schedule_id,
                        item_id,
                        0 if str(row.get('line') or '').strip() else 1,
                    ),
                )
                schedule_id = int(cursor.lastrowid or 0)
                cursor.execute('UPDATE productions SET schedule_id = ? WHERE id = ?', (schedule_id, production_id))
            cursor.execute(
                '''
                UPDATE productions
                SET set_schedule_id = ?, set_schedule_item_id = ?
                WHERE id = ? AND COALESCE(set_schedule_id, 0) = 0
                ''',
                (set_schedule_id, item_id, production_id),
            )
            linked_count += 1
    return linked_count


def _delete_set_generated_rows(conn, cursor, schedule_ids):
    if not schedule_ids:
        return
    placeholders = ','.join(['?'] * len(schedule_ids))
    production_rows = cursor.execute(
        f'''
        SELECT id
        FROM productions
        WHERE schedule_id IN ({placeholders})
        ''',
        schedule_ids,
    ).fetchall()
    production_ids = [int(row['id']) for row in production_rows if int(row['id'] or 0) > 0]
    for production_id in production_ids:
        _delete_production_record(conn, production_id, session.get('user_id'))
    cursor.execute(
        f'DELETE FROM production_schedules WHERE id IN ({placeholders})',
        schedule_ids,
    )


def _allocate_set_item_business_dates(items, business_dates):
    if not items:
        return []
    if not business_dates:
        raise ValueError('세트 일정 기간에 등록 가능한 작업일이 없습니다.')

    allocations = []
    total_qty = sum(int(item.get('required_quantity') or 0) for item in items)
    remaining_qty = max(total_qty, 0)
    date_cursor = 0
    item_count = len(items)
    total_dates = len(business_dates)

    for index, item in enumerate(items):
        qty = max(int(item.get('required_quantity') or 0), 0)
        items_left = item_count - index
        remaining_dates = max(total_dates - date_cursor, 0)
        if remaining_dates <= 0:
            allocated_dates = [business_dates[-1]]
        else:
            reserved_for_rest = max(items_left - 1, 0)
            max_days_for_item = max(1, remaining_dates - reserved_for_rest)
            proportional_days = max(1, round((qty / remaining_qty) * remaining_dates)) if remaining_qty > 0 else 1
            days_for_item = min(max_days_for_item, proportional_days)
            allocated_dates = business_dates[date_cursor: date_cursor + days_for_item]
            if not allocated_dates:
                allocated_dates = [business_dates[-1]]
            date_cursor += len(allocated_dates)
        remaining_qty = max(remaining_qty - qty, 0)
        allocations.append({**item, 'dates': allocated_dates})
    return allocations


def _sync_set_schedule_rows(
    conn,
    cursor,
    set_schedule_row,
    original_finished_product_id=None,
    allow_unallocated_remaining=False,
):
    set_schedule_id = int(set_schedule_row['id'] or 0)
    finished_product_id = int(set_schedule_row.get('finished_product_id') or 0)
    workplace = (set_schedule_row.get('workplace') or '').strip()
    start_date = _parse_iso_date(set_schedule_row.get('production_start_date'))
    production_end_date = _parse_iso_date(set_schedule_row.get('production_end_date'))
    if not start_date or not production_end_date:
        raise ValueError('세트 일정 시작일과 종료일을 확인해주세요.')
    if start_date > production_end_date:
        raise ValueError('세트 일정 종료일은 시작일보다 빠를 수 없습니다.')

    item_rows = _load_set_schedule_items(cursor, set_schedule_id)
    if not item_rows:
        raise ValueError('세트 일정에 등록된 반제품이 없습니다.')

    existing_record_count = 0
    linked_rows = _load_set_linked_rows(cursor, set_schedule_id)
    started_rows = [row for row in linked_rows if _is_started_set_row(row)]
    pending_rows = [
        row for row in linked_rows
        if not _is_started_set_row(row) and str(row.get('schedule_source') or '') != 'set_manual'
    ]
    manual_pending_rows = [
        row for row in linked_rows
        if not _is_started_set_row(row) and str(row.get('schedule_source') or '') == 'set_manual'
    ]
    if started_rows:
        if original_finished_product_id and int(original_finished_product_id) != finished_product_id:
            raise ValueError('생산이 시작된 세트 일정은 완제품을 변경할 수 없습니다.')

    if pending_rows:
        _delete_set_generated_rows(conn, cursor, [int(row['schedule_id']) for row in pending_rows if int(row.get('schedule_id') or 0) > 0])

    excluded_date_set = set(_parse_set_excluded_dates(set_schedule_row.get('excluded_dates')))
    business_dates = [
        value for value in _get_business_schedule_dates(conn, cursor, start_date, production_end_date)
        if value not in excluded_date_set
    ]
    # 생산 중·완료 건은 실적과 함께 고정한다. 수정된 세트 수량은 이 고정분을
    # 제외한 계획 건에만 다시 배분하며, 이미 진행된 날짜 이전으로 계획을 만들지
    # 않는다.
    if started_rows:
        latest_started_date = max(
            (str(row.get('scheduled_date') or '') for row in started_rows),
            default='',
        )
        if latest_started_date:
            business_dates = [value for value in business_dates if value > latest_started_date]
    finished_product_row = cursor.execute(
        'SELECT name FROM products WHERE id = ?',
        (finished_product_id,),
    ).fetchone()
    finished_product_name = (finished_product_row['name'] or '').strip() if finished_product_row else ''
    started_planned_by_component = defaultdict(int)
    for row in started_rows:
        component_product_id = int(row.get('component_product_id') or 0)
        if component_product_id <= 0:
            continue
        status_value = _normalize_schedule_state(row.get('production_status') or row.get('schedule_status'))
        frozen_quantity = row.get('actual_boxes') if status_value == '완료' else row.get('planned_boxes')
        started_planned_by_component[component_product_id] += int(float(frozen_quantity or row.get('planned_boxes') or 0))
    manual_linked_planned_by_component = defaultdict(int)
    for row in manual_pending_rows:
        component_product_id = int(row.get('component_product_id') or 0)
        if component_product_id > 0:
            manual_linked_planned_by_component[component_product_id] += int(float(row.get('planned_boxes') or 0))
    # Calendar에서 별도로 등록한 반제품 계획도 같은 세트 기간의 필요량을
    # 충족하는 계획으로 취급한다. 연결된 세트 행만 계산하면 수동 계획과 동일한
    # 반제품 일정이 다음 달에 중복 생성된다.
    manual_planned_by_component = _get_manual_set_component_planned_quantity(
        cursor,
        set_schedule_row,
        [item.get('component_product_id') for item in item_rows],
    )

    remaining_items = []
    for item in item_rows:
        component_product_id = int(item.get('component_product_id') or 0)
        required_quantity = int(item.get('required_quantity') or 0)
        started_quantity = int(started_planned_by_component.get(component_product_id, 0))
        manual_linked_quantity = int(manual_linked_planned_by_component.get(component_product_id, 0))
        manual_planned_quantity = int(manual_planned_by_component.get(component_product_id, 0))
        # 시작·완료분보다 수량을 낮춰도 허용한다. 이 경우 남은 계획만 0이 되며,
        # 시작·완료된 생산 건은 변경하지 않는다.
        remaining_quantity = max(
            required_quantity - started_quantity - manual_linked_quantity - manual_planned_quantity,
            0,
        )
        if remaining_quantity > 0:
            remaining_items.append({**item, 'required_quantity': remaining_quantity})

    if remaining_items and not business_dates and not allow_unallocated_remaining:
        raise ValueError('남은 세트 생산량을 배정할 작업일이 없습니다. 종료일을 확인해주세요.')
    allocations = (
        _allocate_set_item_business_dates(remaining_items, business_dates)
        if remaining_items and business_dates
        else []
    )
    generated_rows = []
    for item in allocations:
        component_product_id = int(item.get('component_product_id') or 0)
        required_quantity = int(item.get('required_quantity') or 0)
        priority = int(item.get('priority') or 0)
        item_line = str(item.get('line') or '').strip()
        item_dates = item.get('dates') or []
        component_name = str(item.get('component_product_name') or '').strip()
        if component_product_id <= 0 or required_quantity <= 0 or not item_dates:
            continue
        daily_quantities = _split_integer_quantity(required_quantity, len(item_dates))
        for day_index, scheduled_date in enumerate(item_dates):
            planned_boxes = int(daily_quantities[day_index] or 0)
            if planned_boxes <= 0:
                continue
            schedule_note = _build_set_schedule_note(
                set_schedule_id,
                finished_product_name,
                component_name,
                priority,
                set_schedule_row.get('note') or '',
            )
            schedule_id, production_id = _create_schedule_with_production(
                conn,
                cursor,
                product_id=component_product_id,
                scheduled_date=scheduled_date,
                planned_boxes=planned_boxes,
                note=schedule_note,
                production_lines_str=item_line,
                workplace=str(item.get('workplace') or workplace).strip(),
                schedule_source='set',
                set_schedule_id=set_schedule_id,
                set_schedule_item_id=int(item.get('id') or 0),
                line_usage_disabled=not bool(item_line),
            )
            generated_rows.append(
                {
                    'schedule_id': schedule_id,
                    'production_id': production_id,
                    'scheduled_date': scheduled_date,
                    'planned_boxes': planned_boxes,
                    'component_product_id': component_product_id,
                    'component_product_name': component_name,
                    'priority': priority,
                }
            )
    return {
        'generated_count': len(generated_rows),
        'generated_rows': generated_rows,
        'started_count': len(started_rows),
        'existing_record_count': existing_record_count,
    }


def _load_export_container_po_map(cursor, export_schedule_id):
    rows = cursor.execute(
        '''
        SELECT container_no, po_number
        FROM export_schedule_containers
        WHERE export_schedule_id = ?
        ORDER BY container_no
        ''',
        (export_schedule_id,),
    ).fetchall()
    return {int(row['container_no']): str(row['po_number'] or '').strip() for row in rows}


def _replace_export_container_po_rows(cursor, export_schedule_id, po_numbers):
    cursor.execute('DELETE FROM export_schedule_containers WHERE export_schedule_id = ?', (export_schedule_id,))
    for index, po_number in enumerate(po_numbers, start=1):
        cursor.execute(
            '''
            INSERT INTO export_schedule_containers (export_schedule_id, container_no, po_number)
            VALUES (?, ?, ?)
            ''',
            (export_schedule_id, index, po_number),
        )


def _normalize_schedule_state(status_value):
    return _normalize_production_status(status_value)


def _is_started_export_row(row):
    status_value = _normalize_schedule_state(row.get('production_status') or row.get('schedule_status'))
    # Exclude temp-saved rows that may have actual_boxes filled while status stays planned.
    return status_value in {'진행중', '완료'}


def _is_completed_export_row(row):
    """Only completed production records may contribute export output."""
    status_value = _normalize_schedule_state(row.get('production_status') or row.get('schedule_status'))
    return status_value == '완료'


def _build_export_schedule_note(export_schedule_id, container_label, note=''):
    prefix = f'[수출일정 #{export_schedule_id}'
    if container_label:
        prefix += f' / {container_label}'
    prefix += ']'
    extra = (note or '').strip()
    return f'{prefix} {extra}'.strip()


def _normalize_export_schedule_note(note, export_schedule_id=0, container_label=''):
    text = str(note or '').strip()
    target_id = int(export_schedule_id or 0)
    if not text or target_id <= 0 or not text.startswith('['):
        return text
    match = re.match(r'^\[[^\]#]*#\s*(\d+)(?:\s*/\s*([^\]]+))?\]\s*(.*)$', text)
    if not match:
        return text
    note_id = int(match.group(1) or 0)
    if note_id != target_id:
        return text
    normalized_label = str(container_label or '').strip() or str(match.group(2) or '').strip()
    extra_note = str(match.group(3) or '').strip()
    return _build_export_schedule_note(target_id, normalized_label, extra_note)


def _create_schedule_with_production(
    conn,
    cursor,
    *,
    product_id,
    scheduled_date,
    planned_boxes,
    note,
    production_lines_str,
    workplace,
    schedule_source='manual',
    export_schedule_id=None,
    set_schedule_id=None,
    set_schedule_item_id=None,
    export_container_no=None,
    export_container_label=None,
    line_usage_disabled=False,
):
    cursor.execute(
        '''
        INSERT INTO production_schedules (
            product_id, scheduled_date, planned_boxes, note, status, line, workplace,
            production_id, schedule_source, export_schedule_id, set_schedule_id, set_schedule_item_id,
            export_container_no, export_container_label, line_usage_disabled
        )
        VALUES (?, ?, ?, ?, '?덉젙', ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?)
        ''',
        (
            product_id,
            scheduled_date,
            planned_boxes,
            note,
            production_lines_str,
            workplace,
            schedule_source,
            export_schedule_id,
            set_schedule_id,
            set_schedule_item_id,
            export_container_no,
            export_container_label,
            1 if line_usage_disabled else 0,
        ),
    )
    schedule_id = cursor.lastrowid
    cursor.execute(
        '''
        INSERT INTO productions (
            product_id, production_date, planned_boxes, status, note, schedule_id, workplace,
            export_schedule_id, set_schedule_id, set_schedule_item_id, line_usage_disabled
        )
        VALUES (?, ?, ?, '?덉젙', ?, ?, ?, ?, ?, ?, ?)
        ''',
        (
            product_id,
            scheduled_date,
            planned_boxes,
            note,
            schedule_id,
            workplace,
            export_schedule_id,
            set_schedule_id,
            set_schedule_item_id,
            1 if line_usage_disabled else 0,
        ),
    )
    production_id = cursor.lastrowid
    cursor.execute('UPDATE production_schedules SET production_id = ? WHERE id = ?', (production_id, schedule_id))
    return schedule_id, production_id


def _load_export_linked_rows(cursor, export_schedule_id):
    rows = cursor.execute(
        '''
        SELECT
            ps.id as schedule_id,
            ps.scheduled_date,
            ps.planned_boxes,
            ps.status as schedule_status,
            ps.line,
            ps.note,
            ps.production_id,
            ps.export_container_no,
            ps.export_container_label,
            pr.id as linked_production_id,
            pr.actual_boxes,
            pr.status as production_status,
            pr.work_time,
            pr.expiry_date,
            pr.expiry_date_2,
            pr.expiry_date_3,
            pr.expiry_boxes_1,
            pr.expiry_boxes_2,
            pr.expiry_boxes_3,
            pr.sample_excluded_boxes_1,
            pr.sample_excluded_boxes_2,
            pr.sample_excluded_boxes_3
        FROM production_schedules ps
        LEFT JOIN productions pr ON pr.id = ps.production_id
        WHERE ps.export_schedule_id = ?
        ORDER BY ps.scheduled_date, ps.id
        ''',
        (export_schedule_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def _load_existing_export_completed_rows(cursor, workplace, product_id, start_date, production_end_date, export_schedule_id):
    rows = cursor.execute(
        '''
        SELECT
            pr.id as production_id,
            pr.production_date as scheduled_date,
            pr.actual_boxes,
            pr.status as production_status,
            pr.work_time,
            pr.expiry_date,
            pr.expiry_date_2,
            pr.expiry_date_3,
            pr.expiry_boxes_1,
            pr.expiry_boxes_2,
            pr.expiry_boxes_3,
            pr.sample_excluded_boxes_1,
            pr.sample_excluded_boxes_2,
            pr.sample_excluded_boxes_3,
            ps.id as schedule_id,
            ps.status as schedule_status
        FROM productions pr
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        WHERE pr.workplace = ?
          AND pr.product_id = ?
          AND pr.production_date >= ?
          AND pr.production_date <= ?
          AND COALESCE(pr.actual_boxes, 0) > 0
          AND COALESCE(ps.export_schedule_id, pr.export_schedule_id, 0) = 0
        ORDER BY pr.production_date, pr.id
        ''',
        (
            workplace,
            product_id,
            start_date.isoformat(),
            production_end_date.isoformat(),
        ),
    ).fetchall()
    return [dict(row) for row in rows if _is_completed_export_row(dict(row))]


def _allocate_export_boxes_to_containers(boxes_before, produced_boxes, container_box_quantities, total_limit=0):
    normalized_quantities = [int(quantity or 0) for quantity in (container_box_quantities or []) if int(quantity or 0) > 0]
    if not normalized_quantities:
        return []
    try:
        before_value = max(float(boxes_before or 0), 0.0)
    except (TypeError, ValueError):
        before_value = 0.0
    try:
        produced_value = max(float(produced_boxes or 0), 0.0)
    except (TypeError, ValueError):
        produced_value = 0.0
    if total_limit and before_value >= float(total_limit):
        return []
    if total_limit:
        produced_value = min(produced_value, max(float(total_limit) - before_value, 0.0))
    allocations = []
    cursor_value = before_value
    remaining = produced_value
    cumulative_limits = []
    running_total = 0.0
    for quantity in normalized_quantities:
        running_total += float(quantity)
        cumulative_limits.append(running_total)
    while remaining > 1e-9:
        container_no = _find_export_unit_no_by_total(cursor_value, normalized_quantities)
        if container_no is None or container_no > len(normalized_quantities):
            break
        container_limit = cumulative_limits[container_no - 1]
        previous_limit = cumulative_limits[container_no - 2] if container_no > 1 else 0.0
        position_in_container = max(cursor_value - previous_limit, 0.0)
        available_space = float(container_limit - previous_limit) - position_in_container
        if available_space <= 1e-9:
            available_space = float(container_limit - previous_limit)
        allocated_boxes = min(remaining, available_space)
        allocations.append(
            {
                'container_no': container_no,
                'boxes': float(allocated_boxes),
            }
        )
        remaining -= allocated_boxes
        cursor_value += allocated_boxes
    return allocations


def _load_production_raw_usage_by_ja_ho(cursor, production_ids):
    normalized_ids = [int(production_id) for production_id in (production_ids or []) if int(production_id or 0) > 0]
    if not normalized_ids:
        return {}
    placeholders = ','.join(['?'] * len(normalized_ids))
    rows = cursor.execute(
        f'''
        SELECT
            pmu.production_id,
            COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''), '미지정') AS ja_ho,
            COALESCE(NULLIF(TRIM(pmu.raw_material_name), ''), NULLIF(TRIM(rm.name), ''), '원초') AS raw_name,
            SUM(COALESCE(pmu.actual_quantity, 0)) AS raw_qty
        FROM production_material_usage pmu
        LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
        WHERE pmu.production_id IN ({placeholders})
          AND pmu.material_id IS NULL
          AND pmu.component_product_id IS NULL
          AND COALESCE(pmu.actual_quantity, 0) > 0
        GROUP BY pmu.production_id, ja_ho, raw_name
        ORDER BY pmu.production_id, raw_qty DESC, raw_name ASC
        ''',
        normalized_ids,
    ).fetchall()
    usage_map = defaultdict(list)
    for row in rows:
        usage_map[int(row['production_id'])].append(
            {
                'ja_ho': str(row['ja_ho'] or '미지정').strip() or '미지정',
                'raw_name': str(row['raw_name'] or '원초').strip() or '원초',
                'raw_qty': float(row['raw_qty'] or 0),
            }
        )
    return dict(usage_map)


def _load_production_raw_usage_summaries(cursor, production_ids):
    """Return each completed production's actual raw input and yield by raw lot."""
    normalized_ids = [int(production_id) for production_id in (production_ids or []) if int(production_id or 0) > 0]
    if not normalized_ids:
        return {}
    placeholders = ','.join(['?'] * len(normalized_ids))
    rows = cursor.execute(
        f'''
        SELECT
            pmu.production_id,
            COALESCE(NULLIF(TRIM(pmu.raw_material_name), ''), NULLIF(TRIM(rm.name), ''), '원초') AS raw_name,
            COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''), '') AS ja_ho,
            SUM(COALESCE(pmu.actual_quantity, 0)) AS actual_qty,
            SUM(COALESCE(pmu.expected_quantity, 0)) AS expected_qty
        FROM production_material_usage pmu
        LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
        WHERE pmu.production_id IN ({placeholders})
          AND pmu.material_id IS NULL
          AND pmu.component_product_id IS NULL
          AND COALESCE(pmu.actual_quantity, 0) > 0
        GROUP BY pmu.production_id, raw_name, ja_ho
        ORDER BY pmu.production_id, actual_qty DESC, raw_name ASC, ja_ho ASC
        ''',
        normalized_ids,
    ).fetchall()
    usage_map = defaultdict(list)
    for row in rows:
        actual_qty = float(row['actual_qty'] or 0)
        expected_qty = float(row['expected_qty'] or 0)
        usage_map[int(row['production_id'])].append(
            {
                'raw_name': str(row['raw_name'] or '원초').strip() or '원초',
                'ja_ho': str(row['ja_ho'] or '').strip(),
                'actual_qty': actual_qty,
                'expected_qty': expected_qty,
            }
        )
    return dict(usage_map)


def _build_export_container_raw_breakdown(cursor, completed_rows, container_box_quantities, export_quantity, po_number_map, unit_mode='container'):
    normalized_quantities = [int(quantity or 0) for quantity in (container_box_quantities or []) if int(quantity or 0) > 0]
    if not completed_rows or not normalized_quantities or export_quantity <= 0:
        return []

    sorted_rows = sorted(
        (dict(row) for row in completed_rows),
        key=lambda row: (
            str(row.get('scheduled_date') or ''),
            int(row.get('schedule_id') or 0),
            int(row.get('linked_production_id') or row.get('production_id') or 0),
        ),
    )
    production_ids = [
        int(row.get('linked_production_id') or row.get('production_id') or 0)
        for row in sorted_rows
        if int(row.get('linked_production_id') or row.get('production_id') or 0) > 0
    ]
    raw_usage_map = _load_production_raw_usage_by_ja_ho(cursor, production_ids)
    container_usage_map = {}
    produced_cursor = 0.0

    for row in sorted_rows:
        actual_boxes = max(float(_get_production_export_box_total(row) or 0), 0.0)
        if actual_boxes <= 0:
            continue
        allocations = _allocate_export_boxes_to_containers(
            produced_cursor,
            actual_boxes,
            normalized_quantities,
            total_limit=export_quantity,
        )
        allocated_total = sum(float(item['boxes'] or 0) for item in allocations)
        production_id = int(row.get('linked_production_id') or row.get('production_id') or 0)
        raw_usage_rows = raw_usage_map.get(production_id) or []
        production_raw_total = sum(float(item.get('raw_qty') or 0) for item in raw_usage_rows)

        for allocation in allocations:
            container_no = int(allocation['container_no'])
            allocated_boxes = float(allocation['boxes'] or 0)
            container_bucket = container_usage_map.setdefault(
                container_no,
                {
                    'produced_boxes': 0.0,
                    'ja_ho_map': {},
                },
            )
            container_bucket['produced_boxes'] += allocated_boxes

            if allocated_total <= 0 or production_raw_total <= 0:
                continue

            container_box_share = allocated_boxes / allocated_total
            for raw_usage in raw_usage_rows:
                raw_qty = float(raw_usage.get('raw_qty') or 0)
                if raw_qty <= 0:
                    continue
                ja_ho_key = str(raw_usage.get('ja_ho') or '미지정').strip() or '미지정'
                item_bucket = container_bucket['ja_ho_map'].setdefault(
                    ja_ho_key,
                    {
                        'ja_ho': ja_ho_key,
                        'raw_names': set(),
                        'raw_qty': 0.0,
                        'production_boxes': 0.0,
                    },
                )
                raw_name = str(raw_usage.get('raw_name') or '원초').strip() or '원초'
                item_bucket['raw_names'].add(raw_name)
                item_bucket['raw_qty'] += raw_qty * container_box_share
                item_bucket['production_boxes'] += allocated_boxes * (raw_qty / production_raw_total)

        produced_cursor += allocated_total

    suffix = _get_export_unit_suffix(unit_mode)
    breakdown_rows = []
    for container_no, target_box_quantity in enumerate(normalized_quantities, start=1):
        usage_bucket = container_usage_map.get(container_no) or {}
        ja_ho_map = usage_bucket.get('ja_ho_map') or {}
        produced_boxes = float(usage_bucket.get('produced_boxes') or 0)
        total_raw_qty = sum(float(item.get('raw_qty') or 0) for item in ja_ho_map.values())
        item_rows = []
        for item in sorted(
            ja_ho_map.values(),
            key=lambda value: (-float(value.get('raw_qty') or 0), str(value.get('ja_ho') or '')),
        ):
            raw_qty = float(item.get('raw_qty') or 0)
            production_boxes = float(item.get('production_boxes') or 0)
            ratio_pct = round((raw_qty / total_raw_qty) * 100, 1) if total_raw_qty > 0 else 0.0
            raw_names = sorted(name for name in item.get('raw_names', set()) if str(name or '').strip())
            item_rows.append(
                {
                    'ja_ho': item.get('ja_ho') or '미지정',
                    'raw_names': raw_names,
                    'raw_names_text': ', '.join(raw_names),
                    'raw_qty': round(raw_qty, 2),
                    'ratio_pct': ratio_pct,
                    'production_boxes': round(production_boxes, 1),
                }
            )
        breakdown_rows.append(
            {
                'container_no': container_no,
                'container_label': f'{container_no}{suffix}',
                'po_number': (po_number_map or {}).get(container_no, ''),
                'produced_boxes': round(produced_boxes, 1),
                'target_boxes': int(target_box_quantity),
                'total_raw_qty': round(total_raw_qty, 2),
                'breakdown_items': item_rows,
            }
        )
    return breakdown_rows


def _delete_export_generated_rows(cursor, export_schedule_id, schedule_ids):
    if not schedule_ids:
        return
    placeholders = ','.join(['?'] * len(schedule_ids))
    production_rows = cursor.execute(
        f'''
        SELECT id
        FROM productions
        WHERE schedule_id IN ({placeholders})
        ''',
        schedule_ids,
    ).fetchall()
    production_ids = [int(row['id']) for row in production_rows if row['id']]
    if production_ids:
        prod_placeholders = ','.join(['?'] * len(production_ids))
        cursor.execute(
            f'DELETE FROM production_material_usage WHERE production_id IN ({prod_placeholders})',
            production_ids,
        )
        cursor.execute(
            f'DELETE FROM productions WHERE id IN ({prod_placeholders})',
            production_ids,
        )
    cursor.execute(
        f'DELETE FROM production_schedules WHERE id IN ({placeholders})',
        schedule_ids,
    )


def _container_target_rows(container_box_quantities, produced_total, po_number_map=None, unit_mode='container'):
    rows = []
    produced_cursor = produced_total
    po_number_map = po_number_map or {}
    suffix = _get_export_unit_suffix(unit_mode)
    for index, quantity in enumerate(container_box_quantities, start=1):
        target_boxes = max(int(quantity or 0), 0)
        produced_boxes = min(target_boxes, max(produced_cursor, 0))
        remaining_boxes = max(target_boxes - produced_boxes, 0)
        rows.append(
            {
                'container_no': index,
                'container_label': f'{index}{suffix}',
                'po_number': po_number_map.get(index, ''),
                'target_boxes': int(target_boxes),
                'produced_boxes': int(produced_boxes),
                'remaining_boxes': int(remaining_boxes),
                'is_completed': int(remaining_boxes) <= 0 and int(target_boxes) > 0,
            }
        )
        produced_cursor -= produced_boxes
    return rows


def _get_export_row_locked_boxes(row):
    actual_boxes = float(row.get('actual_boxes') or 0)
    if actual_boxes > 0:
        return int(_get_production_export_box_total(row))
    return int(float(row.get('planned_boxes') or 0))


def _sync_export_schedule_rows(conn, cursor, export_row, original_product_id=None, preserve_schedule_ids=None):
    export_schedule_id = int(export_row['id'])
    product_id = int(export_row['product_id'])
    workplace = (export_row.get('workplace') or '').strip()
    export_quantity = int(export_row.get('export_quantity') or 0)
    container_box_quantities = _get_export_container_box_quantities(export_row)
    unit_mode = _normalize_export_unit_mode(export_row.get('unit_mode'))
    start_date = _parse_iso_date(export_row.get('production_start_date'))
    production_end_date = _parse_iso_date(export_row.get('production_end_date') or export_row.get('cutoff_date'))
    if not start_date or not production_end_date:
        raise ValueError('?앹궛 ?쒖옉?쇨낵 ?앹궛 醫낅즺?쇱쓣 ?뺤씤?댁＜?몄슂.')

    excluded_date_set = set(_parse_export_excluded_dates(export_row.get('excluded_dates')))
    preserve_schedule_ids = {int(schedule_id) for schedule_id in (preserve_schedule_ids or []) if schedule_id}
    linked_rows = _load_export_linked_rows(cursor, export_schedule_id)
    external_completed_rows = _load_existing_export_completed_rows(
        cursor,
        workplace,
        product_id,
        start_date,
        production_end_date,
        export_schedule_id,
    )
    started_rows = [row for row in linked_rows if _is_started_export_row(row)]
    preserved_rows = [
        row
        for row in linked_rows
        if not _is_started_export_row(row) and int(row.get('schedule_id') or 0) in preserve_schedule_ids
    ]
    untouched_rows = [
        row
        for row in linked_rows
        if not _is_started_export_row(row) and int(row.get('schedule_id') or 0) not in preserve_schedule_ids
    ]
    completed_rows = [row for row in started_rows if _is_completed_export_row(row)] + external_completed_rows
    in_progress_rows = [row for row in started_rows if not _is_completed_export_row(row)]
    fixed_rows = started_rows + external_completed_rows + preserved_rows

    if fixed_rows:
        started_dates = sorted(str(row['scheduled_date']) for row in fixed_rows if row.get('scheduled_date'))
        earliest_started = _parse_iso_date(started_dates[0])
        latest_started = _parse_iso_date(started_dates[-1])
        if original_product_id and int(original_product_id) != product_id:
            raise ValueError('?앹궛???쒖옉???섏텧 ?쇱젙? ?쒗뭹??蹂寃쏀븷 ???놁뒿?덈떎.')
        if earliest_started and start_date > earliest_started:
            raise ValueError('?앹궛???쒖옉???쇱젙蹂대떎 ??? ?쒖옉?쇰줈???섏젙?????놁뒿?덈떎.')
        if latest_started and production_end_date < latest_started:
            raise ValueError('?앹궛???쒖옉???쇱젙 ?댁쟾?쇰줈 ?앹궛 醫낅즺?쇱쓣 ?욌떦湲????놁뒿?덈떎.')

    if untouched_rows:
        _delete_export_generated_rows(cursor, export_schedule_id, [int(row['schedule_id']) for row in untouched_rows])

    fixed_date_set = {str(row['scheduled_date']) for row in fixed_rows if row.get('scheduled_date')}
    business_dates = [
        scheduled_date
        for scheduled_date in _get_business_schedule_dates(conn, cursor, start_date, production_end_date)
        if scheduled_date not in excluded_date_set or scheduled_date in fixed_date_set
    ]
    available_dates = [scheduled_date for scheduled_date in business_dates if scheduled_date not in fixed_date_set]
    produced_total = int(sum(_get_production_export_box_total(row) for row in completed_rows))
    locked_planned_total = int(
        sum(_get_export_row_locked_boxes(row) for row in (in_progress_rows + preserved_rows))
    )
    locked_total = produced_total + locked_planned_total
    if export_quantity < locked_total:
        raise ValueError('?대? ?앹궛???섎웾蹂대떎 ?곴쾶 ?섏텧 ?섎웾???섏젙?????놁뒿?덈떎.')
    remaining_total = max(export_quantity - locked_total, 0)

    if remaining_total > 0 and not available_dates:
        raise ValueError('?⑥? ?섎웾??諛곗젙???곸뾽?쇱씠 ?놁뒿?덈떎. ?쒖옉???먮뒗 ?앹궛 醫낅즺?쇱쓣 ?뺤씤?댁＜?몄슂.')

    line_text = (export_row.get('line') or '').strip()
    note_text = (export_row.get('note') or '').strip()
    line_values = _normalize_line_values(line_text.split(','))
    production_lines_str = ','.join(line_values)
    daily_quantities = _split_integer_quantity(remaining_total, len(available_dates))
    fixed_rows_by_date = {}
    for row in fixed_rows:
        scheduled_date = str(row.get('scheduled_date') or '')
        if not scheduled_date:
            continue
        fixed_rows_by_date.setdefault(scheduled_date, []).append(row)
    generated_quantity_by_date = {
        scheduled_date: int(daily_quantities[index] or 0) for index, scheduled_date in enumerate(available_dates)
    }
    daily_cursor_total = 0
    schedule_rows_for_audit = []

    for scheduled_date in business_dates:
        fixed_rows_for_date = fixed_rows_by_date.get(scheduled_date) or []
        if fixed_rows_for_date:
            for fixed_row in fixed_rows_for_date:
                planned_boxes = _get_export_row_locked_boxes(fixed_row)
                if planned_boxes <= 0:
                    continue
                day_total_before = daily_cursor_total
                unit_start_no, unit_end_no = _get_export_unit_span(day_total_before, planned_boxes, container_box_quantities)
                container_no = unit_start_no if unit_start_no else None
                container_label = _build_export_unit_label(unit_start_no, unit_end_no, unit_mode)
                daily_cursor_total += planned_boxes
                if fixed_row.get('schedule_id'):
                    cursor.execute(
                        '''
                        UPDATE production_schedules
                        SET export_container_no = ?,
                            export_container_label = ?
                        WHERE id = ?
                        ''',
                        (container_no, container_label, fixed_row['schedule_id']),
                    )
            continue

        planned_boxes = int(generated_quantity_by_date.get(scheduled_date) or 0)
        if planned_boxes <= 0:
            continue
        day_total_before = daily_cursor_total
        unit_start_no, unit_end_no = _get_export_unit_span(day_total_before, planned_boxes, container_box_quantities)
        container_no = unit_start_no if unit_start_no else None
        container_label = _build_export_unit_label(unit_start_no, unit_end_no, unit_mode)
        daily_cursor_total += planned_boxes

        schedule_note = _build_export_schedule_note(export_schedule_id, container_label, note_text)
        schedule_id, production_id = _create_schedule_with_production(
            conn,
            cursor,
            product_id=product_id,
            scheduled_date=scheduled_date,
            planned_boxes=planned_boxes,
            note=schedule_note,
            production_lines_str=production_lines_str,
            workplace=workplace,
            schedule_source='export',
            export_schedule_id=export_schedule_id,
            export_container_no=container_no,
            export_container_label=container_label,
        )
        schedule_rows_for_audit.append(
            {
                'schedule_id': schedule_id,
                'production_id': production_id,
                'scheduled_date': scheduled_date,
                'planned_boxes': planned_boxes,
                'container_label': container_label,
                'line': production_lines_str,
            }
        )

    return {
        'started_count': len(started_rows) + len(external_completed_rows),
        'started_dates': sorted(fixed_date_set),
        'produced_total': produced_total,
        'remaining_total': remaining_total,
        'generated_count': len(schedule_rows_for_audit),
        'generated_rows': schedule_rows_for_audit,
        'external_completed_count': len(external_completed_rows),
    }


def _resync_export_schedule_for_production(conn, cursor, production_id, preserve_current_plan=False):
    production_row = cursor.execute(
        '''
        SELECT
            pr.id,
            pr.product_id,
            pr.schedule_id,
            COALESCE(ps.export_schedule_id, pr.export_schedule_id, 0) as export_schedule_id
        FROM productions pr
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        WHERE pr.id = ?
        ''',
        (production_id,),
    ).fetchone()
    if not production_row:
        return None

    export_schedule_id = int(production_row['export_schedule_id'] or 0)
    if export_schedule_id <= 0:
        return None

    export_row = cursor.execute('SELECT * FROM export_schedules WHERE id = ?', (export_schedule_id,)).fetchone()
    if not export_row:
        return None

    preserve_schedule_ids = []
    if preserve_current_plan and production_row['schedule_id']:
        preserve_schedule_ids.append(int(production_row['schedule_id']))

    return _sync_export_schedule_rows(
        conn,
        cursor,
        dict(export_row),
        original_product_id=production_row['product_id'],
        preserve_schedule_ids=preserve_schedule_ids,
    )


def _reconnect_export_schedule_for_replacement_production(conn, cursor, production_id):
    """Reconnect a completed replacement production for a deleted export date.

    Removing an export-generated day deliberately records that date in
    ``excluded_dates``.  A subsequently registered completed production on the
    same date used to remain an unrelated manual record, so its quantity was
    absent from the export schedule.  Treat that exact combination of product,
    workplace, and excluded production date as a replacement for the deleted
    export day.
    """
    production_row = cursor.execute(
        '''
        SELECT pr.id, pr.product_id, pr.production_date, pr.workplace, pr.schedule_id,
               pr.status AS production_status, ps.status AS schedule_status,
               COALESCE(ps.export_schedule_id, pr.export_schedule_id, 0) AS export_schedule_id
        FROM productions pr
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        WHERE pr.id = ?
        ''',
        (production_id,),
    ).fetchone()
    if not production_row:
        return None

    production = dict(production_row)
    existing_export_id = int(production.get('export_schedule_id') or 0)
    if existing_export_id > 0:
        return _resync_export_schedule_for_production(conn, cursor, production_id)

    production_date = str(production.get('production_date') or '').strip()
    workplace = str(production.get('workplace') or '').strip()
    product_id = int(production.get('product_id') or 0)
    schedule_id = int(production.get('schedule_id') or 0)
    if not production_date or not workplace or product_id <= 0 or schedule_id <= 0:
        return None

    candidates = cursor.execute(
        '''
        SELECT *
        FROM export_schedules
        WHERE workplace = ?
          AND product_id = ?
          AND production_start_date <= ?
          AND COALESCE(NULLIF(production_end_date, ''), cutoff_date) >= ?
        ORDER BY id DESC
        ''',
        (workplace, product_id, production_date, production_date),
    ).fetchall()
    export_row = next(
        (
            dict(row)
            for row in candidates
            if production_date in set(_parse_export_excluded_dates(row['excluded_dates']))
        ),
        None,
    )
    if not export_row:
        return None

    export_schedule_id = int(export_row['id'])
    excluded_dates = set(_parse_export_excluded_dates(export_row.get('excluded_dates')))
    excluded_dates.discard(production_date)
    _save_export_excluded_dates(cursor, export_schedule_id, sorted(excluded_dates))

    schedule_note = _build_export_schedule_note(
        export_schedule_id,
        '',
        str(export_row.get('note') or '').strip(),
    )
    cursor.execute(
        '''
        UPDATE production_schedules
        SET schedule_source = 'export',
            export_schedule_id = ?,
            note = ?
        WHERE id = ?
        ''',
        (export_schedule_id, schedule_note, schedule_id),
    )
    cursor.execute(
        '''
        UPDATE productions
        SET export_schedule_id = ?, note = ?
        WHERE id = ?
        ''',
        (export_schedule_id, schedule_note, production_id),
    )

    refreshed_export_row = cursor.execute(
        'SELECT * FROM export_schedules WHERE id = ?',
        (export_schedule_id,),
    ).fetchone()
    # A manual re-registration may still be a planned row. Keep that row as a
    # fixed export day during the first re-sync; otherwise the normal cleanup
    # would delete it before its production is started.
    preserve_schedule_ids = []
    if not _is_started_export_row(production):
        preserve_schedule_ids.append(schedule_id)
    sync_result = _sync_export_schedule_rows(
        conn,
        cursor,
        dict(refreshed_export_row),
        original_product_id=product_id,
        preserve_schedule_ids=preserve_schedule_ids,
    )
    return {
        'export_schedule_id': export_schedule_id,
        'production_date': production_date,
        'sync_result': sync_result,
    }


def _save_export_excluded_dates(cursor, export_schedule_id, excluded_dates):
    serialized_dates = _serialize_export_excluded_dates(excluded_dates)
    cursor.execute(
        '''
        UPDATE export_schedules
        SET excluded_dates = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        ''',
        (
            serialized_dates,
            session.get('user', {}).get('username'),
            export_schedule_id,
        ),
    )
    return serialized_dates


def _save_set_excluded_dates(cursor, set_schedule_id, excluded_dates):
    serialized_dates = _serialize_set_excluded_dates(excluded_dates)
    cursor.execute(
        '''
        UPDATE set_schedules
        SET excluded_dates = ?,
            updated_by = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        ''',
        (
            serialized_dates,
            session.get('user', {}).get('username'),
            set_schedule_id,
        ),
    )
    return serialized_dates


def _link_completed_semi_production_to_set_schedule(cursor, production_id, product_id, production_date, workplace):
    """Attach an independently completed set component to its active set schedule."""
    component_product_id = int(product_id or 0)
    scheduled_date = str(production_date or '').strip()
    effective_workplace = str(workplace or '').strip()
    if component_product_id <= 0 or not scheduled_date or not effective_workplace:
        return None

    match = cursor.execute(
        '''
        SELECT ss.id AS set_schedule_id, ssi.id AS set_schedule_item_id
        FROM set_schedules ss
        JOIN set_schedule_items ssi ON ssi.set_schedule_id = ss.id
        WHERE COALESCE(NULLIF(ssi.workplace, ''), ss.workplace) = ?
          AND ssi.component_product_id = ?
          AND ss.production_start_date <= ?
          AND ss.production_end_date >= ?
        ORDER BY ss.production_start_date DESC, ss.id DESC
        LIMIT 1
        ''',
        (effective_workplace, component_product_id, scheduled_date, scheduled_date),
    ).fetchone()
    if not match:
        return None

    set_schedule_id = int(match['set_schedule_id'])
    set_schedule_item_id = int(match['set_schedule_item_id'])
    cursor.execute(
        '''
        UPDATE productions
        SET set_schedule_id = ?, set_schedule_item_id = ?
        WHERE id = ?
          AND COALESCE(set_schedule_id, 0) = 0
        ''',
        (set_schedule_id, set_schedule_item_id, production_id),
    )
    if cursor.rowcount <= 0:
        return None
    cursor.execute(
        '''
        UPDATE production_schedules
        SET set_schedule_id = ?, set_schedule_item_id = ?
        WHERE production_id = ?
        ''',
        (set_schedule_id, set_schedule_item_id, production_id),
    )
    return set_schedule_id


def _link_manual_semi_schedule_to_set_schedule(
    cursor, schedule_id, production_id, product_id, scheduled_date, workplace
):
    """Link a newly added semi-finished plan to the matching active set schedule.

    Manual plans added from the calendar remain manual plans, but are marked as a
    set-manual row so the set progress view includes them and later set re-syncs
    do not delete or duplicate their quantity.
    """
    component_product_id = int(product_id or 0)
    effective_date = str(scheduled_date or '').strip()
    effective_workplace = str(workplace or '').strip()
    if not schedule_id or not production_id or component_product_id <= 0 or not effective_date or not effective_workplace:
        return None

    match = cursor.execute(
        '''
        SELECT ss.id AS set_schedule_id, ssi.id AS set_schedule_item_id
        FROM set_schedules ss
        JOIN set_schedule_items ssi ON ssi.set_schedule_id = ss.id
        WHERE COALESCE(NULLIF(ssi.workplace, ''), ss.workplace) = ?
          AND ssi.component_product_id = ?
          AND ss.production_start_date <= ?
          AND ss.production_end_date >= ?
        ORDER BY ss.production_start_date DESC, ss.id DESC
        LIMIT 1
        ''',
        (effective_workplace, component_product_id, effective_date, effective_date),
    ).fetchone()
    if not match:
        return None

    set_schedule_id = int(match['set_schedule_id'])
    set_schedule_item_id = int(match['set_schedule_item_id'])
    cursor.execute(
        '''
        UPDATE production_schedules
        SET set_schedule_id = ?, set_schedule_item_id = ?, schedule_source = 'set_manual'
        WHERE id = ? AND COALESCE(set_schedule_id, 0) = 0
        ''',
        (set_schedule_id, set_schedule_item_id, int(schedule_id)),
    )
    if cursor.rowcount <= 0:
        return None
    cursor.execute(
        '''
        UPDATE productions
        SET set_schedule_id = ?, set_schedule_item_id = ?
        WHERE id = ? AND COALESCE(set_schedule_id, 0) = 0
        ''',
        (set_schedule_id, set_schedule_item_id, int(production_id)),
    )
    return set_schedule_id


def _resync_schedules_for_work_day_change(conn, cursor, work_date):
    work_date_text = str(work_date or '').strip()
    if not work_date_text:
        return {'set_resynced': 0, 'export_resynced': 0}

    set_rows = cursor.execute(
        '''
        SELECT *
        FROM set_schedules
        WHERE production_start_date <= ?
          AND production_end_date >= ?
        ORDER BY production_start_date, id
        ''',
        (work_date_text, work_date_text),
    ).fetchall()
    export_rows = cursor.execute(
        '''
        SELECT *
        FROM export_schedules
        WHERE production_start_date <= ?
          AND COALESCE(NULLIF(production_end_date, ''), cutoff_date) >= ?
        ORDER BY production_start_date, id
        ''',
        (work_date_text, work_date_text),
    ).fetchall()

    set_resynced = 0
    export_resynced = 0

    for row in set_rows:
        _sync_set_schedule_rows(conn, cursor, dict(row))
        set_resynced += 1

    for row in export_rows:
        _sync_export_schedule_rows(conn, cursor, dict(row))
        export_resynced += 1

    return {
        'set_resynced': set_resynced,
        'export_resynced': export_resynced,
    }


def _get_production_material_section(row):
    category = (row.get('category') or '').strip()
    normalized_category = _normalize_pack_material_category(category)
    if category in ('기름', '소금') or '기름' in category or '유지' in category or '소금' in category:
        return 'base'
    if normalized_category == 'inner':
        return 'pack_inner'
    if normalized_category == 'outer':
        return 'pack_outer'
    if normalized_category == 'box':
        return 'pack_box'
    if normalized_category == 'silica':
        return 'pack_silica'
    if normalized_category == 'tray':
        return 'pack_tray'
    return 'pack_other'


def _get_production_material_sort_key(row):
    category = (row.get('category') or '').strip()
    name = (row.get('material_name') or '').strip()
    if category == '기름' or '기름' in category or '유지' in category:
        if '해바라기' in name:
            return f'0-0-{name}'
        if '참기름' in name:
            return f'0-1-{name}'
        return f'0-2-{name}'
    if category == '소금' or '소금' in category:
        return f'1-0-{name}'
    return f'9-0-{name}'


def _normalize_pack_material_category(raw_category):
    text = str(raw_category or '').strip()
    if not text:
        return 'etc'
    compact = text.replace(' ', '')
    if compact in ('박스', '박스') or '박스' in text:
        return 'box'
    if compact in ('내포', '내포') or '내포' in text:
        return 'inner'
    if compact == '외포' or '외포' in text:
        return 'outer'
    if compact == '실리카' or '실리카' in text:
        return 'silica'
    if compact == '트레이' or '트레이' in text:
        return 'tray'
    return 'etc'


_VARIANT_MATERIAL_FIELDS = {
    '실리카': 'selected_silica_material_id',
    '파우치': 'selected_pouch_material_id',
}


def _filter_selected_variant_bom_rows(rows, selections=None):
    if not rows:
        return []

    selected_fields = _VARIANT_MATERIAL_FIELDS
    selected_map = {category: {} for category in selected_fields}
    material_maps = {category: defaultdict(list) for category in selected_fields}
    for row in rows:
        row_dict = dict(row)
        product_id = int(row_dict.get('product_id') or 0)
        material_id = int(row_dict.get('material_id') or 0)
        if product_id <= 0:
            continue
        category = (row_dict.get('material_category') or row_dict.get('category') or '').strip()
        field_name = selected_fields.get(category)
        if not field_name:
            continue
        if product_id not in selected_map[category]:
            selected_map[category][product_id] = int(row_dict.get(field_name) or 0)
        if material_id > 0 and material_id not in material_maps[category][product_id]:
            material_maps[category][product_id].append(material_id)

    effective_maps = {category: {} for category in selected_fields}
    for category, product_materials in material_maps.items():
        for product_id, material_ids in product_materials.items():
            selected_id = (selections or {}).get(category) or selected_map[category].get(product_id, 0)
            if selected_id in material_ids:
                effective_maps[category][product_id] = selected_id
            elif material_ids:
                effective_maps[category][product_id] = material_ids[0]

    filtered = []
    for row in rows:
        row_dict = dict(row)
        product_id = int(row_dict.get('product_id') or 0)
        material_id = int(row_dict.get('material_id') or 0)
        category = (row_dict.get('material_category') or row_dict.get('category') or '').strip()
        if product_id > 0 and material_id > 0 and category in effective_maps:
            effective_id = effective_maps[category].get(product_id)
            if effective_id and material_id != effective_id:
                continue
        filtered.append(row_dict)
    return filtered


def _get_register_variant_groups(cursor, production_id, bom_rows):
    options_by_category = defaultdict(dict)
    for bom in bom_rows:
        category = (bom['material_category'] or '').strip()
        if category in _VARIANT_MATERIAL_FIELDS and bom['material_id']:
            options_by_category[category].setdefault(bom['material_id'], bom)
    groups = {
        category: {'options': options, 'usage': [], 'form_field': f'register_{_VARIANT_MATERIAL_FIELDS[category]}'}
        for category, options in options_by_category.items()
        if len(options) > 1
    }
    if not groups:
        return groups

    usage_rows = cursor.execute(
        '''
        SELECT pmu.id, pmu.material_id, m.category
        FROM production_material_usage pmu
        JOIN materials m ON m.id = pmu.material_id
        WHERE pmu.production_id = ?
        ''',
        (production_id,),
    ).fetchall()
    for row in usage_rows:
        group = groups.get((row['category'] or '').strip())
        if group and row['material_id'] in group['options']:
            group['usage'].append(dict(row))

    for category, group in groups.items():
        options = group['options']
        first_option = next(iter(options.values()))
        default_id = first_option[_VARIANT_MATERIAL_FIELDS[category]]
        used_ids = {row['material_id'] for row in group['usage']}
        group['selected'] = (
            next(iter(used_ids)) if len(used_ids) == 1
            else (default_id if default_id in options else first_option['material_id'])
        )
    return groups


def _register_variant_selections(groups):
    return {category: group['selected'] for category, group in groups.items()}


def _normalize_set_item_type(raw_value, category=''):
    value = str(raw_value or '').strip().lower()
    normalized_category = str(category or '').strip()
    if normalized_category != '세트':
        return ''
    if value in {'finished', '완제품'}:
        return 'finished'
    if value in {'semi', '반제품'}:
        return 'semi'
    return ''


def _row_value(row, key, default=None):
    if row is None:
        return default
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row[key]
    except Exception:
        return default


def _is_set_semi_product_row(product_row):
    if not product_row:
        return False
    return (
        str(_row_value(product_row, 'category') or '').strip() == '세트'
        and _normalize_set_item_type(_row_value(product_row, 'set_item_type'), '세트') == 'semi'
    )


def _is_set_finished_product_row(product_row):
    if not product_row:
        return False
    return (
        str(_row_value(product_row, 'category') or '').strip() == '세트'
        and _normalize_set_item_type(_row_value(product_row, 'set_item_type'), '세트') == 'finished'
    )


def _is_set_stock_product_row(product_row):
    return _is_set_semi_product_row(product_row) or _is_set_finished_product_row(product_row)


def _get_product_stock(cursor, product_id, workplace):
    cursor.execute(
        '''
        SELECT COALESCE(current_stock, 0) AS current_stock
        FROM product_stocks
        WHERE product_id = ?
          AND workplace = ?
        ''',
        (product_id, workplace),
    )
    row = cursor.fetchone()
    return float(row['current_stock'] or 0) if row else 0.0


def _adjust_product_stock(cursor, product_id, workplace, delta_qty, action, note='', production_id=None, created_by=''):
    qty = round(float(delta_qty or 0), 4)
    if abs(qty) <= 1e-9 or not product_id or not workplace:
        return 0.0
    current_stock = _get_product_stock(cursor, product_id, workplace)
    new_stock = round(current_stock + qty, 4)
    if new_stock < -1e-9:
        raise ValueError('반제품 재고가 부족합니다.')
    cursor.execute(
        '''
        INSERT INTO product_stocks (product_id, workplace, current_stock, updated_at)
        VALUES (?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(product_id, workplace)
        DO UPDATE SET current_stock = excluded.current_stock, updated_at = CURRENT_TIMESTAMP
        ''',
        (product_id, workplace, max(new_stock, 0.0)),
    )
    cursor.execute(
        '''
        INSERT INTO product_stock_logs (
            product_id, workplace, action, quantity, note, production_id, created_by
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ''',
        (product_id, workplace, action, qty, note, production_id, created_by),
    )
    return max(new_stock, 0.0)


def _restore_component_usage_for_production(cursor, production_id, workplace, actor_username, note_prefix='production_restore'):
    cursor.execute(
        '''
        SELECT component_product_id, SUM(COALESCE(actual_quantity, 0)) AS qty
        FROM production_material_usage
        WHERE production_id = ?
          AND component_product_id IS NOT NULL
          AND COALESCE(actual_quantity, 0) > 0
        GROUP BY component_product_id
        ''',
        (production_id,),
    )
    cursor.execute(
        '''
        DELETE FROM production_component_lot_usage
        WHERE production_usage_id IN (
            SELECT id FROM production_material_usage WHERE production_id = ?
        )
        ''',
        (production_id,),
    )
    restored_ids = set()
    for row in cursor.fetchall():
        component_product_id = int(row['component_product_id'] or 0)
        qty = float(row['qty'] or 0)
        if component_product_id <= 0 or qty <= 0:
            continue
        _adjust_product_stock(
            cursor,
            component_product_id,
            workplace,
            qty,
            'RETURN',
            f'{note_prefix}:{production_id}',
            production_id,
            actor_username,
        )
        restored_ids.add(component_product_id)
    return restored_ids


def _record_component_product_fifo_usage(cursor, production_usage_id, component_product_id, required_qty, workplace):
    """Store the semi-finished product lots consumed by a set assembly, oldest output first."""
    if not production_usage_id or component_product_id <= 0 or required_qty <= 0:
        return 0.0

    cursor.execute('DELETE FROM production_component_lot_usage WHERE production_usage_id = ?', (production_usage_id,))
    output_rows = cursor.execute(
        '''
        SELECT id, production_date, expiry_date, expiry_date_2, expiry_date_3,
               expiry_boxes_1, expiry_boxes_2, expiry_boxes_3,
               sample_excluded_boxes_1, sample_excluded_boxes_2, sample_excluded_boxes_3,
               actual_boxes
        FROM productions
        WHERE product_id = ?
          AND workplace = ?
          AND COALESCE(actual_boxes, 0) > 0
        ORDER BY production_date ASC, id ASC
        ''',
        (component_product_id, workplace),
    ).fetchall()
    used_rows = cursor.execute(
        '''
        SELECT component_production_id, COALESCE(expiry_date, '') AS expiry_date,
               SUM(COALESCE(quantity, 0)) AS used_quantity
        FROM production_component_lot_usage
        WHERE component_product_id = ?
        GROUP BY component_production_id, COALESCE(expiry_date, '')
        ''',
        (component_product_id,),
    ).fetchall()
    used_by_lot = {
        (int(row['component_production_id'] or 0), str(row['expiry_date'] or '')): float(row['used_quantity'] or 0)
        for row in used_rows
    }

    remaining_need = round(float(required_qty or 0), 4)
    recorded_quantity = 0.0
    for output_row in output_rows:
        output = dict(output_row)
        expiry_rows, _ = _build_production_expiry_rows(output)
        output_lots = []
        for expiry_row in expiry_rows:
            try:
                lot_quantity = float(expiry_row.get('boxes') or 0)
            except (TypeError, ValueError):
                lot_quantity = 0.0
            if lot_quantity > 0:
                output_lots.append((str(expiry_row.get('date') or ''), lot_quantity))
        if not output_lots:
            output_lots = [(str(output.get('expiry_date') or ''), float(output.get('actual_boxes') or 0))]

        for expiry_date, output_quantity in output_lots:
            if remaining_need <= 1e-9:
                break
            lot_key = (int(output['id']), expiry_date)
            available_quantity = max(float(output_quantity or 0) - float(used_by_lot.get(lot_key, 0) or 0), 0.0)
            consumed_quantity = min(remaining_need, available_quantity)
            if consumed_quantity <= 1e-9:
                continue
            cursor.execute(
                '''
                INSERT INTO production_component_lot_usage
                (production_usage_id, component_production_id, component_product_id, receiving_date, expiry_date, quantity)
                VALUES (?, ?, ?, ?, ?, ?)
                ''',
                (
                    production_usage_id,
                    int(output['id']),
                    component_product_id,
                    str(output.get('production_date') or ''),
                    expiry_date,
                    consumed_quantity,
                ),
            )
            remaining_need = round(remaining_need - consumed_quantity, 4)
            recorded_quantity += consumed_quantity

    # Product stock can also contain manual inventory adjustments. Preserve the usage record even
    # when there is no identifiable production lot, rather than blocking a valid stock deduction.
    if remaining_need > 1e-9:
        cursor.execute(
            '''
            INSERT INTO production_component_lot_usage
            (production_usage_id, component_product_id, receiving_date, expiry_date, quantity)
            VALUES (?, ?, ?, ?, ?)
            ''',
            (production_usage_id, component_product_id, '', '', remaining_need),
        )
        recorded_quantity += remaining_need
    return round(recorded_quantity, 4)


def _consume_component_product_stock(cursor, component_product_id, required_qty, production_id, workplace, actor_username, production_usage_id=None):
    need_qty = round(float(required_qty or 0), 4)
    if component_product_id <= 0 or need_qty <= 0:
        return 0.0
    available_qty = _get_product_stock(cursor, component_product_id, workplace)
    if available_qty + 1e-9 < need_qty:
        cursor.execute('SELECT name FROM products WHERE id = ?', (component_product_id,))
        product_row = cursor.fetchone()
        product_name = product_row['name'] if product_row else f'반제품 {component_product_id}'
        raise ValueError(
            f'{product_name} 반제품 재고가 부족합니다. 필요 {need_qty:.1f}, 현재 {available_qty:.1f}'
        )
    _adjust_product_stock(
        cursor,
        component_product_id,
        workplace,
        -need_qty,
        'CONSUME',
        f'production:{production_id}',
        production_id,
        actor_username,
    )
    _record_component_product_fifo_usage(
        cursor,
        production_usage_id,
        component_product_id,
        need_qty,
        workplace,
    )
    return need_qty


def _normalize_production_status(status_value):
    s = (status_value or '').strip()
    done = '\uC644\uB8CC'
    planned = '\uC608\uC815'
    in_progress = '\uC9C4\uD589\uC911'
    broken_planned_statuses = {'?\ub349\uc819'}
    broken_completed_statuses = {'?\uafa8\uc9ba', '\ufffd\u03f7\ufffd'}
    if not s:
        return planned
    if s in broken_completed_statuses or s == done or done in s:
        return done
    if s == in_progress:
        return in_progress
    if s in broken_planned_statuses or s == planned or s == '\uACC4\uD68D' or planned in s:
        return planned
    return s


def _is_material_requirement_schedule_status(status_value):
    """Return whether the schedule still requires materials for its plan."""
    return _normalize_production_status(status_value) in {
        _normalize_production_status('예정'),
        _normalize_production_status('진행중'),
    }


def _build_material_requirement_product_box_map(schedule_rows):
    """Sum planned boxes by product for every unfinished production schedule."""
    product_box_map = {}
    for raw_row in schedule_rows:
        row = dict(raw_row)
        if not _is_material_requirement_schedule_status(row.get('status')):
            continue
        product_id = int(row.get('product_id') or 0)
        planned_boxes = float(row.get('planned_boxes') or 0)
        if product_id <= 0 or planned_boxes <= 0:
            continue
        product_box_map[product_id] = product_box_map.get(product_id, 0.0) + planned_boxes
    return product_box_map


def _normalize_production_entry_mode(entry_mode):
    return 'register' if str(entry_mode or '').strip().lower() == 'register' else 'standard'


def _is_register_entry_mode(entry_mode):
    return _normalize_production_entry_mode(entry_mode) == 'register'


def _refresh_register_usage_expected_quantity(cursor, production_id, where_sql, where_params, total_expected):
    """Refresh expected/loss/yield values for register-mode usage rows.

    One BOM item can have several lot rows.  Distribute the updated BOM total by
    their actual use so the total expected quantity is not duplicated per lot.
    """
    rows = cursor.execute(
        f'''
        SELECT id, COALESCE(actual_quantity, 0) AS actual_quantity
        FROM production_material_usage
        WHERE production_id = ? AND ({where_sql})
        ORDER BY id
        ''',
        [production_id, *where_params],
    ).fetchall()
    if not rows:
        return 0
    expected_total = round(float(total_expected or 0), 4)
    actual_total = sum(max(float(row['actual_quantity'] or 0), 0) for row in rows)
    allocated = 0.0
    for index, row in enumerate(rows):
        actual = max(float(row['actual_quantity'] or 0), 0)
        if index == len(rows) - 1:
            expected = round(expected_total - allocated, 4)
        elif actual_total > 0:
            expected = round(expected_total * actual / actual_total, 4)
        else:
            expected = round(expected_total / len(rows), 4)
        allocated += expected
        loss = round(actual - expected, 4)
        yield_rate = round(expected / actual * 100, 2) if actual > 0 and expected > 0 else None
        cursor.execute(
            '''
            UPDATE production_material_usage
            SET expected_quantity = ?, loss_quantity = ?, yield_rate = ?
            WHERE id = ?
            ''',
            (expected, loss, yield_rate, row['id']),
        )
    return len(rows)


def _refresh_register_raw_usage_expected_quantities(cursor, production_id, product_id, actual_boxes):
    """Allocate each raw-material BOM requirement once across its saved lots.

    Register mode saves one usage row per selected raw lot.  Those rows can use
    different raw-material IDs while referring to the same raw code, so refresh
    them by code and avoid treating duplicate BOM links as additional usage.
    """
    if int(product_id or 0) <= 0 or float(actual_boxes or 0) <= 0:
        return 0
    bom_rows = cursor.execute(
        '''
        SELECT b.raw_material_id, COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
               COALESCE(NULLIF(TRIM(rm.code), ''), '') AS raw_code
        FROM bom b
        LEFT JOIN raw_materials rm ON rm.id = b.raw_material_id
        WHERE b.product_id = ? AND b.raw_material_id IS NOT NULL
        ORDER BY b.id
        ''',
        (product_id,),
    ).fetchall()
    refreshed_count = 0
    seen_raw_keys = set()
    for bom in bom_rows:
        raw_material_id = int(bom['raw_material_id'] or 0)
        raw_code = str(bom['raw_code'] or '').strip()
        raw_key = raw_code or f'id:{raw_material_id}'
        if raw_material_id <= 0 or raw_key in seen_raw_keys:
            continue
        seen_raw_keys.add(raw_key)
        total_expected = round(float(bom['quantity_per_box'] or 0) * float(actual_boxes), 4)
        if total_expected <= 0:
            continue
        if raw_code:
            refreshed_count += _refresh_register_usage_expected_quantity(
                cursor,
                production_id,
                '''(raw_material_code_snapshot = ?
                    OR raw_material_id IN (SELECT id FROM raw_materials WHERE COALESCE(NULLIF(TRIM(code), ''), '') = ?))''',
                [raw_code, raw_code],
                total_expected,
            )
        else:
            refreshed_count += _refresh_register_usage_expected_quantity(
                cursor, production_id, 'raw_material_id = ?', [raw_material_id], total_expected
            )
    return refreshed_count


def _get_production_entry_mode_meta(entry_mode):
    if _is_register_entry_mode(entry_mode):
        return {
            'mode': 'register',
            'label': '등록모드',
            'class_name': 'register-mode',
        }
    return {
        'mode': 'standard',
        'label': '',
        'class_name': '',
    }


def _normalize_workplace_key(workplace_value):
    return ''.join(str(workplace_value or '').strip().lower().split())


def _has_production_workplace_access(viewer_workplace, production_workplace, user=None):
    viewer_key = _normalize_workplace_key(viewer_workplace)
    production_key = _normalize_workplace_key(production_workplace)
    if not viewer_key or not production_key:
        return True
    if viewer_key == production_key:
        return True
    # A user assigned the production/admin role at the record's workplace may
    # edit it without first switching the global workplace selector.
    return get_effective_user_role(user or session.get('user'), production_workplace) in {'admin', 'production'}


def _get_effective_production_workplace(cursor, production):
    production = production or {}
    record_workplace = str(production.get('workplace') or '').strip()
    if record_workplace:
        return record_workplace
    set_schedule_id = int(production.get('set_schedule_id') or 0)
    if set_schedule_id > 0:
        row = cursor.execute(
            'SELECT workplace FROM set_schedules WHERE id = ?',
            (set_schedule_id,),
        ).fetchone()
        if row and str(row['workplace'] or '').strip():
            return str(row['workplace']).strip()
    return ''


def _load_schedule_stats_products(cursor, workplace):
    cursor.execute(
        '''
        SELECT
            pr.product_id as id,
            COALESCE(NULLIF(TRIM(p.name), ''), '미등록 상품') as name,
            COALESCE(NULLIF(TRIM(p.code), ''), printf('P%05d', pr.product_id)) as code,
            pr.status as production_status,
            MAX(pr.production_date) as latest_production_date
        FROM productions pr
        LEFT JOIN products p ON p.id = pr.product_id
        WHERE COALESCE(NULLIF(TRIM(pr.workplace), ''), ?) = ?
          AND pr.product_id IS NOT NULL
        GROUP BY pr.product_id, p.name, p.code, pr.status
        ORDER BY name ASC, pr.product_id ASC
        ''',
        (workplace, workplace),
    )
    products = {}
    done_status = _normalize_production_status('\uC644\uB8CC')
    for row in cursor.fetchall():
        item = dict(row)
        product_id = int(item.get('id') or 0)
        if product_id <= 0:
            continue
        if _normalize_production_status(item.get('production_status')) != done_status:
            continue
        current = products.get(product_id)
        if not current or (item.get('latest_production_date') or '') > (current.get('latest_production_date') or ''):
            products[product_id] = {
                'id': product_id,
                'name': item.get('name') or f'상품 {product_id}',
                'code': item.get('code') or f'P{product_id:05d}',
                'latest_production_date': item.get('latest_production_date') or '',
            }
    return sorted(products.values(), key=lambda item: (item.get('name') or '', item.get('code') or '', item.get('id') or 0))


def _build_production_expiry_rows(production_row, default_expiry_date=''):
    rows = []
    raw_dates = [
        (production_row.get('expiry_date') or '').strip() or (default_expiry_date or ''),
        (production_row.get('expiry_date_2') or '').strip(),
        (production_row.get('expiry_date_3') or '').strip(),
    ]
    raw_boxes = [
        production_row.get('expiry_boxes_1'),
        production_row.get('expiry_boxes_2'),
        production_row.get('expiry_boxes_3'),
    ]
    raw_sample_boxes = [
        production_row.get('sample_excluded_boxes_1'),
        production_row.get('sample_excluded_boxes_2'),
        production_row.get('sample_excluded_boxes_3'),
    ]
    visible_count = 1
    for idx, (expiry_date, box_value, sample_box_value) in enumerate(zip(raw_dates, raw_boxes, raw_sample_boxes), start=1):
        has_date = bool((expiry_date or '').strip())
        has_box = box_value not in (None, '')
        has_sample = sample_box_value not in (None, '')
        if idx > 1 and (has_date or has_box or has_sample):
            visible_count = idx
        try:
            box_float = float(box_value) if box_value not in (None, '') else None
        except (TypeError, ValueError):
            box_float = None
        try:
            sample_float = float(sample_box_value) if sample_box_value not in (None, '') else 0.0
        except (TypeError, ValueError):
            sample_float = 0.0
        rows.append(
            {
                'index': idx,
                'date': expiry_date,
                'boxes': box_value,
                'sample_boxes': sample_box_value,
                'export_boxes': max((box_float or 0.0) - sample_float, 0.0) if box_float is not None else 0.0,
                'has_value': has_date or has_box or has_sample,
            }
        )
    return rows, visible_count


def _calculate_product_expiry_date(production_date, expiry_months):
    production_date = (production_date or '').strip()
    try:
        prod_dt = datetime.strptime(production_date, '%Y-%m-%d').date()
        expiry_months = int(expiry_months or 12)
        month_index = (prod_dt.month - 1) + expiry_months
        expiry_year = prod_dt.year + (month_index // 12)
        expiry_month = (month_index % 12) + 1
        expiry_day = min(prod_dt.day, calendar.monthrange(expiry_year, expiry_month)[1])
        return (date(expiry_year, expiry_month, expiry_day) - timedelta(days=1)).isoformat()
    except Exception:
        return production_date


def _get_product_raw_options(product_row):
    values = []
    for sok_key, sheet_key in (
        ('sok_per_box', 'sheets_per_pack'),
        ('sok_per_box_2', 'sheets_per_pack_2'),
        ('sok_per_box_3', 'sheets_per_pack_3'),
    ):
        try:
            sok_value = float(product_row.get(sok_key) or 0)
        except (TypeError, ValueError, AttributeError):
            sok_value = 0.0
        if sok_value <= 0:
            continue
        try:
            sheet_value = int(float(product_row.get(sheet_key) or 0))
        except (TypeError, ValueError, AttributeError):
            sheet_value = 0
        values.append({
            # 0.0089속처럼 소수 넷째 자리까지 등록된 원초 사용량을 보존한다.
            # 둘째 자리 반올림은 생산 수량을 곱할 때 큰 오차를 만든다.
            'sok_per_box': round(sok_value, 4),
            'sheets_per_pack': sheet_value,
        })
    return values


def _resolve_raw_sok_mode(product_row, mode_value):
    values = _get_product_raw_options(product_row)
    if not values:
        return 1, {'sok_per_box': 0.0, 'sheets_per_pack': 0}, []
    try:
        mode = int(mode_value or 1)
    except (TypeError, ValueError):
        mode = 1
    if mode < 1:
        mode = 1
    if mode > len(values):
        mode = 1
    return mode, values[mode - 1], values


def _normalize_register_mode_raw_bom_quantity(product_row, quantity_per_box):
    try:
        bom_qty = float(quantity_per_box or 0)
    except (TypeError, ValueError):
        return 0.0
    if bom_qty <= 0:
        return 0.0

    for option in _get_product_raw_options(product_row):
        try:
            sok_value = float(option.get('sok_per_box') or 0)
            sheets_value = float(option.get('sheets_per_pack') or 0)
        except (TypeError, ValueError, AttributeError):
            continue
        if sok_value <= 0 or sheets_value <= 0:
            continue
        if abs(bom_qty - (sok_value * sheets_value)) < 1e-6:
            return round(sok_value, 4)
    return bom_qty


def _compose_raw_usage_note(user_note, raw_sok_mode, per_box_value, sheets_per_pack=0, base_sheets_per_pack=0):
    base_note = (user_note or '').strip()
    auto_note = ''
    if int(raw_sok_mode or 1) > 1 and float(per_box_value or 0) > 0:
        if int(sheets_per_pack or 0) > 0:
            if int(base_sheets_per_pack or 0) > 0:
                auto_note = f"매수 변경 적용: {int(base_sheets_per_pack)}매 -> {int(sheets_per_pack)}매"
            else:
                auto_note = f"매수 변경 적용: {int(sheets_per_pack)}매"
    if auto_note and base_note:
        if base_note.startswith(auto_note):
            return base_note
        return f"{auto_note}\n{base_note}"
    return auto_note or base_note


def _format_box_count_text(value):
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return '0'
    rounded = round(number, 1)
    if abs(rounded - round(rounded)) < 1e-9:
        return str(int(round(rounded)))
    return f'{rounded:.1f}'.rstrip('0').rstrip('.')


def _build_sample_usage_auto_note(expiry_rows):
    parts = []
    for row in expiry_rows or []:
        try:
            sample_boxes = float(row.get('sample_boxes') or 0)
        except (TypeError, ValueError, AttributeError):
            sample_boxes = 0.0
        if sample_boxes <= 0:
            continue
        label = (row.get('date') or '').strip() or f"{int(row.get('index') or 0)}李??뚮퉬湲고븳"
        parts.append(f'{label} {_format_box_count_text(sample_boxes)}諛뺤뒪')
    if not parts:
        return ''
    return f"?섑뵆 ?쒖쇅: {', '.join(parts)} (?섏텧 ?쇱젙???쒖쇅)"


def _compose_raw_usage_note(
    user_note,
    raw_sok_mode,
    per_box_value,
    sheets_per_pack=0,
    base_sheets_per_pack=0,
    sample_auto_note='',
):
    base_note = (user_note or '').strip()
    filtered_lines = []
    for line in base_note.splitlines():
        stripped = line.strip()
        if stripped.startswith('매수 변경 적용:'):
            continue
        if stripped.startswith('?섑뵆 ?쒖쇅:'):
            continue
        filtered_lines.append(line)
    base_note = '\n'.join(filtered_lines).strip()

    auto_lines = []
    if int(raw_sok_mode or 1) > 1 and float(per_box_value or 0) > 0 and int(sheets_per_pack or 0) > 0:
        if int(base_sheets_per_pack or 0) > 0:
            auto_lines.append(f"매수 변경 적용: {int(base_sheets_per_pack)}매 -> {int(sheets_per_pack)}매")
        else:
            auto_lines.append(f"매수 변경 적용: {int(sheets_per_pack)}매")
    sample_line = (sample_auto_note or '').strip()
    if sample_line:
        auto_lines.append(sample_line)

    if auto_lines and base_note:
        return '\n'.join(auto_lines + [base_note])
    if auto_lines:
        return '\n'.join(auto_lines)
    return base_note


def _get_production_export_box_total(row):
    sample_total = 0.0
    for idx in range(1, 4):
        try:
            sample_total += float(row.get(f'sample_excluded_boxes_{idx}') or 0)
        except (TypeError, ValueError, AttributeError):
            continue
    try:
        actual_boxes = float(row.get('actual_boxes') or 0)
    except (TypeError, ValueError, AttributeError):
        actual_boxes = 0.0
    try:
        planned_boxes = float(row.get('planned_boxes') or 0)
    except (TypeError, ValueError, AttributeError):
        planned_boxes = 0.0
    if actual_boxes > 0 or sample_total > 0:
        return max(actual_boxes - sample_total, 0.0)
    return max(planned_boxes - sample_total, 0.0)

def _sync_material_stock_with_lots(conn, material_id=None):
    cursor = conn.cursor()
    has_balances = cursor.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inv_material_lot_balances'").fetchone()
    if has_balances:
        cursor.execute(
            """UPDATE materials SET current_stock = (
                SELECT COALESCE(SUM(b.qty), 0)
                FROM inv_material_lot_balances b
                JOIN material_lots ml ON ml.id = b.material_lot_id
                JOIN inv_locations loc ON loc.id = b.location_id
                WHERE ml.material_id = materials.id AND COALESCE(ml.is_disposed, 0) = 0
                  AND loc.loc_type = 'WORKPLACE'
            ) WHERE (? IS NULL OR id = ?)""", (material_id, material_id)
        )
        return
    if material_id is not None:
        cursor.execute(
            '''
            UPDATE materials
            SET current_stock = (
                SELECT COALESCE(SUM(COALESCE(ml.current_quantity, ml.quantity, 0)), 0)
                FROM material_lots ml
                WHERE ml.material_id = materials.id
                  AND COALESCE(ml.is_disposed, 0) = 0
            )
            WHERE id = ?
              AND EXISTS (SELECT 1 FROM material_lots x WHERE x.material_id = materials.id)
            ''',
            (material_id,),
        )
        return
    cursor.execute(
        '''
        UPDATE materials
        SET current_stock = (
            SELECT COALESCE(SUM(COALESCE(ml.current_quantity, ml.quantity, 0)), 0)
            FROM material_lots ml
            WHERE ml.material_id = materials.id
              AND COALESCE(ml.is_disposed, 0) = 0
        )
        '''
    )


def _get_inventory_location_id(cursor, name):
    target_name = (name or '').strip()
    if not target_name:
        return None
    row = cursor.execute(
        '''
        SELECT id
        FROM inv_locations
        WHERE name = ?
           OR COALESCE(workplace_code, '') = ?
           OR REPLACE(COALESCE(name, ''), ' ', '') = REPLACE(?, ' ', '')
           OR REPLACE(COALESCE(workplace_code, ''), ' ', '') = REPLACE(?, ' ', '')
        ORDER BY CASE WHEN name = ? THEN 0 ELSE 1 END, id
        LIMIT 1
        ''',
        (target_name, target_name, target_name, target_name, target_name),
    ).fetchone()
    return int(row['id']) if row else None


def _get_inventory_location_ids(cursor, name):
    target_name = (name or '').strip()
    if not target_name:
        return []
    rows = cursor.execute(
        '''
        SELECT id
        FROM inv_locations
        WHERE name = ?
           OR COALESCE(workplace_code, '') = ?
           OR REPLACE(COALESCE(name, ''), ' ', '') = REPLACE(?, ' ', '')
           OR REPLACE(COALESCE(workplace_code, ''), ' ', '') = REPLACE(?, ' ', '')
        ORDER BY CASE WHEN name = ? THEN 0 ELSE 1 END, id
        ''',
        (target_name, target_name, target_name, target_name, target_name),
    ).fetchall()
    return [int(row['id']) for row in rows if int(row['id'] or 0) > 0]


def _upsert_material_lot_balance(cursor, location_id, material_lot_id, qty):
    qty_value = float(qty or 0)
    existing = cursor.execute(
        '''
        SELECT id
        FROM inv_material_lot_balances
        WHERE location_id = ? AND material_lot_id = ?
        LIMIT 1
        ''',
        (location_id, material_lot_id),
    ).fetchone()
    if existing:
        cursor.execute(
            '''
            UPDATE inv_material_lot_balances
            SET qty = ?, updated_at = CURRENT_TIMESTAMP
            WHERE location_id = ? AND material_lot_id = ?
            ''',
            (qty_value, location_id, material_lot_id),
        )
    else:
        cursor.execute(
            '''
            INSERT INTO inv_material_lot_balances (location_id, material_lot_id, qty, updated_at)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ''',
            (location_id, material_lot_id, qty_value),
        )


def _recalculate_material_lot_quantity_from_balances(cursor, material_lot_id):
    total_row = cursor.execute(
        '''
        SELECT COALESCE(SUM(qty), 0) AS total_qty
        FROM inv_material_lot_balances
        WHERE material_lot_id = ?
        ''',
        (material_lot_id,),
    ).fetchone()
    total_qty = float(total_row['total_qty'] or 0) if total_row else 0.0
    cursor.execute(
        '''
        UPDATE material_lots
        SET current_quantity = ?,
            quantity = ?
        WHERE id = ?
        ''',
        (total_qty, total_qty, material_lot_id),
    )
    return total_qty


def _rollback_material_lot_usage_for_production(cursor, production_id, note_prefix='production rollback'):
    cursor.execute(
        '''
        SELECT id, material_lot_id, material_id, quantity, location_id
        FROM production_material_lot_usage
        WHERE production_id = ?
        ORDER BY id DESC
        ''',
        (production_id,),
    )
    rows = cursor.fetchall()
    touched = set()
    for row in rows:
        qty = float(row['quantity'] or 0)
        if qty <= 0:
            continue
        location_id = row['location_id']
        if location_id:
            balance_row = cursor.execute(
                '''
                SELECT qty
                FROM inv_material_lot_balances
                WHERE location_id = ? AND material_lot_id = ?
                LIMIT 1
                ''',
                (location_id, row['material_lot_id']),
            ).fetchone()
            current_loc_qty = float(balance_row['qty'] or 0) if balance_row else 0.0
            _upsert_material_lot_balance(cursor, int(location_id), row['material_lot_id'], current_loc_qty + qty)
            _recalculate_material_lot_quantity_from_balances(cursor, row['material_lot_id'])
        else:
            cursor.execute(
                '''
                UPDATE material_lots
                SET current_quantity = COALESCE(current_quantity, quantity, 0) + ?,
                    quantity = COALESCE(current_quantity, quantity, 0) + ?
                WHERE id = ?
                ''',
                (qty, qty, row['material_lot_id']),
            )
        cursor.execute(
            '''
            INSERT INTO material_lot_logs (material_lot_id, material_id, action, quantity, note)
            VALUES (?, ?, 'rollback', ?, ?)
            ''',
            (row['material_lot_id'], row['material_id'], qty, f'{note_prefix}:{production_id}'),
        )
        touched.add(row['material_id'])
    cursor.execute('DELETE FROM production_material_lot_usage WHERE production_id = ?', (production_id,))
    return touched


def _consume_material_fifo(cursor, production_id, usage_id, material_id, required_qty, workplace=None):
    required = float(required_qty or 0)
    if required <= 0:
        return []

    workplace_location_id = _get_inventory_location_id(cursor, workplace)
    if workplace and not workplace_location_id:
        raise ValueError(f'\uc791\uc5c5\uc7a5 \uc7ac\uace0 \uc704\uce58\ub97c \ucc3e\uc744 \uc218 \uc5c6\uc2b5\ub2c8\ub2e4: {workplace}')
    if workplace_location_id:
        cursor.execute(
            '''
            SELECT
                ml.id,
                ml.lot,
                COALESCE(b.qty, 0) as available_qty
            FROM inv_material_lot_balances b
            JOIN material_lots ml ON ml.id = b.material_lot_id
            WHERE b.location_id = ?
              AND ml.material_id = ?
              AND COALESCE(ml.is_disposed, 0) = 0
              AND COALESCE(b.qty, 0) > 0
            ORDER BY ml.receiving_date ASC, ml.lot_seq ASC, ml.id ASC
            ''',
            (workplace_location_id, material_id),
        )
        lots = cursor.fetchall()
    else:
        cursor.execute(
            '''
            SELECT id, lot, COALESCE(current_quantity, quantity, 0) as available_qty
            FROM material_lots
            WHERE material_id = ?
              AND COALESCE(is_disposed, 0) = 0
              AND COALESCE(current_quantity, quantity, 0) > 0
            ORDER BY receiving_date ASC, lot_seq ASC, id ASC
            ''',
            (material_id,),
        )
        lots = cursor.fetchall()

    total_available = sum(float(l['available_qty'] or 0) for l in lots)
    if total_available + 1e-9 < required:
        raise ValueError(f'부자재 재고가 부족합니다. 자재 ID: {material_id}, 필요 수량: {required:.2f}, 사용 가능한 수량: {total_available:.2f}')

    remain = required
    consumed_lots = []
    for lot in lots:
        if remain <= 1e-9:
            break
        available = float(lot['available_qty'] or 0)
        if available <= 0:
            continue
        used = available if available < remain else remain
        if workplace_location_id:
            _upsert_material_lot_balance(cursor, workplace_location_id, lot['id'], max(available - used, 0.0))
            _recalculate_material_lot_quantity_from_balances(cursor, lot['id'])
        else:
            cursor.execute(
                '''
                UPDATE material_lots
                SET current_quantity = COALESCE(current_quantity, quantity, 0) - ?,
                    quantity = COALESCE(current_quantity, quantity, 0) - ?
                WHERE id = ?
                ''',
                (used, used, lot['id']),
            )
        cursor.execute(
            '''
            INSERT INTO production_material_lot_usage
            (production_id, production_usage_id, material_id, material_lot_id, quantity, location_id)
            VALUES (?, ?, ?, ?, ?, ?)
            ''',
            (production_id, usage_id, material_id, lot['id'], used, workplace_location_id),
        )
        cursor.execute(
            '''
            INSERT INTO material_lot_logs (material_lot_id, material_id, action, quantity, note)
            VALUES (?, ?, 'consume', ?, ?)
            ''',
            (lot['id'], material_id, -used, f'production:{production_id}'),
        )
        remain -= used
        consumed_lots.append({'lot_id': int(lot['id']), 'quantity': float(used or 0), 'lot': lot['lot']})
    return consumed_lots


def _material_required_info_fields(category):
    cat = (category or '').strip()
    if cat in ('기름', '소금'):
        return ['manufacture_date', 'expiry_date']
    return ['manufacture_date']


def _has_material_info(value, unknown_flag=0):
    text = (value or '').strip()
    return bool(text) or text == '?놁쓬' or bool(int(unknown_flag or 0))


def _material_missing_info_fields(category, manufacture_date, expiry_date, manufacture_unknown=0, expiry_unknown=0):
    has_manufacture = _has_material_info(manufacture_date, manufacture_unknown)
    has_expiry = _has_material_info(expiry_date, expiry_unknown)
    if has_manufacture or has_expiry:
        return []
    return list(_material_required_info_fields(category))


def _get_material_info_gap(cursor, material_id, category, workplace=None):
    workplace_location_id = _get_inventory_location_id(cursor, workplace) if workplace else None
    if workplace_location_id:
        cursor.execute(
            '''
            SELECT
                ml.id,
                ml.lot,
                ml.receiving_date,
                ml.manufacture_date,
                ml.manufacture_date_unknown,
                ml.expiry_date,
                ml.expiry_date_unknown,
                COALESCE(b.qty, 0) AS available_qty
            FROM inv_material_lot_balances b
            JOIN material_lots ml ON ml.id = b.material_lot_id
            WHERE b.location_id = ?
              AND ml.material_id = ?
              AND COALESCE(ml.is_disposed, 0) = 0
              AND COALESCE(b.qty, 0) > 0
            ORDER BY ml.receiving_date ASC, ml.lot_seq ASC, ml.id ASC
            ''',
            (workplace_location_id, material_id),
        )
    else:
        cursor.execute(
            '''
            SELECT id, lot, receiving_date, manufacture_date, manufacture_date_unknown, expiry_date, expiry_date_unknown,
                   COALESCE(current_quantity, quantity, 0) AS available_qty
            FROM material_lots
            WHERE material_id = ?
              AND COALESCE(is_disposed, 0) = 0
              AND COALESCE(current_quantity, quantity, 0) > 0
            ORDER BY receiving_date ASC, lot_seq ASC, id ASC
            ''',
            (material_id,),
        )
    for row in cursor.fetchall():
        missing = _material_missing_info_fields(
            category,
            row['manufacture_date'],
            row['expiry_date'],
            row['manufacture_date_unknown'],
            row['expiry_date_unknown'],
        )
        if missing:
            return {
                'lot_id': int(row['id']),
                'lot': row['lot'],
                'receiving_date': row['receiving_date'],
                'available_qty': float(row['available_qty'] or 0),
                'missing_fields': missing,
            }
    return None


def _apply_missing_material_info_to_last_lot(
    cursor,
    consumed_lots,
    category,
    receiving_date,
    manufacture_date,
    expiry_date,
    manufacture_none=False,
    expiry_none=False,
):
    if not consumed_lots:
        return
    last_lot_id = int(consumed_lots[-1]['lot_id'])
    _apply_missing_material_info_to_lot(
        cursor,
        last_lot_id,
        category,
        receiving_date,
        manufacture_date,
        expiry_date,
        manufacture_none,
        expiry_none,
    )


def _apply_missing_material_info_to_lot(
    cursor,
    lot_id,
    category,
    receiving_date,
    manufacture_date,
    expiry_date,
    manufacture_none=False,
    expiry_none=False,
):
    lot = cursor.execute(
        '''
        SELECT id, lot, receiving_date, manufacture_date, manufacture_date_unknown, expiry_date, expiry_date_unknown, material_id
        FROM material_lots
        WHERE id = ?
        ''',
        (lot_id,),
    ).fetchone()
    if not lot:
        return

    current_receiving = (lot['receiving_date'] or '').strip()
    current_manufacture = (lot['manufacture_date'] or '').strip()
    current_manufacture_unknown = int(lot['manufacture_date_unknown'] or 0)
    current_expiry = (lot['expiry_date'] or '').strip()
    current_expiry_unknown = int(lot['expiry_date_unknown'] or 0)
    missing = _material_missing_info_fields(
        category,
        current_manufacture,
        current_expiry,
        current_manufacture_unknown,
        current_expiry_unknown,
    )
    if not missing:
        receiving_input = (receiving_date or '').strip()
        if receiving_input and receiving_input != current_receiving:
            cursor.execute(
                '''
                UPDATE material_lots
                SET receiving_date = ?
                WHERE id = ?
                ''',
                (receiving_input, lot_id),
            )
            cursor.execute(
                '''
                INSERT INTO material_lot_logs (material_lot_id, material_id, action, quantity, note)
                VALUES (?, ?, 'update', 0, ?)
                ''',
                (
                    lot_id,
                    lot['material_id'],
                    f'production-info-update:{receiving_input}:{current_manufacture or "-"}:{current_expiry or "-"}',
                ),
            )
        return

    receiving_input = (receiving_date or '').strip()
    manufacture_input = (manufacture_date or '').strip()
    expiry_input = (expiry_date or '').strip()
    manufacture_none = bool(manufacture_none)
    expiry_none = bool(expiry_none)
    manufacture_supplied = bool(manufacture_input or manufacture_none)
    expiry_supplied = bool(expiry_input or expiry_none)
    if missing == ['manufacture_date'] and not manufacture_supplied:
        raise ValueError('???? ???? ???? ????? ???? ???? ???.')
    if missing == ['expiry_date'] and not expiry_supplied:
        raise ValueError('???? ???? ????? ????? ???? ???? ???.')
    if 'manufacture_date' in missing and 'expiry_date' in missing and not (manufacture_supplied or expiry_supplied):
        raise ValueError('??? ?? ???? ? ??? ????? ???? ???? ???.')

    final_receiving = receiving_input or current_receiving
    final_manufacture = current_manufacture or manufacture_input
    final_expiry = current_expiry or expiry_input
    final_manufacture_unknown = 0 if final_manufacture else (1 if (current_manufacture_unknown or manufacture_none) else 0)
    final_expiry_unknown = 0 if final_expiry else (1 if (current_expiry_unknown or expiry_none) else 0)
    cursor.execute(
        '''
        UPDATE material_lots
        SET receiving_date = ?, manufacture_date = ?, manufacture_date_unknown = ?, expiry_date = ?, expiry_date_unknown = ?
        WHERE id = ?
        ''',
        (
            final_receiving or None,
            final_manufacture or None,
            final_manufacture_unknown,
            final_expiry or None,
            final_expiry_unknown,
            lot_id,
        ),
    )
    cursor.execute(
        '''
        INSERT INTO material_lot_logs (material_lot_id, material_id, action, quantity, note)
        VALUES (?, ?, 'update', 0, ?)
        ''',
        (
            lot_id,
            lot['material_id'],
            f'production-info-update:{final_receiving or "-"}:{final_manufacture or "-"}:{final_expiry or "-"}',
        ),
    )


def _consume_raw_by_code_fifo(cursor, source_raw_material_id, required_qty, production_id, username):
    required = round(float(required_qty or 0), 4)
    if required <= 0:
        return []

    cursor.execute(
        '''
        SELECT
            id,
            name,
            COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) as code,
            COALESCE(current_stock, 0) as current_stock
        FROM raw_materials
        WHERE id = ?
        ''',
        (source_raw_material_id,),
    )
    lot = cursor.fetchone()
    if not lot:
        raise ValueError(f'Raw lot not found: id={source_raw_material_id}')

    available = float(lot['current_stock'] or 0)
    if available + 1e-9 < required:
        raise ValueError(
            f"Selected raw lot stock shortage: code={(lot['code'] or '').strip()}, need={required:.2f}, available={available:.2f}"
        )

    cursor.execute(
        '''
        UPDATE raw_materials
        SET current_stock = current_stock - ?,
            used_quantity = used_quantity + ?
        WHERE id = ?
        ''',
        (required, required, lot['id']),
    )
    cursor.execute(
        '''
        INSERT INTO raw_material_logs (raw_material_id, type, quantity, note, production_id, created_by)
        VALUES (?, 'production', ?, '?? ??(?? ??)', ?, ?)
        ''',
        (lot['id'], -required, production_id, username),
    )
    return [{'raw_material_id': int(lot['id']), 'raw_material_name': lot['name'], 'quantity': float(required)}]


def _rollback_raw_usage_for_production(cursor, production_id, created_by=None, note_prefix='production_resave'):
    # Revert the quantity that was actually applied to inventory, rather than
    # trusting production_material_usage.  The usage row can have been edited
    # after an earlier save, while the existing inventory log still records the
    # prior quantity.  Restoring the usage-row value in that situation leaves a
    # permanent stock difference (for example 1,483 used in the production
    # record but only 1,360 restored from inventory).
    cursor.execute(
        '''
        SELECT
            raw_material_id,
            SUM(COALESCE(quantity, 0)) AS inventory_delta
        FROM raw_material_logs
        WHERE production_id = ?
          AND raw_material_id IS NOT NULL
          -- RETURN rows are the audit trail of a previous edit rollback.
          -- Only production deductions made after the latest rollback remain
          -- applied to inventory.  Older production logs may be historical
          -- duplicates from repeated saves; restoring all of them revives
          -- stock on a completed raw lot.
          AND COALESCE(type, '') = 'production'
          AND id > COALESCE((
              SELECT MAX(previous_log.id)
              FROM raw_material_logs previous_log
              WHERE previous_log.production_id = raw_material_logs.production_id
                AND previous_log.raw_material_id = raw_material_logs.raw_material_id
                AND COALESCE(previous_log.type, '') = 'RETURN'
          ), 0)
        GROUP BY raw_material_id
        ''',
        (production_id,),
    )
    log_rows = cursor.fetchall()

    # Older records may not have an inventory log.  Retain the former usage
    # based fallback for those records only.
    if log_rows:
        rows = [
            {
                'raw_material_id': row['raw_material_id'],
                # A production log is negative.  This is the amount to put
                # back before saving the new usage.
                'qty': -round(float(row['inventory_delta'] or 0), 4),
            }
            for row in log_rows
        ]
    else:
        cursor.execute(
            '''
            SELECT raw_material_id, SUM(COALESCE(actual_quantity, 0)) as qty
            FROM production_material_usage
            WHERE production_id = ?
              AND raw_material_id IS NOT NULL
              AND COALESCE(actual_quantity, 0) > 0
            GROUP BY raw_material_id
            ''',
            (production_id,),
        )
        rows = cursor.fetchall()

    cursor.execute(
        '''
        DELETE FROM raw_material_logs
        WHERE production_id = ?
          AND COALESCE(type, '') IN ('production', 'RETURN')
        ''',
        (production_id,),
    )
    rolled_back = 0
    for row in rows:
        rm_id = int(row['raw_material_id'])
        qty = round(float(row['qty'] or 0), 4)
        if qty <= 0:
            continue
        cursor.execute(
            '''
            UPDATE raw_materials
            SET current_stock = COALESCE(current_stock, 0) + ?,
                used_quantity = MAX(0, COALESCE(used_quantity, 0) - ?)
            WHERE id = ?
            ''',
            (qty, qty, rm_id),
        )
        cursor.execute(
            '''
            INSERT INTO raw_material_logs (raw_material_id, type, quantity, note, production_id, created_by)
            VALUES (?, 'RETURN', ?, ?, ?, ?)
            ''',
            (rm_id, qty, f'{note_prefix}:fifo rollback', production_id, created_by),
        )
        rolled_back += 1
    return rolled_back

@bp.route('/schedules')
@login_required
def schedules():
    """Auto-generated docstring."""
    payload = request.get_json(silent=True) or {}
    workplace = (payload.get('workplace') or request.form.get('workplace') or get_workplace() or '').strip()
    year = request.args.get('year', type=int)
    month = request.args.get('month', type=int)
    today = today_local()
    if not year or not month:
        year = today.year
        month = today.month

    def _render_schedule_fallback():
        fallback_month_start = date(year, month, 1)
        if month == 12:
            fallback_month_end = date(year + 1, 1, 1) - timedelta(days=1)
        else:
            fallback_month_end = date(year, month + 1, 1) - timedelta(days=1)
        empty_summary = {
            'product_count': 0,
            'completed_count': 0,
            'total_boxes': 0.0,
            'total_input_sok': 0.0,
            'total_finished_sok': 0.0,
            'top_product_name': '',
            'top_product_boxes': 0.0,
        }
        return render_template(
            'schedules.html',
            user=session.get('user') or {},
            current_workplace=workplace,
            can_manage_schedule=False,
            schedules=[],
            schedules_json='[]',
            special_notes_json='[]',
            products=[],
            set_finished_products=[],
            products_json='[]',
            stats_products_json='[]',
            work_days_json='{}',
            initial_calendar_html=_build_schedule_initial_calendar_html(year, month, [], {}, {}),
            initial_mobile_calendar_html=_build_schedule_initial_mobile_html(year, month, [], {}, {}),
            export_schedules=[],
            export_in_progress_schedules=[],
            export_active_schedules=[],
            export_completed_schedules=[],
            export_schedules_json='[]',
            set_schedules=[],
            set_in_progress_schedules=[],
            set_active_schedules=[],
            set_completed_schedules=[],
            set_schedules_json='[]',
            set_finished_products_json='[]',
            set_component_workplaces=list(WORKPLACES),
            monthly_stats=[],
            monthly_stats_summary=empty_summary,
            month_start=fallback_month_start,
            month_end=fallback_month_end,
        )

    if True:
        month_start = date(year, month, 1)
        done_status = _normalize_production_status('\uC644\uB8CC')
        if month == 12:
            month_end = date(year + 1, 1, 1) - timedelta(days=1)
        else:
            month_end = date(year, month + 1, 1) - timedelta(days=1)

        with db_connection() as conn:
            cursor = conn.cursor()
            products = _load_schedule_selectable_products(cursor, workplace)
            stats_products = _load_schedule_stats_products(cursor, workplace)
            set_finished_products = _load_schedule_set_finished_products(cursor, workplace)
            cursor.execute(
                '''
                SELECT
                    ss.*,
                    COALESCE(fp.name, '') as finished_product_name,
                    COALESCE(fp.code, '') as finished_product_code
                FROM set_schedules ss
                LEFT JOIN products fp ON fp.id = ss.finished_product_id
                WHERE ss.workplace = ?
                   OR EXISTS (
                       SELECT 1
                       FROM set_schedule_items visible_ssi
                       WHERE visible_ssi.set_schedule_id = ss.id
                         AND COALESCE(NULLIF(visible_ssi.workplace, ''), ss.workplace) = ?
                   )
                ORDER BY ss.production_start_date ASC, ss.id DESC
                ''',
                (workplace, workplace),
            )
            set_schedule_rows = cursor.fetchall()
            cursor.execute(
                '''
                SELECT es.*, p.name as product_name,
                       COALESCE(p.pallet_boxes_per_unit, 0) AS pallet_boxes_per_unit
                FROM export_schedules es
                LEFT JOIN products p ON p.id = es.product_id
                WHERE es.workplace = ?
                ORDER BY COALESCE(NULLIF(es.production_end_date, ''), es.cutoff_date) ASC, es.id DESC
                ''',
                (workplace,),
            )
            export_schedule_rows = cursor.fetchall()

        _ensure_auto_work_days_for_month(conn, cursor, year, month)

        cursor.execute(
            '''
            SELECT
                ps.*,
                p.name as product_name,
                COALESCE(ps.production_id, pr.id) as linked_production_id,
                pr.actual_boxes as prod_actual_boxes,
                pr.status as prod_status,
                pr.entry_mode as entry_mode
            FROM production_schedules ps
            LEFT JOIN products p ON ps.product_id = p.id
            LEFT JOIN productions pr ON pr.schedule_id = ps.id
            WHERE ps.scheduled_date BETWEEN ? AND ?
            AND ps.workplace = ?
            ORDER BY ps.scheduled_date
        ''',
            (month_start.isoformat(), month_end.isoformat(), workplace),
        )
        schedules = cursor.fetchall()

        cursor.execute(
            '''
            SELECT date, type, overtime_hours, note
            FROM work_days
            WHERE date BETWEEN ? AND ?
        ''',
            (month_start.isoformat(), month_end.isoformat()),
        )
        work_days_data = {
            row['date']: {
                'type': row['type'],
                'overtime_hours': row['overtime_hours'],
                'note': row['note'],
                'holiday_caption': _get_holiday_caption(datetime.strptime(row['date'], '%Y-%m-%d').date(), row['type']),
            }
            for row in cursor.fetchall()
        }
        special_notes_list, special_notes_by_date = _load_schedule_special_notes(
            cursor,
            workplace,
            month_start.isoformat(),
            month_end.isoformat(),
        )

        cursor.execute(
            '''
            SELECT
                pr.id as production_id,
                pr.product_id,
                pr.status as production_status,
                COALESCE(NULLIF(TRIM(p.code), ''), printf('P%05d', pr.product_id)) as product_code,
                COALESCE(NULLIF(TRIM(p.name), ''), '미등록 상품') as product_name,
                COALESCE(pr.actual_boxes, 0) as actual_boxes,
                COALESCE(ps.planned_boxes, 0) as schedule_planned_boxes,
                COALESCE(pr.planned_boxes, 0) as production_planned_boxes
            FROM productions pr
            LEFT JOIN products p ON p.id = pr.product_id
            LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
            WHERE COALESCE(NULLIF(TRIM(pr.workplace), ''), ?) = ?
              AND pr.production_date BETWEEN ? AND ?
            ''',
            (workplace, workplace, month_start.isoformat(), month_end.isoformat()),
        )
        monthly_stats_map = {}
        completed_production_ids = []
        for raw_row in cursor.fetchall():
            row = dict(raw_row)
            if _normalize_production_status(row.get('production_status')) != done_status:
                continue
            product_id = int(row.get('product_id') or 0)
            if product_id <= 0:
                continue
            completed_production_ids.append(int(row.get('production_id') or 0))
            actual_boxes = float(row.get('actual_boxes') or 0)
            schedule_planned_boxes = float(row.get('schedule_planned_boxes') or 0)
            production_planned_boxes = float(row.get('production_planned_boxes') or 0)
            production_boxes = actual_boxes if actual_boxes > 0 else (schedule_planned_boxes if schedule_planned_boxes > 0 else production_planned_boxes)
            item = monthly_stats_map.setdefault(
                product_id,
                {
                    'product_id': product_id,
                    'product_code': row.get('product_code') or f'P{product_id:05d}',
                    'product_name': row.get('product_name') or f'상품 {product_id}',
                    'completed_count': 0,
                    'total_production_boxes': 0.0,
                },
            )
            item['completed_count'] += 1
            item['total_production_boxes'] += production_boxes
        monthly_stats_rows = sorted(
            [
                {
                    **item,
                    'total_production_boxes': round(float(item.get('total_production_boxes') or 0), 1),
                }
                for item in monthly_stats_map.values()
            ],
            key=lambda item: (-float(item.get('total_production_boxes') or 0), str(item.get('product_name') or ''), str(item.get('product_code') or '')),
        )
        for index, row in enumerate(monthly_stats_rows, start=1):
            row['rank'] = index

        total_input_sok = 0.0
        total_finished_sok = 0.0
        completed_production_ids = [production_id for production_id in completed_production_ids if production_id > 0]
        if completed_production_ids:
            placeholders = ','.join('?' for _ in completed_production_ids)
            raw_usage_totals = cursor.execute(
                f'''
                SELECT
                    COALESCE(SUM(COALESCE(actual_quantity, 0)), 0) AS total_input_sok,
                    COALESCE(SUM(COALESCE(expected_quantity, 0)), 0) AS total_finished_sok
                FROM production_material_usage
                WHERE production_id IN ({placeholders})
                  AND (raw_material_id IS NOT NULL OR COALESCE(TRIM(raw_material_name), '') != '')
                ''',
                completed_production_ids,
            ).fetchone()
            total_input_sok = float(raw_usage_totals['total_input_sok'] or 0)
            total_finished_sok = float(raw_usage_totals['total_finished_sok'] or 0)

        monthly_stats_summary = {
            'product_count': len(monthly_stats_rows),
            'completed_count': sum(int(row.get('completed_count') or 0) for row in monthly_stats_rows),
            'total_boxes': round(sum(float(row.get('total_production_boxes') or 0) for row in monthly_stats_rows), 1),
            'total_input_sok': round(total_input_sok, 1),
            'total_finished_sok': round(total_finished_sok, 1),
            'top_product_name': monthly_stats_rows[0]['product_name'] if monthly_stats_rows else '',
            'top_product_boxes': float(monthly_stats_rows[0]['total_production_boxes'] or 0) if monthly_stats_rows else 0.0,
        }

        export_rows_view = []
        export_rows_json = []
        export_active_rows = []
        for raw_export_row in export_schedule_rows:
            try:
                export_row = dict(raw_export_row)
                linked_rows = _load_export_linked_rows(cursor, int(export_row['id']))
                po_number_map = _load_export_container_po_map(cursor, int(export_row['id']))
                excluded_dates = _parse_export_excluded_dates(export_row.get('excluded_dates'))
                unit_mode = _normalize_export_unit_mode(export_row.get('unit_mode'))
                start_date = _parse_iso_date(export_row.get('production_start_date'))
                production_end_date = _parse_iso_date(export_row.get('production_end_date') or export_row.get('cutoff_date'))
                external_completed_rows = []
                if start_date and production_end_date:
                    external_completed_rows = _load_existing_export_completed_rows(
                        cursor,
                        workplace,
                        int(export_row.get('product_id') or 0),
                        start_date,
                        production_end_date,
                        int(export_row['id']),
                    )
                started_rows = [row for row in linked_rows if _is_started_export_row(row)]
                completed_rows = [row for row in started_rows if _is_completed_export_row(row)] + external_completed_rows
                produced_total = int(sum(_get_production_export_box_total(row) for row in completed_rows))
                started_count = len(started_rows) + len(external_completed_rows)
                export_quantity = int(export_row.get('export_quantity') or 0)
                boxes_per_container = int(export_row.get('boxes_per_container') or 0)
                container_box_quantities = _get_export_container_box_quantities(export_row)
                container_count = len(container_box_quantities) or int(export_row.get('container_count') or 0)
                remaining_total = max(export_quantity - produced_total, 0)
                daily_actual_map = {}
                completed_production_ids = [
                    int(row.get('linked_production_id') or row.get('production_id') or 0)
                    for row in completed_rows
                    if int(row.get('linked_production_id') or row.get('production_id') or 0) > 0
                ]
                raw_usage_by_production = _load_production_raw_usage_summaries(
                    cursor,
                    completed_production_ids,
                )
                for linked_row in completed_rows:
                    actual_boxes = int(_get_production_export_box_total(linked_row))
                    if actual_boxes <= 0:
                        continue
                    date_key = str(linked_row.get('scheduled_date') or '')
                    if date_key:
                        bucket = daily_actual_map.setdefault(
                            date_key,
                            {
                                'actual_boxes': 0,
                                'expiry_dates': set(),
                                'expiry_box_map': {},
                                'production_ids': set(),
                                'work_times': set(),
                                'raw_usage_map': {},
                            },
                        )
                        bucket['actual_boxes'] += actual_boxes
                        work_time = str(linked_row.get('work_time') or '').strip()
                        if work_time:
                            bucket['work_times'].add(work_time)
                        production_id = int(
                            linked_row.get('linked_production_id')
                            or linked_row.get('production_id')
                            or 0
                        )
                        if production_id > 0:
                            bucket['production_ids'].add(production_id)
                            for raw_usage in raw_usage_by_production.get(production_id, []):
                                raw_name = str(raw_usage.get('raw_name') or '원초').strip() or '원초'
                                ja_ho = str(raw_usage.get('ja_ho') or '').strip()
                                raw_key = (raw_name, ja_ho)
                                raw_bucket = bucket['raw_usage_map'].setdefault(
                                    raw_key,
                                    {
                                        'raw_name': raw_name,
                                        'ja_ho': ja_ho,
                                        'actual_qty': 0.0,
                                        'expected_qty': 0.0,
                                    },
                                )
                                raw_bucket['actual_qty'] += float(raw_usage.get('actual_qty') or 0)
                                raw_bucket['expected_qty'] += float(raw_usage.get('expected_qty') or 0)
                        expiry_rows, _visible_expiry_count = _build_production_expiry_rows(
                            linked_row,
                            str(linked_row.get('expiry_date') or '').strip(),
                        )
                        for expiry_row in expiry_rows:
                            expiry_value = str(expiry_row.get('date') or '').strip()
                            if not expiry_value:
                                continue
                            try:
                                expiry_boxes = float(expiry_row.get('export_boxes') or 0)
                            except (TypeError, ValueError):
                                expiry_boxes = 0.0
                            if expiry_boxes <= 0:
                                continue
                            bucket['expiry_dates'].add(expiry_value)
                            bucket['expiry_box_map'][expiry_value] = float(bucket['expiry_box_map'].get(expiry_value) or 0) + expiry_boxes
                completed_dates = sorted(
                    {
                        str(row.get('scheduled_date') or '').strip()
                        for row in completed_rows
                        if str(row.get('scheduled_date') or '').strip() and _get_production_export_box_total(row) > 0
                    }
                )
                is_completed = export_quantity > 0 and remaining_total <= 0
                completed_date = completed_dates[-1] if is_completed and completed_dates else ''
                container_rows = _container_target_rows(
                    container_box_quantities,
                    produced_total,
                    po_number_map,
                    unit_mode=unit_mode,
                )
                completed_container_labels = {
                    str(row.get('container_label') or '').strip()
                    for row in container_rows
                    if row.get('is_completed')
                }
                daily_actuals = []
                daily_produced_cursor = 0
                for key, value in sorted(daily_actual_map.items()):
                    daily_actual_boxes = int(value['actual_boxes'] or 0)
                    # A day's output can cross a container boundary.  Keep the
                    # allocation here (rather than only its first/last label) so
                    # the daily production card can show the exact box count for
                    # each affected container.
                    container_allocations = _allocate_export_boxes_to_containers(
                        daily_produced_cursor,
                        daily_actual_boxes,
                        container_box_quantities,
                        total_limit=export_quantity,
                    )
                    container_breakdowns = [
                        {
                            'label': f"{int(allocation['container_no'])}{_get_export_unit_suffix(unit_mode)}",
                            'boxes': int(round(float(allocation['boxes'] or 0))),
                        }
                        for allocation in container_allocations
                        if float(allocation.get('boxes') or 0) > 0
                    ]
                    container_labels = [item['label'] for item in container_breakdowns]
                    daily_produced_cursor += daily_actual_boxes
                    daily_raw_actual_qty = sum(
                        float(raw_usage.get('actual_qty') or 0)
                        for raw_usage in value['raw_usage_map'].values()
                    )
                    daily_raw_expected_qty = sum(
                        float(raw_usage.get('expected_qty') or 0)
                        for raw_usage in value['raw_usage_map'].values()
                    )
                    daily_actuals.append(
                        {
                            'date': key,
                            'actual_boxes': daily_actual_boxes,
                            'container_labels': container_labels,
                            'container_breakdowns': container_breakdowns,
                            'completed_container_labels': [
                                label for label in container_labels if label in completed_container_labels
                            ],
                            'work_times': sorted(
                                value['work_times'],
                                key=lambda item: (float(item) if str(item).replace('.', '', 1).isdigit() else float('inf'), item),
                            ),
                            'expiry_dates': sorted(value['expiry_dates']),
                            'expiry_breakdowns': [
                                {
                                    'date': expiry_date,
                                    'boxes': int(round(float(expiry_boxes or 0))),
                                }
                                for expiry_date, expiry_boxes in sorted(value['expiry_box_map'].items())
                                if float(expiry_boxes or 0) > 0
                            ],
                            # The export schedule is organized by production date, so its
                            # yield must reflect all raw materials used that day—not each
                            # individual raw-material lot.
                            'daily_yield_rate': (
                                round((daily_raw_expected_qty / daily_raw_actual_qty) * 100, 1)
                                if daily_raw_actual_qty > 0 and daily_raw_expected_qty > 0
                                else None
                            ),
                            'raw_usages': [
                                {
                                    'raw_name': raw_usage['raw_name'],
                                    'ja_ho': raw_usage['ja_ho'],
                                    'actual_qty': round(float(raw_usage['actual_qty'] or 0), 1),
                                }
                                for raw_usage in sorted(
                                    value['raw_usage_map'].values(),
                                    key=lambda item: (-float(item.get('actual_qty') or 0), item.get('raw_name') or '', item.get('ja_ho') or ''),
                                )
                                if float(raw_usage.get('actual_qty') or 0) > 0
                            ],
                            'production_id': sorted(value['production_ids'])[0] if value['production_ids'] else 0,
                            'detail_url': f"/production/{sorted(value['production_ids'])[0]}" if value['production_ids'] else '',
                        }
                    )
                export_view = {
                    **export_row,
                    'unit_mode': unit_mode,
                    'unit_label_short': _get_export_unit_suffix(unit_mode),
                    'unit_label_name': _get_export_unit_name(unit_mode),
                    'produced_total': produced_total,
                    'remaining_total': remaining_total,
                    'started_count': started_count,
                    'generated_count': len(linked_rows),
                    'external_completed_count': len(external_completed_rows),
                    'completion_rate': round((produced_total / export_quantity) * 100, 1) if export_quantity > 0 else 0.0,
                    'container_rows': container_rows,
                    'container_box_quantities': container_box_quantities,
                    'has_custom_container_quantities': bool(export_row.get('container_box_quantities') and str(export_row.get('container_box_quantities')).strip()),
                    'po_numbers': [po_number_map.get(index, '') for index in range(1, container_count + 1)],
                    'daily_actuals': daily_actuals,
                    'excluded_dates': excluded_dates,
                    'excluded_date_count': len(excluded_dates),
                    'has_started': started_count > 0 or produced_total > 0,
                    'is_completed': is_completed,
                    'completed_date': completed_date,
                }
                export_rows_view.append(export_view)
                export_rows_json.append(
                    {
                        'id': int(export_row['id']),
                        'product_id': int(export_row['product_id']),
                        'product_name': export_row.get('product_name') or '',
                        'export_quantity': export_quantity,
                        'boxes_per_container': boxes_per_container,
                        'container_count': container_count,
                        'container_box_quantities': container_box_quantities,
                        'has_custom_container_quantities': bool(export_row.get('container_box_quantities') and str(export_row.get('container_box_quantities')).strip()),
                        'unit_mode': unit_mode,
                        'po_numbers': [po_number_map.get(index, '') for index in range(1, container_count + 1)],
                        'production_start_date': export_row.get('production_start_date') or '',
                        'production_end_date': export_row.get('production_end_date') or export_row.get('cutoff_date') or '',
                        'cutoff_date': export_row.get('cutoff_date') or '',
                        'line': export_row.get('line') or '',
                        'note': export_row.get('note') or '',
                        'produced_total': produced_total,
                        'remaining_total': remaining_total,
                        'started_count': started_count,
                        'generated_count': len(linked_rows),
                        'external_completed_count': len(external_completed_rows),
                        'has_started': export_view['has_started'],
                        'is_completed': is_completed,
                        'completed_date': completed_date,
                        'container_rows': container_rows,
                        'daily_actuals': export_view['daily_actuals'],
                        'excluded_dates': excluded_dates,
                        'excluded_date_count': len(excluded_dates),
                    }
                )
                # Keep not-yet-started schedules in the active view as well.
                # Their container targets are useful before the first production is recorded.
                if not is_completed:
                    export_active_rows.append(export_view)
            except Exception:
                logger.exception(
                    'Failed to build export schedule row | export_schedule_id=%s | workplace=%r',
                    raw_export_row['id'] if raw_export_row and 'id' in raw_export_row.keys() else None,
                    workplace,
                )
        export_completed_rows = sorted(
            [row for row in export_rows_view if row.get('is_completed')],
            key=lambda row: (str(row.get('completed_date') or ''), int(row.get('id') or 0)),
            reverse=True,
        )
        export_in_progress_rows = [row for row in export_rows_view if not row.get('is_completed')]

        set_rows_view = []
        set_rows_json = []
        for raw_set_row in set_schedule_rows:
            try:
                set_row = dict(raw_set_row)
                creator_username = str(set_row.get('created_by') or '').strip()
                current_username = str((session.get('user') or {}).get('username') or '').strip()
                set_row['is_owner'] = bool(creator_username and creator_username == current_username)
                finished_product_targets = _load_set_finished_product_target_details(cursor, set_row)
                if finished_product_targets:
                    set_row['finished_product_name'] = ' / '.join(
                        str(target.get('name') or '').strip() for target in finished_product_targets
                    )
                item_rows = _load_set_schedule_items(cursor, int(set_row['id']))
                deduction_rows = [dict(row) for row in cursor.execute(
                    '''
                    SELECT d.id, d.product_id, d.quantity, d.reason, d.workplace, d.created_at,
                           COALESCE(p.name, '') AS product_name
                    FROM set_schedule_stock_deductions d
                    LEFT JOIN products p ON p.id = d.product_id
                    WHERE d.set_schedule_id = ?
                    ORDER BY d.id DESC
                    ''',
                    (int(set_row['id']),),
                ).fetchall()]
                deduction_total = sum(float(row.get('quantity') or 0) for row in deduction_rows)
                deduction_by_product = {}
                for deduction in deduction_rows:
                    product_id = int(deduction.get('product_id') or 0)
                    if product_id <= 0:
                        continue
                    summary = deduction_by_product.setdefault(product_id, {'quantity': 0.0, 'count': 0})
                    summary['quantity'] += float(deduction.get('quantity') or 0)
                    summary['count'] += 1
                linked_rows = _load_set_linked_rows(cursor, int(set_row['id']))
                assembly_rows = _load_set_assembly_productions(
                    cursor,
                    int(set_row['id']),
                )
                assembly_row = assembly_rows[-1] if assembly_rows else None
                legacy_assembly_target_qty = _calculate_set_schedule_finished_quantity(
                    cursor,
                    int(set_row.get('finished_product_id') or 0),
                    item_rows,
                )
                assembly_target_qty = sum(
                    int(target.get('planned_boxes') or 0) for target in finished_product_targets
                ) or legacy_assembly_target_qty
                total_required_qty = sum(int(item.get('required_quantity') or 0) for item in item_rows)
                total_generated_qty = sum(int(float(row.get('planned_boxes') or 0)) for row in linked_rows)
                completed_qty = 0
                completed_count = 0
                started_count = 0
                linked_dates = []
                completed_dates = []
                daily_actuals = []
                component_progress = {
                    int(item.get('component_product_id') or 0): {
                        'planned_quantity': 0,
                        'completed_quantity': 0,
                        'completed_count': 0,
                        'generated_count': 0,
                    }
                    for item in item_rows
                }
                for linked_row in linked_rows:
                    component_product_id = int(linked_row.get('component_product_id') or 0)
                    progress = component_progress.get(component_product_id)
                    if progress is not None:
                        progress['generated_count'] += 1
                        progress['planned_quantity'] += int(float(linked_row.get('planned_boxes') or 0))
                    scheduled_date_value = str(linked_row.get('scheduled_date') or '')
                    if _is_started_set_row(linked_row):
                        started_count += 1
                        linked_dates.append(scheduled_date_value)
                    status_value = _normalize_schedule_state(linked_row.get('production_status') or linked_row.get('schedule_status'))
                    if status_value == done_status:
                        completed_count += 1
                        completed_boxes = int(float(linked_row.get('actual_boxes') or linked_row.get('planned_boxes') or 0))
                        completed_qty += completed_boxes
                        if progress is not None:
                            progress['completed_count'] += 1
                            progress['completed_quantity'] += completed_boxes
                        if scheduled_date_value:
                            completed_dates.append(scheduled_date_value)
                        component_display_type = _get_set_component_display_type(linked_row.get('component_product_name'))
                        daily_actuals.append(
                            {
                                'date': scheduled_date_value,
                                'actual_boxes': int(float(linked_row.get('actual_boxes') or linked_row.get('planned_boxes') or 0)),
                                'planned_boxes': int(float(linked_row.get('planned_boxes') or 0)),
                                'product_name': linked_row.get('component_product_name') or '',
                                'unit': _get_set_component_display_unit(linked_row.get('component_product_name')),
                                'type_key': component_display_type['key'],
                                'type_label': component_display_type['label'],
                                'expiry_date': str(linked_row.get('expiry_date') or ''),
                                'detail_url': (
                                    f"/production/{int(linked_row.get('linked_production_id') or 0)}"
                                    if int(linked_row.get('linked_production_id') or 0) > 0
                                    else ''
                                ),
                            }
                        )
                item_summaries = []
                component_available_stock = _get_set_schedule_component_remaining_stock(cursor, int(set_row['id']))
                component_assembly_usage = _get_set_schedule_component_assembly_usage(cursor, int(set_row['id']))
                for item in item_rows:
                    component_product_id = int(item.get('component_product_id') or 0)
                    progress = component_progress.get(component_product_id, {})
                    deducted_quantity = float(
                        deduction_by_product.get(component_product_id, {}).get('quantity') or 0
                    )
                    # 반제품 재고 차감은 완제품 조립에 사용할 수 있는 생산완료분이
                    # 줄어든 것이므로, 일정표의 생산 잔량에서도 완료 수량으로
                    # 계산하지 않는다. (예: 완료 19,985 / 계획 23,806 / 차감 88
                    # 이면 생산 잔량은 3,909)
                    completed_quantity = int(progress.get('completed_quantity') or 0)
                    usable_completed_quantity = max(
                        completed_quantity - int(round(deducted_quantity)),
                        0,
                    )
                    item_summaries.append({
                        'id': int(item.get('id') or 0),
                        'component_product_id': int(item.get('component_product_id') or 0),
                        'component_product_name': item.get('component_product_name') or '',
                        'component_product_code': item.get('component_product_code') or '',
                        'required_quantity': int(item.get('required_quantity') or 0),
                        'priority': int(item.get('priority') or 0),
                        'line': str(item.get('line') or '').strip(),
                        'workplace': str(item.get('workplace') or set_row.get('workplace') or '').strip(),
                        'current_stock': _get_product_stock(cursor, int(item.get('component_product_id') or 0), str(item.get('workplace') or set_row.get('workplace') or '').strip()),
                        'planned_quantity': int(progress.get('planned_quantity') or 0),
                        'completed_quantity': completed_quantity,
                        'remaining_quantity': max(
                            int(item.get('required_quantity') or 0) - usable_completed_quantity,
                            0,
                        ),
                        'overproduced_quantity': max(
                            usable_completed_quantity - int(item.get('required_quantity') or 0),
                            0,
                        ),
                        'completed_count': int(progress.get('completed_count') or 0),
                        'generated_count': int(progress.get('generated_count') or 0),
                        'assembly_used_quantity': int(round(component_assembly_usage.get(component_product_id, 0) or 0)),
                        'stock_deducted_quantity': int(round(deducted_quantity)),
                        'available_stock_quantity': max(
                            int(round((component_available_stock.get(component_product_id, 0) or 0) - deducted_quantity)),
                            0,
                        ),
                    }
                    )
                finished_stock_additions_by_product = {
                    int(target['product_id']): float(
                        deduction_by_product.get(int(target['product_id']), {}).get('quantity') or 0
                    )
                    for target in finished_product_targets
                }
                assembly_completed_qty = sum(
                    float(row.get('actual_boxes') or row.get('planned_boxes') or 0)
                    for row in assembly_rows
                    if _normalize_production_status(row.get('status')) == done_status
                ) + sum(finished_stock_additions_by_product.values())
                assembly_remaining_qty = max(assembly_target_qty - assembly_completed_qty, 0)
                finished_product_current_stock = 0.0
                if len(finished_product_targets) == 1:
                    finished_target = finished_product_targets[0]
                    # 이 값은 일반 상품 재고가 아니라 세트에서 조립 완료되어
                    # 물류로 출고된 완제품 수량이다. 특이사항 재고 반영분과
                    # product_stocks의 별도 조정은 여기 표시하지 않는다.
                    finished_product_current_stock = sum(
                        float(row.get('actual_boxes') or row.get('planned_boxes') or 0)
                        for row in assembly_rows
                        if (
                            _normalize_production_status(row.get('status')) == done_status
                            and int(row.get('product_id') or 0) == int(finished_target.get('product_id') or 0)
                        )
                    )
                finished_product_component_plans = (
                    _build_set_finished_product_component_plans(cursor, finished_product_targets)
                    if len(finished_product_targets) > 1
                    else []
                )
                plans_by_component = defaultdict(list)
                for plan in finished_product_component_plans:
                    plans_by_component[int(plan.get('component_product_id') or 0)].append(plan)
                for component_product_id, plans in plans_by_component.items():
                    total_required = sum(int(plan.get('required_quantity') or 0) for plan in plans)
                    completed_total = int(component_progress.get(component_product_id, {}).get('completed_quantity') or 0)
                    allocated_completed = 0
                    for index, plan in enumerate(plans):
                        required_quantity = int(plan.get('required_quantity') or 0)
                        if index == len(plans) - 1:
                            # Keep shared semi-finished overproduction visible on the final plan row.
                            completed_quantity = max(completed_total - allocated_completed, 0)
                        elif total_required > 0:
                            completed_quantity = int(round(completed_total * required_quantity / total_required))
                            completed_quantity = min(completed_quantity, required_quantity)
                        else:
                            completed_quantity = 0
                        allocated_completed += completed_quantity
                        plan['completed_quantity'] = completed_quantity
                        plan['remaining_quantity'] = max(required_quantity - completed_quantity, 0)
                        plan['overproduced_quantity'] = max(completed_quantity - required_quantity, 0)
                completed_assembly_by_product = defaultdict(float)
                for row in assembly_rows:
                    if _normalize_production_status(row.get('status')) == done_status:
                        completed_assembly_by_product[int(row.get('product_id') or 0)] += float(
                            row.get('actual_boxes') or row.get('planned_boxes') or 0
                        )
                for product_id, quantity in finished_stock_additions_by_product.items():
                    completed_assembly_by_product[product_id] += quantity
                assembly_in_progress_row = next(
                    (row for row in reversed(assembly_rows) if _normalize_production_status(row.get('status')) != done_status),
                    None,
                )
                completed_assembly_rows = [
                    row for row in assembly_rows
                    if _normalize_production_status(row.get('status')) == done_status
                ]
                component_name_list = [item['component_product_name'] for item in item_summaries if item.get('component_product_name')]
                component_production_completed = bool(linked_rows) and completed_count == len(linked_rows)
                if any(int(target.get('planned_boxes') or 0) > 0 for target in finished_product_targets):
                    assembly_plan_completed = all(
                        completed_assembly_by_product.get(int(target['product_id']), 0) >= int(target['planned_boxes'])
                        for target in finished_product_targets
                        if int(target.get('planned_boxes') or 0) > 0
                    )
                else:
                    assembly_plan_completed = assembly_completed_qty >= assembly_target_qty
                is_completed = component_production_completed and assembly_target_qty > 0 and assembly_plan_completed
                completed_date = max(completed_dates) if completed_dates and is_completed else ''
                has_started = started_count > 0 or completed_count > 0
                set_view = {
                    **set_row,
                    'finished_product_targets': finished_product_targets,
                    'stock_deductions': deduction_rows,
                    'stock_deduction_total': deduction_total,
                    'stock_deduction_by_product': deduction_by_product,
                    'finished_product_component_plans': finished_product_component_plans,
                    'items': item_summaries,
                    'linked_rows': linked_rows,
                    'component_names': component_name_list,
                    'component_summary': ', '.join(
                        f"{item['priority']}순위 {item['component_product_name']} {item['required_quantity']} ({item.get('workplace') or '-'})"
                        for item in item_summaries
                    ),
                    'total_required_qty': total_required_qty,
                    'total_generated_qty': total_generated_qty,
                    'completed_qty': completed_qty,
                    'started_count': started_count,
                    'completed_count': completed_count,
                    'generated_count': len(linked_rows),
                    'is_completed': is_completed,
                    'has_started': has_started,
                    'completed_date': completed_date,
                    'daily_actuals': sorted(
                        [row for row in daily_actuals if str(row.get('date') or '').strip()],
                        key=lambda row: str(row.get('date') or ''),
                    ),
                    'started_dates': sorted([value for value in linked_dates if value]),
                    'assembly_production_id': int(assembly_row.get('id') or 0) if assembly_row else 0,
                    'assembly_rows': assembly_rows,
                    'completed_assembly_rows': completed_assembly_rows,
                    'assembly_count': len(assembly_rows),
                    'assembly_completed_qty': int(assembly_completed_qty),
                    'assembly_remaining_qty': int(assembly_remaining_qty),
                    'assembly_in_progress_id': int(assembly_in_progress_row.get('id') or 0) if assembly_in_progress_row else 0,
                    'assembly_status': _normalize_production_status(assembly_row.get('status')) if assembly_row else '',
                    'assembly_date': assembly_row.get('production_date') if assembly_row else '',
                    'assembly_planned_boxes': float(assembly_row.get('planned_boxes') or 0) if assembly_row else float(assembly_target_qty or 0),
                    'assembly_actual_boxes': float(assembly_row.get('actual_boxes') or 0) if assembly_row else 0.0,
                    'assembly_target_qty': int(assembly_target_qty or 0),
                    'finished_product_current_stock': finished_product_current_stock,
                }
                set_rows_view.append(set_view)
                set_rows_json.append(
                    {
                        'id': int(set_row['id']),
                        'finished_product_id': int(set_row.get('finished_product_id') or 0),
                        'finished_product_name': set_row.get('finished_product_name') or '',
                        'finished_product_code': set_row.get('finished_product_code') or '',
                        'finished_product_targets': finished_product_targets,
                        'stock_deductions': deduction_rows,
                        'stock_deduction_total': deduction_total,
                        'stock_deduction_by_product': deduction_by_product,
                        'finished_product_component_plans': finished_product_component_plans,
                        'production_start_date': set_row.get('production_start_date') or '',
                        'production_end_date': set_row.get('production_end_date') or '',
                        'note': set_row.get('note') or '',
                        'created_by': creator_username,
                        'is_owner': bool(set_row.get('is_owner')),
                        'items': item_summaries,
                        'component_summary': set_view['component_summary'],
                        'component_names': component_name_list,
                        'total_required_qty': total_required_qty,
                        'total_generated_qty': total_generated_qty,
                        'completed_qty': completed_qty,
                        'started_count': started_count,
                        'completed_count': completed_count,
                        'generated_count': len(linked_rows),
                        'is_completed': is_completed,
                        'has_started': has_started,
                        'completed_date': completed_date,
                        'daily_actuals': set_view['daily_actuals'],
                        'assembly_production_id': set_view['assembly_production_id'],
                        'assembly_count': set_view['assembly_count'],
                        'assembly_completed_qty': set_view['assembly_completed_qty'],
                        'assembly_remaining_qty': set_view['assembly_remaining_qty'],
                        'assembly_in_progress_id': set_view['assembly_in_progress_id'],
                        'assembly_status': set_view['assembly_status'],
                        'assembly_date': set_view['assembly_date'],
                        'assembly_planned_boxes': set_view['assembly_planned_boxes'],
                        'assembly_actual_boxes': set_view['assembly_actual_boxes'],
                        'assembly_target_qty': set_view['assembly_target_qty'],
                    }
                )
            except Exception:
                logger.exception(
                    'Failed to build set schedule row | set_schedule_id=%s | workplace=%r',
                    raw_set_row['id'] if raw_set_row and 'id' in raw_set_row.keys() else None,
                    workplace,
                )
        set_active_rows = [row for row in set_rows_view if row.get('has_started') and not row.get('is_completed')]
        set_in_progress_rows = [row for row in set_rows_view if not row.get('is_completed')]
        set_completed_rows = sorted(
            [row for row in set_rows_view if row.get('is_completed')],
            key=lambda row: (str(row.get('completed_date') or ''), int(row.get('id') or 0)),
            reverse=True,
        )

    # ???餓??怨쀬뵠?怨? JSON??곗쨮 癰??(JavaScript?癒?퐣 ????
    schedules_view = []
    schedules_list = []
    weekday_labels = ['월', '화', '수', '목', '금', '토', '일']
    done_status = _normalize_production_status('\uC644\uB8CC')
    for s in schedules:
        try:
            status_value = _normalize_production_status(s['prod_status'] if s['prod_status'] else s['status'])
            scheduled_date = s['scheduled_date']
            try:
                weekday_text = weekday_labels[datetime.strptime(scheduled_date, '%Y-%m-%d').weekday()]
            except Exception:
                weekday_text = '-'

            work_info = work_days_data.get(scheduled_date) or {}
            raw_work_type = (work_info.get('type') or '').strip()
            if raw_work_type == 'overtime':
                work_type_text = '?붿뾽'
            elif raw_work_type == 'extra':
                work_type_text = '?밴렐'
            elif raw_work_type == 'holiday':
                work_type_text = '?대Т'
            else:
                work_type_text = '?쇰컲'
            overtime_hours = work_info.get('overtime_hours')
            overtime_hours = float(overtime_hours or 0) if overtime_hours not in (None, '') else 0.0

            view_row = dict(s)
            view_row['display_weekday'] = weekday_text
            view_row['display_work_type'] = work_type_text
            view_row['display_overtime_hours'] = overtime_hours
            view_row['quantity_unit'] = _get_schedule_calendar_quantity_unit(view_row)
            schedules_view.append(view_row)

            schedules_list.append(
                {
                    'id': s['id'],
                    'product_name': s['product_name'],
                    'scheduled_date': s['scheduled_date'],
                    'planned_boxes': s['planned_boxes'],
                    'status': status_value,
                    'note': s['note'],
                    'line': s['line'] if s['line'] else '',
                    'production_id': s['linked_production_id'],
                    'actual_boxes': s['prod_actual_boxes'],
                    'quantity_unit': _get_schedule_calendar_quantity_unit(view_row),
                    'set_schedule_id': s['set_schedule_id'] if 'set_schedule_id' in s.keys() else None,
                    'set_schedule_item_id': s['set_schedule_item_id'] if 'set_schedule_item_id' in s.keys() else None,
                    'is_completed': status_value == done_status,
                    'source': s['schedule_source'] if 'schedule_source' in s.keys() and s['schedule_source'] else 'manual',
                    'export_schedule_id': s['export_schedule_id'] if 'export_schedule_id' in s.keys() else None,
                    'export_container_label': s['export_container_label'] if 'export_container_label' in s.keys() and s['export_container_label'] else '',
                    'weekday': weekday_text,
                    'work_type': work_type_text,
                    'overtime_hours': overtime_hours,
                }
            )
        except Exception:
            logger.exception(
                'Failed to build schedule calendar row | schedule_id=%s | workplace=%r',
                s['id'] if s and 'id' in s.keys() else None,
                workplace,
            )
    schedules_json = json.dumps(schedules_list, ensure_ascii=False)

    # ?怨밸? ?怨쀬뵠?怨뺣즲 JSON??곗쨮 癰??(野??疫꿸퀡???
    products_list = []
    for p in products:
        products_list.append({
            'id': p['id'],
            'name': p['name'],
            'code': p.get('code') or '',
            'pallet_boxes_per_unit': int(p.get('pallet_boxes_per_unit') or 0),
        })
    products_json = json.dumps(products_list, ensure_ascii=False)
    stats_products_json = json.dumps(stats_products, ensure_ascii=False)
    set_finished_products_json = json.dumps(set_finished_products, ensure_ascii=False)
    set_schedules_json = json.dumps(set_rows_json, ensure_ascii=False)

    # 域뱀눖龜???怨쀬뵠?怨뺣즲 JSON??곗쨮 癰??
    work_days_json = json.dumps(work_days_data, ensure_ascii=False)
    special_notes_json = json.dumps(special_notes_list, ensure_ascii=False)
    export_schedules_json = json.dumps(export_rows_json, ensure_ascii=False)
    initial_calendar_html = _build_schedule_initial_calendar_html(year, month, schedules_list, work_days_data, special_notes_by_date)
    initial_mobile_calendar_html = _build_schedule_initial_mobile_html(year, month, schedules_list, work_days_data, special_notes_by_date)
    has_sunday_schedule = False
    for schedule in schedules_list:
        try:
            if datetime.strptime(str(schedule.get('scheduled_date') or ''), '%Y-%m-%d').weekday() == 6:
                has_sunday_schedule = True
                break
        except (TypeError, ValueError):
            continue
    can_manage_schedule = _has_schedule_admin_permission(workplace=workplace, user=session.get('user'))
    return render_template(
        'schedules.html',
        user=session['user'],
        current_workplace=workplace,
        can_manage_schedule=can_manage_schedule,
        schedules=schedules_view,
        schedules_json=schedules_json,
        special_notes_json=special_notes_json,
        products=products,
        set_finished_products=set_finished_products,
        products_json=products_json,
        stats_products_json=stats_products_json,
        work_days_json=work_days_json,
        initial_calendar_html=initial_calendar_html,
        initial_mobile_calendar_html=initial_mobile_calendar_html,
        has_sunday_schedule=has_sunday_schedule,
        export_schedules=export_rows_view,
        export_in_progress_schedules=export_in_progress_rows,
        export_active_schedules=export_active_rows,
        export_completed_schedules=export_completed_rows,
        export_schedules_json=export_schedules_json,
        set_schedules=set_rows_view,
        set_in_progress_schedules=set_in_progress_rows,
        set_active_schedules=set_active_rows,
        set_completed_schedules=set_completed_rows,
        set_schedules_json=set_schedules_json,
        set_finished_products_json=set_finished_products_json,
        set_component_workplaces=list(WORKPLACES),
        monthly_stats=monthly_stats_rows,
        monthly_stats_summary=monthly_stats_summary,
        month_start=month_start,
        month_end=month_end,
    )


@bp.route('/schedules/stats-product-data')
@login_required
def schedule_stats_product_data():
    """?앹궛 ?듦퀎 紐⑤떖???곹뭹蹂??앹궛 ?대젰 ?곗씠??"""
    workplace = (request.args.get('workplace') or get_workplace() or '').strip()
    product_id = request.args.get('product_id', type=int)
    date_from_raw = (request.args.get('date_from') or '').strip()
    date_to_raw = (request.args.get('date_to') or '').strip()
    done_status = _normalize_production_status('\uC644\uB8CC')

    if not product_id:
        return jsonify({'ok': False, 'message': '?곹뭹 ?뺣낫媛 ?щ컮瑜댁? ?딆뒿?덈떎.'}), 400

    try:
        date_from = _parse_iso_date(date_from_raw) if date_from_raw else None
        date_to = _parse_iso_date(date_to_raw) if date_to_raw else None
    except ValueError:
        return jsonify({'ok': False, 'message': '?좎쭨 ?뺤떇???щ컮瑜댁? ?딆뒿?덈떎.'}), 400

    today = today_local()
    if not date_from or not date_to:
        default_start = date(today.year, today.month, 1)
        if today.month == 12:
            default_end = date(today.year + 1, 1, 1) - timedelta(days=1)
        else:
            default_end = date(today.year, today.month + 1, 1) - timedelta(days=1)
        date_from = date_from or default_start
        date_to = date_to or default_end

    if date_from > date_to:
        return jsonify({'ok': False, 'message': '議고쉶 ?쒖옉?쇱씠 醫낅즺?쇰낫????쓣 ???놁뒿?덈떎.'}), 400

    with db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT
                p.id,
                p.name
            FROM products p
            WHERE p.id = ?
            ''',
            (product_id,),
        )
        product_row = cursor.fetchone()
        if not product_row:
            return jsonify({'ok': False, 'message': '?대떦 ?곹뭹??李얠쓣 ???놁뒿?덈떎.'}), 404

        cursor.execute(
            '''
            SELECT
                pr.id as production_id,
                pr.production_date,
                pr.work_time,
                COALESCE(pr.actual_boxes, ps.planned_boxes, pr.planned_boxes, 0) as production_boxes,
                CASE
                    WHEN COALESCE(pr.raw_sok_mode, 1) = 2 THEN COALESCE(p.sok_per_box_2, p.sok_per_box, 0)
                    WHEN COALESCE(pr.raw_sok_mode, 1) = 3 THEN COALESCE(p.sok_per_box_3, p.sok_per_box, 0)
                    ELSE COALESCE(p.sok_per_box, 0)
                END as active_sok_per_box,
                GROUP_CONCAT(
                    DISTINCT COALESCE(rm.name, NULLIF(TRIM(pmu.raw_material_name), ''))
                ) as raw_material_names,
                GROUP_CONCAT(
                    DISTINCT COALESCE(NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''))
                ) as raw_car_numbers,
                pr.status as production_status,
                TRIM(
                    COALESCE(NULLIF(pr.expiry_date, ''), '')
                    || CASE WHEN COALESCE(NULLIF(pr.expiry_date_2, ''), '') != '' THEN ', ' || pr.expiry_date_2 ELSE '' END
                    || CASE WHEN COALESCE(NULLIF(pr.expiry_date_3, ''), '') != '' THEN ', ' || pr.expiry_date_3 ELSE '' END
                ) as expiry_dates,
                ROUND(
                    CASE
                        WHEN SUM(CASE WHEN pmu.raw_material_id IS NOT NULL THEN COALESCE(pmu.actual_quantity, 0) ELSE 0 END) > 0
                         AND (
                            CASE
                                WHEN COALESCE(pr.raw_sok_mode, 1) = 2 THEN COALESCE(p.sok_per_box_2, p.sok_per_box, 0)
                                WHEN COALESCE(pr.raw_sok_mode, 1) = 3 THEN COALESCE(p.sok_per_box_3, p.sok_per_box, 0)
                                ELSE COALESCE(p.sok_per_box, 0)
                            END
                         ) > 0
                        THEN (
                            (
                                CASE
                                    WHEN COALESCE(pr.raw_sok_mode, 1) = 2 THEN COALESCE(p.sok_per_box_2, p.sok_per_box, 0)
                                    WHEN COALESCE(pr.raw_sok_mode, 1) = 3 THEN COALESCE(p.sok_per_box_3, p.sok_per_box, 0)
                                    ELSE COALESCE(p.sok_per_box, 0)
                                END
                            ) * COALESCE(pr.actual_boxes, ps.planned_boxes, pr.planned_boxes, 0) * 100.0
                        ) / SUM(CASE WHEN pmu.raw_material_id IS NOT NULL THEN COALESCE(pmu.actual_quantity, 0) ELSE 0 END)
                        ELSE NULL
                    END,
                    1
                ) as yield_rate
            FROM productions pr
            LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
            LEFT JOIN products p ON p.id = pr.product_id
            LEFT JOIN production_material_usage pmu ON pmu.production_id = pr.id
            LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
            WHERE pr.product_id = ?
              AND pr.production_date BETWEEN ? AND ?
              AND COALESCE(NULLIF(TRIM(pr.workplace), ''), ?) = ?
            GROUP BY
                pr.id, pr.production_date, pr.work_time, pr.actual_boxes, ps.planned_boxes, pr.planned_boxes, pr.status,
                pr.raw_sok_mode, p.sok_per_box, p.sok_per_box_2, p.sok_per_box_3
            ORDER BY pr.production_date DESC, pr.id DESC
            ''',
            (
                product_id,
                date_from.isoformat(),
                date_to.isoformat(),
                workplace,
                workplace,
            ),
        )

        rows = []
        total_boxes = 0.0
        for row in cursor.fetchall():
            item = dict(row)
            if _normalize_production_status(item.get('production_status')) != done_status:
                continue
            production_boxes = float(item.get('production_boxes') or 0)
            total_boxes += production_boxes
            rows.append(
                {
                    'production_id': int(item['production_id']),
                    'production_no': f"PROD-{int(item['production_id'])}",
                    'production_date': item.get('production_date') or '',
                    'work_time': item.get('work_time') or '-',
                    'raw_material_name': item.get('raw_material_names') or '-',
                    'car_number': item.get('raw_car_numbers') or '-',
                    'yield_rate': float(item['yield_rate']) if item.get('yield_rate') is not None else None,
                    'expiry_date': item.get('expiry_dates') or '-',
                    'production_boxes': round(production_boxes, 1),
                    'journal_url': url_for('printouts.production_print', production_id=int(item['production_id'])),
                }
            )

    return jsonify(
        {
            'ok': True,
            'product': {
                'id': int(product_row['id']),
                'name': product_row['name'] or '',
            },
            'date_from': date_from.isoformat(),
            'date_to': date_to.isoformat(),
            'rows': rows,
            'summary': {
                'count': len(rows),
                'total_boxes': round(total_boxes, 1),
            },
        }
    )


@bp.route('/schedules/requirements-data')
@login_required
def schedule_requirements_data():
    workplace = get_workplace()

    conn_context = db_connection()
    conn = conn_context.__enter__()
    cursor = conn.cursor()
    try:
        def _normalize_sub_category(raw_category):
            return _normalize_pack_material_category(raw_category)

        cursor.execute(
            '''
            SELECT ps.id, ps.product_id, ps.planned_boxes, ps.status, p.name as product_name
            FROM production_schedules ps
            LEFT JOIN products p ON p.id = ps.product_id
            WHERE ps.workplace = ?
            ORDER BY ps.scheduled_date, ps.id
            ''',
            (workplace,),
        )
        schedule_rows = [dict(r) for r in cursor.fetchall()]
        product_box_map = _build_material_requirement_product_box_map(schedule_rows)
        product_name_map = {}
        for row in schedule_rows:
            if not _is_material_requirement_schedule_status(row.get('status')):
                continue
            pid = int(row.get('product_id') or 0)
            if pid <= 0:
                continue
            if row.get('product_name'):
                product_name_map[pid] = row.get('product_name')

        if not product_box_map:
            return jsonify(
                {
                    'ok': True,
                    'scope': 'all_unfinished',
                    'summary': {'raw': [], 'base': [], 'sub': []},
                    'products': [],
                }
            )

        product_ids = list(product_box_map.keys())
        placeholders = ','.join(['?'] * len(product_ids))
        cursor.execute(
            f'''
            SELECT
                b.product_id,
                b.raw_material_id,
                b.material_id,
                COALESCE(p.sok_per_box, b.quantity_per_box, 0) as raw_qty_per_box,
                COALESCE(b.quantity_per_box, 0) as quantity_per_box,
                CASE WHEN b.raw_material_id IS NOT NULL THEN rm.name END as raw_name,
                CASE
                    WHEN b.raw_material_id IS NOT NULL
                    THEN COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id))
                END as raw_code,
                m.name as material_name,
                COALESCE(NULLIF(TRIM(m.code), ''), printf('M%05d', m.id)) as material_code,
                COALESCE(m.category, '') as material_category,
                COALESCE(NULLIF(TRIM(m.unit), ''), 'EA') as material_unit,
                COALESCE(p.selected_silica_material_id, 0) as selected_silica_material_id,
                COALESCE(p.selected_pouch_material_id, 0) as selected_pouch_material_id
            FROM bom b
            LEFT JOIN products p ON p.id = b.product_id
            LEFT JOIN raw_materials rm ON rm.id = b.raw_material_id
            LEFT JOIN materials m ON m.id = b.material_id
            WHERE b.product_id IN ({placeholders})
            ''',
            product_ids,
        )
        bom_rows = _filter_selected_variant_bom_rows(cursor.fetchall())

        raw_codes = sorted(
            {
                str(row.get('raw_code') or '').strip()
                for row in bom_rows
                if str(row.get('raw_code') or '').strip()
            }
        )
        raw_stock_map = {}
        if raw_codes:
            raw_placeholders = ','.join(['?'] * len(raw_codes))
            cursor.execute(
                f'''
                SELECT
                    COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) as code,
                    COALESCE(SUM(COALESCE(current_stock, 0)), 0) as stock
                FROM raw_materials
                WHERE workplace = ?
                  AND COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) IN ({raw_placeholders})
                GROUP BY COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id))
                ''',
                [workplace, *raw_codes],
            )
            raw_stock_map = {
                str(r['code'] or '').strip(): float(r['stock'] or 0)
                for r in cursor.fetchall()
            }

        material_ids = sorted({int(row.get('material_id') or 0) for row in bom_rows if int(row.get('material_id') or 0) > 0})
        material_stock_map = {}
        if material_ids:
            workplace_location = cursor.execute(
                '''
                SELECT id
                FROM inv_locations
                WHERE name = ? OR workplace_code = ?
                ORDER BY CASE WHEN name = ? THEN 0 ELSE 1 END, id
                LIMIT 1
                ''',
                (workplace, workplace, workplace),
            ).fetchone()
            if workplace_location:
                material_placeholders = ','.join(['?'] * len(material_ids))
                cursor.execute(
                    f'''
                    SELECT ml.material_id, COALESCE(SUM(b.qty), 0) as qty
                    FROM inv_material_lot_balances b
                    JOIN material_lots ml ON ml.id = b.material_lot_id
                    WHERE b.location_id = ?
                      AND ml.material_id IN ({material_placeholders})
                      AND COALESCE(ml.is_disposed, 0) = 0
                    GROUP BY ml.material_id
                    ''',
                    [int(workplace_location['id']), *material_ids],
                )
                material_stock_map = {int(r['material_id']): float(r['qty'] or 0) for r in cursor.fetchall()}

        summary_raw = {}
        summary_base = {}
        summary_sub = {}
        summary_sub_groups = {'box': {}, 'inner': {}, 'outer': {}, 'silica': {}, 'tray': {}, 'etc': {}}
        product_detail = {}

        def _upsert_item(target, key, code, name, unit, stock, required):
            if key not in target:
                target[key] = {
                    'code': (code or '-'),
                    'name': name or '-',
                    'unit': (unit or 'EA'),
                    'stock': float(stock or 0),
                    'required': 0.0,
                }
            target[key]['required'] += float(required or 0)

        seen_product_raw_keys = set()
        for row in bom_rows:
            pid = int(row.get('product_id') or 0)
            if pid <= 0 or pid not in product_box_map:
                continue

            if pid not in product_detail:
                product_detail[pid] = {
                    'product_id': pid,
                    'product_name': product_name_map.get(pid) or f'상품 {pid}',
                    'planned_boxes': float(product_box_map.get(pid) or 0),
                    'raw_map': {},
                    'base_map': {},
                    'sub_map': {},
                }

            if row.get('raw_material_id'):
                code = str(row.get('raw_code') or '').strip()
                if not code:
                    continue
                dedupe_key = (pid, code)
                if dedupe_key in seen_product_raw_keys:
                    continue
                seen_product_raw_keys.add(dedupe_key)
                qty_per_box = float(row.get('raw_qty_per_box') or row.get('quantity_per_box') or 0)
                if qty_per_box <= 0:
                    continue
                need_qty = qty_per_box * float(product_box_map.get(pid) or 0)
                if need_qty <= 0:
                    continue
                name = row.get('raw_name') or code or '원초'
                stock = raw_stock_map.get(code, 0.0)
                raw_key = f'raw:{code}'
                _upsert_item(summary_raw, raw_key, code, name, '원초', stock, need_qty)
                _upsert_item(product_detail[pid]['raw_map'], raw_key, code, name, '원초', stock, need_qty)
            elif row.get('material_id'):
                qty_per_box = float(row.get('quantity_per_box') or 0)
                if qty_per_box <= 0:
                    continue
                need_qty = qty_per_box * float(product_box_map.get(pid) or 0)
                if need_qty <= 0:
                    continue
                mid = int(row.get('material_id') or 0)
                code = str(row.get('material_code') or f'M{mid:05d}')
                name = row.get('material_name') or code
                stock = material_stock_map.get(mid, 0.0)
                category = (row.get('material_category') or '').strip()
                is_base = category in ('기름', '소금')
                target_summary = summary_base if is_base else summary_sub
                target_product = product_detail[pid]['base_map'] if is_base else product_detail[pid]['sub_map']
                _upsert_item(target_summary, code or name, code, name, row.get('material_unit') or 'EA', stock, need_qty)
                _upsert_item(target_product, code or name, code, name, row.get('material_unit') or 'EA', stock, need_qty)
                if not is_base:
                    sub_key = _normalize_sub_category(category)
                    _upsert_item(summary_sub_groups[sub_key], code or name, code, name, row.get('material_unit') or 'EA', stock, need_qty)

        def _to_sorted_list(data_map):
            rows = []
            for _, item in data_map.items():
                stock = float(item.get('stock') or 0)
                required = float(item.get('required') or 0)
                shortage = required - stock
                if shortage < 0:
                    shortage = 0.0
                rows.append(
                    {
                        'code': item.get('code') or '-',
                        'name': item.get('name') or '-',
                        'unit': item.get('unit') or 'EA',
                        'stock': round(stock, 2),
                        'required': round(required, 2),
                        'shortage': round(shortage, 2),
                    }
                )
            rows.sort(key=lambda x: (x['shortage'] > 0, x['shortage'], x['required']), reverse=True)
            return rows

        products_payload = []
        for pid, item in product_detail.items():
            products_payload.append(
                {
                    'product_id': pid,
                    'product_name': item['product_name'],
                    'planned_boxes': round(float(item.get('planned_boxes') or 0), 2),
                    'raw_items': _to_sorted_list(item['raw_map']),
                    'base_items': _to_sorted_list(item['base_map']),
                    'sub_items': _to_sorted_list(item['sub_map']),
                }
            )
        products_payload.sort(key=lambda x: x['product_name'])

        return jsonify(
            {
                'ok': True,
                'scope': 'all_unfinished',
                'summary': {
                    'raw': _to_sorted_list(summary_raw),
                    'base': _to_sorted_list(summary_base),
                    'sub': _to_sorted_list(summary_sub),
                    'sub_groups': {
                        'box': _to_sorted_list(summary_sub_groups['box']),
                        'inner': _to_sorted_list(summary_sub_groups['inner']),
                        'outer': _to_sorted_list(summary_sub_groups['outer']),
                        'silica': _to_sorted_list(summary_sub_groups['silica']),
                        'tray': _to_sorted_list(summary_sub_groups['tray']),
                        'etc': _to_sorted_list(summary_sub_groups['etc']),
                    },
                },
                'products': products_payload,
            }
        )
    finally:
        cursor.execute(
            '''
            SELECT
                b.product_id,
                b.quantity_per_box,
                m.id as m_id,
                m.name as m_name,
                m.unit,
                COALESCE(m.category, '') as material_category,
                COALESCE(p.selected_silica_material_id, 0) as selected_silica_material_id,
                COALESCE(p.selected_pouch_material_id, 0) as selected_pouch_material_id
            FROM bom b
            JOIN materials m ON b.material_id = m.id
            JOIN products p ON b.product_id = p.id
            WHERE p.workplace = ?
            ''',
            (workplace,),
        )
        bom_mat = _filter_selected_variant_bom_rows(
            [
                {
                    'product_id': row['product_id'],
                    'material_id': row['m_id'],
                    'quantity_per_box': row['quantity_per_box'],
                    'm_id': row['m_id'],
                    'm_name': row['m_name'],
                    'unit': row['unit'],
                    'material_category': row['material_category'],
                    'selected_silica_material_id': row['selected_silica_material_id'],
                    'selected_pouch_material_id': row['selected_pouch_material_id'],
                }
                for row in cursor.fetchall()
            ]
        )

        conn_context.__exit__(None, None, None)


@bp.route('/schedules/material-capacity-bom')
@login_required
def schedule_material_capacity_bom():
    product_id = request.args.get('product_id', type=int)
    workplace = get_workplace()

    if not product_id:
        return jsonify({'ok': False, 'message': '?곹뭹??癒쇱? ?좏깮??二쇱꽭??'}), 400

    with db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT
                id,
                name,
                COALESCE(NULLIF(TRIM(code), ''), printf('P%05d', id)) AS code,
                COALESCE(sok_per_box, 0) AS sok_per_box
            FROM products
            WHERE id = ?
              AND workplace = ?
            ''',
            (product_id, workplace),
        )
        product_row = cursor.fetchone()
        if not product_row:
            return jsonify({'ok': False, 'message': '?좏깮???곹뭹??李얠쓣 ???놁뒿?덈떎.'}), 404

        cursor.execute(
            '''
            SELECT
                b.raw_material_id,
                b.material_id,
                COALESCE(p.sok_per_box, b.quantity_per_box, 0) AS raw_qty_per_box,
                COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
                rm.name AS raw_name,
                COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id)) AS raw_code,
                m.name AS material_name,
                COALESCE(NULLIF(TRIM(m.code), ''), printf('M%05d', m.id)) AS material_code,
                COALESCE(m.category, '') AS material_category,
                COALESCE(NULLIF(TRIM(m.unit), ''), 'EA') AS material_unit,
                COALESCE(p.selected_silica_material_id, 0) AS selected_silica_material_id,
                COALESCE(p.selected_pouch_material_id, 0) AS selected_pouch_material_id
            FROM bom b
            LEFT JOIN products p ON p.id = b.product_id
            LEFT JOIN raw_materials rm ON rm.id = b.raw_material_id
            LEFT JOIN materials m ON m.id = b.material_id
            WHERE b.product_id = ?
            ORDER BY b.id ASC
            ''',
            (product_id,),
        )
        bom_rows = _filter_selected_variant_bom_rows(cursor.fetchall())

        raw_codes = sorted(
            {
                str(row.get('raw_code') or '').strip()
                for row in bom_rows
                if str(row.get('raw_code') or '').strip()
            }
        )
        raw_stock_map = {}
        if raw_codes:
            raw_placeholders = ','.join(['?'] * len(raw_codes))
            cursor.execute(
                f'''
                SELECT
                    COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) AS code,
                    COALESCE(SUM(COALESCE(current_stock, 0)), 0) AS stock
                FROM raw_materials
                WHERE workplace = ?
                  AND COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) IN ({raw_placeholders})
                GROUP BY COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id))
                ''',
                [workplace, *raw_codes],
            )
            raw_stock_map = {
                str(row['code'] or '').strip(): float(row['stock'] or 0)
                for row in cursor.fetchall()
            }

        material_ids = sorted(
            {
                int(row.get('material_id') or 0)
                for row in bom_rows
                if int(row.get('material_id') or 0) > 0
            }
        )
        material_stock_map = {}
        if material_ids:
            workplace_location = cursor.execute(
                '''
                SELECT id
                FROM inv_locations
                WHERE name = ? OR workplace_code = ?
                ORDER BY CASE WHEN name = ? THEN 0 ELSE 1 END, id
                LIMIT 1
                ''',
                (workplace, workplace, workplace),
            ).fetchone()
            if workplace_location:
                material_placeholders = ','.join(['?'] * len(material_ids))
                cursor.execute(
                    f'''
                    SELECT ml.material_id, COALESCE(SUM(b.qty), 0) AS qty
                    FROM inv_material_lot_balances b
                    JOIN material_lots ml ON ml.id = b.material_lot_id
                    WHERE b.location_id = ?
                      AND ml.material_id IN ({material_placeholders})
                      AND COALESCE(ml.is_disposed, 0) = 0
                    GROUP BY ml.material_id
                    ''',
                    [int(workplace_location['id']), *material_ids],
                )
                material_stock_map = {
                    int(row['material_id']): float(row['qty'] or 0)
                    for row in cursor.fetchall()
                }

        raw_items = {}
        material_items = {}

        for row in bom_rows:
            raw_material_id = int(row.get('raw_material_id') or 0)
            material_id = int(row.get('material_id') or 0)

            if raw_material_id > 0:
                code = str(row.get('raw_code') or '').strip()
                if not code:
                    continue
                per_box_qty = float(row.get('raw_qty_per_box') or row.get('quantity_per_box') or 0)
                if per_box_qty <= 0:
                    continue
                if code not in raw_items:
                    raw_items[code] = {
                        'key': f'raw:{code}',
                        'item_type': 'raw',
                        'group_key': 'raw',
                        'group_label': '원초',
                        'code': code,
                        'name': row.get('raw_name') or code,
                        'unit': '속',
                        'per_box_qty': 0.0,
                        'stock': round(float(raw_stock_map.get(code, 0.0) or 0.0), 2),
                    }
                raw_items[code]['per_box_qty'] = round(float(raw_items[code].get('per_box_qty') or 0.0) + per_box_qty, 4)
                continue

            if material_id <= 0:
                continue
            per_box_qty = float(row.get('quantity_per_box') or 0)
            if per_box_qty <= 0:
                continue
            category = str(row.get('material_category') or '').strip()
            is_base = category in ('기름', '소금')
            if material_id not in material_items:
                material_items[material_id] = {
                    'key': f'material:{material_id}',
                    'item_type': 'material',
                    'group_key': 'base' if is_base else 'sub',
                    'group_label': '원자재 (기름, 소금)' if is_base else '부자재',
                    'code': str(row.get('material_code') or f'M{material_id:05d}'),
                    'name': row.get('material_name') or f'부자재 {material_id}',
                    'unit': row.get('material_unit') or 'EA',
                    'category': category,
                    'per_box_qty': 0.0,
                    'stock': round(float(material_stock_map.get(material_id, 0.0) or 0.0), 2),
                }
            material_items[material_id]['per_box_qty'] = round(float(material_items[material_id].get('per_box_qty') or 0.0) + per_box_qty, 4)

        items = [*raw_items.values(), *material_items.values()]
        group_order = {'raw': 0, 'base': 1, 'sub': 2}
        items.sort(key=lambda item: (group_order.get(item.get('group_key'), 9), item.get('name') or '', item.get('code') or ''))

        return jsonify(
            {
                'ok': True,
                'product': {
                    'id': int(product_row['id']),
                    'name': product_row['name'] or '',
                    'code': product_row['code'] or '',
                },
                'items': items,
            }
        )


@bp.route('/schedules/requirements-auto-purchase', methods=['POST'])
@role_required('production', 'purchase')
def schedule_requirements_auto_purchase():
    """??? ?? ?? ???? ?? ?? ???? ????."""
    payload = request.get_json(silent=True) or {}
    workplace = (payload.get('workplace') or request.form.get('workplace') or get_workplace() or '').strip()
    try:
        with db_transaction() as conn:
            cursor = conn.cursor()
            cursor.execute(
            '''
            SELECT ps.product_id, ps.planned_boxes, ps.status
            FROM production_schedules ps
            WHERE ps.workplace = ?
            ''',
            (workplace,),
            )
            product_box_map = _build_material_requirement_product_box_map(cursor.fetchall())

        if not product_box_map:
            return jsonify({
                'ok': True,
                'created_count': 0,
                'issue_created_count': 0,
                'purchase_created_count': 0,
                'skipped_count': 0,
                'message': '?? ???? ????.',
            })

        product_ids = list(product_box_map.keys())
        placeholders = ','.join(['?'] * len(product_ids))
        cursor.execute(
            f'''
            SELECT
                b.product_id,
                b.material_id,
                COALESCE(b.quantity_per_box, 0) as quantity_per_box,
                m.code as material_code,
                m.name as material_name,
                COALESCE(m.unit, '') as unit,
                COALESCE(m.category, '') as material_category,
                COALESCE(p.selected_silica_material_id, 0) as selected_silica_material_id,
                COALESCE(p.selected_pouch_material_id, 0) as selected_pouch_material_id
            FROM bom b
            JOIN products p ON p.id = b.product_id
            JOIN materials m ON m.id = b.material_id
            WHERE b.product_id IN ({placeholders})
              AND b.material_id IS NOT NULL
            ''',
            product_ids,
        )
        bom_rows = _filter_selected_variant_bom_rows(cursor.fetchall())

        material_ids = sorted({int(row.get('material_id') or 0) for row in bom_rows if int(row.get('material_id') or 0) > 0})
        workplace_stock_map = {}
        if material_ids:
            workplace_location = cursor.execute(
                '''
                SELECT id
                FROM inv_locations
                WHERE name = ? OR workplace_code = ?
                ORDER BY CASE WHEN name = ? THEN 0 ELSE 1 END, id
                LIMIT 1
                ''',
                (workplace, workplace, workplace),
            ).fetchone()
            if workplace_location:
                material_placeholders = ','.join(['?'] * len(material_ids))
                cursor.execute(
                    f'''
                    SELECT ml.material_id, COALESCE(SUM(b.qty), 0) as qty
                    FROM inv_material_lot_balances b
                    JOIN material_lots ml ON ml.id = b.material_lot_id
                    WHERE b.location_id = ?
                      AND ml.material_id IN ({material_placeholders})
                      AND COALESCE(ml.is_disposed, 0) = 0
                    GROUP BY ml.material_id
                    ''',
                    [int(workplace_location['id']), *material_ids],
                )
                workplace_stock_map = {int(r['material_id']): float(r['qty'] or 0) for r in cursor.fetchall()}

        req_map = {}
        for row in bom_rows:
            pid = int(row.get('product_id') or 0)
            mid = int(row.get('material_id') or 0)
            if pid <= 0 or mid <= 0:
                continue
            boxes = float(product_box_map.get(pid) or 0)
            qty_per_box = float(row.get('quantity_per_box') or 0)
            if boxes <= 0 or qty_per_box <= 0:
                continue
            need_qty = boxes * qty_per_box
            if mid not in req_map:
                req_map[mid] = {
                    'material_id': mid,
                    'code': (row.get('material_code') or f'M{mid:05d}'),
                    'name': row.get('material_name') or f'??? {mid}',
                    'unit': row.get('unit') or '',
                    'required': 0.0,
                }
            req_map[mid]['required'] += need_qty

        req_user = session.get('user', {}).get('name') or session.get('user', {}).get('username') or 'system'
        req_username = session.get('user', {}).get('username')
        issue_created = []
        skipped = []

        for item in req_map.values():
            mid = int(item['material_id'])
            code = item['code']
            unit = item.get('unit') or ''
            required = float(item.get('required') or 0)
            workplace_stock = float(workplace_stock_map.get(mid, 0.0))
            shortage = required - workplace_stock
            if shortage <= 0:
                continue

            cursor.execute(
                '''
                SELECT id
                FROM logistics_issue_requests
                WHERE material_id = ?
                  AND requester_workplace = ?
                  AND COALESCE(request_type, 'ISSUE') = 'ISSUE'
                  AND status = '?붿껌'
                LIMIT 1
                ''',
                (mid, workplace),
            )
            existing_issue = cursor.fetchone()
            if existing_issue:
                skipped.append({'type': 'issue', 'material_id': mid, 'code': code, 'name': item['name']})
                continue

            issue_qty = round(shortage, 2)
            issue_note = "[자동 불출 등록]"
            cursor.execute(
                '''
                INSERT INTO logistics_issue_requests
                (material_id, material_code, material_name, unit, requester_workplace, requested_quantity, request_type, note, requested_by, requester_username)
                VALUES (?, ?, ?, ?, ?, ?, 'ISSUE', ?, ?, ?)
                ''',
                (mid, code, item['name'], unit, workplace, issue_qty, issue_note, req_user, req_username),
            )
            issue_id = cursor.lastrowid
            audit_log(
                conn,
                'create',
                'logistics_issue_request',
                issue_id,
                {
                    'material_id': mid,
                    'material_code': code,
                    'material_name': item['name'],
                    'requester_workplace': workplace,
                    'requested_quantity': issue_qty,
                    'request_type': 'ISSUE',
                    'note': issue_note,
                    'requested_by': req_user,
                    'requester_username': req_username,
                    'source': 'schedule_requirements_auto_purchase',
                },
            )
            issue_created.append({
                'request_id': issue_id,
                'material_id': mid,
                'code': code,
                'name': item['name'],
                'requested_qty': issue_qty,
                'unit': unit,
            })

        return jsonify(
            {
                'ok': True,
                'created_count': len(issue_created),
                'issue_created_count': len(issue_created),
                'purchase_created_count': 0,
                'skipped_count': len(skipped),
                'issue_created': issue_created,
                'purchase_created': [],
                'skipped': skipped,
            }
        )
    except Exception as e:
        return jsonify({'ok': False, 'message': str(e)}), 500


@bp.route('/schedules/add', methods=['POST'])
@role_required('production')
def add_schedule():
    """Auto-generated docstring."""
    workplace = get_workplace()
    if not _has_schedule_admin_permission(workplace=workplace):
        safe_message = json.dumps(SCHEDULE_ADMIN_PERMISSION_MESSAGE, ensure_ascii=False)
        return f"<script>alert({safe_message});history.back();</script>", 403
    product_id = (request.form.get('product_id') or '').strip()
    scheduled_dates = request.form.getlist('scheduled_dates')
    scheduled_dates = list(dict.fromkeys(d for d in scheduled_dates if d))
    planned_boxes = request.form.get('planned_boxes')
    production_lines = request.form.getlist('production_lines')
    line_usage_disabled = _parse_line_usage_form(request.form)
    production_lines_str = '' if line_usage_disabled else (','.join(production_lines) if production_lines else '')
    note = request.form.get('note', '')

    if not product_id:
        return "<script>alert('?곹뭹???좏깮??二쇱꽭??');history.back();</script>", 400
    with db_transaction() as conn:
        cursor = conn.cursor()
        linked_set_schedule_ids = set()
        product_row = _is_schedule_product_selectable(cursor, workplace, product_id)
        if not product_row:
            return "<script>alert('?좏깮???곹뭹??李얠쓣 ???놁뒿?덈떎. ?ㅼ떆 ?좏깮??二쇱꽭??');history.back();</script>", 400
        if not line_usage_disabled and not production_lines:
            return "<script>alert('생산 라인을 1개 이상 선택해 주세요.');history.back();</script>", 400

        for scheduled_date in scheduled_dates:
            if scheduled_date:
                cursor.execute(
                    '''
                    INSERT INTO production_schedules (product_id, scheduled_date, planned_boxes, note, status, line, line_usage_disabled, workplace)
                    VALUES (?, ?, ?, ?, '?덉젙', ?, ?, ?)
                ''',
                    (product_id, scheduled_date, planned_boxes, note, production_lines_str, 1 if line_usage_disabled else 0, workplace),
                )
                schedule_id = cursor.lastrowid
                cursor.execute(
                    '''
                    INSERT INTO productions (product_id, production_date, planned_boxes, status, note, schedule_id, workplace, line_usage_disabled)
                    VALUES (?, ?, ?, '?덉젙', ?, ?, ?, ?)
                ''',
                    (product_id, scheduled_date, planned_boxes, note, schedule_id, workplace, 1 if line_usage_disabled else 0),
                )
                production_id = cursor.lastrowid
                cursor.execute('UPDATE production_schedules SET production_id = ? WHERE id = ?', (production_id, schedule_id))
                export_reconnect_result = _reconnect_export_schedule_for_replacement_production(
                    conn, cursor, production_id
                )
                linked_set_schedule_id = _link_manual_semi_schedule_to_set_schedule(
                    cursor, schedule_id, production_id, product_id, scheduled_date, workplace
                )
                if linked_set_schedule_id:
                    linked_set_schedule_ids.add(int(linked_set_schedule_id))
                audit_log(
                    conn,
                    'create',
                    'production_schedule',
                    schedule_id,
                    {
                        'product_id': product_id,
                        'scheduled_date': scheduled_date,
                        'planned_boxes': planned_boxes,
                        'note': note,
                        'line': production_lines_str,
                        'line_usage_disabled': line_usage_disabled,
                        'workplace': workplace,
                        'production_id': production_id,
                        'export_reconnect_result': export_reconnect_result,
                    },
                )
        for set_schedule_id in linked_set_schedule_ids:
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if set_row:
                _sync_set_schedule_rows(
                    conn, cursor, dict(set_row), allow_unallocated_remaining=True
                )

    return redirect(url_for('production.schedules'))


@bp.route('/schedules/copy', methods=['POST'])
@role_required('production')
def copy_schedule():
    """Auto-generated docstring."""
    workplace = get_workplace()
    schedule_id = request.form.get('schedule_id')
    target_dates = request.form.getlist('target_dates')

    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT product_id, planned_boxes, note, line, COALESCE(line_usage_disabled, 0) AS line_usage_disabled
            FROM production_schedules
            WHERE id = ?
        ''',
            (schedule_id,),
        )
        original = cursor.fetchone()

        if original:
            for target_date in target_dates:
                if target_date:
                    cursor.execute(
                        '''
                        INSERT INTO production_schedules (product_id, scheduled_date, planned_boxes, note, status, line, line_usage_disabled, workplace)
                        VALUES (?, ?, ?, ?, '?덉젙', ?, ?, ?)
                    ''',
                        (
                            original['product_id'],
                            target_date,
                            original['planned_boxes'],
                            original['note'],
                            original['line'],
                            int(original['line_usage_disabled'] or 0),
                            workplace,
                        ),
                    )
                    new_schedule_id = cursor.lastrowid
                    cursor.execute(
                        '''
                        INSERT INTO productions (product_id, production_date, planned_boxes, status, note, schedule_id, workplace, line_usage_disabled)
                        VALUES (?, ?, ?, '?덉젙', ?, ?, ?, ?)
                    ''',
                        (
                            original['product_id'],
                            target_date,
                            original['planned_boxes'],
                            original['note'],
                            new_schedule_id,
                            workplace,
                            int(original['line_usage_disabled'] or 0),
                        ),
                    )
                    production_id = cursor.lastrowid
                    cursor.execute('UPDATE production_schedules SET production_id = ? WHERE id = ?', (production_id, new_schedule_id))
                    audit_log(
                        conn,
                        'copy',
                        'production_schedule',
                        new_schedule_id,
                        {
                            'source_schedule_id': schedule_id,
                            'product_id': original['product_id'],
                            'scheduled_date': target_date,
                            'planned_boxes': original['planned_boxes'],
                            'note': original['note'],
                            'line': original['line'],
                            'line_usage_disabled': int(original['line_usage_disabled'] or 0),
                            'workplace': workplace,
                            'production_id': production_id,
                        },
                    )

    return redirect(url_for('production.schedules'))


@bp.route('/schedules/delete/<int:schedule_id>', methods=['POST'])
@role_required('production')
def delete_schedule(schedule_id):
    """Auto-generated docstring."""
    try:
        with db_transaction() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT * FROM production_schedules WHERE id = ?', (schedule_id,))
            schedule_before = cursor.fetchone()
            if not schedule_before:
                return redirect(request.referrer or url_for('production.schedules'))

            if _normalize_production_status(schedule_before['status']) == '?꾨즺':
                pass

            row = schedule_before
            export_schedule_before = None
            set_schedule_before = None
            excluded_dates_before = []
            set_excluded_dates_before = []
            if int(row['export_schedule_id'] or 0) > 0:
                export_schedule_before = cursor.execute(
                    'SELECT * FROM export_schedules WHERE id = ?',
                    (int(row['export_schedule_id']),),
                ).fetchone()
                if export_schedule_before and row['scheduled_date']:
                    excluded_dates_before = _parse_export_excluded_dates(export_schedule_before['excluded_dates'])
                    excluded_dates_after = sorted(set(excluded_dates_before + [str(row['scheduled_date'])]))
                    _save_export_excluded_dates(cursor, int(row['export_schedule_id']), excluded_dates_after)
            if int(row['set_schedule_id'] or 0) > 0:
                set_schedule_before = cursor.execute(
                    'SELECT * FROM set_schedules WHERE id = ?',
                    (int(row['set_schedule_id']),),
                ).fetchone()
                if set_schedule_before and row['scheduled_date']:
                    set_excluded_dates_before = _parse_set_excluded_dates(set_schedule_before['excluded_dates'])
                    set_excluded_dates_after = sorted(set(set_excluded_dates_before + [str(row['scheduled_date'])]))
                    _save_set_excluded_dates(cursor, int(row['set_schedule_id']), set_excluded_dates_after)

            if row and row['production_id']:
                _delete_production_record(conn, int(row['production_id']), session.get('user_id'))
                row = dict(row)
                row['production_id'] = None

            if row and row['production_id']:
                production_id = row['production_id']
                cursor.execute('SELECT status FROM productions WHERE id = ?', (production_id,))
                prod = cursor.fetchone()

                if prod and _normalize_production_status(prod['status']) == '?꾨즺':
                    cursor.execute(
                        '''
                        SELECT pmu.actual_quantity, pmu.material_id,
                               pmu.raw_material_id, pmu.raw_material_name
                        FROM production_material_usage pmu
                        WHERE pmu.production_id = ? AND pmu.actual_quantity > 0
                    ''',
                        (production_id,),
                    )
                    usages = cursor.fetchall()
                    legacy_material_rollbacks = []

                    for usage in usages:
                        actual_qty = usage['actual_quantity']
                        material_id = usage['material_id']
                        raw_material_id = usage['raw_material_id']
                        raw_material_name = usage['raw_material_name']

                        if raw_material_name and not material_id:
                            rm_id = raw_material_id
                            if not rm_id:
                                cursor.execute('SELECT id FROM raw_materials WHERE name = ?', (raw_material_name,))
                                r = cursor.fetchone()
                                rm_id = r['id'] if r else None
                            if rm_id:
                                cursor.execute(
                                    '''
                                    UPDATE raw_materials
                                    SET current_stock = current_stock + ?,
                                        used_quantity = MAX(0, used_quantity - ?)
                                    WHERE id = ?
                                ''',
                                    (actual_qty, actual_qty, rm_id),
                                )
                        elif material_id:
                            legacy_material_rollbacks.append((material_id, actual_qty))

                    touched = _rollback_material_lot_usage_for_production(cursor, production_id, 'schedule_delete')
                    for mid in touched:
                        _sync_material_stock_with_lots(conn, mid)
                    if not touched:
                        for mat_id, qty in legacy_material_rollbacks:
                            cursor.execute('UPDATE materials SET current_stock = current_stock + ? WHERE id = ?', (qty, mat_id))

                cursor.execute('DELETE FROM production_material_usage WHERE production_id = ?', (production_id,))
                cursor.execute('DELETE FROM productions WHERE id = ?', (production_id,))

            cursor.execute('DELETE FROM production_schedules WHERE id = ?', (schedule_id,))

            sync_result = None
            if export_schedule_before:
                export_row = cursor.execute(
                    'SELECT * FROM export_schedules WHERE id = ?',
                    (int(row['export_schedule_id']),),
                ).fetchone()
                if export_row:
                    # Deleting an export day records it in ``excluded_dates``.  When
                    # every remaining work day is either excluded or already started,
                    # there is nowhere to move the unproduced quantity.  This is still
                    # a valid date exclusion: keep the export schedule's outstanding
                    # quantity rather than rolling back the requested deletion.
                    export_data = dict(export_row)
                    start_date = _parse_iso_date(export_data.get('production_start_date'))
                    end_date = _parse_iso_date(
                        export_data.get('production_end_date') or export_data.get('cutoff_date')
                    )
                    excluded_dates = set(_parse_export_excluded_dates(export_data.get('excluded_dates')))
                    linked_rows = _load_export_linked_rows(cursor, int(export_data['id']))
                    external_completed_rows = _load_existing_export_completed_rows(
                        cursor,
                        (export_data.get('workplace') or '').strip(),
                        int(export_data.get('product_id') or 0),
                        start_date,
                        end_date,
                        int(export_data['id']),
                    )
                    fixed_dates = {
                        str(item.get('scheduled_date'))
                        for item in linked_rows + external_completed_rows
                        if item.get('scheduled_date') and _is_started_export_row(item)
                    }
                    available_dates = (
                        [
                            scheduled_date
                            for scheduled_date in _get_business_schedule_dates(conn, cursor, start_date, end_date)
                            if scheduled_date not in excluded_dates and scheduled_date not in fixed_dates
                        ]
                        if start_date and end_date
                        else []
                    )
                    if available_dates:
                        sync_result = _sync_export_schedule_rows(
                            conn,
                            cursor,
                            export_data,
                            original_product_id=export_data['product_id'],
                        )
                    else:
                        sync_result = {
                            'skipped': True,
                            'reason': 'no_available_date_after_exclusion',
                            'remaining_available_dates': [],
                        }
            if set_schedule_before:
                set_row = cursor.execute(
                    'SELECT * FROM set_schedules WHERE id = ?',
                    (int(row['set_schedule_id']),),
                ).fetchone()
                if set_row:
                    _sync_set_schedule_rows(
                        conn,
                        cursor,
                        dict(set_row),
                        original_finished_product_id=set_row['finished_product_id'],
                    )

            audit_log(
                conn,
                'delete',
                'production_schedule',
                schedule_id,
                {
                    'before': dict(schedule_before) if schedule_before else None,
                    'export_excluded_dates_before': excluded_dates_before,
                    'set_excluded_dates_before': set_excluded_dates_before,
                    'export_sync_result': sync_result,
                },
            )

        return redirect(request.referrer or url_for('production.schedules'))
    except ValueError as exc:
        return _schedule_error_response(str(exc), view=request.args.get('view') or request.form.get('view') or 'calendar')


@bp.route('/schedules/special-notes/save', methods=['POST'])
@role_required('production')
def save_schedule_special_note():
    try:
        payload = request.get_json(silent=True) or request.form
        workplace = get_workplace()
        _require_schedule_admin_permission(workplace)
        note_id = int(payload.get('note_id') or 0)
        title = str(payload.get('title') or '').strip()
        content = str(payload.get('content') or '').strip()
        note_color = _normalize_schedule_special_note_color(payload.get('note_color'))
        dates = _parse_schedule_special_note_dates(payload.get('dates') or request.form.getlist('dates'))
        if not title:
            raise ValueError('특이사항 제목을 입력해 주세요.')
        if not content:
            raise ValueError('특이사항 내용을 입력해 주세요.')
        if note_id <= 0 and not dates:
            raise ValueError('등록 날짜를 선택해 주세요.')

        user_name = str((session.get('user') or {}).get('name') or (session.get('user') or {}).get('username') or '').strip()
        with db_transaction() as conn:
            cursor = conn.cursor()
            if note_id > 0:
                row = cursor.execute(
                    'SELECT * FROM schedule_special_notes WHERE id = ? AND workplace = ?',
                    (note_id, workplace),
                ).fetchone()
                if not row:
                    raise ValueError('수정할 특이사항을 찾을 수 없습니다.')
                target_date = dates[0] if dates else str(row['note_date'] or '').strip()
                cursor.execute(
                    '''
                    UPDATE schedule_special_notes
                    SET note_date = ?, note_color = ?, title = ?, content = ?, updated_by = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE id = ? AND workplace = ?
                    ''',
                    (target_date, note_color, title, content, user_name, note_id, workplace),
                )
                audit_log(
                    conn,
                    'update',
                    'schedule_special_note',
                    note_id,
                    {'note_date': target_date, 'note_color': note_color, 'title': title, 'content': content},
                )
                saved_ids = [note_id]
            else:
                saved_ids = []
                for note_date in dates:
                    cursor.execute(
                        '''
                        INSERT INTO schedule_special_notes (
                            workplace, note_date, note_color, title, content, created_by, updated_by
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ''',
                        (workplace, note_date, note_color, title, content, user_name, user_name),
                    )
                    created_id = int(cursor.lastrowid or 0)
                    saved_ids.append(created_id)
                    audit_log(
                        conn,
                        'create',
                        'schedule_special_note',
                        created_id,
                        {'note_date': note_date, 'note_color': note_color, 'title': title, 'content': content},
                    )
        return jsonify({'ok': True, 'ids': saved_ids})
    except ValueError as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/special-notes/delete/<int:note_id>', methods=['POST'])
@role_required('production')
def delete_schedule_special_note(note_id):
    try:
        workplace = get_workplace()
        with db_transaction() as conn:
            cursor = conn.cursor()
            row = cursor.execute(
                'SELECT * FROM schedule_special_notes WHERE id = ? AND workplace = ?',
                (note_id, workplace),
            ).fetchone()
            if not row:
                raise ValueError('삭제할 특이사항을 찾을 수 없습니다.')
            cursor.execute('DELETE FROM schedule_special_notes WHERE id = ? AND workplace = ?', (note_id, workplace))
            audit_log(conn, 'delete', 'schedule_special_note', note_id, {'before': dict(row)})
        return jsonify({'ok': True})
    except ValueError as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/export/<int:export_schedule_id>/restore-date', methods=['POST'])
@role_required('production')
def restore_export_schedule_date(export_schedule_id):
    try:
        workplace = get_workplace()
        scheduled_date = (request.form.get('scheduled_date') or '').strip()
        if not scheduled_date:
            raise ValueError('蹂듦뎄???좎쭨瑜??뺤씤?댁＜?몄슂.')

        with db_transaction() as conn:
            cursor = conn.cursor()
            export_row = cursor.execute(
                'SELECT * FROM export_schedules WHERE id = ? AND workplace = ?',
                (export_schedule_id, workplace),
            ).fetchone()
            if not export_row:
                raise ValueError('蹂듦뎄???섏텧 ?쇱젙???놁뒿?덈떎.')
            export_row = dict(export_row)

            excluded_dates_before = _parse_export_excluded_dates(export_row.get('excluded_dates'))
            if scheduled_date not in excluded_dates_before:
                raise ValueError('?대? 蹂듦뎄???쇱젙?낅땲??')

            excluded_dates_after = [value for value in excluded_dates_before if value != scheduled_date]
            _save_export_excluded_dates(cursor, export_schedule_id, excluded_dates_after)
            export_row = cursor.execute('SELECT * FROM export_schedules WHERE id = ?', (export_schedule_id,)).fetchone()
            sync_result = _sync_export_schedule_rows(
                conn,
                cursor,
                dict(export_row),
                original_product_id=export_row['product_id'],
            )
            audit_log(
                conn,
                'update',
                'export_schedule',
                export_schedule_id,
                {
                    'action': 'restore_excluded_schedule_date',
                    'scheduled_date': scheduled_date,
                    'excluded_dates_before': excluded_dates_before,
                    'excluded_dates_after': excluded_dates_after,
                    'sync_result': sync_result,
                },
            )
        return _redirect_schedule_view('export')
    except ValueError as exc:
        return _schedule_error_response(str(exc))


@bp.route('/schedules/<date>')
@login_required
def schedule_detail(date):
    """Auto-generated docstring."""
    workplace = get_workplace()
    with db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT ps.*, p.name as product_name
            FROM production_schedules ps
            LEFT JOIN products p ON ps.product_id = p.id
            WHERE ps.scheduled_date = ? AND ps.workplace = ?
            ORDER BY ps.created_at DESC
        ''',
            (date, workplace),
        )
        schedules = cursor.fetchall()
        products = _load_schedule_selectable_products(cursor, workplace)

    return render_template('schedule_detail.html', user=session['user'], date=date, schedules=schedules, products=products)


@bp.route('/schedules/<date>/add', methods=['POST'])
@role_required('production')
def add_schedule_to_date(date):
    """Auto-generated docstring."""
    workplace = get_workplace()
    if not _has_schedule_admin_permission(workplace=workplace):
        safe_message = json.dumps(SCHEDULE_ADMIN_PERMISSION_MESSAGE, ensure_ascii=False)
        return f"<script>alert({safe_message});history.back();</script>", 403
    product_id = (request.form.get('product_id') or '').strip()
    planned_boxes = request.form.get('planned_boxes')
    production_lines = request.form.getlist('production_lines')
    line_usage_disabled = _parse_line_usage_form(request.form)
    production_lines_str = '' if line_usage_disabled else (','.join(production_lines) if production_lines else '')

    if not product_id:
        return "<script>alert('?곹뭹???좏깮??二쇱꽭??');history.back();</script>", 400
    with db_transaction() as conn:
        cursor = conn.cursor()
        if not _is_schedule_product_selectable(cursor, workplace, product_id):
            return "<script>alert('?좏깮???곹뭹??李얠쓣 ???놁뒿?덈떎. ?ㅼ떆 ?좏깮??二쇱꽭??');history.back();</script>", 400
        if not line_usage_disabled and not production_lines:
            return "<script>alert('생산 라인을 1개 이상 선택해 주세요.');history.back();</script>", 400

        cursor.execute(
            '''
            INSERT INTO production_schedules (product_id, scheduled_date, planned_boxes, status, line, line_usage_disabled, workplace)
            VALUES (?, ?, ?, '?덉젙', ?, ?, ?)
        ''',
            (product_id, date, planned_boxes, production_lines_str, 1 if line_usage_disabled else 0, workplace),
        )
        schedule_id = cursor.lastrowid
        cursor.execute(
            '''
            INSERT INTO productions (product_id, production_date, planned_boxes, status, schedule_id, workplace, line_usage_disabled)
            VALUES (?, ?, ?, '?덉젙', ?, ?, ?)
        ''',
            (product_id, date, planned_boxes, schedule_id, workplace, 1 if line_usage_disabled else 0),
        )
        production_id = cursor.lastrowid
        cursor.execute('UPDATE production_schedules SET production_id = ? WHERE id = ?', (production_id, schedule_id))
        linked_set_schedule_id = _link_manual_semi_schedule_to_set_schedule(
            cursor, schedule_id, production_id, product_id, date, workplace
        )
        audit_log(
            conn,
            'create',
            'production_schedule',
            schedule_id,
            {
                'product_id': product_id,
                'scheduled_date': date,
                'planned_boxes': planned_boxes,
                'line': production_lines_str,
                'line_usage_disabled': line_usage_disabled,
                'workplace': workplace,
                'production_id': production_id,
            },
        )
        if linked_set_schedule_id:
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (linked_set_schedule_id,)).fetchone()
            if set_row:
                _sync_set_schedule_rows(
                    conn, cursor, dict(set_row), allow_unallocated_remaining=True
                )

    return redirect(url_for('production.schedule_detail', date=date))


def _redirect_schedule_view(view='export'):
    return redirect(url_for('production.schedules', view=view))


def _schedule_error_response(message, view='export'):
    safe_message = json.dumps(str(message), ensure_ascii=False)
    redirect_url = json.dumps(url_for('production.schedules', view=view), ensure_ascii=False)
    return f"<script>alert({safe_message}); location.href={redirect_url};</script>", 400


SCHEDULE_SHARED_TABLE_WORKPLACE_GROUPS = (
    {'1동 조미', '1동 조미 작업장', '2동 신관 2층'},
)


def _normalize_schedule_product_workplace(raw_workplace):
    value = str(raw_workplace or '').strip()
    if value == '1동 조미 작업장':
        return '1동 조미'
    if value in {'2동 1층 작업장', '2동1층 작업장', '2동 1층', '2동1층'}:
        return '2동 신관 1층'
    if value in {'2동 2층 작업장', '2동2층 작업장', '2동 2층', '2동2층'}:
        return '2동 신관 2층'
    return value


def _get_schedule_shared_table_workplaces(workplace):
    normalized = _normalize_schedule_product_workplace(workplace)
    for group in SCHEDULE_SHARED_TABLE_WORKPLACE_GROUPS:
        normalized_group = {_normalize_schedule_product_workplace(item) for item in group}
        if normalized in normalized_group:
            return normalized_group
    return {normalized} if normalized else set()


def _load_schedule_selectable_products(cursor, workplace, include_box_quantity=False, include_set_finished=False):
    normalized_workplace = _normalize_schedule_product_workplace(workplace)
    shared_workplaces = _get_schedule_shared_table_workplaces(normalized_workplace)
    select_cols = "id, name, workplace, COALESCE(category, '') as category, COALESCE(code, '') as code, COALESCE(set_item_type, '') as set_item_type, COALESCE(pallet_boxes_per_unit, 0) AS pallet_boxes_per_unit"
    if include_box_quantity:
        select_cols += ', box_quantity'
    rows = cursor.execute(
        f'''
        SELECT {select_cols}
        FROM products
        ORDER BY name ASC, id ASC
        '''
    ).fetchall()
    selectable = []
    seen_ids = set()
    for raw_row in rows:
        row = dict(raw_row)
        product_id = int(row.get('id') or 0)
        if product_id <= 0 or product_id in seen_ids:
            continue
        if not include_set_finished and str(row.get('set_item_type') or '').strip() == 'finished':
            continue
        row_workplace = _normalize_schedule_product_workplace(row.get('workplace'))
        category = str(row.get('category') or '').strip()
        is_same_workplace = row_workplace == normalized_workplace
        is_shared_table_product = (
            normalized_workplace in shared_workplaces
            and row_workplace in shared_workplaces
            and category == '식탁'
        )
        if not is_same_workplace and not is_shared_table_product:
            continue
        selectable.append(row)
        seen_ids.add(product_id)
    selectable.sort(
        key=lambda item: (
            0 if _normalize_schedule_product_workplace(item.get('workplace')) == normalized_workplace else 1,
            str(item.get('name') or ''),
            int(item.get('id') or 0),
        )
    )
    return selectable


def _is_schedule_product_selectable(cursor, workplace, product_id):
    target_id = int(product_id or 0)
    if target_id <= 0:
        return None
    for row in _load_schedule_selectable_products(cursor, workplace, include_box_quantity=True):
        if int(row.get('id') or 0) == target_id:
            return row
    return None


def _find_set_finished_product(cursor, workplace, product_id):
    target_id = int(product_id or 0)
    if target_id <= 0:
        return None
    for row in _load_schedule_set_finished_products(cursor, workplace):
        if int(row.get('id') or 0) == target_id:
            return row
    return None


def _load_register_mode_products(cursor, current_workplace=''):
    normalized_current = _normalize_schedule_product_workplace(current_workplace)
    rows = cursor.execute(
        '''
        SELECT DISTINCT
            p.id,
            p.name,
            COALESCE(p.code, '') as code,
            COALESCE(p.box_quantity, 0) as box_quantity,
            COALESCE(p.expiry_months, 12) as expiry_months,
            COALESCE(p.workplace, '') as workplace,
            COALESCE(p.category, '') as category
        FROM products p
        ORDER BY
            CASE WHEN COALESCE(p.workplace, '') = ? THEN 0 ELSE 1 END,
            p.name ASC,
            p.id ASC
        ''',
        (normalized_current,),
    ).fetchall()
    return [dict(row) for row in rows]


def _parse_export_container_inputs(form):
    boxes_per_container = _parse_positive_int(form.get('boxes_per_container'), '1C 諛뺤뒪 ?섎웾')
    container_box_quantities = _parse_export_container_box_quantities(form.get('container_box_quantities'))
    if container_box_quantities:
        boxes_per_container = int(container_box_quantities[0])
        container_count = len(container_box_quantities)
        export_quantity = sum(container_box_quantities)
    else:
        container_count = _parse_positive_int(form.get('container_count'), '생산 필요 컨테이너 수량')
        export_quantity = boxes_per_container * container_count
    use_po_numbers = str(form.get('use_po_numbers') or '').strip() in {'1', 'true', 'on', 'yes'}
    po_numbers = _normalize_po_values(form.getlist('container_po_numbers'))
    if use_po_numbers:
        if len(po_numbers) < container_count:
            po_numbers.extend([''] * (container_count - len(po_numbers)))
        po_numbers = po_numbers[:container_count]
        for index, po_number in enumerate(po_numbers, start=1):
            if not po_number:
                raise ValueError(f'{index}C??PO 踰덊샇瑜??낅젰?댁＜?몄슂.')
    else:
        po_numbers = []
    return boxes_per_container, container_count, export_quantity, po_numbers, container_box_quantities


def _parse_export_pallet_boxes_per_unit(form, unit_mode):
    raw_value = str(form.get('pallet_boxes_per_unit') or '').strip()
    if not raw_value:
        if _normalize_export_unit_mode(unit_mode) == 'pallet':
            raise ValueError('P(파렛트)당 박스 수량을 입력해주세요.')
        return 0
    return _parse_positive_int(raw_value, 'P(파렛트)당 박스 수량')


def _ensure_export_product_pallet_standard(cursor, product_row, form):
    """Require and persist a product's pallet standard before export scheduling."""
    current_value = int(product_row.get('pallet_boxes_per_unit') or 0)
    if current_value > 0:
        return current_value

    pallet_boxes_per_unit = _parse_positive_int(
        form.get('pallet_boxes_per_unit'),
        'P(파렛트)당 박스 수량',
    )
    cursor.execute(
        'UPDATE products SET pallet_boxes_per_unit = ? WHERE id = ?',
        (pallet_boxes_per_unit, int(product_row['id'])),
    )
    return pallet_boxes_per_unit


@bp.route('/schedules/export/add', methods=['POST'])
@role_required('production')
def add_export_schedule():
    try:
        workplace = get_workplace()
        product_id = _parse_positive_int(request.form.get('product_id'), '?섏텧 ?쒗뭹')
        unit_mode = _normalize_export_unit_mode(request.form.get('unit_mode'))
        boxes_per_container, container_count, export_quantity, po_numbers, container_box_quantities = _parse_export_container_inputs(request.form)
        start_date = (request.form.get('production_start_date') or '').strip()
        production_end_date = (request.form.get('production_end_date') or '').strip()
        cutoff_date = (request.form.get('cutoff_date') or '').strip()
        note = (request.form.get('note') or '').strip()
        line_values = _normalize_line_values(request.form.getlist('production_lines'))
        if not line_values:
            raise ValueError('?앹궛 ?쇱씤??1媛??댁긽 ?좏깮?댁＜?몄슂.')

        with db_transaction() as conn:
            cursor = conn.cursor()
            product_row = _is_schedule_product_selectable(cursor, workplace, product_id)
            if not product_row:
                raise ValueError('?좏깮???섏텧 ?쒗뭹??李얠쓣 ???놁뒿?덈떎.')
            pallet_boxes_per_unit = _ensure_export_product_pallet_standard(cursor, product_row, request.form)

            cursor.execute(
                '''
                INSERT INTO export_schedules (
                    workplace, product_id, export_quantity, boxes_per_container, container_count, container_box_quantities, unit_mode,
                    production_start_date, production_end_date, cutoff_date, line, note, created_by, updated_by
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''',
                (
                    workplace,
                    product_id,
                    export_quantity,
                    boxes_per_container,
                    container_count,
                    _serialize_export_container_box_quantities(container_box_quantities),
                    unit_mode,
                    start_date,
                    production_end_date,
                    cutoff_date,
                    ','.join(line_values),
                    note,
                    session.get('user', {}).get('username'),
                    session.get('user', {}).get('username'),
                ),
            )
            export_schedule_id = cursor.lastrowid
            _replace_export_container_po_rows(cursor, export_schedule_id, po_numbers)
            export_row = cursor.execute('SELECT * FROM export_schedules WHERE id = ?', (export_schedule_id,)).fetchone()
            sync_result = _sync_export_schedule_rows(conn, cursor, dict(export_row))
            audit_log(
                conn,
                'create',
                'export_schedule',
                export_schedule_id,
                {
                    'product_id': product_id,
                    'product_name': product_row['name'],
                    'pallet_boxes_per_unit': pallet_boxes_per_unit,
                    'export_quantity': export_quantity,
                    'boxes_per_container': boxes_per_container,
                    'container_count': container_count,
                    'container_box_quantities': container_box_quantities,
                    'unit_mode': unit_mode,
                    'po_numbers': po_numbers,
                    'production_start_date': start_date,
                    'production_end_date': production_end_date,
                    'cutoff_date': cutoff_date,
                    'line': ','.join(line_values),
                    'note': note,
                    'sync_result': sync_result,
                },
            )
        return _redirect_schedule_view('export')
    except ValueError as exc:
        return _schedule_error_response(str(exc))


@bp.route('/schedules/export/update/<int:export_schedule_id>', methods=['POST'])
@role_required('production')
def update_export_schedule(export_schedule_id):
    try:
        workplace = get_workplace()
        product_id = _parse_positive_int(request.form.get('product_id'), '?섏텧 ?쒗뭹')
        unit_mode = _normalize_export_unit_mode(request.form.get('unit_mode'))
        boxes_per_container, container_count, export_quantity, po_numbers, container_box_quantities = _parse_export_container_inputs(request.form)
        start_date = (request.form.get('production_start_date') or '').strip()
        production_end_date = (request.form.get('production_end_date') or '').strip()
        cutoff_date = (request.form.get('cutoff_date') or '').strip()
        note = (request.form.get('note') or '').strip()
        line_values = _normalize_line_values(request.form.getlist('production_lines'))
        if not line_values:
            raise ValueError('?앹궛 ?쇱씤??1媛??댁긽 ?좏깮?댁＜?몄슂.')

        with db_transaction() as conn:
            cursor = conn.cursor()
            before_row = cursor.execute(
                'SELECT * FROM export_schedules WHERE id = ? AND workplace = ?',
                (export_schedule_id, workplace),
            ).fetchone()
            if not before_row:
                raise ValueError('?섏젙???섏텧 ?쇱젙???놁뒿?덈떎.')
            product_row = _is_schedule_product_selectable(cursor, workplace, product_id)
            if not product_row:
                raise ValueError('?좏깮???섏텧 ?쒗뭹??李얠쓣 ???놁뒿?덈떎.')
            pallet_boxes_per_unit = _ensure_export_product_pallet_standard(cursor, product_row, request.form)

            cursor.execute(
                '''
                UPDATE export_schedules
                SET product_id = ?, export_quantity = ?, boxes_per_container = ?, container_count = ?, container_box_quantities = ?, unit_mode = ?,
                    production_start_date = ?, production_end_date = ?, cutoff_date = ?, line = ?, note = ?, updated_by = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND workplace = ?
                ''',
                (
                    product_id,
                    export_quantity,
                    boxes_per_container,
                    container_count,
                    _serialize_export_container_box_quantities(container_box_quantities),
                    unit_mode,
                    start_date,
                    production_end_date,
                    cutoff_date,
                    ','.join(line_values),
                    note,
                    session.get('user', {}).get('username'),
                    export_schedule_id,
                    workplace,
                ),
            )
            _replace_export_container_po_rows(cursor, export_schedule_id, po_numbers)
            export_row = cursor.execute('SELECT * FROM export_schedules WHERE id = ?', (export_schedule_id,)).fetchone()
            sync_result = _sync_export_schedule_rows(conn, cursor, dict(export_row), original_product_id=before_row['product_id'])
            audit_log(
                conn,
                'update',
                'export_schedule',
                export_schedule_id,
                {
                    'before': dict(before_row),
                    'after': dict(export_row),
                    'product_name': product_row['name'],
                    'pallet_boxes_per_unit': pallet_boxes_per_unit,
                    'po_numbers': po_numbers,
                    'sync_result': sync_result,
                },
            )
        return _redirect_schedule_view('export')
    except ValueError as exc:
        return _schedule_error_response(str(exc))


@bp.route('/schedules/export/delete/<int:export_schedule_id>', methods=['POST'])
@role_required('production')
def delete_export_schedule(export_schedule_id):
    try:
        workplace = get_workplace()
        with db_transaction() as conn:
            cursor = conn.cursor()
            export_row = cursor.execute(
                'SELECT * FROM export_schedules WHERE id = ? AND workplace = ?',
                (export_schedule_id, workplace),
            ).fetchone()
            if not export_row:
                raise ValueError('??젣???섏텧 ?쇱젙???놁뒿?덈떎.')
            linked_rows = _load_export_linked_rows(cursor, export_schedule_id)
            started_rows = [row for row in linked_rows if _is_started_export_row(row)]
            if started_rows:
                raise ValueError('생산을 시작한 수출 일정은 삭제할 수 없습니다.')
            _delete_export_generated_rows(cursor, export_schedule_id, [int(row['schedule_id']) for row in linked_rows])
            cursor.execute('DELETE FROM export_schedules WHERE id = ? AND workplace = ?', (export_schedule_id, workplace))
            audit_log(
                conn,
                'delete',
                'export_schedule',
                export_schedule_id,
                {'before': dict(export_row)},
            )
        return _redirect_schedule_view('export')
    except ValueError as exc:
        return _schedule_error_response(str(exc))


@bp.route('/schedules/set/add', methods=['POST'])
@role_required('production')
def add_set_schedule():
    try:
        workplace = get_workplace()
        finished_product_id = _parse_positive_int(request.form.get('finished_product_id'), '세트 완제품')
        start_date = (request.form.get('production_start_date') or '').strip()
        production_end_date = (request.form.get('production_end_date') or '').strip()
        note = (request.form.get('note') or '').strip()
        submitted_items = _parse_set_schedule_items(request.form)

        with db_transaction() as conn:
            cursor = conn.cursor()
            product_row = _find_set_finished_product(cursor, workplace, finished_product_id)
            if not product_row:
                raise ValueError('선택한 세트 완제품을 찾을 수 없습니다.')
            finished_product_targets = _parse_set_finished_product_quantities(
                request.form, cursor, workplace, finished_product_id
            )
            items = _build_set_schedule_items_for_finished_products(cursor, finished_product_targets, submitted_items)
            finished_product_id = int(finished_product_targets[0]['product_id'])
            cursor.execute(
                '''
                INSERT INTO set_schedules (
                    workplace, finished_product_id, finished_product_quantities, production_start_date, production_end_date,
                    note, created_by, updated_by
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ''',
                (
                    workplace,
                    finished_product_id,
                    json.dumps(finished_product_targets, ensure_ascii=False),
                    start_date,
                    production_end_date,
                    note,
                    session.get('user', {}).get('username'),
                    session.get('user', {}).get('username'),
                ),
            )
            set_schedule_id = cursor.lastrowid
            _replace_set_schedule_items(cursor, set_schedule_id, items)
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            sync_result = _sync_set_schedule_rows(conn, cursor, dict(set_row))
            audit_log(
                conn,
                'create',
                'set_schedule',
                set_schedule_id,
                {
                    'finished_product_id': finished_product_id,
                    'finished_product_name': product_row.get('name') or '',
                    'finished_product_targets': finished_product_targets,
                    'production_start_date': start_date,
                    'production_end_date': production_end_date,
                    'note': note,
                    'items': items,
                    'sync_result': sync_result,
                },
            )
        return _redirect_schedule_view('set')
    except ValueError as exc:
        return _schedule_error_response(str(exc), view='set')


@bp.route('/schedules/set/update/<int:set_schedule_id>', methods=['POST'])
@role_required('production')
def update_set_schedule(set_schedule_id):
    try:
        workplace = get_workplace()
        finished_product_id = _parse_positive_int(request.form.get('finished_product_id'), '세트 완제품')
        start_date = (request.form.get('production_start_date') or '').strip()
        production_end_date = (request.form.get('production_end_date') or '').strip()
        note = (request.form.get('note') or '').strip()
        submitted_items = _parse_set_schedule_items(request.form)

        with db_transaction() as conn:
            cursor = conn.cursor()
            before_row = cursor.execute(
                'SELECT * FROM set_schedules WHERE id = ? AND workplace = ?',
                (set_schedule_id, workplace),
            ).fetchone()
            if not before_row:
                raise ValueError('수정할 세트 일정이 없습니다.')
            _require_set_schedule_owner(cursor, before_row)
            product_row = _find_set_finished_product(cursor, workplace, finished_product_id)
            if not product_row:
                raise ValueError('선택한 세트 완제품을 찾을 수 없습니다.')
            finished_product_targets = _parse_set_finished_product_quantities(
                request.form, cursor, workplace, finished_product_id
            )
            items = _build_set_schedule_items_for_finished_products(cursor, finished_product_targets, submitted_items)
            finished_product_id = int(finished_product_targets[0]['product_id'])
            has_set_history = bool(_load_set_assembly_productions(cursor, set_schedule_id)) or any(
                _is_started_set_row(row) for row in _load_set_linked_rows(cursor, set_schedule_id)
            )
            if has_set_history and int(before_row['finished_product_id'] or 0) != finished_product_id:
                raise ValueError('생산 또는 조립이 진행된 세트 일정은 완제품을 변경할 수 없습니다.')
            cursor.execute(
                '''
                UPDATE set_schedules
                SET finished_product_id = ?,
                    finished_product_quantities = ?,
                    production_start_date = ?,
                    production_end_date = ?,
                    note = ?,
                    updated_by = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND workplace = ?
                ''',
                (
                    finished_product_id,
                    json.dumps(finished_product_targets, ensure_ascii=False),
                    start_date,
                    production_end_date,
                    note,
                    session.get('user', {}).get('username'),
                    set_schedule_id,
                    workplace,
                ),
            )
            saved_items = _replace_set_schedule_items(cursor, set_schedule_id, items)
            _rebind_started_set_schedule_items(cursor, set_schedule_id, saved_items)
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            sync_result = _sync_set_schedule_rows(
                conn,
                cursor,
                dict(set_row),
                original_finished_product_id=before_row['finished_product_id'],
            )
            audit_log(
                conn,
                'update',
                'set_schedule',
                set_schedule_id,
                {
                    'before': dict(before_row),
                    'after': dict(set_row),
                    'items': items,
                    'sync_result': sync_result,
                },
            )
        return _redirect_schedule_view('set')
    except ValueError as exc:
        return _schedule_error_response(str(exc), view='set')


@bp.route('/schedules/set/<int:set_schedule_id>/completed-records')
@role_required('production')
def get_set_completed_records(set_schedule_id):
    try:
        workplace = (request.args.get('workplace') or '').strip()
        with db_connection() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if not set_row:
                raise ValueError('세트 일정을 찾을 수 없습니다.')
            _require_set_schedule_owner(cursor, set_row)
            item_rows = _load_set_schedule_eligible_components(cursor, dict(set_row))
            allowed_workplaces = list(WORKPLACES)
            if workplace and workplace not in allowed_workplaces:
                raise ValueError('생산 작업장을 선택해주세요.')
            items_by_product = {
                int(item['component_product_id']): item
                for item in item_rows.values()
            }
            if not items_by_product:
                return jsonify({'ok': True, 'workplaces': allowed_workplaces, 'records': []})
            placeholders = ','.join('?' for _ in items_by_product)
            rows = cursor.execute(
                f'''
                SELECT pr.id, pr.product_id, pr.production_date, pr.actual_boxes, pr.planned_boxes,
                       pr.status, pr.workplace, pr.entry_mode, pr.schedule_id,
                       COALESCE(ps.set_schedule_id, 0) AS schedule_set_schedule_id,
                       COALESCE(p.name, '') AS product_name, COALESCE(p.code, '') AS product_code
                FROM productions pr
                LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
                LEFT JOIN products p ON p.id = pr.product_id
                WHERE pr.product_id IN ({placeholders})
                  AND pr.production_date BETWEEN ? AND ?
                  AND COALESCE(pr.set_schedule_id, 0) = 0
                  AND COALESCE(ps.set_schedule_id, 0) = 0
                  {'AND pr.workplace = ?' if workplace else ''}
                ORDER BY pr.production_date DESC, pr.id DESC
                ''',
                [*items_by_product.keys(), set_row['production_start_date'], set_row['production_end_date'], *([workplace] if workplace else [])],
            ).fetchall()
            records = []
            for raw_row in rows:
                row = dict(raw_row)
                item = items_by_product.get(int(row.get('product_id') or 0))
                if not item:
                    continue
                if _normalize_production_status(row.get('status')) != _normalize_production_status('완료'):
                    continue
                records.append({
                    'production_id': int(row['id']),
                    'product_id': int(row['product_id']),
                    'product_name': row.get('product_name') or '',
                    'product_code': row.get('product_code') or '',
                    'production_date': row.get('production_date') or '',
                    'actual_boxes': float(row.get('actual_boxes') or 0),
                    'workplace': row.get('workplace') or '',
                    'entry_mode': _normalize_production_entry_mode(row.get('entry_mode')),
                })
            return jsonify({'ok': True, 'workplaces': allowed_workplaces, 'records': records})
    except ValueError as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/set/<int:set_schedule_id>/completed-records/add', methods=['POST'])
@role_required('production')
def add_set_completed_records(set_schedule_id):
    try:
        payload = request.get_json(silent=True) or {}
        raw_ids = payload.get('production_ids') if isinstance(payload, dict) else None
        if not isinstance(raw_ids, list):
            raw_ids = request.form.getlist('production_ids[]')
        production_ids = sorted({int(value) for value in raw_ids or [] if str(value or '').strip().isdigit()})
        if not production_ids:
            raise ValueError('연결할 완료 생산건을 선택해주세요.')
        with db_transaction() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if not set_row:
                raise ValueError('세트 일정을 찾을 수 없습니다.')
            _require_set_schedule_owner(cursor, set_row)
            set_row = dict(set_row)
            placeholders = ','.join('?' for _ in production_ids)
            selected_rows = cursor.execute(
                f'''
                SELECT id, product_id, workplace, production_date, status
                FROM productions
                WHERE id IN ({placeholders})
                  AND COALESCE(set_schedule_id, 0) = 0
                ''',
                production_ids,
            ).fetchall()
            eligible_components = _load_set_schedule_eligible_components(cursor, set_row)
            item_by_product = dict(eligible_components)
            workplace_by_product = {}
            for raw_row in selected_rows:
                row = dict(raw_row)
                product_id = int(row.get('product_id') or 0)
                if (
                    product_id not in item_by_product
                    or not (set_row['production_start_date'] <= str(row.get('production_date') or '') <= set_row['production_end_date'])
                    or _normalize_production_status(row.get('status')) != _normalize_production_status('완료')
                ):
                    raise ValueError('선택한 생산건 중 세트 기간 또는 반제품 조건에 맞지 않는 건이 있습니다.')
                record_workplace = str(row.get('workplace') or '').strip()
                if product_id in workplace_by_product and workplace_by_product[product_id] != record_workplace:
                    raise ValueError('같은 반제품은 한 번에 하나의 작업장 생산건만 연결할 수 있습니다.')
                workplace_by_product[product_id] = record_workplace
            if len(selected_rows) != len(production_ids):
                raise ValueError('선택한 생산건을 찾을 수 없습니다.')
            for product_id, record_workplace in workplace_by_product.items():
                item = item_by_product[product_id]
                if int(item.get('saved_item_id') or item.get('id') or 0) <= 0:
                    cursor.execute(
                        '''
                        INSERT INTO set_schedule_items
                        (set_schedule_id, component_product_id, required_quantity, priority, line, workplace)
                        VALUES (?, ?, ?, ?, ?, ?)
                        ''',
                        (
                            set_schedule_id, product_id, int(item.get('required_quantity') or 1),
                            int(item.get('priority') or 1), str(item.get('line') or ''), record_workplace,
                        ),
                    )
                else:
                    cursor.execute(
                        'UPDATE set_schedule_items SET workplace = ? WHERE set_schedule_id = ? AND component_product_id = ?',
                        (record_workplace, set_schedule_id, product_id),
                    )
            linked_count = _link_existing_completed_set_component_records(
                cursor, set_row, _load_set_schedule_items(cursor, set_schedule_id), production_ids
            )
            if linked_count != len(production_ids):
                raise ValueError('선택한 생산건 중 세트 기간·반제품·작업장 조건에 맞지 않는 건이 있습니다.')
            sync_result = _sync_set_schedule_rows(
                conn, cursor, set_row, allow_unallocated_remaining=True
            )
            audit_log(conn, 'link', 'set_schedule_completed_records', set_schedule_id, {
                'production_ids': production_ids, 'linked_count': linked_count, 'sync_result': sync_result,
            })
        return jsonify({'ok': True, 'linked_count': linked_count})
    except ValueError as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/set/<int:set_schedule_id>/stock-deduct', methods=['POST'])
@role_required('production')
def deduct_set_schedule_stock(set_schedule_id):
    try:
        payload = request.get_json(silent=True) or request.form
        product_id = _parse_positive_int(payload.get('product_id'), '차감할 품목')
        quantity = float(payload.get('quantity') or 0)
        reason = str(payload.get('reason') or '').strip()
        if quantity <= 0:
            raise ValueError('차감 수량은 0보다 커야 합니다.')
        if not reason:
            raise ValueError('재고 차감 사유를 입력해주세요.')
        with db_transaction() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if not set_row:
                raise ValueError('세트 일정을 찾을 수 없습니다.')
            _require_set_schedule_owner(cursor, set_row)
            set_row = dict(set_row)
            workplace = ''
            is_finished_product = product_id in {
                int(target['product_id']) for target in _get_set_finished_product_targets(set_row)
            }
            if is_finished_product:
                row = cursor.execute('SELECT COALESCE(workplace, \'\') AS workplace FROM products WHERE id = ?', (product_id,)).fetchone()
                workplace = str(row['workplace'] if row else '').strip() or str(set_row.get('workplace') or '').strip()
            else:
                item = next((item for item in _load_set_schedule_items(cursor, set_schedule_id) if int(item.get('component_product_id') or 0) == product_id), None)
                if not item:
                    raise ValueError('이 세트 일정에 포함된 완제품 또는 반제품만 차감할 수 있습니다.')
                workplace = str(item.get('workplace') or set_row.get('workplace') or '').strip()
            stock_delta = quantity if is_finished_product else -quantity
            action = 'SET_SCHEDULE_FINISHED_ADD' if is_finished_product else 'SET_SCHEDULE_DEDUCT'
            action_label = '완제품 재고 추가' if is_finished_product else '반제품 재고 차감'
            note = f'[세트일정 #{set_schedule_id}] {action_label}: {reason}'
            remaining_stock = _adjust_product_stock(
                cursor, product_id, workplace, stock_delta, action, note,
                created_by=session.get('user', {}).get('username'),
            )
            cursor.execute(
                '''
                INSERT INTO set_schedule_stock_deductions
                (set_schedule_id, product_id, workplace, quantity, reason, created_by)
                VALUES (?, ?, ?, ?, ?, ?)
                ''',
                (set_schedule_id, product_id, workplace, quantity, reason, session.get('user', {}).get('username')),
            )
            audit_log(conn, 'stock_deduct', 'set_schedule', set_schedule_id, {
                'product_id': product_id, 'workplace': workplace, 'quantity': quantity,
                'stock_delta': stock_delta, 'reason': reason,
            })
        return jsonify({'ok': True, 'remaining_stock': remaining_stock})
    except (ValueError, TypeError) as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/set/<int:set_schedule_id>/stock-deductions', methods=['GET'])
@role_required('production')
def get_set_schedule_stock_deductions(set_schedule_id):
    try:
        product_id = _parse_positive_int(request.args.get('product_id'), '품목')
        with db_connection() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if not set_row:
                raise ValueError('세트 일정을 찾을 수 없습니다.')
            _require_set_schedule_owner(cursor, set_row)
            rows = cursor.execute(
                '''
                SELECT d.id, d.quantity, d.reason, d.workplace, d.created_at
                FROM set_schedule_stock_deductions d
                WHERE d.set_schedule_id = ? AND d.product_id = ?
                ORDER BY d.id DESC
                ''',
                (set_schedule_id, product_id),
            ).fetchall()
        return jsonify({'ok': True, 'rows': [dict(row) for row in rows]})
    except (ValueError, TypeError) as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/set/<int:set_schedule_id>/stock-deduct/<int:deduction_id>', methods=['POST'])
@role_required('production')
def update_set_schedule_stock_deduction(set_schedule_id, deduction_id):
    try:
        payload = request.get_json(silent=True) or request.form
        quantity = float(payload.get('quantity') or 0)
        reason = str(payload.get('reason') or '').strip()
        if quantity <= 0:
            raise ValueError('차감 수량은 0보다 커야 합니다.')
        if not reason:
            raise ValueError('재고 차감 사유를 입력해주세요.')
        with db_transaction() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if not set_row:
                raise ValueError('세트 일정을 찾을 수 없습니다.')
            _require_set_schedule_owner(cursor, set_row)
            deduction = cursor.execute(
                '''
                SELECT id, product_id, workplace, quantity, reason
                FROM set_schedule_stock_deductions
                WHERE id = ? AND set_schedule_id = ?
                ''',
                (deduction_id, set_schedule_id),
            ).fetchone()
            if not deduction:
                raise ValueError('수정할 재고 차감 기록을 찾을 수 없습니다.')
            deduction = dict(deduction)
            previous_quantity = float(deduction.get('quantity') or 0)
            quantity_difference = quantity - previous_quantity
            workplace = str(deduction.get('workplace') or '').strip()
            is_finished_product = int(deduction['product_id']) in {
                int(target['product_id']) for target in _get_set_finished_product_targets(dict(set_row))
            }
            if abs(quantity_difference) > 1e-9:
                _adjust_product_stock(
                    cursor,
                    int(deduction['product_id']),
                    workplace,
                    quantity_difference if is_finished_product else -quantity_difference,
                    'SET_SCHEDULE_FINISHED_ADD_EDIT' if is_finished_product else 'SET_SCHEDULE_DEDUCT_EDIT',
                    f'[세트일정 #{set_schedule_id}] '
                    f"{'완제품 재고 추가' if is_finished_product else '반제품 재고 차감'} 수정: {reason}",
                    created_by=session.get('user', {}).get('username'),
                )
            cursor.execute(
                '''
                UPDATE set_schedule_stock_deductions
                SET quantity = ?, reason = ?
                WHERE id = ? AND set_schedule_id = ?
                ''',
                (quantity, reason, deduction_id, set_schedule_id),
            )
            audit_log(conn, 'stock_deduct_update', 'set_schedule', set_schedule_id, {
                'deduction_id': deduction_id,
                'product_id': int(deduction['product_id']),
                'workplace': workplace,
                'previous_quantity': previous_quantity,
                'quantity': quantity,
                'previous_reason': deduction.get('reason') or '',
                'reason': reason,
            })
        return jsonify({'ok': True})
    except (ValueError, TypeError) as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/set/<int:set_schedule_id>/stock-deduct/<int:deduction_id>/delete', methods=['POST'])
@role_required('production')
def delete_set_schedule_stock_deduction(set_schedule_id, deduction_id):
    """Delete a set stock adjustment and restore the stock it had changed."""
    try:
        with db_transaction() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute('SELECT * FROM set_schedules WHERE id = ?', (set_schedule_id,)).fetchone()
            if not set_row:
                raise ValueError('세트 일정을 찾을 수 없습니다.')
            _require_set_schedule_owner(cursor, set_row)
            deduction = cursor.execute(
                '''
                SELECT id, product_id, workplace, quantity, reason
                FROM set_schedule_stock_deductions
                WHERE id = ? AND set_schedule_id = ?
                ''',
                (deduction_id, set_schedule_id),
            ).fetchone()
            if not deduction:
                raise ValueError('삭제할 재고 반영 기록을 찾을 수 없습니다.')
            deduction = dict(deduction)
            quantity = float(deduction.get('quantity') or 0)
            is_finished_product = int(deduction['product_id']) in {
                int(target['product_id']) for target in _get_set_finished_product_targets(dict(set_row))
            }
            # 완제품은 등록 시 더했으므로 삭제 시 빼고, 반제품은 그 반대다.
            stock_delta = -quantity if is_finished_product else quantity
            _adjust_product_stock(
                cursor,
                int(deduction['product_id']),
                str(deduction.get('workplace') or '').strip(),
                stock_delta,
                'SET_SCHEDULE_FINISHED_ADD_DELETE' if is_finished_product else 'SET_SCHEDULE_DEDUCT_DELETE',
                f"[세트일정 #{set_schedule_id}] {'완제품 재고 추가' if is_finished_product else '반제품 재고 차감'} 삭제: {deduction.get('reason') or ''}",
                created_by=session.get('user', {}).get('username'),
            )
            cursor.execute(
                'DELETE FROM set_schedule_stock_deductions WHERE id = ? AND set_schedule_id = ?',
                (deduction_id, set_schedule_id),
            )
            audit_log(conn, 'stock_deduct_delete', 'set_schedule', set_schedule_id, {
                'deduction_id': deduction_id,
                'product_id': int(deduction['product_id']),
                'workplace': deduction.get('workplace') or '',
                'quantity': quantity,
                'stock_delta': stock_delta,
                'reason': deduction.get('reason') or '',
            })
        return jsonify({'ok': True})
    except (ValueError, TypeError) as exc:
        return jsonify({'ok': False, 'message': str(exc)}), 400


@bp.route('/schedules/set/delete/<int:set_schedule_id>', methods=['POST'])
@role_required('production')
def delete_set_schedule(set_schedule_id):
    try:
        workplace = get_workplace()
        with db_transaction() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute(
                'SELECT * FROM set_schedules WHERE id = ? AND workplace = ?',
                (set_schedule_id, workplace),
            ).fetchone()
            if not set_row:
                raise ValueError('삭제할 세트 일정이 없습니다.')
            _require_set_schedule_owner(
                cursor,
                set_row,
                password=(request.form.get('owner_password') or '').strip(),
                require_password=True,
            )
            linked_rows = _load_set_linked_rows(cursor, set_schedule_id, include_assembly=True)
            _delete_set_generated_rows(
                conn,
                cursor,
                [int(row['schedule_id']) for row in linked_rows if int(row.get('schedule_id') or 0) > 0],
            )
            cursor.execute('DELETE FROM set_schedule_items WHERE set_schedule_id = ?', (set_schedule_id,))
            cursor.execute('DELETE FROM set_schedules WHERE id = ? AND workplace = ?', (set_schedule_id, workplace))
            audit_log(
                conn,
                'delete',
                'set_schedule',
                set_schedule_id,
                {'before': dict(set_row)},
            )
        return _redirect_schedule_view('set')
    except ValueError as exc:
        return _schedule_error_response(str(exc), view='set')


@bp.route('/schedules/set/assemble/<int:set_schedule_id>', methods=['POST'])
@role_required('production')
def open_set_assembly(set_schedule_id):
    try:
        workplace = get_workplace()
        with db_transaction() as conn:
            cursor = conn.cursor()
            set_row = cursor.execute(
                '''
                SELECT ss.*, COALESCE(fp.name, '') AS finished_product_name
                FROM set_schedules ss
                LEFT JOIN products fp ON fp.id = ss.finished_product_id
                WHERE ss.id = ? AND ss.workplace = ?
                ''',
                (set_schedule_id, workplace),
            ).fetchone()
            if not set_row:
                raise ValueError('완제품 조립을 진행할 세트 일정을 찾을 수 없습니다.')
            set_row = dict(set_row)
            finished_product_id = _parse_positive_int(request.form.get('finished_product_id'), '조립할 세트 완제품')
            finished_product_targets = _get_set_finished_product_targets(set_row)
            target_product_ids = {int(target['product_id']) for target in finished_product_targets}
            if finished_product_id not in target_product_ids:
                raise ValueError('이 세트 일정에 등록되지 않은 완제품입니다.')
            assembly_rows = _load_set_assembly_productions(cursor, set_schedule_id, finished_product_id)
            in_progress_assembly = next(
                (row for row in reversed(assembly_rows) if _normalize_production_status(row.get('status')) != '완료'),
                None,
            )
            if in_progress_assembly:
                return redirect(url_for('production.production_detail', production_id=int(in_progress_assembly['id'])))

            item_rows = _load_set_schedule_items(cursor, set_schedule_id)
            if not item_rows:
                raise ValueError('세트 일정에 등록된 반제품이 없습니다.')

            selected_target = next(
                (target for target in finished_product_targets if int(target['product_id']) == finished_product_id),
                {},
            )
            target_planned_boxes = int(selected_target.get('planned_boxes') or 0)
            completed_target_boxes = sum(
                float(row.get('actual_boxes') or row.get('planned_boxes') or 0)
                for row in assembly_rows
                if _normalize_production_status(row.get('status')) == '완료'
            )
            # 조립 계획은 반제품 재고와 무관하게 세트 목표 수량만큼 먼저 등록한다.
            # 반제품 차감·부족 검증은 실제 생산 완료 처리에서 수행한다.
            planned_boxes = max(target_planned_boxes - completed_target_boxes, 0)
            if planned_boxes <= 0:
                raise ValueError('선택한 완제품의 남은 세트 조립 계획 수량이 없습니다.')

            schedule_date = _select_set_assembly_default_date(set_row)
            schedule_note = _build_set_assembly_note(
                set_schedule_id,
                set_row.get('finished_product_name') or '',
                set_row.get('note') or '',
            )
            _schedule_id, production_id = _create_schedule_with_production(
                conn,
                cursor,
                product_id=finished_product_id,
                scheduled_date=schedule_date,
                planned_boxes=planned_boxes,
                note=schedule_note,
                production_lines_str='',
                workplace=str(set_row.get('workplace') or workplace).strip(),
                schedule_source='set_assembly',
                set_schedule_id=set_schedule_id,
                set_schedule_item_id=None,
                line_usage_disabled=True,
            )
            audit_log(
                conn,
                'create',
                'set_assembly_production',
                production_id,
                {
                    'set_schedule_id': set_schedule_id,
                    'finished_product_id': finished_product_id,
                    'planned_boxes': planned_boxes,
                    'production_date': schedule_date,
                },
            )
        return redirect(url_for('production.production_detail', production_id=production_id, plan_edit=1))
    except ValueError as exc:
        return _schedule_error_response(str(exc), view='set')


@bp.route('/work-days')
@admin_required
def work_days():
    """Auto-generated docstring."""
    year = request.args.get('year', type=int)
    month = request.args.get('month', type=int)

    # 疫꿸퀡??첎? ??苡???
    today = today_local()
    if not year or not month:
        year = today.year
        month = today.month

    month_start = date(year, month, 1)
    if month == 12:
        month_end = date(year + 1, 1, 1) - timedelta(days=1)
    else:
        month_end = date(year, month + 1, 1) - timedelta(days=1)
    with db_connection() as conn:
        cursor = conn.cursor()
        _ensure_auto_work_days_for_month(conn, cursor, year, month)
        cursor.execute(
            '''
            SELECT date, type, overtime_hours, note
            FROM work_days
            WHERE date BETWEEN ? AND ?
        ''',
            (month_start.isoformat(), month_end.isoformat()),
        )
        work_days_data = {row['date']: row for row in cursor.fetchall()}

    # 筌?꼶?????밴쉐
    from calendar import monthrange

    first_weekday = month_start.weekday()
    if first_weekday == 6:  # ??깆뒄??
        first_weekday = 0
    else:
        first_weekday += 1

    days_in_month = monthrange(year, month)[1]

    calendar_days = []

    # ??곸읈 ???醫롮? 筌?쑴??묾?
    if first_weekday > 0:
        prev_month = month - 1 if month > 1 else 12
        prev_year = year if month > 1 else year - 1
        prev_days_in_month = monthrange(prev_year, prev_month)[1]
        for i in range(first_weekday):
            day_num = prev_days_in_month - first_weekday + i + 1
            calendar_days.append(
                {
                    'day': day_num,
                    'date': date(prev_year, prev_month, day_num).isoformat(),
                    'current_month': False,
                    'type': None,
                    'overtime_hours': 0,
                    'note': '',
                }
            )

    # ?袁⑹삺 ???醫롮?
    for day in range(1, days_in_month + 1):
        day_date = date(year, month, day).isoformat()
        work_day = work_days_data.get(day_date)
        calendar_days.append(
            {
                'day': day,
                'date': day_date,
                'current_month': True,
                'type': work_day['type'] if work_day else None,
                'overtime_hours': work_day['overtime_hours'] if work_day else 0,
                'note': work_day['note'] if work_day else '',
                'holiday_caption': _get_holiday_caption(datetime.strptime(day_date, '%Y-%m-%d').date(), work_day['type']) if work_day else '',
            }
        )

    # ??쇱벉 ???醫롮? 筌?쑴??묾?
    remaining = 42 - len(calendar_days)  # 6雅?= 42燁?
    next_month = month + 1 if month < 12 else 1
    next_year = year if month < 12 else year + 1
    for day in range(1, remaining + 1):
        calendar_days.append(
            {
                'day': day,
                'date': date(next_year, next_month, day).isoformat(),
                'current_month': False,
                'type': None,
                'overtime_hours': 0,
                'note': '',
            }
        )

    # ?????④쑴沅?
    excluded_work_types = {'holiday', 'overtime', 'extra'}
    stats = {
        'work': sum(
            1
            for d in calendar_days
            if d.get('current_month') and (d.get('type') or '').strip() not in excluded_work_types
        ),
        'holiday': sum(1 for d in work_days_data.values() if d['type'] == 'holiday'),
        'overtime': sum(1 for d in work_days_data.values() if d['type'] == 'overtime'),
        'extra': sum(1 for d in work_days_data.values() if d['type'] == 'extra'),
    }

    return render_template(
        'work_days.html',
        user=session['user'],
        year=year,
        month=month,
        calendar_days=calendar_days,
        stats=stats,
    )


@bp.route('/work-days/manage', methods=['POST'])
@admin_required
def manage_work_day():
    """Auto-generated docstring."""
    work_date = request.form.get('date')
    work_type = request.form.get('type')
    overtime_hours = request.form.get('overtime_hours') or 0
    note = request.form.get('note', '')

    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute('SELECT id FROM work_days WHERE date = ?', (work_date,))
        existing = cursor.fetchone()

        if existing:
            cursor.execute(
                '''
                UPDATE work_days
                SET type = ?, overtime_hours = ?, note = ?
                WHERE date = ?
            ''',
                (work_type, overtime_hours, note, work_date),
            )
            audit_log(
                conn,
                'update',
                'work_day',
                None,
                {'date': work_date, 'type': work_type, 'overtime_hours': overtime_hours, 'note': note},
            )
        else:
            cursor.execute(
                '''
                INSERT INTO work_days (date, type, overtime_hours, note)
                VALUES (?, ?, ?, ?)
            ''',
                (work_date, work_type, overtime_hours, note),
            )
            audit_log(
                conn,
                'create',
                'work_day',
                None,
                {'date': work_date, 'type': work_type, 'overtime_hours': overtime_hours, 'note': note},
            )
        sync_result = _resync_schedules_for_work_day_change(conn, cursor, work_date)
        audit_log(
            conn,
            'resync',
            'work_day_schedule_sync',
            None,
            {'date': work_date, 'type': work_type, 'sync_result': sync_result},
        )

    # ?????醫롮????怨쀬뜞嚥??귐됰뼄?????
    work_date_obj = datetime.strptime(work_date, '%Y-%m-%d').date()
    return redirect(url_for('production.work_days', year=work_date_obj.year, month=work_date_obj.month))


@bp.route('/work-days/manage-batch', methods=['POST'])
@admin_required
def manage_work_days_batch():
    """Apply one work-day setting to every selected date atomically."""
    work_dates = sorted(set(request.form.getlist('dates')))
    work_type = request.form.get('type')
    overtime_hours = request.form.get('overtime_hours') or 0
    note = request.form.get('note', '')

    if not work_dates:
        return jsonify({'ok': False, 'message': '선택된 날짜가 없습니다.'}), 400

    try:
        parsed_dates = [datetime.strptime(work_date, '%Y-%m-%d').date() for work_date in work_dates]
    except (TypeError, ValueError):
        return jsonify({'ok': False, 'message': '날짜 형식이 올바르지 않습니다.'}), 400

    with db_transaction() as conn:
        cursor = conn.cursor()
        for work_date in work_dates:
            cursor.execute('SELECT id FROM work_days WHERE date = ?', (work_date,))
            existing = cursor.fetchone()
            if existing:
                cursor.execute(
                    '''
                    UPDATE work_days
                    SET type = ?, overtime_hours = ?, note = ?
                    WHERE date = ?
                    ''',
                    (work_type, overtime_hours, note, work_date),
                )
                audit_action = 'update'
            else:
                cursor.execute(
                    '''
                    INSERT INTO work_days (date, type, overtime_hours, note)
                    VALUES (?, ?, ?, ?)
                    ''',
                    (work_date, work_type, overtime_hours, note),
                )
                audit_action = 'create'

            audit_log(
                conn,
                audit_action,
                'work_day',
                None,
                {'date': work_date, 'type': work_type, 'overtime_hours': overtime_hours, 'note': note},
            )
            sync_result = _resync_schedules_for_work_day_change(conn, cursor, work_date)
            audit_log(
                conn,
                'resync',
                'work_day_schedule_sync',
                None,
                {'date': work_date, 'type': work_type, 'sync_result': sync_result},
            )

    first_date = parsed_dates[0]
    return jsonify(
        {
            'ok': True,
            'count': len(work_dates),
            'redirect_url': url_for('production.work_days', year=first_date.year, month=first_date.month),
        }
    )


@bp.route('/work-days/delete', methods=['POST'])
@admin_required
def delete_work_day():
    """Auto-generated docstring."""
    work_date = request.form.get('date')
    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute('DELETE FROM work_days WHERE date = ?', (work_date,))
        audit_log(conn, 'delete', 'work_day', None, {'date': work_date})
        sync_result = _resync_schedules_for_work_day_change(conn, cursor, work_date)
        audit_log(
            conn,
            'resync',
            'work_day_schedule_sync',
            None,
            {'date': work_date, 'deleted': True, 'sync_result': sync_result},
        )

    # ?????醫롮????怨쀬뜞嚥??귐됰뼄?????
    work_date_obj = datetime.strptime(work_date, '%Y-%m-%d').date()
    return redirect(url_for('production.work_days', year=work_date_obj.year, month=work_date_obj.month))


@bp.route('/production')
@login_required
def production_list():
    """Auto-generated docstring."""
    from datetime import datetime as dt

    workplace = get_workplace()
    done_status = _normalize_production_status('\uC644\uB8CC')

    # ?묒눖?????뵬沃섎챸苑?
    month_param = request.args.get('month', '')
    tab_param = request.args.get('tab', 'active')  # active | done

    # ?袁⑹삺 ??獄?筌ㅼ뮄??6揶쏆뮇???④쑴沅?
    today = dt.today()
    if month_param:
        try:
            current_dt = dt.strptime(month_param + '-01', '%Y-%m-%d')
        except Exception:
            current_dt = dt(today.year, today.month, 1)
    else:
        current_dt = dt(today.year, today.month, 1)

    current_month = current_dt.strftime('%Y-%m')
    current_year = current_dt.strftime('%Y')
    current_month_num = current_dt.strftime('%m')

    # ??곸읈/??쇱벉 ??
    if current_dt.month == 1:
        prev_dt = current_dt.replace(year=current_dt.year - 1, month=12)
    else:
        prev_dt = current_dt.replace(month=current_dt.month - 1)

    if current_dt.month == 12:
        next_dt = current_dt.replace(year=current_dt.year + 1, month=1)
    else:
        next_dt = current_dt.replace(month=current_dt.month + 1)
    prev_month = prev_dt.strftime('%Y-%m')
    next_month = next_dt.strftime('%Y-%m')

    conn_context = db_connection()
    conn = conn_context.__enter__()
    cursor = conn.cursor()

    # ?붾퀎 ?곗씠??議고쉶 ???곹깭 ?뺢퇋?붾줈 ??遺꾨━
    cursor.execute(
        '''
        SELECT
            pr.*,
            p.name as product_name,
            COALESCE(NULLIF(pr.supply_line, ''), ps.line, '') as display_line,
            COALESCE((
                SELECT GROUP_CONCAT(DISTINCT COALESCE(NULLIF(TRIM(rm.name), ''), NULLIF(TRIM(pmu.raw_material_name), '')))
                FROM production_material_usage pmu
                LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
                WHERE pmu.production_id = pr.id
                  AND (pmu.raw_material_id IS NOT NULL OR COALESCE(TRIM(pmu.raw_material_name), '') != '')
            ), '') AS raw_material_names,
            (
                SELECT ROUND(
                    SUM(COALESCE(pmu.expected_quantity, 0)) * 100.0 /
                    NULLIF(SUM(COALESCE(pmu.actual_quantity, 0)), 0),
                    1
                )
                FROM production_material_usage pmu
                WHERE pmu.production_id = pr.id
                  AND (pmu.raw_material_id IS NOT NULL OR COALESCE(TRIM(pmu.raw_material_name), '') != '')
            ) AS raw_yield_rate
        FROM productions pr
        LEFT JOIN products p ON pr.product_id = p.id
        LEFT JOIN production_schedules ps ON pr.schedule_id = ps.id
        WHERE strftime('%Y-%m', pr.production_date) = ?
          AND pr.workplace = ?
        ORDER BY pr.production_date ASC
        ''',
        (current_month, workplace),
    )
    all_rows = [dict(r) for r in cursor.fetchall()]
    for row in all_rows:
        row['status'] = _normalize_production_status(row.get('status'))
        row['entry_mode'] = _normalize_production_entry_mode(row.get('entry_mode'))
        row['entry_mode_meta'] = _get_production_entry_mode_meta(row.get('entry_mode'))

    done_rows = [r for r in all_rows if r.get('status') == done_status]
    active_rows = [r for r in all_rows if r.get('status') != done_status]
    done_count = len(done_rows)
    active_count = len(active_rows)
    if tab_param == 'active' and not active_rows and done_rows:
        tab_param = 'done'
    productions = done_rows if tab_param == 'done' else active_rows

    cursor.execute(
        '''
        SELECT production_date, status
        FROM productions
        WHERE workplace = ?
          AND production_date IS NOT NULL
          AND production_date != ''
        ORDER BY production_date DESC
        ''',
        (workplace,),
    )
    all_nav_rows = [dict(r) for r in cursor.fetchall()]
    available_calendar_dates = []
    seen_calendar_dates = set()
    for row in all_nav_rows:
        normalized_status = _normalize_production_status(row.get('status'))
        include_row = normalized_status == done_status if tab_param == 'done' else normalized_status != done_status
        if not include_row:
            continue
        production_date = (row.get('production_date') or '').strip()
        if not production_date or production_date in seen_calendar_dates:
            continue
        seen_calendar_dates.add(production_date)
        available_calendar_dates.append(production_date)
    conn_context.__exit__(None, None, None)

    return render_template(
        'production.html',
        user=session['user'],
        productions=productions,
        current_month=current_month,
        current_year=current_year,
        current_month_num=current_month_num,
        prev_month=prev_month,
        next_month=next_month,
        current_tab=tab_param,
        active_count=active_count,
        done_count=done_count,
        available_calendar_dates_json=json.dumps(available_calendar_dates, ensure_ascii=False),
        search_start=(now_local().date() - timedelta(days=90)).strftime('%Y-%m-%d'),
        search_end=now_local().date().strftime('%Y-%m-%d'),
    )


@bp.route('/production/add', methods=['GET', 'POST'])
@login_required
def add_production():
    """Auto-generated docstring."""
    workplace = get_workplace()

    if request.method == 'GET':
        conn_context = db_connection()
        conn = conn_context.__enter__()
        cursor = conn.cursor()

        # ?怨밸? 筌뤴뫖以?(?袁⑹삺 ?臾믩씜?貫彛?
        products = _load_schedule_selectable_products(cursor, workplace, include_box_quantity=True)
        selectable_product_ids = [int(row['id']) for row in products if int(row.get('id') or 0) > 0]
        product_placeholders = ','.join(['?'] * len(selectable_product_ids))

        # ?怨밸?癰?BOM ?癒?겧 ?類ｋ궖 (?癒?겧 ?????癒곗깈/??껎????釉? - ?臾믩씜???袁り숲
        if selectable_product_ids:
            cursor.execute(
                f'''
                SELECT b.product_id, b.quantity_per_box,
                       rm.id as rm_id, rm.name as rm_name,
                       rm.car_number, rm.receiving_date, rm.current_stock
                FROM bom b
                JOIN raw_materials rm ON b.raw_material_id = rm.id
                JOIN products p ON b.product_id = p.id
                WHERE p.id IN ({product_placeholders})
            ''',
                selectable_product_ids,
            )
            bom_raw = cursor.fetchall()
        else:
            bom_raw = []

        # ?怨밸?癰?BOM ??癒?삺 ?類ｋ궖 - ?臾믩씜???袁り숲
        if selectable_product_ids:
            cursor.execute(
                f'''
                SELECT b.product_id, b.quantity_per_box,
                       m.id as m_id, m.name as m_name, m.unit,
                       COALESCE(m.category, '') as material_category,
                       COALESCE(p.selected_silica_material_id, 0) as selected_silica_material_id,
                       COALESCE(p.selected_pouch_material_id, 0) as selected_pouch_material_id
                FROM bom b
                JOIN materials m ON b.material_id = m.id
                JOIN products p ON b.product_id = p.id
                WHERE p.id IN ({product_placeholders})
            ''',
                selectable_product_ids,
            )
            bom_mat = _filter_selected_variant_bom_rows(
                [
                    {
                        'product_id': row['product_id'],
                        'material_id': row['m_id'],
                        'quantity_per_box': row['quantity_per_box'],
                        'm_id': row['m_id'],
                        'm_name': row['m_name'],
                        'unit': row['unit'],
                        'material_category': row['material_category'],
                        'selected_silica_material_id': row['selected_silica_material_id'],
                        'selected_pouch_material_id': row['selected_pouch_material_id'],
                    }
                    for row in cursor.fetchall()
                ]
            )
        else:
            bom_mat = []

        conn_context.__exit__(None, None, None)

        # JSON??곗쨮 癰??
        products_list = [
            {
                'id': p['id'],
                'name': p['name'],
                'box_quantity': p['box_quantity'],
                'workplace': p.get('workplace', '') if isinstance(p, dict) else p['workplace'],
                'category': p.get('category', '') if isinstance(p, dict) else p['category'],
                'code': p.get('code', '') if isinstance(p, dict) else (p['code'] if 'code' in p.keys() else ''),
                'is_shared_workplace': _normalize_schedule_product_workplace(
                    p.get('workplace', '') if isinstance(p, dict) else p['workplace']
                ) != _normalize_schedule_product_workplace(workplace),
            }
            for p in products
        ]
        products_json = json.dumps(products_list, ensure_ascii=False)

        bom_raw_data = {}
        for row in bom_raw:
            pid = row['product_id']
            if pid not in bom_raw_data:
                bom_raw_data[pid] = []
            bom_raw_data[pid].append(
                {
                    'rm_id': row['rm_id'],
                    'rm_name': row['rm_name'],
                    'car_number': row['car_number'] or '-',
                    'receiving_date': row['receiving_date'] or '-',
                    'current_stock': row['current_stock'],
                    'quantity_per_box': row['quantity_per_box'],
                }
            )

        bom_mat_data = {}
        for row in bom_mat:
            pid = row['product_id']
            if pid not in bom_mat_data:
                bom_mat_data[pid] = []
            bom_mat_data[pid].append(
                {
                    'm_id': row['m_id'],
                    'm_name': row['m_name'],
                    'unit': row['unit'],
                    'quantity_per_box': row['quantity_per_box'],
                }
            )

        return render_template(
            'production_add.html',
            user=session['user'],
            products=products,
            products_json=products_json,
            today=today_local(),
            bom_raw_data=bom_raw_data,
            bom_mat_data=bom_mat_data,
        )

    # POST ?遺욧퍕 筌ｌ꼶??
    product_id = request.form.get('product_id')
    production_date = request.form.get('production_date')
    planned_boxes = request.form.get('planned_boxes')
    production_lines = request.form.getlist('production_lines')
    line_usage_disabled = _parse_line_usage_form(request.form)
    production_lines_str = '' if line_usage_disabled else (','.join(production_lines) if production_lines else '')
    note = request.form.get('note')

    if not line_usage_disabled and not production_lines:
        return "<script>alert('??밴텦 ??깆뵥???醫뤾문??곻폒?紐꾩뒄.'); window.history.back();</script>"

    conn = get_db()
    begin_db_transaction(conn)
    cursor = conn.cursor()
    if not _is_schedule_product_selectable(cursor, workplace, product_id):
        rollback_db(conn)
        close_db(conn)
        return "<script>alert('?좏깮???곹뭹??李얠쓣 ???놁뒿?덈떎. ?ㅼ떆 ?좏깮??二쇱꽭??'); window.history.back();</script>", 400

    # ??밴텦 疫꿸퀡以???밴쉐 (workplace ?곕떽?)
    cursor.execute(
        '''
        INSERT INTO productions (product_id, production_date, planned_boxes, status, note, workplace, line_usage_disabled)
        VALUES (?, ?, ?, '?덉젙', ?, ?, ?)
    ''',
        (product_id, production_date, planned_boxes, note, workplace, 1 if line_usage_disabled else 0),
    )

    production_id = cursor.lastrowid

    # ???臾먭컩???怨뺣짗: ???餓κ쑴肉???癒?짗 ?源낆쨯 (workplace ?곕떽?)
    cursor.execute(
        '''
        INSERT INTO production_schedules (product_id, scheduled_date, planned_boxes, status, note, production_id, line, line_usage_disabled, workplace)
        VALUES (?, ?, ?, '?덉젙', ?, ?, ?, ?, ?)
    ''',
        (product_id, production_date, planned_boxes, note, production_id, production_lines_str, 1 if line_usage_disabled else 0, workplace),
    )
    schedule_id = cursor.lastrowid

    # ??밴텦??schedule_id ???
    cursor.execute('UPDATE productions SET schedule_id = ? WHERE id = ?', (schedule_id, production_id))

    audit_log(
        conn,
        'create',
        'production',
        production_id,
        {
            'product_id': product_id,
            'production_date': production_date,
            'planned_boxes': planned_boxes,
            'line': production_lines_str,
            'line_usage_disabled': line_usage_disabled,
            'note': note,
            'workplace': workplace,
            'schedule_id': schedule_id,
        },
    )

    commit_db(conn)
    close_db(conn)

    return redirect(url_for('production.production_detail', production_id=production_id))


@bp.route('/production/register-mode', methods=['GET', 'POST'])
@login_required
def production_register_mode():
    requested_workplace = (request.values.get('wp') or '').strip()
    session_workplace = (get_workplace() or session.get('workplace') or '').strip()
    user_payload = session.get('user') or {}
    user_workplaces = [
        str(item or '').strip()
        for item in (user_payload.get('workplaces') or [])
        if str(item or '').strip()
    ]
    if user_payload.get('is_admin') or user_payload.get('can_integrated_management'):
        available_workplaces = list(WORKPLACES)
    else:
        available_workplaces = user_workplaces or ([session_workplace] if session_workplace else list(WORKPLACES))
    if session_workplace and session_workplace not in available_workplaces:
        available_workplaces.insert(0, session_workplace)
    workplace = requested_workplace if requested_workplace in available_workplaces else (session_workplace or (available_workplaces[0] if available_workplaces else ''))

    def _to_float(value, default=0.0):
        try:
            return float(str(value or '').replace(',', '').strip() or default)
        except (TypeError, ValueError):
            return float(default)

    if request.method == 'POST':
        product_id = int(request.form.get('product_id') or 0)
        production_date = (request.form.get('production_date') or '').strip()
        actual_boxes = _to_float(request.form.get('actual_boxes'), 0)
        line_values = _normalize_line_values(request.form.getlist('production_lines'))
        line_usage_disabled = _parse_line_usage_form(request.form)
        line_text = '' if line_usage_disabled else ','.join(line_values)
        note = (request.form.get('note') or '').strip()
        supply_people = None if line_usage_disabled else (int(request.form.get('supply_people') or 0) if str(request.form.get('supply_people') or '').strip() else None)
        packing_people = None if line_usage_disabled else (int(request.form.get('packing_people') or 0) if str(request.form.get('packing_people') or '').strip() else None)
        outer_packing_people = int(request.form.get('outer_packing_people') or 0) if str(request.form.get('outer_packing_people') or '').strip() else None
        work_time = (request.form.get('work_time') or '').strip()
        personnel_note = (request.form.get('personnel_note') or '').strip()
        next_url = (request.form.get('next') or '').strip()
        save_workplace = (request.form.get('save_workplace') or '').strip()
        target_workplace = save_workplace if save_workplace in available_workplaces else workplace

        if product_id <= 0:
            return "<script>alert('품목을 선택해 주세요.'); window.history.back();</script>"
        if not production_date:
            return "<script>alert('생산일을 입력해 주세요.'); window.history.back();</script>"
        if actual_boxes <= 0:
            return "<script>alert('생산 박스 수를 1 이상 입력해 주세요.'); window.history.back();</script>"

        conn = get_db()
        begin_db_transaction(conn)
        cursor = conn.cursor()

        try:
            cursor.execute('SELECT id, workplace, expiry_months FROM products WHERE id = ?', (product_id,))
            product_row = cursor.fetchone()
            if not product_row:
                rollback_db(conn)
                return "<script>alert('선택한 품목을 찾을 수 없습니다. 다시 선택해 주세요.'); window.history.back();</script>"
            default_expiry_date = _calculate_product_expiry_date(
                production_date,
                product_row['expiry_months'] if product_row else 12,
            )
            use_custom_expiry = (request.form.get('use_custom_expiry') or '').strip() == '1'
            expiry_dates = [
                (request.form.get('expiry_date') or '').strip(),
                (request.form.get('expiry_date_2') or '').strip(),
                (request.form.get('expiry_date_3') or '').strip(),
            ]
            try:
                expiry_dates = [_normalize_expiry_date_value(value) for value in expiry_dates]
            except ValueError:
                rollback_db(conn)
                return "<script>alert('소비기한은 YYYY-MM-DD 형식으로 입력해 주세요. 예: 2026-05-31 또는 26.5.31'); window.history.back();</script>"
            expiry_box_values = [
                (request.form.get('expiry_boxes_1') or '').strip(),
                (request.form.get('expiry_boxes_2') or '').strip(),
                (request.form.get('expiry_boxes_3') or '').strip(),
            ]
            parsed_expiry_boxes = [None, None, None]
            if use_custom_expiry:
                import re
                for idx, raw_box in enumerate(expiry_box_values):
                    expiry_dates[idx] = expiry_dates[idx].strip()
                    if not expiry_dates[idx] and not raw_box:
                        continue
                    if not expiry_dates[idx] or not raw_box:
                        rollback_db(conn)
                        return f"<script>alert('{idx + 1}번째 소비기한과 박스 수를 함께 입력해 주세요.'); window.history.back();</script>"
                    if not re.match(r'^\d{4}-\d{2}-\d{2}[A-Za-z]*$', expiry_dates[idx]):
                        rollback_db(conn)
                        return f"<script>alert('{idx + 1}번째 소비기한은 YYYY-MM-DD 형식으로 입력해 주세요.'); window.history.back();</script>"
                    box_value = _to_float(raw_box, 0)
                    if box_value <= 0:
                        rollback_db(conn)
                        return f"<script>alert('{idx + 1}번째 소비기한 박스 수는 0보다 커야 합니다.'); window.history.back();</script>"
                    parsed_expiry_boxes[idx] = box_value
                if parsed_expiry_boxes[0] is None:
                    rollback_db(conn)
                    return "<script>alert('첫 번째 소비기한과 박스 수를 입력해 주세요.'); window.history.back();</script>"
                actual_boxes = round(sum(float(value or 0) for value in parsed_expiry_boxes), 4)
            else:
                expiry_dates = [default_expiry_date, '', '']
                parsed_expiry_boxes = [actual_boxes, None, None]

            cursor.execute(
                '''
                INSERT INTO productions (
                    product_id, production_date, planned_boxes, actual_boxes, status, note, workplace, raw_sok_mode, entry_mode,
                    supply_line, supply_people, packing_line, packing_people, outer_packing_line, outer_packing_people, work_time, personnel_note,
                    line_usage_disabled, expiry_date, expiry_date_2, expiry_date_3, expiry_boxes_1, expiry_boxes_2, expiry_boxes_3
                )
                VALUES (?, ?, ?, ?, '완료', ?, ?, 1, 'register', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''',
                (
                    product_id,
                    production_date,
                    actual_boxes,
                    actual_boxes,
                    note,
                    target_workplace,
                    '' if line_usage_disabled else line_text,
                    supply_people,
                    '' if line_usage_disabled else line_text,
                    packing_people,
                    '' if line_usage_disabled else line_text,
                    outer_packing_people,
                    work_time,
                    personnel_note,
                    1 if line_usage_disabled else 0,
                    expiry_dates[0],
                    expiry_dates[1],
                    expiry_dates[2],
                    parsed_expiry_boxes[0],
                    parsed_expiry_boxes[1],
                    parsed_expiry_boxes[2],
                ),
            )
            production_id = cursor.lastrowid

            cursor.execute(
                '''
                INSERT INTO production_schedules (
                    product_id, scheduled_date, planned_boxes, status, note, production_id, line, line_usage_disabled, workplace
                )
                VALUES (?, ?, ?, '완료', ?, ?, ?, ?, ?)
                ''',
                (product_id, production_date, actual_boxes, note, production_id, line_text, 1 if line_usage_disabled else 0, target_workplace),
            )
            schedule_id = cursor.lastrowid
            cursor.execute('UPDATE productions SET schedule_id = ? WHERE id = ?', (schedule_id, production_id))
            auto_work_day = _sync_register_mode_work_day(cursor, production_date, work_time, production_id)

            raw_ids = request.form.getlist('raw_material_id[]')
            raw_codes = request.form.getlist('raw_material_code[]')
            raw_names = request.form.getlist('raw_material_name[]')
            raw_expected = request.form.getlist('raw_expected_quantity[]')
            raw_actual = request.form.getlist('raw_actual_quantity[]')
            raw_notes = request.form.getlist('raw_usage_note[]')
            raw_receiving_dates = request.form.getlist('raw_override_receiving_date[]')
            raw_car_numbers = request.form.getlist('raw_override_car_number[]')
            # 로트를 추가한 경우에도 한 필드가 비어 있다는 이유로 zip()이 뒤쪽
            # 로트를 조용히 버리지 않도록, 모든 원초 입력 배열의 길이를 맞춘다.
            raw_input_columns = [
                raw_ids, raw_codes, raw_names, raw_expected, raw_actual, raw_notes,
                raw_receiving_dates, raw_car_numbers,
            ]
            raw_input_count = max((len(values) for values in raw_input_columns), default=0)
            for values in raw_input_columns:
                values.extend([''] * (raw_input_count - len(values)))
            raw_lot_inputs = list(zip(*raw_input_columns))
            # The expected quantity is for the raw-material group.  When that
            # group has more than one lot, apportion it by actual input so the
            # lots add up to one requirement instead of duplicating it.
            raw_group_totals = {}
            prepared_raw_lots = []
            for values in raw_lot_inputs:
                raw_id, raw_code, raw_name, expected_qty, actual_qty, usage_note, override_receiving_date, override_car_number = values
                actual_value = round(_to_float(actual_qty, 0), 4)
                expected_value = round(_to_float(expected_qty, actual_value), 4)
                if actual_value <= 0:
                    continue
                group_key = (str(raw_code or '').strip() or str(raw_name or '').strip() or str(raw_id or '').strip())
                group = raw_group_totals.setdefault(group_key, {'expected': 0.0, 'actual': 0.0})
                group['expected'] += max(expected_value, 0.0)
                group['actual'] += actual_value
                prepared_raw_lots.append((values, group_key, actual_value))
            for values, group_key, actual_value in prepared_raw_lots:
                raw_id, raw_code, raw_name, expected_qty, actual_qty, usage_note, override_receiving_date, override_car_number = values
                group = raw_group_totals[group_key]
                group_expected = group['expected'] if group['expected'] > 0 else group['actual']
                expected_value = round(group_expected * actual_value / group['actual'], 4) if group['actual'] > 0 else 0.0
                raw_code = (raw_code or '').strip()
                raw_name = (raw_name or '').strip()
                selected_raw_id = int(raw_id or 0) if str(raw_id or '').strip().isdigit() else 0

                # 등록모드는 BOM에 연결된 기본 원초 ID를 카드의 초기값으로 사용한다.
                # 하지만 사용자가 자호/입고일을 입력해 로트를 지정한 경우에는 그 입력값이
                # 우선이다. 기존에는 여기서 기본 ID를 그대로 저장해 전혀 다른 로트로
                # 기록되는 문제가 있었다.
                lot_receiving_date = (override_receiving_date or '').strip()
                lot_car_number = (override_car_number or '').strip()
                if lot_receiving_date or lot_car_number:
                    if not lot_receiving_date or not lot_car_number:
                        rollback_db(conn)
                        return (
                            "<script>alert('원초 로트는 자호와 입고일을 함께 입력해 주세요.'); "
                            "window.history.back();</script>"
                        )
                    cursor.execute(
                        '''
                        SELECT id, name, code
                        FROM raw_materials
                        WHERE workplace = ?
                          AND COALESCE(receiving_date, '') = ?
                          AND COALESCE(NULLIF(TRIM(ja_ho), ''), NULLIF(TRIM(car_number), ''), '') = ?
                        ORDER BY id DESC
                        LIMIT 2
                        ''',
                        (target_workplace, lot_receiving_date, lot_car_number),
                    )
                    matching_lots = cursor.fetchall()
                    if len(matching_lots) > 1:
                        rollback_db(conn)
                        return (
                            "<script>alert('입력한 자호와 입고일에 같은 원초 로트가 여러 개 있습니다. "
                            "원초 관리에서 로트를 정리한 후 다시 등록해 주세요.'); window.history.back();</script>"
                        )
                    if matching_lots:
                        matched_lot = matching_lots[0]
                        selected_raw_id = int(matched_lot['id'])
                        raw_name = (matched_lot['name'] or '').strip() or raw_name
                        raw_code = (matched_lot['code'] or '').strip() or raw_code
                    else:
                        # 과거 생산 이력처럼 원초 마스터에 더 이상 남아 있지 않은
                        # 로트도 있다. 이 경우 BOM 기본 로트로 바꾸지 않고, 사용자가
                        # 입력한 자호/입고일을 스냅샷으로 보존한다.
                        selected_raw_id = 0
                if not raw_name and selected_raw_id > 0:
                    cursor.execute('SELECT name, code FROM raw_materials WHERE id = ?', (selected_raw_id,))
                    raw_row = cursor.fetchone()
                    raw_name = (raw_row['name'] if raw_row else '') or ''
                    raw_code = raw_code or ((raw_row['code'] if raw_row else '') or '')
                loss_quantity = round(actual_value - expected_value, 4)
                yield_rate = round(expected_value / actual_value * 100, 2) if actual_value > 0 and expected_value > 0 else None
                cursor.execute(
                    '''
                    INSERT INTO production_material_usage
                    (
                        production_id, material_id, raw_material_id, raw_material_name,
                        expected_quantity, actual_quantity, loss_quantity, yield_rate, usage_note,
                        override_receiving_date, override_expiry_date, override_car_number, raw_material_code_snapshot
                    )
                    VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                    ''',
                    (
                        production_id,
                        selected_raw_id or None,
                        raw_name or None,
                        expected_value,
                        actual_value,
                        loss_quantity,
                        yield_rate,
                        (usage_note or '').strip(),
                        (override_receiving_date or '').strip(),
                        (override_car_number or '').strip(),
                        raw_code or None,
                    ),
                )

            material_ids = request.form.getlist('material_id[]')
            component_product_ids = request.form.getlist('component_product_id[]')
            material_expected = request.form.getlist('material_expected_quantity[]')
            material_actual = request.form.getlist('material_actual_quantity[]')
            material_actual_units = request.form.getlist('material_actual_unit[]')
            material_receiving_dates = request.form.getlist('material_override_receiving_date[]')
            material_expiry_dates = request.form.getlist('material_override_expiry_date[]')
            material_manufacture_dates = request.form.getlist('material_override_manufacture_date[]')
            if len(material_actual_units) < len(material_ids):
                material_actual_units.extend(['kg'] * (len(material_ids) - len(material_actual_units)))
            if len(component_product_ids) < len(material_ids):
                component_product_ids.extend([''] * (len(material_ids) - len(component_product_ids)))
            for material_id, component_product_id, expected_qty, actual_qty, actual_unit, override_receiving_date, override_expiry_date, override_manufacture_date in zip(material_ids, component_product_ids, material_expected, material_actual, material_actual_units, material_receiving_dates, material_expiry_dates, material_manufacture_dates):
                resolved_material_id = int(material_id or 0) if str(material_id or '').strip().isdigit() else 0
                resolved_component_product_id = int(component_product_id or 0) if str(component_product_id or '').strip().isdigit() else 0
                if resolved_material_id <= 0 and resolved_component_product_id <= 0:
                    continue
                actual_value = round(_to_float(actual_qty, 0), 4)
                if resolved_material_id > 0 and (actual_unit or '').strip().upper() == 'L':
                    cursor.execute('SELECT COALESCE(name, "") as name FROM materials WHERE id = ?', (resolved_material_id,))
                    material_row = cursor.fetchone()
                    if material_row and '참기름' in (material_row['name'] or ''):
                        actual_value = round(actual_value * 0.92, 4)
                expected_value = round(_to_float(expected_qty, actual_value), 4)
                if actual_value <= 0 and expected_value <= 0:
                    continue
                loss_quantity = round(actual_value - expected_value, 4)
                yield_rate = round(expected_value / actual_value * 100, 2) if actual_value > 0 and expected_value > 0 else None
                cursor.execute(
                    '''
                    INSERT INTO production_material_usage
                    (
                        production_id, material_id, component_product_id, raw_material_name, expected_quantity, actual_quantity,
                        loss_quantity, yield_rate, usage_note, override_receiving_date, override_expiry_date, override_manufacture_date, override_car_number
                    )
                    VALUES (?, ?, ?, NULL, ?, ?, ?, ?, NULL, ?, ?, ?, NULL)
                    ''',
                    (
                        production_id,
                        resolved_material_id or None,
                        resolved_component_product_id or None,
                        expected_value,
                        actual_value,
                        loss_quantity,
                        yield_rate,
                        (override_receiving_date or '').strip(),
                        (override_expiry_date or '').strip(),
                        (override_manufacture_date or '').strip(),
                    ),
                )

            export_reconnect_result = _reconnect_export_schedule_for_replacement_production(
                conn, cursor, production_id
            )
            audit_log(
                conn,
                'create',
                'production',
                production_id,
                {
                    'product_id': product_id,
                    'production_date': production_date,
                    'actual_boxes': actual_boxes,
                    'line': line_text,
                    'line_usage_disabled': line_usage_disabled,
                    'note': note,
                    'supply_people': supply_people,
                    'packing_people': packing_people,
                    'outer_packing_people': outer_packing_people,
                    'work_time': work_time,
                    'personnel_note': personnel_note,
                    'workplace': target_workplace,
                    'requested_workplace': workplace,
                    'product_workplace': product_row['workplace'] or '',
                    'schedule_id': schedule_id,
                    'entry_mode': 'register',
                    'auto_work_day': auto_work_day,
                    'export_reconnect_result': export_reconnect_result,
                },
            )
            commit_db(conn)
        except Exception:
            rollback_db(conn)
            raise
        finally:
            close_db(conn)

        flash('생산 등록 모드로 저장되었습니다.', 'success')
        redirect_kwargs = {'registered': 1}
        if target_workplace:
            redirect_kwargs['wp'] = target_workplace
        if next_url:
            redirect_kwargs['next'] = next_url
        return redirect(url_for('production.production_register_mode', **redirect_kwargs))

    next_url = (request.args.get('next') or '').strip()
    with db_connection() as conn:
        cursor = conn.cursor()
        products = _load_register_mode_products(cursor, workplace)
        product_ids = [int(row['id']) for row in products if int(row.get('id') or 0) > 0]
        product_placeholders = ','.join(['?'] * len(product_ids))

        raw_bom_rows = []
        if product_ids:
            cursor.execute(
                f'''
                SELECT
                    b.product_id,
                    rm.id as raw_material_id,
                    rm.name as raw_material_name,
                    COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id)) as raw_material_code,
                    COALESCE(NULLIF(TRIM(rm.code), ''), '') as raw_material_code_key,
                    COALESCE(NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''), '') as car_number,
                    COALESCE(rm.receiving_date, '') as receiving_date,
                    b.quantity_per_box,
                    COALESCE(p.sok_per_box, 0) as sok_per_box,
                    COALESCE(p.sok_per_box_2, 0) as sok_per_box_2,
                    COALESCE(p.sok_per_box_3, 0) as sok_per_box_3,
                    COALESCE(p.sheets_per_pack, 0) as sheets_per_pack,
                    COALESCE(p.sheets_per_pack_2, 0) as sheets_per_pack_2,
                    COALESCE(p.sheets_per_pack_3, 0) as sheets_per_pack_3
                FROM bom b
                JOIN raw_materials rm ON b.raw_material_id = rm.id
                JOIN products p ON p.id = b.product_id
                WHERE p.id IN ({product_placeholders})
                ORDER BY b.product_id, rm.name
                ''',
                product_ids,
            )
            seen_raw_bom_keys = set()
            for row in cursor.fetchall():
                row_dict = dict(row)
                raw_key = (
                    int(row_dict['product_id']),
                    (row_dict.get('raw_material_code_key') or row_dict.get('raw_material_name') or '').strip(),
                )
                if raw_key in seen_raw_bom_keys:
                    continue
                seen_raw_bom_keys.add(raw_key)
                row_dict['quantity_per_box'] = _normalize_register_mode_raw_bom_quantity(
                    row_dict,
                    row_dict.get('quantity_per_box'),
                )
                row_dict.pop('raw_material_code_key', None)
                raw_bom_rows.append(row_dict)

        material_bom_rows = []
        if product_ids:
            cursor.execute(
                f'''
                SELECT
                    b.product_id,
                    b.material_id,
                    b.component_product_id,
                    COALESCE(m.name, cp.name) as material_name,
                    CASE
                        WHEN b.component_product_id IS NOT NULL THEN COALESCE(NULLIF(TRIM(cp.code), ''), printf('P%05d', cp.id))
                        ELSE COALESCE(NULLIF(TRIM(m.code), ''), printf('MAT%05d', m.id))
                    END as material_code,
                    CASE WHEN b.component_product_id IS NOT NULL THEN '개' ELSE COALESCE(m.unit, 'EA') END as unit,
                    CASE WHEN b.component_product_id IS NOT NULL THEN '반제품' ELSE COALESCE(m.category, '') END as material_category,
                    b.quantity_per_box,
                    COALESCE(p.category, '') as product_category,
                    COALESCE(p.set_item_type, '') as product_set_item_type,
                    COALESCE(p.selected_silica_material_id, 0) as selected_silica_material_id,
                    COALESCE(p.selected_pouch_material_id, 0) as selected_pouch_material_id
                FROM bom b
                LEFT JOIN materials m ON b.material_id = m.id
                LEFT JOIN products cp ON b.component_product_id = cp.id
                JOIN products p ON p.id = b.product_id
                WHERE p.id IN ({product_placeholders})
                  AND (b.material_id IS NOT NULL OR b.component_product_id IS NOT NULL)
                ORDER BY b.product_id, material_category, material_name
                ''',
                product_ids,
            )
            material_bom_rows = [dict(row) for row in cursor.fetchall()]

        cursor.execute(
            '''
            SELECT
                MIN(id) as id,
                MIN(name) as name,
                COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', MIN(id))) as code,
                MIN(COALESCE(NULLIF(TRIM(ja_ho), ''), NULLIF(TRIM(car_number), ''))) as car_number,
                MAX(receiving_date) as receiving_date
            FROM raw_materials
            WHERE workplace = ?
            GROUP BY COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id))
            ORDER BY MIN(name)
            ''',
            (workplace,),
        )
        raw_catalog = [dict(row) for row in cursor.fetchall()]

        cursor.execute(
            '''
            SELECT id, name, code, unit, category, workplace
            FROM materials
            WHERE workplace = ? OR workplace = ?
            ORDER BY name
            ''',
            (workplace, SHARED_WORKPLACE),
        )
        material_catalog = [dict(row) for row in cursor.fetchall()]

        cursor.execute(
            '''
            SELECT
                pr.product_id,
                pmu.raw_material_id,
                COALESCE(NULLIF(TRIM(pmu.raw_material_code_snapshot), ''), NULLIF(TRIM(rm.code), ''), '') as raw_material_code,
                COALESCE(NULLIF(TRIM(pmu.raw_material_name), ''), NULLIF(TRIM(rm.name), ''), '') as raw_material_name,
                COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), '') as receiving_date,
                COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), '') as car_number,
                COALESCE(pmu.actual_quantity, 0) as actual_quantity,
                COALESCE(pmu.usage_note, '') as usage_note,
                COALESCE(pr.production_date, '') as production_date
            FROM production_material_usage pmu
            JOIN productions pr ON pr.id = pmu.production_id
            LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
            WHERE COALESCE(pr.workplace, '') = ?
              AND COALESCE(pr.entry_mode, '') = 'register'
              AND pmu.material_id IS NULL
            ORDER BY pr.production_date DESC, pr.id DESC, pmu.id DESC
            ''',
            (workplace,),
        )
        last_raw_defaults = {}
        for row in cursor.fetchall():
            product_key = str(row['product_id'])
            bucket = last_raw_defaults.setdefault(product_key, {'by_id': {}, 'by_code': {}, 'by_name': {}})
            default_value = {
                'receiving_date': row['receiving_date'] or '',
                'car_number': row['car_number'] or '',
                'actual_quantity': row['actual_quantity'] or 0,
                'usage_note': row['usage_note'] or '',
                'production_date': row['production_date'] or '',
            }
            raw_id = str(row['raw_material_id'] or '')
            raw_code = (row['raw_material_code'] or '').strip()
            raw_name = (row['raw_material_name'] or '').strip()
            if raw_id and raw_id not in bucket['by_id']:
                bucket['by_id'][raw_id] = default_value
            if raw_code and raw_code not in bucket['by_code']:
                bucket['by_code'][raw_code] = default_value
            if raw_name and raw_name not in bucket['by_name']:
                bucket['by_name'][raw_name] = default_value

        cursor.execute(
            '''
            SELECT
                pr.product_id,
                pmu.material_id,
                COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), '') as receiving_date,
                COALESCE(NULLIF(TRIM(pmu.override_expiry_date), ''), '') as expiry_date,
                COALESCE(NULLIF(TRIM(pmu.override_manufacture_date), ''), '') as manufacture_date,
                COALESCE(pmu.actual_quantity, 0) as actual_quantity,
                COALESCE(pr.production_date, '') as production_date
            FROM production_material_usage pmu
            JOIN productions pr ON pr.id = pmu.production_id
            WHERE COALESCE(pr.workplace, '') = ?
              AND COALESCE(pr.entry_mode, '') = 'register'
              AND pmu.material_id IS NOT NULL
            ORDER BY pr.production_date DESC, pr.id DESC, pmu.id DESC
            ''',
            (workplace,),
        )
        last_material_defaults = {}
        for row in cursor.fetchall():
            product_key = str(row['product_id'])
            material_key = str(row['material_id'] or '')
            if not material_key:
                continue
            bucket = last_material_defaults.setdefault(product_key, {})
            if material_key not in bucket:
                bucket[material_key] = {
                    'receiving_date': row['receiving_date'] or '',
                    'expiry_date': row['expiry_date'] or '',
                    'manufacture_date': row['manufacture_date'] or '',
                    'actual_quantity': row['actual_quantity'] or 0,
                'production_date': row['production_date'] or '',
                }

        cursor.execute(
            '''
            SELECT
                pr.product_id,
                COALESCE(ps.line, pr.supply_line, '') AS line,
                COALESCE(ps.line_usage_disabled, pr.line_usage_disabled, 0) AS line_usage_disabled
            FROM productions pr
            LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
            WHERE COALESCE(pr.workplace, '') = ?
              AND COALESCE(pr.entry_mode, '') = 'register'
            ORDER BY pr.id DESC
            ''',
            (workplace,),
        )
        last_production_lines = {}
        for row in cursor.fetchall():
            product_key = str(row['product_id'] or '')
            if product_key and product_key not in last_production_lines:
                last_production_lines[product_key] = {
                    'line': row['line'] or '',
                    'line_usage_disabled': bool(row['line_usage_disabled']),
                }

    raw_bom_map = defaultdict(list)
    for row in raw_bom_rows:
        raw_bom_map[int(row['product_id'])].append(row)

    material_bom_map = defaultdict(list)
    for row in material_bom_rows:
        material_bom_map[int(row['product_id'])].append(row)

    return render_template(
        'production_register_mode.html',
        user=session['user'],
        today=today_local(),
        products=products,
        products_json=json.dumps(products, ensure_ascii=False),
        raw_bom_json=json.dumps(raw_bom_map, ensure_ascii=False),
        material_bom_json=json.dumps(material_bom_map, ensure_ascii=False),
        last_raw_defaults_json=json.dumps(last_raw_defaults, ensure_ascii=False),
        last_material_defaults_json=json.dumps(last_material_defaults, ensure_ascii=False),
        last_production_lines_json=json.dumps(last_production_lines, ensure_ascii=False),
        raw_catalog_json=json.dumps(raw_catalog, ensure_ascii=False),
        material_catalog_json=json.dumps(material_catalog, ensure_ascii=False),
        next_url=next_url,
        workplace=workplace,
        available_workplaces=available_workplaces,
        available_workplaces_json=json.dumps(available_workplaces, ensure_ascii=False),
    )


def _hide_unused_removed_bom_usage(rows, stale_usage_ids):
    stale_ids = set(stale_usage_ids)
    return [
        row for row in rows
        if not (row.get('material_id') or row.get('component_product_id'))
        or int(row.get('id') or 0) not in stale_ids
        or float(row.get('actual_quantity') or 0) != 0
    ]


@bp.route('/production/<int:production_id>')
@login_required
def production_detail(production_id):
    """Auto-generated docstring."""
    import math

    def _coerce_float(value):
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    def _has_entered_actual_boxes(value):
        if value is None:
            return False
        if isinstance(value, str) and not value.strip():
            return False
        return _coerce_float(value) > 0

    def _format_display_quantity(value):
        numeric = _coerce_float(value)
        if numeric.is_integer():
            return f'{int(numeric):,}'
        return f'{numeric:,.4f}'.rstrip('0').rstrip('.')

    material_shortage_popup = session.pop('material_shortage_popup', None)
    if material_shortage_popup and int(material_shortage_popup.get('production_id', 0) or 0) != int(production_id):
        material_shortage_popup = None

    conn_context = db_connection()
    conn = conn_context.__enter__()
    cursor = conn.cursor()

    # ??밴텦 ?類ｋ궖
    cursor.execute(
        '''
        SELECT pr.*, p.name as product_name, p.code as product_code, p.category as product_category, COALESCE(p.set_item_type, '') as product_set_item_type,
               p.box_quantity, p.sheets_per_pack, p.sheets_per_pack_2, p.sheets_per_pack_3,
               p.sok_per_box, p.sok_per_box_2, p.sok_per_box_3, p.expiry_months,
               p.spec_sheet_file_name, p.spec_sheet_stored_name, p.spec_sheet_uploaded_at
               , COALESCE(ps.line, '') as line
               , COALESCE(ps.line_usage_disabled, pr.line_usage_disabled, 0) as schedule_line_usage_disabled
               , COALESCE(ps.export_schedule_id, 0) as scheduled_export_schedule_id
               , COALESCE(ps.set_schedule_id, 0) as scheduled_set_schedule_id
        FROM productions pr
        LEFT JOIN products p ON pr.product_id = p.id
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        WHERE pr.id = ?
    ''',
        (production_id,),
    )
    production = cursor.fetchone()

    if not production:
        conn_context.__exit__(None, None, None)
        return redirect(url_for('production.production_list'))

    production = dict(production)
    # Older generated schedules may keep their parent schedule id only on
    # production_schedules.  Accept either location so completed records always
    # offer a direct return link to the originating schedule.
    production['export_schedule_id'] = int(
        production.get('export_schedule_id') or production.get('scheduled_export_schedule_id') or 0
    )
    production['set_schedule_id'] = int(
        production.get('set_schedule_id') or production.get('scheduled_set_schedule_id') or 0
    )
    production['line_usage_disabled'] = _is_line_usage_disabled(
        production.get('line_usage_disabled') or production.get('schedule_line_usage_disabled')
    )
    production['status'] = _normalize_production_status(production.get('status'))
    production['note'] = _normalize_export_schedule_note(
        production.get('note'),
        production.get('export_schedule_id'),
        production.get('export_container_label'),
    )
    production['entry_mode'] = _normalize_production_entry_mode(production.get('entry_mode'))
    production['entry_mode_meta'] = _get_production_entry_mode_meta(production.get('entry_mode'))
    done_status = _normalize_production_status('\uC644\uB8CC')
    viewer_workplace = (get_workplace() or session.get('workplace') or '').strip()
    production_workplace = _get_effective_production_workplace(cursor, production)
    if _is_register_entry_mode(production.get('entry_mode')):
        # 완료된 등록 생산건은 저장 당시의 개별 설정을 유지해야 한다.
        # 작업장 현재 설정을 적용하면 과거의 비재고연동 원초 사용 이력이
        # 화면 로드 시 빈 재고 원초 카드로 교체될 수 있다.
        if production['status'] == _normalize_production_status('완료'):
            production['register_raw_stock_enabled'] = bool(
                production.get('register_raw_stock_enabled')
            )
        else:
            production['register_raw_stock_enabled'] = _get_register_raw_stock_enabled(
                cursor,
                production_workplace or viewer_workplace,
            )
    has_workplace_access = _has_production_workplace_access(viewer_workplace, production_workplace)
    edit_completed = request.args.get('edit') == '1'
    production['uses_actual_quantity'] = _has_entered_actual_boxes(production.get('actual_boxes'))
    quantity_basis_boxes = (
        _coerce_float(production.get('actual_boxes'))
        if production['uses_actual_quantity']
        else _coerce_float(production.get('planned_boxes'))
    )
    production['quantity_basis_boxes'] = quantity_basis_boxes
    production['quantity_basis_boxes_display'] = _format_display_quantity(quantity_basis_boxes)
    production['quantity_basis_label'] = '?ㅼ젣 諛뺤뒪 ??湲곗?' if production['uses_actual_quantity'] else '怨꾪쉷 諛뺤뒪 ??湲곗?'
    production['planned_boxes_display'] = _format_display_quantity(production.get('planned_boxes'))
    production['actual_boxes_display'] = _format_display_quantity(
        production.get('actual_boxes') if production['uses_actual_quantity'] else production.get('planned_boxes')
    )
    production['export_actual_boxes_display'] = _format_display_quantity(production.get('export_actual_boxes'))
    production['sample_excluded_total_display'] = _format_display_quantity(production.get('sample_excluded_total'))
    production['production_outer_pack_display'] = _format_display_quantity(
        (_coerce_float(production.get('box_quantity')) / 10) * quantity_basis_boxes
    )
    production['production_sachet_display'] = _format_display_quantity(
        quantity_basis_boxes * _coerce_float(production.get('box_quantity'))
    )


    calculated_expiry_date = ''
    try:
        prod_dt = datetime.strptime(production['production_date'], '%Y-%m-%d').date()
        expiry_months = int(production['expiry_months'] or 12)
        month_index = (prod_dt.month - 1) + expiry_months
        expiry_year = prod_dt.year + (month_index // 12)
        expiry_month = (month_index % 12) + 1
        expiry_day = min(prod_dt.day, calendar.monthrange(expiry_year, expiry_month)[1])
        calculated_expiry_date = (date(expiry_year, expiry_month, expiry_day) - timedelta(days=1)).isoformat()
    except Exception:
        calculated_expiry_date = production['production_date'] or ''
    expiry_rows, expiry_visible_count = _build_production_expiry_rows(production, calculated_expiry_date)
    if _is_register_entry_mode(production.get('entry_mode')):
        register_actual_boxes = _coerce_float(production.get('actual_boxes')) or _coerce_float(production.get('planned_boxes'))
        has_expiry_box = any(_coerce_float(row.get('boxes')) > 0 for row in expiry_rows)
        if register_actual_boxes > 0 and expiry_rows and not has_expiry_box:
            expiry_rows[0]['boxes'] = register_actual_boxes
            expiry_rows[0]['export_boxes'] = register_actual_boxes
            expiry_rows[0]['has_value'] = True
            expiry_visible_count = max(expiry_visible_count, 1)
    production['sample_excluded_total'] = round(
        sum(float(row.get('sample_boxes') or 0) for row in expiry_rows),
        1,
    )
    production['export_actual_boxes'] = round(_get_production_export_box_total(production), 1)
    production['export_actual_boxes_display'] = _format_display_quantity(production['export_actual_boxes'])
    production['sample_excluded_total_display'] = _format_display_quantity(production['sample_excluded_total'])

    # ???怨밸???BOM ?癒?겧 筌뤴뫖以?
    # - ?꾨즺????밴텦: ??쇱젫 ??????癒?겧筌???뽯뻻 (production_material_usage 疫꿸퀣?)
    # - 筌욊쑵六?餓???밴텦: ??????덈뮉 ?癒?겧 ??뽯뻻 (?醫뤾문 揶??
    raw_sok_mode, active_raw_option, product_raw_options = _resolve_raw_sok_mode(production, production.get('raw_sok_mode'))
    production['raw_sok_mode'] = raw_sok_mode
    production['active_sok_per_box'] = float(active_raw_option.get('sok_per_box') or 0)
    production['active_sheets_per_pack'] = int(active_raw_option.get('sheets_per_pack') or 0)
    production['raw_sok_values'] = [float(item.get('sok_per_box') or 0) for item in product_raw_options]
    production['raw_sheet_values'] = [int(item.get('sheets_per_pack') or 0) for item in product_raw_options]

    if production['status'] == done_status and (not edit_completed or _is_register_entry_mode(production.get('entry_mode'))):
        # ?꾨즺椰? ??쇱젫 ??????癒?겧 疫꿸퀡以???뽯뻻 (???춭???癒?겧????已???뽯뻻)
        cursor.execute(
            '''
            SELECT pmu.id AS usage_id,
                   pmu.id AS rm_id,
                   pmu.raw_material_id AS source_rm_id,
                   pmu.actual_quantity as quantity_per_box,
                   pmu.actual_quantity as actual_quantity,
                   pmu.expected_quantity as expected_quantity,
                   pmu.yield_rate as yield_rate,
                   COALESCE(rm.name, pmu.raw_material_name, '(??????癒?겧)') as rm_name, 
                   COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), rm.car_number) as car_number, 
                   COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), rm.receiving_date) as receiving_date,
                   COALESCE(rm.current_stock, 0) as current_stock
            FROM production_material_usage pmu
            LEFT JOIN raw_materials rm ON pmu.raw_material_id = rm.id
            WHERE pmu.production_id = ? 
            AND pmu.material_id IS NULL
            AND pmu.component_product_id IS NULL
            AND pmu.actual_quantity > 0
            ORDER BY COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), rm.receiving_date) ASC, pmu.id ASC
        ''',
            (production_id,),
        )
    else:
        # ???: BOM ?? ??? ???? ??? ?? ??? ??
        if edit_completed:
            cursor.execute(
                '''
                WITH old_usage AS (
                    SELECT raw_material_id, SUM(COALESCE(actual_quantity, 0)) as rolled_back_qty
                    FROM production_material_usage
                    WHERE production_id = ?
                      AND raw_material_id IS NOT NULL
                    GROUP BY raw_material_id
                ),
                selected_bom_raw AS (
                    SELECT b.raw_material_id
                    FROM bom b
                    WHERE b.product_id = ?
                      AND b.raw_material_id IS NOT NULL
                    ORDER BY b.id DESC
                    LIMIT 1
                ),
                bom_raw_refs AS (
                    SELECT
                        rm.name as raw_name,
                        COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id)) as raw_code
                    FROM selected_bom_raw sbr
                    JOIN raw_materials rm ON rm.id = sbr.raw_material_id
                )
                SELECT
                    src.id as raw_material_id,
                    ? as quantity_per_box,
                    src.name as rm_name,
                    COALESCE(NULLIF(TRIM(src.ja_ho), ''), NULLIF(TRIM(src.car_number), ''), '') as car_number,
                    src.receiving_date,
                    (COALESCE(src.current_stock, 0) + COALESCE(ou.rolled_back_qty, 0)) as current_stock,
                    src.id as rm_id
                FROM raw_materials src
                JOIN bom_raw_refs br
                  ON (
                        COALESCE(NULLIF(TRIM(src.code), ''), printf('RM%05d', src.id)) = br.raw_code
                        OR (
                            COALESCE(NULLIF(TRIM(br.raw_name), ''), '') <> ''
                            AND COALESCE(NULLIF(TRIM(src.name), ''), '') = COALESCE(NULLIF(TRIM(br.raw_name), ''), '')
                        )
                     )
                LEFT JOIN old_usage ou ON ou.raw_material_id = src.id
                WHERE src.workplace = ?
                  AND COALESCE(NULLIF(TRIM(src.ja_ho), ''), NULLIF(TRIM(src.car_number), ''), '') <> ''
                  AND (
                        COALESCE(src.current_stock, 0) > 0
                        OR COALESCE(ou.rolled_back_qty, 0) > 0
                  )
                ORDER BY
                    CASE WHEN src.receiving_date IS NULL OR TRIM(src.receiving_date) = '' THEN 1 ELSE 0 END ASC,
                    src.receiving_date ASC,
                    src.id ASC
            ''',
                (production_id, production['product_id'], production['active_sok_per_box'], production['workplace']),
            )
        else:
            cursor.execute(
                '''
                WITH selected_bom_raw AS (
                    SELECT b.raw_material_id
                    FROM bom b
                    WHERE b.product_id = ?
                      AND b.raw_material_id IS NOT NULL
                    ORDER BY b.id DESC
                    LIMIT 1
                ),
                bom_raw_refs AS (
                    SELECT
                        rm.name as raw_name,
                        COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id)) as raw_code
                    FROM selected_bom_raw sbr
                    JOIN raw_materials rm ON rm.id = sbr.raw_material_id
                )
                SELECT
                    src.id as raw_material_id,
                    ? as quantity_per_box,
                    src.name as rm_name,
                    COALESCE(NULLIF(TRIM(src.ja_ho), ''), NULLIF(TRIM(src.car_number), ''), '') as car_number,
                    src.receiving_date,
                    src.current_stock,
                    src.id as rm_id
                FROM raw_materials src
                JOIN bom_raw_refs br
                  ON (
                        COALESCE(NULLIF(TRIM(src.code), ''), printf('RM%05d', src.id)) = br.raw_code
                        OR (
                            COALESCE(NULLIF(TRIM(br.raw_name), ''), '') <> ''
                            AND COALESCE(NULLIF(TRIM(src.name), ''), '') = COALESCE(NULLIF(TRIM(br.raw_name), ''), '')
                        )
                     )
                WHERE src.workplace = ?
                  AND COALESCE(NULLIF(TRIM(src.ja_ho), ''), NULLIF(TRIM(src.car_number), ''), '') <> ''
                  AND COALESCE(src.current_stock, 0) > 0
                ORDER BY
                    CASE WHEN src.receiving_date IS NULL OR TRIM(src.receiving_date) = '' THEN 1 ELSE 0 END ASC,
                    src.receiving_date ASC,
                    src.id ASC
            ''',
                (production['product_id'], production['active_sok_per_box'], production['workplace']),
            )


    bom_raw_items = [dict(row) for row in cursor.fetchall()]
    for item in bom_raw_items:
        item['is_temp_raw'] = 0
    # 등록모드에서 원초 재고 사용을 켰을 때 즉시 전환할 수 있도록,
    # BOM과 일치하는 작업장 보유 원초 로트 목록을 별도로 보존한다.
    register_stock_raw_items = [dict(item) for item in bom_raw_items]

    cursor.execute(
        '''
        WITH selected_bom_raw AS (
            SELECT b.raw_material_id
            FROM bom b
            WHERE b.product_id = ?
              AND b.raw_material_id IS NOT NULL
            ORDER BY b.id DESC
            LIMIT 1
        )
        SELECT
            rm.id as raw_material_id,
            ? as quantity_per_box,
            rm.name as rm_name,
            COALESCE(NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''), '') as car_number,
            rm.receiving_date,
            COALESCE(rm.current_stock, 0) as current_stock,
            rm.id as rm_id
        FROM selected_bom_raw sbr
        JOIN raw_materials rm ON rm.id = sbr.raw_material_id
        ''',
        (production['product_id'], production['active_sok_per_box']),
    )
    bom_raw_seed = cursor.fetchone()
    # 일반 생산은 현재 작업장 재고만 선택할 수 있다. BOM 원초를 작업장 확인
    # 없이 보조 카드로 추가하면 다른 작업장의 재고가 있는 것처럼 보이므로,
    # 이 fallback은 재고 비연동 등록모드에서만 허용한다.
    if bom_raw_seed and not bom_raw_items and _is_register_entry_mode(production.get('entry_mode')):
        seed_row = dict(bom_raw_seed)
        seed_raw_id = int(seed_row.get('rm_id') or 0)
        existing_raw_ids = {int(row.get('rm_id') or 0) for row in bom_raw_items if int(row.get('rm_id') or 0) > 0}
        if seed_raw_id > 0 and seed_raw_id not in existing_raw_ids:
            seed_row['is_temp_raw'] = 0
            bom_raw_items.insert(0, seed_row)

    # 등록모드의 시작점은 재고 lot 목록이 아니라 상품 BOM의 기준 원초다.
    # 사용자가 직접 추가하기 전에는 한 장의 기준 원초 카드만 보여 준다.
    # 완료된 등록모드 생산건은 위에서 production_material_usage에 저장된
    # 실제 원초 이력을 불러온다. 과거 등록건은 raw_material_id 없이
    # 코드/명칭/로트 스냅샷으로 저장된 경우가 있어, 여기서 BOM 기준 카드로
    # 바꾸면 실제 사용량이 화면에서 사라진다.
    if (
        _is_register_entry_mode(production.get('entry_mode'))
        and bom_raw_seed
        and production['status'] != done_status
    ):
        seed_row = dict(bom_raw_seed)
        seed_row['is_temp_raw'] = 0
        bom_raw_items = [seed_row]

    # 등록모드는 재고 lot 대신 이전에 수기로 등록한 이력의 자호/입고일을
    # 다음 생산 입력의 기본값으로 쓴다. 이력이 없을 때는 위 BOM 원초 정보를
    # 그대로 보여 준다.
    if _is_register_entry_mode(production.get('entry_mode')):
        for item in bom_raw_items:
            raw_id = int(item.get('rm_id') or 0)
            if raw_id <= 0:
                continue
            cursor.execute(
                '''
                SELECT
                    COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''), '') AS car_number,
                    COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), rm.receiving_date, '') AS receiving_date
                FROM production_material_usage pmu
                JOIN productions history ON history.id = pmu.production_id
                LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
                WHERE history.id <> ?
                  AND COALESCE(history.workplace, '') = ?
                  AND LOWER(COALESCE(history.entry_mode, '')) = 'register'
                  AND pmu.material_id IS NULL
                  AND pmu.component_product_id IS NULL
                  AND COALESCE(pmu.actual_quantity, 0) > 0
                  AND (
                      pmu.raw_material_id = ?
                      OR COALESCE(NULLIF(TRIM(pmu.raw_material_code_snapshot), ''), '') = (
                          SELECT COALESCE(NULLIF(TRIM(code), ''), '') FROM raw_materials WHERE id = ?
                      )
                  )
                ORDER BY history.production_date DESC, history.id DESC, pmu.id DESC
                LIMIT 1
                ''',
                (production_id, production.get('workplace') or current_workplace, raw_id, raw_id),
            )
            last_register_raw = cursor.fetchone()
            if last_register_raw:
                item['register_default_car_number'] = (last_register_raw['car_number'] or '').strip()
                item['register_default_receiving_date'] = (last_register_raw['receiving_date'] or '').strip()

    if production['status'] != '\uC644\uB8CC' or edit_completed:
        existing_raw_ids = {int(row['rm_id'] or 0) for row in bom_raw_items if row.get('rm_id')}
        cursor.execute(
            '''
            SELECT
                pmu.raw_material_id as rm_id,
                ? as quantity_per_box,
                COALESCE(rm.name, pmu.raw_material_name, '(원초)') as rm_name,
                COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), NULLIF(TRIM(rm.ja_ho), ''), NULLIF(TRIM(rm.car_number), ''), '') as car_number,
                COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), rm.receiving_date) as receiving_date,
                (
                    COALESCE(rm.current_stock, 0)
                    + CASE WHEN ? = 1 THEN SUM(COALESCE(pmu.actual_quantity, 0)) ELSE 0 END
                ) as current_stock,
                rm.id as raw_material_id,
                GROUP_CONCAT(NULLIF(TRIM(COALESCE(pmu.usage_note, '')), ''), char(31)) as usage_note
            FROM production_material_usage pmu
            LEFT JOIN raw_materials rm ON pmu.raw_material_id = rm.id
            WHERE pmu.production_id = ?
              AND pmu.raw_material_id IS NOT NULL
            GROUP BY pmu.raw_material_id, rm.id, rm.name, rm.car_number, rm.receiving_date, rm.current_stock, pmu.raw_material_name, pmu.override_car_number, pmu.override_receiving_date
            ORDER BY
                CASE WHEN rm.receiving_date IS NULL OR TRIM(rm.receiving_date) = '' THEN 1 ELSE 0 END ASC,
                rm.receiving_date ASC,
                rm.id ASC
            ''',
            (production['active_sok_per_box'], 1 if edit_completed else 0, production_id),
        )
        for row in cursor.fetchall():
            raw_id = int(row['rm_id'] or 0)
            if raw_id > 0 and raw_id not in existing_raw_ids:
                temp_row = dict(row)
                if not str(temp_row.get('car_number') or '').strip():
                    continue
                temp_row['is_temp_raw'] = 1
                bom_raw_items.append(temp_row)
                existing_raw_ids.add(raw_id)

    cursor.execute(
        '''
        SELECT
            id,
            name,
            COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) as code,
            lot,
            COALESCE(NULLIF(TRIM(ja_ho), ''), NULLIF(TRIM(car_number), ''), '-') as car_number,
            receiving_date,
            COALESCE(current_stock, 0) as current_stock,
            COALESCE(sheets_per_sok, 0) as sheets_per_sok
        FROM raw_materials
        WHERE workplace = ?
          AND COALESCE(NULLIF(TRIM(ja_ho), ''), NULLIF(TRIM(car_number), ''), '') <> ''
          AND COALESCE(current_stock, 0) > 0
        ORDER BY
            name ASC,
            CASE WHEN receiving_date IS NULL OR TRIM(receiving_date) = '' THEN 1 ELSE 0 END ASC,
            receiving_date ASC,
            id ASC
        ''',
        (production['workplace'],),
    )
    raw_change_options = [dict(row) for row in cursor.fetchall()]
    # BOM에 연결된 원초가 다른 작업장에 있거나 재고가 모두 소진된 등록모드도
    # 있다. 이 경우에는 현재 작업장에 등록된 사용 가능 원초를 선택하게 해
    # 원초만 재고 차감하는 등록모드 작업을 계속할 수 있도록 한다.
    if _is_register_entry_mode(production.get('entry_mode')) and not register_stock_raw_items:
        register_stock_raw_items = [
            {
                **item,
                'rm_id': int(item.get('id') or 0),
                'raw_material_id': int(item.get('id') or 0),
                'rm_name': item.get('name') or '원초',
                'quantity_per_box': production.get('active_sok_per_box') or 0,
                'is_temp_raw': 0,
            }
            for item in raw_change_options
            if int(item.get('id') or 0) > 0 and float(item.get('current_stock') or 0) > 0
        ]

    # ??癒?삺 ??????곷열 ?類ㅼ뵥
    register_mode = _is_register_entry_mode(production.get('entry_mode'))
    if register_mode:
        # Keep detail initialization and register saves from inserting competing usage rows.
        begin_db_transaction(conn, mode='IMMEDIATE')
    cursor.execute('SELECT COUNT(*) as count FROM production_material_usage WHERE production_id = ?', (production_id,))
    usage_count = cursor.fetchone()['count']

    active_bom_mats = []
    register_variant_groups = {}
    if usage_count > 0:
        cursor.execute(
            '''
            SELECT b.product_id, b.material_id, b.component_product_id, b.quantity_per_box,
                   m.name AS material_name, m.unit, m.code AS material_code,
                   COALESCE(m.category, '') AS material_category,
                   COALESCE(p.selected_silica_material_id, 0) AS selected_silica_material_id,
                   COALESCE(p.selected_pouch_material_id, 0) AS selected_pouch_material_id
            FROM bom b
            LEFT JOIN materials m ON m.id = b.material_id
            LEFT JOIN products p ON p.id = b.product_id
            WHERE b.product_id = ?
              AND (b.material_id IS NOT NULL OR b.component_product_id IS NOT NULL)
            ''',
            (production['product_id'],),
        )
        bom_rows = cursor.fetchall()
        if register_mode:
            register_variant_groups = _get_register_variant_groups(cursor, production_id, bom_rows)
        active_bom_mats = _filter_selected_variant_bom_rows(
            bom_rows, _register_variant_selections(register_variant_groups),
        )
        allowed_material_ids = {
            int(row.get('material_id') or 0)
            for row in active_bom_mats
            if int(row.get('material_id') or 0) > 0
        }
        allowed_material_ids.update(
            row['material_id']
            for group in register_variant_groups.values()
            for row in group['usage']
        )
        allowed_component_product_ids = {
            int(row.get('component_product_id') or 0)
            for row in active_bom_mats
            if int(row.get('component_product_id') or 0) > 0
        }
        cursor.execute(
            '''
            SELECT id, material_id, component_product_id
            FROM production_material_usage
            WHERE production_id = ?
              AND raw_material_id IS NULL
              AND (
                  material_id IS NOT NULL
                  OR component_product_id IS NOT NULL
              )
            ''',
            (production_id,),
        )
        stale_usage_ids = []
        for usage_row in cursor.fetchall():
            usage_material_id = int(usage_row['material_id'] or 0)
            usage_component_product_id = int(usage_row['component_product_id'] or 0)
            if usage_material_id > 0:
                if usage_material_id not in allowed_material_ids:
                    stale_usage_ids.append(int(usage_row['id']))
                continue
            if usage_component_product_id > 0 and usage_component_product_id not in allowed_component_product_ids:
                stale_usage_ids.append(int(usage_row['id']))
        # Preserve completed usage for inventory rollback.
        if stale_usage_ids and production['status'] != done_status:
            stale_placeholders = ','.join(['?'] * len(stale_usage_ids))
            cursor.execute(
                f'DELETE FROM production_register_material_lots WHERE production_usage_id IN ({stale_placeholders})',
                stale_usage_ids,
            )
            cursor.execute(
                f'DELETE FROM production_material_usage WHERE id IN ({stale_placeholders})',
                stale_usage_ids,
            )
        cursor.execute(
            '''
            SELECT material_id, component_product_id
            FROM production_material_usage
            WHERE production_id = ?
              AND (
                  material_id IS NOT NULL
                  OR component_product_id IS NOT NULL
              )
            ''',
            (production_id,),
        )
        existing_usage_keys = {
            (
                int(row['material_id'] or 0),
                int(row['component_product_id'] or 0),
            )
            for row in cursor.fetchall()
        }
        missing_bom_mats = [
            bom
            for bom in active_bom_mats
            if (
                int(bom.get('material_id') or 0),
                int(bom.get('component_product_id') or 0),
            ) not in existing_usage_keys
        ]
        if missing_bom_mats and (production['status'] != done_status or edit_completed):
            planned = float((production.get('actual_boxes') if edit_completed else None) or production['planned_boxes'] or 0)
            for bom in missing_bom_mats:
                expected_qty = math.ceil(float(bom['quantity_per_box'] or 0) * planned * 100) / 100
                cursor.execute(
                    '''
                    INSERT INTO production_material_usage
                    (production_id, material_id, component_product_id, raw_material_name, expected_quantity)
                    VALUES (?, ?, ?, NULL, ?)
                    ''',
                    (production_id, bom.get('material_id'), bom.get('component_product_id'), expected_qty),
                )

    # ??癒?삺 ?????깆뵠 ??곸몵筌?BOM 疫꿸퀡而??곗쨮 ?癒?짗 ??밴쉐 (??癒?삺筌? ?癒?겧??????癒? ?醫뤾문)
    if usage_count == 0 and production:
        planned = float(production['planned_boxes'])

        cursor.execute(
            '''
            SELECT b.*, m.name as material_name, m.unit, m.code AS material_code,
                   m.category AS material_category,
                   cp.name as component_product_name,
                   cp.code as component_product_code,
                   b.product_id,
                   COALESCE(p.selected_silica_material_id, 0) AS selected_silica_material_id,
                   COALESCE(p.selected_pouch_material_id, 0) AS selected_pouch_material_id
            FROM bom b
            LEFT JOIN materials m ON b.material_id = m.id
            LEFT JOIN products cp ON cp.id = b.component_product_id
            JOIN products p ON p.id = b.product_id
            WHERE b.product_id = ?
        ''',
            (production['product_id'],),
        )
        bom_rows = cursor.fetchall()
        if register_mode:
            register_variant_groups = _get_register_variant_groups(cursor, production_id, bom_rows)
        bom_mats = _filter_selected_variant_bom_rows(bom_rows)

        for bom in bom_mats:
            exact_qty = float(bom['quantity_per_box']) * planned
            expected_qty = math.ceil(exact_qty * 100) / 100
            cursor.execute(
                '''
                INSERT INTO production_material_usage 
                (production_id, material_id, component_product_id, raw_material_name, expected_quantity)
                VALUES (?, ?, ?, NULL, ?)
            ''',
                (production_id, bom.get('material_id'), bom.get('component_product_id'), expected_qty),
            )

    # ??癒?삺 ??????곷열 鈺곌퀬??
    cursor.execute(
        '''
        SELECT pmu.*, 
               COALESCE(pmu.raw_material_name, cp.name, m.name) as material_name,
               COALESCE(cp.code, m.code, '') as material_code,
               CASE
                   WHEN pmu.component_product_id IS NOT NULL THEN 'EA'
                   ELSE COALESCE(m.unit, '-')
               END as unit,
               CASE
                   WHEN pmu.component_product_id IS NOT NULL THEN '반제품'
                   ELSE COALESCE(m.category, '원초')
               END as category,
               pmu.component_product_id,
               cp.name as component_product_name,
               cp.code as component_product_code,
               COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), '') as override_receiving_date,
               COALESCE(NULLIF(TRIM(pmu.override_expiry_date), ''), '') as override_expiry_date,
               COALESCE(NULLIF(TRIM(pmu.override_manufacture_date), ''), '') as override_manufacture_date,
               COALESCE(NULLIF(TRIM(pmu.override_car_number), ''), '') as override_car_number
        FROM production_material_usage pmu
        LEFT JOIN materials m ON pmu.material_id = m.id
        LEFT JOIN products cp ON pmu.component_product_id = cp.id
        WHERE pmu.production_id = ?
        ORDER BY category, material_name
    ''',
        (production_id,),
    )
    material_usage = [dict(row) for row in cursor.fetchall()]
    conn.commit()
    if production['status'] == done_status and usage_count > 0:
        # A removed BOM row with no recorded use is only an obsolete estimate.
        # Keep actual usage visible as part of the completed production history.
        material_usage = _hide_unused_removed_bom_usage(material_usage, stale_usage_ids)
    if edit_completed and production['status'] == done_status and active_bom_mats:
        boxes = float(production.get('actual_boxes') or production.get('planned_boxes') or 0)
        bom_expected = {
            (int(bom.get('material_id') or 0), int(bom.get('component_product_id') or 0)):
                math.ceil(float(bom.get('quantity_per_box') or 0) * boxes * 100) / 100
            for bom in active_bom_mats
        }
        # Keep previously recorded actual usage intact; refresh the displayed BOM
        # requirement for matching items. Multi-row register usages are left to
        # their existing allocation logic.
        usage_by_key = defaultdict(list)
        for row in material_usage:
            key = (int(row.get('material_id') or 0), int(row.get('component_product_id') or 0))
            if key in bom_expected:
                usage_by_key[key].append(row)
        for key, rows in usage_by_key.items():
            if len(rows) == 1:
                rows[0]['expected_quantity'] = bom_expected[key]
                actual = rows[0].get('actual_quantity')
                if actual is not None:
                    rows[0]['loss_quantity'] = round(float(actual) - bom_expected[key], 4)
                    rows[0]['yield_rate'] = round(bom_expected[key] / float(actual) * 100, 2) if float(actual) > 0 and bom_expected[key] > 0 else None
    if _is_register_entry_mode(production.get('entry_mode')) and material_usage:
        usage_ids = [int(row['id']) for row in material_usage if row.get('id') is not None]
        register_lots_by_usage = {}
        if usage_ids:
            placeholders = ','.join(['?'] * len(usage_ids))
            cursor.execute(
                f'''
                SELECT production_usage_id, quantity, receiving_date, manufacture_date, expiry_date, deferred
                FROM production_register_material_lots
                WHERE production_usage_id IN ({placeholders})
                ORDER BY production_usage_id, id
                ''',
                usage_ids,
            )
            for lot in cursor.fetchall():
                register_lots_by_usage.setdefault(int(lot['production_usage_id']), []).append(dict(lot))
        for row in material_usage:
            row['register_lots'] = register_lots_by_usage.get(int(row['id']), [])
    current_workplace = production_workplace or viewer_workplace
    # 라이트 생산 모드는 기능을 다시 공개할 때까지 일시적으로 숨긴다.
    # 이전에 저장된 작업장 설정이 있어도 상세 화면은 일반 관리 방식으로 연다.
    material_management_disabled = False
    register_variant_groups = {
        category: group for category, group in register_variant_groups.items()
        if len(group['usage']) <= 1
    }
    if not (
        has_workplace_access
        and (production['status'] != done_status or edit_completed)
        and get_effective_user_role(session['user'], viewer_workplace) in ('admin', 'production')
    ):
        register_variant_groups = {}
    variant_items = {
        material_id: (category, bom)
        for category, group in register_variant_groups.items()
        for material_id, bom in group['options'].items()
    }
    existing_material_ids = {row['material_id'] for row in material_usage}
    variant_usage = [
        {
            'id': -material_id,
            'material_id': material_id,
            'material_name': bom['material_name'],
            'material_code': bom['material_code'],
            'category': category,
            'unit': bom['unit'] or '-',
            'expected_quantity': math.ceil(float(bom['quantity_per_box'] or 0) * quantity_basis_boxes * 100) / 100,
        }
        for material_id, (category, bom) in variant_items.items()
        if material_id not in existing_material_ids
    ]
    display_usage = material_usage + variant_usage
    workplace_stock_map = {}
    material_ids = [int(row['material_id']) for row in display_usage if row.get('material_id')]
    component_product_ids = [
        int(row.get('component_product_id') or 0)
        for row in material_usage
        if int(row.get('component_product_id') or 0) > 0
    ]
    location_ids = _get_inventory_location_ids(cursor, current_workplace)
    if material_ids and location_ids:
        placeholders = ','.join(['?'] * len(material_ids))
        loc_placeholders = ','.join(['?'] * len(location_ids))
        cursor.execute(
            f'''
            SELECT
                ml.material_id,
                COALESCE(SUM(b.qty), 0) as workplace_stock
            FROM material_lots ml
            JOIN inv_material_lot_balances b
              ON b.material_lot_id = ml.id
             AND COALESCE(b.qty, 0) > 0
            WHERE ml.material_id IN ({placeholders})
              AND COALESCE(ml.is_disposed, 0) = 0
              AND b.location_id IN ({loc_placeholders})
            GROUP BY ml.material_id
            ''',
            [*material_ids, *location_ids],
        )
        workplace_stock_map = {
            int(row['material_id']): float(row['workplace_stock'] or 0)
            for row in cursor.fetchall()
            if int(row['material_id'] or 0) > 0
        }
    component_stock_map = {}
    if component_product_ids:
        placeholders = ','.join(['?'] * len(component_product_ids))
        cursor.execute(
            f'''
            SELECT product_id, COALESCE(current_stock, 0) AS current_stock
            FROM product_stocks
            WHERE workplace = ?
              AND product_id IN ({placeholders})
            ''',
            [current_workplace, *component_product_ids],
        )
        component_stock_map = {
            int(row['product_id']): float(row['current_stock'] or 0)
            for row in cursor.fetchall()
            if int(row['product_id'] or 0) > 0
        }
    # 세트 완제품 조립은 일반 상품 재고가 아니라 해당 세트에서 생산 완료된
    # 반제품에서 기존 조립 사용량을 제외한 수량을 사용한다. 일반 product_stocks는
    # 세트 반제품 생산 이력과 동기화되지 않을 수 있어 조립 상세의 재고와 달라진다.
    set_schedule_id = int(production.get('set_schedule_id') or 0)
    set_schedule_item_id = int(production.get('set_schedule_item_id') or 0)
    if set_schedule_id > 0 and set_schedule_item_id == 0 and component_product_ids:
        set_component_stock_map = _get_set_schedule_component_remaining_stock(cursor, set_schedule_id)
        for component_product_id in component_product_ids:
            if component_product_id in set_component_stock_map:
                component_stock_map[component_product_id] = max(
                    float(set_component_stock_map[component_product_id] or 0),
                    0.0,
                )
    for row in display_usage:
        row['base_sort_key'] = _get_production_material_sort_key(row)
        material_id = row.get('material_id')
        component_product_id = row.get('component_product_id')
        if material_id:
            row['current_stock'] = float(workplace_stock_map.get(int(material_id), 0.0) or 0.0)
            gap = _get_material_info_gap(cursor, int(material_id), row.get('category'), current_workplace)
            row['lot_info_gap'] = gap
            row['has_lot_info_gap'] = bool(gap)
        elif component_product_id:
            row['current_stock'] = float(component_stock_map.get(int(component_product_id), 0.0) or 0.0)
            row['lot_info_gap'] = None
            row['has_lot_info_gap'] = False
        else:
            row['current_stock'] = 0.0
            row['lot_info_gap'] = None
            row['has_lot_info_gap'] = False
        row['display_receiving_date'] = row.get('override_receiving_date') or ''
        row['display_expiry_date'] = row.get('override_expiry_date') or ''

    # 동일 부자재/포장재의 최근 등록모드 lot 정보를 다음 등록 입력의 기본값으로
    # 제안한다. 현재 생산건에 이미 입력한 값이 있으면 그 값을 우선한다.
    if _is_register_entry_mode(production.get('entry_mode')):
        for row in display_usage:
            material_id = int(row.get('material_id') or 0)
            if material_id <= 0:
                continue
            cursor.execute(
                '''
                SELECT
                    COALESCE(NULLIF(TRIM(pmu.override_receiving_date), ''), '') AS receiving_date,
                    COALESCE(NULLIF(TRIM(pmu.override_expiry_date), ''), '') AS expiry_date,
                    COALESCE(NULLIF(TRIM(pmu.override_manufacture_date), ''), '') AS manufacture_date,
                    COALESCE(pmu.register_lot_deferred, 0) AS lot_deferred
                FROM production_material_usage pmu
                JOIN productions history ON history.id = pmu.production_id
                WHERE history.id <> ?
                  AND COALESCE(history.workplace, '') = ?
                  AND LOWER(COALESCE(history.entry_mode, '')) = 'register'
                  AND pmu.material_id = ?
                  AND COALESCE(pmu.actual_quantity, 0) > 0
                ORDER BY history.production_date DESC, history.id DESC, pmu.id DESC
                LIMIT 1
                ''',
                (production_id, current_workplace, material_id),
            )
            last_register_lot = cursor.fetchone()
            if last_register_lot:
                row['register_default_receiving_date'] = (last_register_lot['receiving_date'] or '').strip()
                row['register_default_expiry_date'] = (last_register_lot['expiry_date'] or '').strip()
                row['register_default_manufacture_date'] = (last_register_lot['manufacture_date'] or '').strip()
                row['register_default_lot_deferred'] = bool(last_register_lot['lot_deferred'])

    detail_material_usage = material_usage
    if _is_register_entry_mode(production.get('entry_mode')):
        grouped_material_usage = {}
        for row in display_usage:
            material_id = int(row.get('material_id') or 0)
            component_product_id = int(row.get('component_product_id') or 0)
            group_key = None
            if material_id > 0:
                group_key = f'material:{material_id}'
            elif component_product_id > 0:
                group_key = f'component:{component_product_id}'
            if not group_key:
                continue
            entry = grouped_material_usage.get(group_key)
            if not entry:
                entry = dict(row)
                entry['expected_quantity'] = 0.0
                entry['actual_quantity'] = 0.0
                entry['loss_quantity'] = 0.0
                entry['yield_rate'] = None
                entry['aggregate_count'] = 0
                entry['source_ids'] = []
                entry['has_lot_info_gap'] = False
                entry['lot_info_gap'] = None
                grouped_material_usage[group_key] = entry
            expected_qty = _coerce_float(row.get('expected_quantity'))
            actual_qty = _coerce_float(row.get('actual_quantity'))
            entry['expected_quantity'] += expected_qty
            entry['actual_quantity'] += actual_qty
            entry['aggregate_count'] += 1
            if row.get('id') is not None:
                entry['source_ids'].append(row.get('id'))
            if row.get('base_sort_key') is not None:
                entry['base_sort_key'] = min(entry.get('base_sort_key', row.get('base_sort_key')), row.get('base_sort_key'))
        for entry in grouped_material_usage.values():
            expected_qty = round(_coerce_float(entry.get('expected_quantity')), 4)
            actual_qty = round(_coerce_float(entry.get('actual_quantity')), 4)
            entry['expected_quantity'] = expected_qty
            entry['actual_quantity'] = actual_qty
            entry['loss_quantity'] = round(actual_qty - expected_qty, 4)
            entry['yield_rate'] = round(expected_qty / actual_qty * 100, 2) if actual_qty > 0 and expected_qty > 0 else None
            if entry.get('material_id') in variant_items:
                material_id = entry['material_id']
                category, bom = variant_items[material_id]
                entry['id'] = -material_id
                entry['variant_category'] = category
                entry['variant_selected'] = register_variant_groups[category]['selected'] == material_id
                entry['variant_quantity_per_box'] = float(bom['quantity_per_box'] or 0)
        raw_usage_rows = [
            dict(row)
            for row in material_usage
            if int(row.get('material_id') or 0) <= 0 and int(row.get('component_product_id') or 0) <= 0
        ]
        detail_material_usage = raw_usage_rows + sorted(
            grouped_material_usage.values(),
            key=lambda item: (
                item.get('base_sort_key') if item.get('base_sort_key') is not None else 999,
                item.get('material_name') or '',
                item.get('id') or 0,
            ),
        )

    raw_saved_map = {}
    for row in material_usage:
        is_raw_usage = (
            int(row.get('material_id') or 0) <= 0
            and int(row.get('component_product_id') or 0) <= 0
        )
        if is_raw_usage and row['actual_quantity'] is not None:
            # Completed register-mode rows may use the same raw-material master
            # record for several manually entered lots.  Keep their saved usage
            # rows separate; otherwise every lot receives the combined quantity
            # and the total/yield is counted more than once on reload.
            raw_key = (
                int(row['id'])
                if production['status'] == done_status and _is_register_entry_mode(production.get('entry_mode'))
                else (int(row['raw_material_id'] or 0) or -int(row['id']))
            )
            entry = raw_saved_map.setdefault(raw_key, {'qty': 0, 'note': '', 'car_number': '', 'receiving_date': ''})
            entry['qty'] = float(entry.get('qty') or 0) + float(row['actual_quantity'] or 0)
            if row.get('usage_note'):
                entry['note'] = row.get('usage_note') or ''
            if row.get('override_car_number'):
                entry['car_number'] = row.get('override_car_number') or ''
            if row.get('override_receiving_date'):
                entry['receiving_date'] = row.get('override_receiving_date') or ''

    total_raw_selected_qty = round(
        sum(float(item.get('qty') or 0) for item in raw_saved_map.values()),
        4,
    )
    # A finished production record is an historical record.  Its requirement
    # must therefore come from the usage rows saved at completion, not from
    # the product's current sok-per-box setting (which may later be changed or
    # removed).  This also keeps the total aligned with the saved raw lots.
    saved_raw_need_qty = round(
        sum(
            _coerce_float(row.get('expected_quantity'))
            for row in material_usage
            if int(row.get('material_id') or 0) <= 0
            and int(row.get('component_product_id') or 0) <= 0
        ),
        4,
    )
    calculated_raw_need_qty = round(
        float(production.get('active_sok_per_box') or 0)
        * float(production.get('actual_boxes') or production.get('planned_boxes') or 0),
        4,
    )
    total_raw_need_qty = (
        saved_raw_need_qty
        if production['status'] == done_status and saved_raw_need_qty > 0
        else calculated_raw_need_qty
    )
    total_raw_remain_qty = round(total_raw_need_qty - total_raw_selected_qty, 4)
    total_raw_yield_rate = (
        round((total_raw_need_qty / total_raw_selected_qty) * 100, 1)
        if total_raw_selected_qty > 0 and total_raw_need_qty > 0
        else None
    )
    total_raw_selected_display = _format_display_quantity(total_raw_selected_qty)
    total_raw_need_display = f'{total_raw_need_qty:,.1f}'

    cursor.execute(
        '''
        SELECT note_text
        FROM (
            SELECT TRIM(personnel_note) as note_text, MAX(id) as latest_id
            FROM productions
            WHERE workplace = ?
              AND COALESCE(TRIM(personnel_note), '') != ''
              AND NOT EXISTS (
                  SELECT 1
                  FROM production_personnel_note_hidden hidden
                  WHERE hidden.workplace = productions.workplace
                    AND hidden.note_text = TRIM(productions.personnel_note)
              )
            GROUP BY TRIM(personnel_note)
        )
        ORDER BY latest_id DESC
        LIMIT 8
        ''',
        (current_workplace,),
    )
    personnel_note_suggestions = [row['note_text'] for row in cursor.fetchall() if row['note_text']]

    for item in bom_raw_items:
        try:
            item['current_stock'] = float(item.get('current_stock') or 0)
        except (TypeError, ValueError):
            item['current_stock'] = 0.0
        try:
            item['quantity_per_box'] = float(item.get('quantity_per_box') or 0)
        except (TypeError, ValueError):
            item['quantity_per_box'] = 0.0

    raw_checksheet_options = []
    seen_raw_ids = set()
    if _is_register_entry_mode(production.get('entry_mode')):
        def _resolve_legacy_register_raw_id(row):
            """Find the lot for register-mode rows saved before raw_material_id was retained."""
            raw_code = (row.get('raw_material_code_snapshot') or '').strip()
            raw_name = (row.get('raw_material_name') or '').strip()
            if not raw_code and not raw_name:
                return 0

            receiving_date = (row.get('override_receiving_date') or '').strip()
            car_number = (row.get('override_car_number') or '').strip()
            cursor.execute(
                '''
                SELECT id
                FROM raw_materials
                WHERE workplace = ?
                  AND (
                      (? <> '' AND COALESCE(NULLIF(TRIM(code), ''), '') = ?)
                      OR (? <> '' AND COALESCE(NULLIF(TRIM(name), ''), '') = ?)
                  )
                ORDER BY
                    CASE WHEN ? <> '' AND receiving_date = ? THEN 0 ELSE 1 END,
                    CASE WHEN ? <> '' AND COALESCE(NULLIF(TRIM(ja_ho), ''), NULLIF(TRIM(car_number), ''), '') = ? THEN 0 ELSE 1 END,
                    id DESC
                LIMIT 1
                ''',
                (
                    production.get('workplace') or current_workplace,
                    raw_code, raw_code,
                    raw_name, raw_name,
                    receiving_date, receiving_date,
                    car_number, car_number,
                ),
            )
            matched = cursor.fetchone()
            return int(matched['id'] or 0) if matched else 0

        seen_raw_lot_keys = set()
        for row in material_usage:
            raw_id = int(row.get('raw_material_id') or 0)
            if raw_id <= 0:
                raw_id = _resolve_legacy_register_raw_id(row)
            if raw_id <= 0:
                continue
            used_qty = float(row.get('actual_quantity') or 0)
            if production['status'] == '\uC644\uB8CC' and used_qty <= 0:
                continue
            receiving_date = (row.get('override_receiving_date') or row.get('display_receiving_date') or '').strip()
            car_number = (row.get('override_car_number') or '').strip()
            lot_key = (receiving_date, car_number) if receiving_date or car_number else (f'id:{raw_id}', '')
            if lot_key in seen_raw_lot_keys:
                continue
            seen_raw_lot_keys.add(lot_key)
            raw_checksheet_options.append(
                {
                    'id': raw_id,
                    'name': row.get('material_name') or row.get('raw_material_name') or '',
                    'car_number': car_number,
                    'receiving_date': receiving_date,
                    'url': url_for(
                        'materials.raw_material_checksheet_preview',
                        raw_material_id=raw_id,
                        production_id=production_id,
                        lot_receiving_date=receiving_date,
                        lot_car_number=car_number,
                    ),
                }
            )
    else:
        for rm in bom_raw_items:
            raw_id = int(rm['rm_id'] or 0)
            if raw_id <= 0 or raw_id in seen_raw_ids:
                continue
            saved_entry = raw_saved_map.get(raw_id) or {}
            used_qty = float(saved_entry.get('qty') or 0)
            if production['status'] == '\uC644\uB8CC' and used_qty <= 0:
                continue
            seen_raw_ids.add(raw_id)
            raw_checksheet_options.append(
                {
                    'id': raw_id,
                    'name': rm['rm_name'] or '',
                    'car_number': rm['car_number'] or '',
                    'receiving_date': rm['receiving_date'] or '',
                    'url': url_for('materials.raw_material_checksheet_preview', raw_material_id=raw_id, production_id=production_id),
                }
            )
        for row in material_usage:
            raw_id = int(row.get('raw_material_id') or 0)
            if raw_id <= 0 or raw_id in seen_raw_ids:
                continue
            used_qty = float(row.get('actual_quantity') or 0)
            if production['status'] == '\uC644\uB8CC' and used_qty <= 0:
                continue
            seen_raw_ids.add(raw_id)
            raw_checksheet_options.append(
                {
                    'id': raw_id,
                    'name': row.get('material_name') or row.get('raw_material_name') or '',
                    'car_number': row.get('override_car_number') or '',
                    'receiving_date': row.get('override_receiving_date') or '',
                    'url': url_for('materials.raw_material_checksheet_preview', raw_material_id=raw_id, production_id=production_id),
                }
            )

    material_scope = 'yemat'
    for row in material_usage:
        code = (row.get('material_code') or '').strip().upper()
        if '_S' in code:
            material_scope = 'sinan'
            break

    material_checksheet_url = url_for(
        'printouts.material_checksheet_preview',
        date=production['production_date'],
        scope=material_scope,
        production_id=production_id,
    )
    packaging_checksheet_url = url_for(
        'printouts.packaging_checksheet_preview',
        date=production['production_date'],
        production_id=production_id,
    )

    conn_context.__exit__(None, None, None)

    return render_template(
        'production_detail.html',
        user=session['user'],
        production=production,
        auto_open_plan_edit=request.args.get('plan_edit') == '1',
        viewer_workplace=viewer_workplace,
        has_workplace_access=has_workplace_access,
        material_usage=material_usage,
        detail_material_usage=detail_material_usage,
        register_variant_groups=register_variant_groups,
        material_management_disabled=material_management_disabled,
        material_management_mode_feature_enabled=False,
        bom_raw_items=bom_raw_items,
        register_stock_raw_items=register_stock_raw_items,
        calculated_expiry_date=calculated_expiry_date,
        raw_saved_map=raw_saved_map,
        expiry_rows=expiry_rows,
        expiry_visible_count=expiry_visible_count,
        total_raw_selected_qty=total_raw_selected_qty,
        total_raw_need_qty=total_raw_need_qty,
        total_raw_remain_qty=total_raw_remain_qty,
        total_raw_yield_rate=total_raw_yield_rate,
        total_raw_selected_display=total_raw_selected_display,
        total_raw_need_display=total_raw_need_display,
        material_shortage_popup=material_shortage_popup,
        personnel_note_suggestions=personnel_note_suggestions,
        raw_checksheet_options=raw_checksheet_options,
        raw_change_options=raw_change_options,
        raw_change_options_json=json.dumps(raw_change_options, ensure_ascii=False),
        material_checksheet_url=material_checksheet_url,
        packaging_checksheet_url=packaging_checksheet_url,
    )


@bp.route('/production/<int:production_id>/edit', methods=['GET', 'POST'])
@role_required('production')
def edit_production_plan(production_id):
    conn_context = db_connection()
    conn = conn_context.__enter__()
    cursor = conn.cursor()

    cursor.execute(
        '''
        SELECT pr.*, p.name as product_name,
               COALESCE(ps.line, '') as line,
               COALESCE(ps.line_usage_disabled, pr.line_usage_disabled, 0) as schedule_line_usage_disabled
        FROM productions pr
        LEFT JOIN products p ON p.id = pr.product_id
        LEFT JOIN production_schedules ps ON ps.id = pr.schedule_id
        WHERE pr.id = ?
        ''',
        (production_id,),
    )
    production = cursor.fetchone()

    if not production:
        conn.close()
        return redirect(url_for('production.production_list'))

    production = dict(production)
    production['status'] = _normalize_production_status(production.get('status'))
    done_status = _normalize_production_status('\uC644\uB8CC')
    current_workplace = (get_workplace() or session.get('workplace') or '').strip()
    production_workplace = _get_effective_production_workplace(cursor, production)
    if not _has_production_workplace_access(current_workplace, production_workplace):
        conn_context.__exit__(None, None, None)
        return redirect(url_for('production.production_detail', production_id=production_id))

    if production['status'] == done_status:
        conn.close()
        return redirect(url_for('production.production_detail', production_id=production_id))

    if request.method == 'POST':
        production_date = (request.form.get('production_date') or '').strip()
        planned_boxes_raw = (request.form.get('planned_boxes') or '').strip()
        note = (request.form.get('note') or '').strip()
        production_lines = [item.strip() for item in request.form.getlist('production_lines') if item.strip()]
        line_usage_disabled = _parse_line_usage_form(request.form)
        production_lines_str = '' if line_usage_disabled else ','.join(dict.fromkeys(production_lines))

        if not production_date or not planned_boxes_raw:
            conn.close()
            return "<script>alert('?앹궛?쇨낵 怨꾪쉷 ?앹궛 諛뺤뒪 ?섎? ?낅젰?댁＜?몄슂.');history.back();</script>", 400

        if not line_usage_disabled and not production_lines:
            conn.close()
            return "<script>alert('?앹궛 ?쇱씤???섎굹 ?댁긽 ?좏깮?댁＜?몄슂.');history.back();</script>", 400

        try:
            planned_boxes = float(planned_boxes_raw)
        except ValueError:
            conn.close()
            return "<script>alert('怨꾪쉷 ?앹궛 諛뺤뒪 ?섎? ?レ옄濡??낅젰?댁＜?몄슂.');history.back();</script>", 400

        if planned_boxes <= 0:
            conn.close()
            return "<script>alert('怨꾪쉷 ?앹궛 諛뺤뒪 ?섎뒗 0蹂대떎 而ㅼ빞 ?⑸땲??');history.back();</script>", 400

        before_production = dict(production)

        cursor.execute(
            '''
            UPDATE productions
            SET production_date = ?,
                planned_boxes = ?,
                note = ?,
                line_usage_disabled = ?
            WHERE id = ?
            ''',
            (production_date, planned_boxes, note, 1 if line_usage_disabled else 0, production_id),
        )

        schedule_before = None
        if production.get('schedule_id'):
            cursor.execute('SELECT * FROM production_schedules WHERE id = ?', (production['schedule_id'],))
            schedule_row = cursor.fetchone()
            if schedule_row:
                schedule_before = dict(schedule_row)
                cursor.execute(
                    '''
                    UPDATE production_schedules
                    SET scheduled_date = ?,
                        planned_boxes = ?,
                        note = ?,
                        line = ?,
                        line_usage_disabled = ?
                    WHERE id = ?
                    ''',
                    (production_date, planned_boxes, note, production_lines_str, 1 if line_usage_disabled else 0, production['schedule_id']),
                )

        cursor.execute(
            '''
            SELECT b.product_id, b.material_id, b.component_product_id, b.quantity_per_box,
                   COALESCE(m.category, '') AS material_category,
                   COALESCE(p.selected_silica_material_id, 0) AS selected_silica_material_id,
                   COALESCE(p.selected_pouch_material_id, 0) AS selected_pouch_material_id
            FROM bom b
            LEFT JOIN materials m ON m.id = b.material_id
            LEFT JOIN products p ON p.id = b.product_id
            WHERE b.product_id = ?
              AND (b.material_id IS NOT NULL OR b.component_product_id IS NOT NULL)
            ''',
            (production['product_id'],),
        )
        bom_rows = cursor.fetchall()
        variant_groups = (
            _get_register_variant_groups(cursor, production_id, bom_rows)
            if _is_register_entry_mode(production.get('entry_mode')) else {}
        )
        for bom in _filter_selected_variant_bom_rows(bom_rows, _register_variant_selections(variant_groups)):
            expected_qty = math.ceil(float(bom['quantity_per_box'] or 0) * planned_boxes * 100) / 100
            if bom.get('material_id'):
                cursor.execute(
                    '''
                    UPDATE production_material_usage
                    SET expected_quantity = ?
                    WHERE production_id = ?
                      AND material_id = ?
                    ''',
                    (expected_qty, production_id, bom['material_id']),
                )
            elif bom.get('component_product_id'):
                cursor.execute(
                    '''
                    UPDATE production_material_usage
                    SET expected_quantity = ?
                    WHERE production_id = ?
                      AND component_product_id = ?
                    ''',
                    (expected_qty, production_id, bom['component_product_id']),
                )
            if cursor.rowcount:
                continue
            cursor.execute(
                '''
                INSERT INTO production_material_usage
                (production_id, material_id, component_product_id, raw_material_name, expected_quantity)
                VALUES (?, ?, ?, NULL, ?)
                ''',
                (
                    production_id,
                    bom.get('material_id'),
                    bom.get('component_product_id'),
                    expected_qty,
                ),
            )

        audit_log(
            conn,
            'update',
            'production',
            production_id,
            {
                'action': 'update_plan',
                'before': {
                    'production_date': before_production.get('production_date'),
                    'planned_boxes': before_production.get('planned_boxes'),
                    'note': before_production.get('note'),
                    'line': before_production.get('line'),
                },
                'after': {
                    'production_date': production_date,
                    'planned_boxes': planned_boxes,
                    'note': note,
                    'line': production_lines_str,
                    'line_usage_disabled': line_usage_disabled,
                },
            },
        )

        if production.get('schedule_id') and schedule_before:
            audit_log(
                conn,
                'update',
                'production_schedule',
                production['schedule_id'],
                {
                    'action': 'sync_from_production_plan_edit',
                    'before': {
                        'scheduled_date': schedule_before.get('scheduled_date'),
                        'planned_boxes': schedule_before.get('planned_boxes'),
                        'note': schedule_before.get('note'),
                    },
                    'after': {
                        'scheduled_date': production_date,
                        'planned_boxes': planned_boxes,
                        'note': note,
                        'line': production_lines_str,
                    },
                    'production_id': production_id,
                },
            )

        _resync_export_schedule_for_production(conn, cursor, production_id, preserve_current_plan=True)
        conn.commit()
        conn.close()
        return redirect(url_for('production.production_detail', production_id=production_id))

    conn_context.__exit__(None, None, None)
    return render_template('production_edit.html', user=session['user'], production=production)


@bp.route('/production/<int:production_id>/enable-register-mode', methods=['POST'])
@role_required('production')
def enable_production_register_mode(production_id):
    """Switch a planned production to history-only entry mode before completion."""
    conn = get_db()
    cursor = conn.cursor()
    try:
        begin_db_transaction(conn, mode='IMMEDIATE')
        cursor.execute('SELECT * FROM productions WHERE id = ?', (production_id,))
        production = cursor.fetchone()
        if not production:
            rollback_db(conn)
            return redirect(url_for('production.production_list'))

        production = dict(production)
        current_workplace = (get_workplace() or session.get('workplace') or '').strip()
        production_workplace = _get_effective_production_workplace(cursor, production)
        if not _has_production_workplace_access(current_workplace, production_workplace):
            rollback_db(conn)
            return redirect(url_for('production.production_detail', production_id=production_id))
        if _normalize_production_status(production.get('status')) == _normalize_production_status('완료'):
            rollback_db(conn)
            return "<script>alert('완료된 생산건은 등록모드로 전환할 수 없습니다.'); window.history.back();</script>", 400

        if not _is_register_entry_mode(production.get('entry_mode')):
            cursor.execute('UPDATE productions SET entry_mode = ? WHERE id = ?', ('register', production_id))
            audit_log(
                conn, 'update', 'production', production_id,
                {
                    'action': 'enable_register_mode_from_detail',
                    'before_entry_mode': _normalize_production_entry_mode(production.get('entry_mode')),
                    'after_entry_mode': 'register',
                    'stock_impact': 'none',
                },
            )
        commit_db(conn)
    except Exception:
        rollback_db(conn)
        raise
    finally:
        conn.close()
    return redirect(url_for('production.production_detail', production_id=production_id))


@bp.route('/production/<int:production_id>/cancel-register-mode', methods=['POST'])
@role_required('production')
def cancel_production_register_mode(production_id):
    """Return one planned production detail from register mode to normal stock mode."""
    conn = get_db()
    cursor = conn.cursor()
    try:
        begin_db_transaction(conn, mode='IMMEDIATE')
        cursor.execute('SELECT * FROM productions WHERE id = ?', (production_id,))
        production = cursor.fetchone()
        if not production:
            rollback_db(conn)
            return redirect(url_for('production.production_list'))

        production = dict(production)
        current_workplace = (get_workplace() or session.get('workplace') or '').strip()
        production_workplace = _get_effective_production_workplace(cursor, production)
        if not _has_production_workplace_access(current_workplace, production_workplace):
            rollback_db(conn)
            return redirect(url_for('production.production_detail', production_id=production_id))
        if _normalize_production_status(production.get('status')) == _normalize_production_status('완료'):
            rollback_db(conn)
            return "<script>alert('완료된 등록모드 생산건은 취소할 수 없습니다.'); window.history.back();</script>", 400

        if _is_register_entry_mode(production.get('entry_mode')):
            cursor.execute('UPDATE productions SET entry_mode = ? WHERE id = ?', ('standard', production_id))
            audit_log(
                conn, 'update', 'production', production_id,
                {
                    'action': 'cancel_register_mode_from_detail',
                    'before_entry_mode': 'register',
                    'after_entry_mode': 'standard',
                    'stock_impact': 'normal_on_next_save',
                },
            )
        commit_db(conn)
    except Exception:
        rollback_db(conn)
        raise
    finally:
        conn.close()
    return redirect(url_for('production.production_detail', production_id=production_id))


@bp.route('/production/<int:production_id>/toggle-register-raw-stock', methods=['POST'])
@role_required('production')
def toggle_register_raw_stock(production_id):
    """Toggle real raw-lot inventory use for one unfinished register-mode production."""
    conn = get_db()
    cursor = conn.cursor()
    try:
        begin_db_transaction(conn, mode='IMMEDIATE')
        cursor.execute('SELECT * FROM productions WHERE id = ?', (production_id,))
        production = cursor.fetchone()
        if not production:
            rollback_db(conn)
            return redirect(url_for('production.production_list'))

        production = dict(production)
        current_workplace = (get_workplace() or session.get('workplace') or '').strip()
        production_workplace = _get_effective_production_workplace(cursor, production)
        if not _has_production_workplace_access(current_workplace, production_workplace):
            rollback_db(conn)
            return redirect(url_for('production.production_detail', production_id=production_id))
        if not _is_register_entry_mode(production.get('entry_mode')):
            rollback_db(conn)
            return "<script>alert('등록모드에서만 원초 재고 사용을 설정할 수 있습니다.'); window.history.back();</script>", 400
        if _normalize_production_status(production.get('status')) == _normalize_production_status('완료'):
            rollback_db(conn)
            return "<script>alert('완료된 생산건은 원초 재고 사용 설정을 변경할 수 없습니다.'); window.history.back();</script>", 400

        target_workplace = production_workplace or current_workplace
        enabled = not _get_register_raw_stock_enabled(cursor, target_workplace)
        cursor.execute(
            '''
            INSERT INTO production_workplace_settings (workplace, register_raw_stock_enabled, updated_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(workplace) DO UPDATE SET
                register_raw_stock_enabled = excluded.register_raw_stock_enabled,
                updated_at = CURRENT_TIMESTAMP
            ''',
            (target_workplace, 1 if enabled else 0),
        )
        cursor.execute(
            'UPDATE productions SET register_raw_stock_enabled = ? WHERE id = ?',
            (1 if enabled else 0, production_id),
        )
        audit_log(
            conn,
            'update',
            'production',
            production_id,
            {
                'action': 'toggle_register_raw_stock',
                'workplace': target_workplace,
                'register_raw_stock_enabled': enabled,
                'stock_impact': 'raw_materials_only' if enabled else 'none',
            },
        )
        commit_db(conn)
    except Exception:
        rollback_db(conn)
        raise
    finally:
        conn.close()
    return jsonify({'ok': True, 'enabled': enabled})


@bp.route('/production/material-management-mode', methods=['POST'])
@role_required('production')
def set_material_management_mode():
    """Set the workplace-wide light-production preference for material handling."""
    workplace = (get_workplace() or session.get('workplace') or '').strip()
    disabled = (request.form.get('material_management_disabled') or '').strip() == '1'
    production_id = int(request.form.get('production_id') or 0)
    next_url = url_for('production.production_detail', production_id=production_id) if production_id else url_for('production.production_list')
    if not workplace:
        return redirect(next_url)

    conn = get_db()
    try:
        begin_db_transaction(conn, mode='IMMEDIATE')
        conn.execute(
            '''
            CREATE TABLE IF NOT EXISTS production_workplace_settings (
                workplace TEXT PRIMARY KEY,
                material_management_disabled INTEGER NOT NULL DEFAULT 0,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            '''
        )
        conn.execute(
            '''
            INSERT INTO production_workplace_settings (workplace, material_management_disabled, updated_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(workplace) DO UPDATE SET
                material_management_disabled = excluded.material_management_disabled,
                updated_at = CURRENT_TIMESTAMP
            ''',
            (workplace, 1 if disabled else 0),
        )
        audit_log(
            conn, 'update', 'production_workplace_settings', 0,
            {'workplace': workplace, 'material_management_disabled': disabled},
        )
        commit_db(conn)
    except Exception:
        rollback_db(conn)
        raise
    finally:
        conn.close()
    return redirect(next_url)


@bp.route('/production/<int:production_id>/update-usage', methods=['POST'])
@role_required('production')
def update_production_usage(production_id):
    """Auto-generated docstring."""
    conn = None
    try:
        conn = get_db()
        cursor = conn.cursor()
        begin_db_transaction(conn, mode='IMMEDIATE')

        # 장시간 실행 중인 서버는 코드 갱신 뒤에도 기존 스키마 검사 캐시를
        # 가지고 있을 수 있다. 등록모드 lot 보류 저장 전에 컬럼을 한 번 더
        # 보장해 첫 저장이 실패하지 않게 한다.
        usage_columns = {
            row['name']
            for row in cursor.execute('PRAGMA table_info(production_material_usage)').fetchall()
        }
        if 'register_lot_deferred' not in usage_columns:
            cursor.execute(
                'ALTER TABLE production_material_usage '
                'ADD COLUMN register_lot_deferred INTEGER NOT NULL DEFAULT 0'
            )
        production_columns = {
            row['name']
            for row in cursor.execute('PRAGMA table_info(productions)').fetchall()
        }
        if 'register_raw_stock_enabled' not in production_columns:
            cursor.execute(
                'ALTER TABLE productions '
                'ADD COLUMN register_raw_stock_enabled INTEGER NOT NULL DEFAULT 0'
            )
        cursor.execute(
            '''
            CREATE TABLE IF NOT EXISTS production_register_material_lots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                production_usage_id INTEGER NOT NULL,
                quantity REAL,
                receiving_date TEXT,
                manufacture_date TEXT,
                expiry_date TEXT,
                deferred INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            '''
        )

        def _detail_redirect():
            kwargs = {'production_id': production_id}
            if (request.form.get('return_edit') or '').strip() == '1':
                kwargs['edit'] = 1
            return redirect(url_for('production.production_detail', **kwargs))

        save_action = (request.form.get('save_action') or 'complete').strip().lower()
        is_temp_save = save_action == 'temp'
        apply_usage_id = (request.form.get('apply_usage_id') or '').strip()
        actual_boxes = float(request.form.get('actual_boxes', 0) or 0)
        cursor.execute(
            '''
            SELECT pr.planned_boxes, pr.actual_boxes, pr.product_id, pr.production_date, pr.status, pr.raw_sok_mode,
                   pr.workplace, pr.set_schedule_id, pr.set_schedule_item_id, pr.entry_mode,
                   COALESCE(pr.register_raw_stock_enabled, 0) as register_raw_stock_enabled,
                   COALESCE(pr.line_usage_disabled, 0) as line_usage_disabled,
                   p.expiry_months, p.sheets_per_pack, p.sheets_per_pack_2, p.sheets_per_pack_3,
                   p.sok_per_box, p.sok_per_box_2, p.sok_per_box_3,
                   p.category, COALESCE(p.set_item_type, '') as set_item_type
            FROM productions pr
            LEFT JOIN products p ON p.id = pr.product_id
            WHERE pr.id = ?
            ''',
            (production_id,),
        )
        prod_row = cursor.fetchone()
        prod_row = dict(prod_row) if prod_row else {}
        planned_boxes = float(prod_row['planned_boxes']) if prod_row and prod_row['planned_boxes'] else 0
        product_id = prod_row['product_id'] if prod_row else None
        is_set_assembly_production = (
            int(prod_row.get('set_schedule_id') or 0) > 0
            and int(prod_row.get('set_schedule_item_id') or 0) <= 0
            and _is_set_finished_product_row(prod_row)
        )
        touched_material_ids = set()
        current_workplace = (get_workplace() or session.get('workplace') or '').strip()
        production_workplace = _get_effective_production_workplace(cursor, prod_row) or current_workplace
        # 라이트 생산 모드는 기능을 다시 공개할 때까지 저장 처리에서도 비활성화한다.
        # 과거 작업장 설정이 남아 있어도 일반 원부자재 관리 흐름을 적용한다.
        material_management_disabled = False
        if not _has_production_workplace_access(current_workplace, production_workplace):
            rollback_db(conn)
            return (
                "<script>alert('?대떦 ?앹궛嫄댁? ?꾩옱 ?묒뾽??沅뚰븳???놁뼱 ?쎄린 ?꾩슜?쇰줈留??뺤씤?????덉뒿?덈떎.');"
                f" window.location.href = '/production/{production_id}';</script>"
            )
        workplace_location_id = _get_inventory_location_id(cursor, current_workplace) if current_workplace else None
        production_status = _normalize_production_status(prod_row['status'] if prod_row and prod_row['status'] else '')
        production_entry_mode = _normalize_production_entry_mode(prod_row['entry_mode'] if prod_row else '')
        skip_stock_impact = _is_register_entry_mode(production_entry_mode)
        register_raw_stock_form_value = request.form.get('register_raw_stock_enabled')
        register_raw_stock_enabled = (
            (register_raw_stock_form_value or '').strip() == '1'
            if register_raw_stock_form_value is not None
            else bool(prod_row.get('register_raw_stock_enabled'))
        )
        raw_stock_impact_enabled = not skip_stock_impact or register_raw_stock_enabled
        is_completed_status = production_status == _normalize_production_status('\uC644\uB8CC')
        current_production_date = (prod_row['production_date'] if prod_row and prod_row['production_date'] else '').strip()
        effective_production_date = current_production_date
        if skip_stock_impact and not apply_usage_id:
            requested_production_date = (request.form.get('production_date') or '').strip()
            if not requested_production_date:
                if not is_temp_save:
                    rollback_db(conn)
                    return "<script>alert('생산일을 입력해 주세요.'); window.history.back();</script>"
            else:
                try:
                    datetime.strptime(requested_production_date, '%Y-%m-%d')
                except ValueError:
                    rollback_db(conn)
                    return "<script>alert('생산일 형식을 확인해 주세요.'); window.history.back();</script>"
                effective_production_date = requested_production_date

        if apply_usage_id:
            cursor.execute(
                '''
                SELECT pmu.id, pmu.material_id, COALESCE(m.category, '') AS category
                FROM production_material_usage pmu
                LEFT JOIN materials m ON pmu.material_id = m.id
                WHERE pmu.id = ? AND pmu.production_id = ? AND pmu.material_id IS NOT NULL
                ''',
                (apply_usage_id, production_id),
            )
            usage_row = cursor.fetchone()
            if not usage_row:
                rollback_db(conn)
                return "<script>alert('?뺣낫瑜??곸슜??부자재 ??ぉ??李얠쓣 ???놁뒿?덈떎.'); window.history.back();</script>"

            gap = _get_material_info_gap(cursor, int(usage_row['material_id']), usage_row['category'], current_workplace)
            if not gap:
                commit_db(conn)
                return _detail_redirect()

            _apply_missing_material_info_to_lot(
                cursor,
                int(gap['lot_id']),
                usage_row['category'],
                request.form.get(f'mat_info_receiving_{apply_usage_id}') or '',
                request.form.get(f'mat_info_manufacture_{apply_usage_id}') or '',
                request.form.get(f'mat_info_expiry_{apply_usage_id}') or '',
                (request.form.get(f'mat_info_manufacture_none_{apply_usage_id}') or '').strip() == '1',
                (request.form.get(f'mat_info_expiry_none_{apply_usage_id}') or '').strip() == '1',
            )
            commit_db(conn)
            return _detail_redirect()

        def _to_int(name):
            raw = (request.form.get(name) or '').strip()
            return int(raw) if raw else None

        supply_people = _to_int('supply_people')
        packing_people = _to_int('packing_people')
        outer_packing_people = _to_int('outer_packing_people')
        work_time = (request.form.get('work_time') or '').strip()
        personnel_note = (request.form.get('personnel_note') or '').strip()
        line_usage_disabled = _is_line_usage_disabled(prod_row['line_usage_disabled'] if prod_row else 0)
        try:
            expiry_date_input = _normalize_expiry_date_value(request.form.get('expiry_date'))
            expiry_date_2_input = _normalize_expiry_date_value(request.form.get('expiry_date_2'))
            expiry_date_3_input = _normalize_expiry_date_value(request.form.get('expiry_date_3'))
        except ValueError:
            rollback_db(conn)
            return "<script>alert('소비기한은 YYYY-MM-DD 형식으로 입력해 주세요. 예: 2026-05-31 또는 26.5.31'); window.history.back();</script>"
        requested_raw_sok_mode = (request.form.get('raw_sok_mode') or '').strip() or str(prod_row['raw_sok_mode'] or 1)

        production_date_str = effective_production_date
        expiry_months = int(prod_row['expiry_months'] or 12) if prod_row else 12
        default_expiry_date = production_date_str
        raw_sok_mode, active_raw_option, raw_options = _resolve_raw_sok_mode(dict(prod_row) if prod_row else {}, requested_raw_sok_mode)
        active_per_box = float(active_raw_option.get('sok_per_box') or 0)
        active_sheets_per_pack = int(active_raw_option.get('sheets_per_pack') or 0)
        base_sheets_per_pack = int((raw_options[0].get('sheets_per_pack') if raw_options else 0) or 0)
        try:
            prod_dt = datetime.strptime(production_date_str, '%Y-%m-%d').date()
            month_index = (prod_dt.month - 1) + expiry_months
            expiry_year = prod_dt.year + (month_index // 12)
            expiry_month = (month_index % 12) + 1
            expiry_day = min(prod_dt.day, calendar.monthrange(expiry_year, expiry_month)[1])
            default_expiry_date = (date(expiry_year, expiry_month, expiry_day) - timedelta(days=1)).isoformat()
        except Exception:
            pass

        # 임시저장은 입력된 초안 그대로 보관한다. 완료 저장에서만 첫 소비기한을
        # 기본 소비기한으로 자동 보완한다.
        expiry_date = expiry_date_input if is_temp_save else (expiry_date_input or default_expiry_date)
        import re
        if expiry_date and not re.match(r'^\d{4}-\d{2}-\d{2}[A-Za-z]*$', expiry_date):
            rollback_db(conn)
            return "<script>alert('???돩疫꿸퀬釉??類ㅻ뻼? YYYY-MM-DD ?癒?뮉 YYYY-MM-DDA ?類κ묶嚥???낆젾??곻폒?紐꾩뒄.'); window.history.back();</script>"

        expiry_box_inputs = [(request.form.get(f'expiry_boxes_{idx}') or '').strip() for idx in range(1, 4)]
        sample_box_inputs = [(request.form.get(f'sample_excluded_boxes_{idx}') or '').strip() for idx in range(1, 4)]
        parsed_expiry_boxes = []
        for idx, raw_box in enumerate(expiry_box_inputs, start=1):
            if not raw_box:
                parsed_expiry_boxes.append(None)
                continue
            try:
                box_value = float(raw_box)
            except ValueError:
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?뚮퉬湲고븳 諛뺤뒪 ?섎뒗 ?レ옄濡??낅젰?댁＜?몄슂.'); window.history.back();</script>"
            if box_value < 0 or (not is_temp_save and box_value <= 0):
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?뚮퉬湲고븳 諛뺤뒪 ?섎뒗 0蹂대떎 而ㅼ빞 ?⑸땲??'); window.history.back();</script>"
            parsed_expiry_boxes.append(box_value)

        parsed_sample_boxes = []
        for idx, raw_sample_box in enumerate(sample_box_inputs, start=1):
            if not raw_sample_box:
                parsed_sample_boxes.append(None)
                continue
            try:
                sample_box_value = float(raw_sample_box)
            except ValueError:
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?섑뵆 ?쒖쇅 諛뺤뒪 ?섎뒗 ?レ옄濡??낅젰?댁＜?몄슂.'); window.history.back();</script>"
            if sample_box_value < 0:
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?섑뵆 ?쒖쇅 諛뺤뒪 ?섎뒗 0 ?댁긽?댁뼱???⑸땲??'); window.history.back();</script>"
            parsed_sample_boxes.append(sample_box_value if sample_box_value > 0 else None)

        has_secondary_expiry = bool(expiry_date_2_input or expiry_date_3_input or expiry_box_inputs[1] or expiry_box_inputs[2])
        if not is_temp_save and parsed_expiry_boxes[0] is None:
            rollback_db(conn)
            return "<script>alert('泥?踰덉㎏ ?뚮퉬湲고븳??諛뺤뒪 ?섎? ?낅젰?댁＜?몄슂.'); window.history.back();</script>"

        for idx, (expiry_input, box_value) in enumerate(
            (
                (expiry_date_2_input, parsed_expiry_boxes[1]),
                (expiry_date_3_input, parsed_expiry_boxes[2]),
            ),
            start=2,
        ):
            has_date = bool(expiry_input)
            has_box = box_value is not None
            if not is_temp_save and has_date != has_box:
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?뚮퉬湲고븳? ?좎쭨? 諛뺤뒪 ?섎? ?④퍡 ?낅젰?댁＜?몄슂.'); window.history.back();</script>"

        expiry_date_2 = expiry_date_2_input
        expiry_date_3 = expiry_date_3_input
        for idx, expiry_value in enumerate((expiry_date_2, expiry_date_3), start=2):
            if expiry_value and not re.match(r'^\d{4}-\d{2}-\d{2}[A-Za-z]*$', expiry_value):
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?뚮퉬湲고븳? YYYY-MM-DD ?먮뒗 YYYY-MM-DDA ?뺤떇?쇰줈 ?낅젰?댁＜?몄슂.'); window.history.back();</script>"

        computed_actual_boxes = sum(float(box or 0) for box in parsed_expiry_boxes if box is not None)
        if not is_temp_save and computed_actual_boxes <= 0:
            rollback_db(conn)
            return "<script>alert('?뚮퉬湲고븳蹂?諛뺤뒪 ?섎? 1媛??댁긽 ?낅젰?댁＜?몄슂.'); window.history.back();</script>"
        # 박스 수를 아직 하나도 입력하지 않은 초안은 기존 실제 수량을 보존한다.
        if computed_actual_boxes > 0 or not is_temp_save:
            actual_boxes = computed_actual_boxes
        for idx, sample_box_value in enumerate(parsed_sample_boxes, start=1):
            if is_temp_save:
                continue
            if sample_box_value is None:
                continue
            expiry_box_value = parsed_expiry_boxes[idx - 1]
            if expiry_box_value is None or float(expiry_box_value or 0) <= 0:
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?섑뵆 ?쒖쇅???대떦 ?뚮퉬湲고븳 諛뺤뒪 ?섎? 癒쇱? ?낅젰?댁빞 ?⑸땲??'); window.history.back();</script>"
            if float(sample_box_value) > float(expiry_box_value):
                rollback_db(conn)
                return f"<script>alert('{idx}踰덉㎏ ?섑뵆 ?쒖쇅 諛뺤뒪 ?섎뒗 ?뚮퉬湲고븳 諛뺤뒪 ?섎? 珥덇낵?????놁뒿?덈떎.'); window.history.back();</script>"
        expiry_rows_for_note = [
            {
                'index': idx,
                'date': expiry_value,
                'boxes': parsed_expiry_boxes[idx - 1],
                'sample_boxes': parsed_sample_boxes[idx - 1],
            }
            for idx, expiry_value in enumerate((expiry_date, expiry_date_2, expiry_date_3), start=1)
        ]
        sample_usage_auto_note = _build_sample_usage_auto_note(expiry_rows_for_note)

        missing = []
        if not line_usage_disabled and supply_people is None:
            missing.append('?⑤벀???紐꾩뜚')
        if not line_usage_disabled and packing_people is None:
            missing.append('?????紐꾩뜚')
        if outer_packing_people is None:
            missing.append('?紐낅７???紐꾩뜚')
        if not work_time:
            missing.append('?臾믩씜??볦퍢')
        if missing and not is_temp_save:
            rollback_db(conn)
            return f"<script>alert('?紐꾩뜚?욜뵳??袁⑸땾 ??낆젾: {', '.join(missing)}'); window.history.back();</script>"

        cursor.execute(
            '''
            SELECT COALESCE(
                (SELECT line FROM production_schedules WHERE production_id = ? LIMIT 1),
                (SELECT ps.line
                 FROM productions pr
                 LEFT JOIN production_schedules ps ON pr.schedule_id = ps.id
                 WHERE pr.id = ? LIMIT 1),
                ''
            ) as line
            ''',
            (production_id, production_id),
        )
        schedule_row = cursor.fetchone()
        planned_line = (schedule_row['line'] if schedule_row and schedule_row['line'] else '')

        cursor.execute(
            '''
            UPDATE productions
            SET production_date = ?,
                supply_line = ?, supply_people = ?,
                packing_line = ?, packing_people = ?,
                outer_packing_line = ?, outer_packing_people = ?,
                work_time = ?, personnel_note = ?, expiry_date = ?, expiry_date_2 = ?, expiry_date_3 = ?,
                expiry_boxes_1 = ?, expiry_boxes_2 = ?, expiry_boxes_3 = ?,
                sample_excluded_boxes_1 = ?, sample_excluded_boxes_2 = ?, sample_excluded_boxes_3 = ?,
                raw_sok_mode = ?, register_raw_stock_enabled = ?
            WHERE id = ?
            ''',
            (
                effective_production_date,
                '' if line_usage_disabled else planned_line,
                supply_people,
                '' if line_usage_disabled else planned_line,
                packing_people,
                '' if line_usage_disabled else planned_line,
                outer_packing_people,
                work_time,
                personnel_note,
                expiry_date,
                expiry_date_2,
                expiry_date_3,
                parsed_expiry_boxes[0],
                parsed_expiry_boxes[1],
                parsed_expiry_boxes[2],
                parsed_sample_boxes[0],
                parsed_sample_boxes[1],
                parsed_sample_boxes[2],
                raw_sok_mode,
                1 if register_raw_stock_enabled else 0,
                production_id,
            ),
        )
        if skip_stock_impact:
            cursor.execute(
                '''
                UPDATE production_schedules
                SET scheduled_date = ?
                WHERE production_id = ?
                   OR id = (SELECT schedule_id FROM productions WHERE id = ?)
                ''',
                (effective_production_date, production_id, production_id),
            )
            _cleanup_register_mode_work_day(cursor, current_production_date, production_id)
            _sync_register_mode_work_day(cursor, effective_production_date, work_time, production_id)

        # 1. ??쇱젫 獄쏅벡????롮쨮 ??됯맒?????????疫꿸퀣??usage ??낅쑓??꾨뱜
        register_variant_usage_ids = {}
        if actual_boxes > 0 or skip_stock_impact:
            cursor.execute(
                '''
                SELECT b.product_id, b.material_id, b.raw_material_id, b.component_product_id, b.quantity_per_box,
                       COALESCE(m.category, '') AS material_category,
                       COALESCE(rm.code, '') AS raw_material_code,
                       COALESCE(rm.name, '') AS raw_material_name,
                       COALESCE(p.selected_silica_material_id, 0) AS selected_silica_material_id,
                       COALESCE(p.selected_pouch_material_id, 0) AS selected_pouch_material_id
                FROM bom b
                LEFT JOIN materials m ON m.id = b.material_id
                LEFT JOIN raw_materials rm ON rm.id = b.raw_material_id
                LEFT JOIN products p ON p.id = b.product_id
                WHERE b.product_id = (SELECT product_id FROM productions WHERE id = ?)
                AND (b.material_id IS NOT NULL OR b.component_product_id IS NOT NULL)
            ''',
                (production_id,),
            )
            bom_rows = cursor.fetchall()
            variant_groups = _get_register_variant_groups(cursor, production_id, bom_rows) if skip_stock_impact else {}
            if skip_stock_impact:
                for category, field in _VARIANT_MATERIAL_FIELDS.items():
                    submitted = request.form.get(f'register_{field}')
                    if submitted is None:
                        continue
                    group = variant_groups.get(category)
                    material_id = request.form.get(f'register_{field}', type=int)
                    if not group or len(group['usage']) > 1 or material_id not in group['options']:
                        rollback_db(conn)
                        return "<script>alert('혼용 부자재 목록이 변경되었습니다. 새로고침 후 다시 선택해 주세요.'); window.history.back();</script>"

                    usage = next(iter(group['usage']), None)
                    if usage and usage['material_id'] == material_id:
                        usage_id = usage['id']
                    else:
                        if usage:
                            cursor.execute(
                                'DELETE FROM production_register_material_lots WHERE production_usage_id = ?',
                                (usage['id'],),
                            )
                            cursor.execute('DELETE FROM production_material_usage WHERE id = ?', (usage['id'],))
                        bom = group['options'][material_id]
                        expected = math.ceil(float(bom['quantity_per_box'] or 0) * (actual_boxes or planned_boxes) * 100) / 100
                        cursor.execute(
                            '''
                            INSERT INTO production_material_usage (production_id, material_id, expected_quantity)
                            VALUES (?, ?, ?)
                            ''',
                            (production_id, material_id, expected),
                        )
                        usage_id = cursor.lastrowid
                    group['selected'] = material_id
                    register_variant_usage_ids[str(-material_id)] = usage_id
            bom_mats = _filter_selected_variant_bom_rows(bom_rows, _register_variant_selections(variant_groups))

        if actual_boxes > 0:
            for bom in bom_mats:
                exact = float(bom['quantity_per_box']) * actual_boxes
                new_expected = math.ceil(exact * 100) / 100
                if bom.get('raw_material_id'):
                    raw_material_id = int(bom['raw_material_id'])
                    refreshed = _refresh_register_usage_expected_quantity(
                        cursor, production_id, 'raw_material_id = ?', [raw_material_id], new_expected
                    )
                    # Old register-mode rows may only contain the raw code/name snapshot.
                    if not refreshed:
                        raw_code = str(bom.get('raw_material_code') or '').strip()
                        raw_name = str(bom.get('raw_material_name') or '').strip()
                        if raw_code:
                            refreshed = _refresh_register_usage_expected_quantity(
                                cursor, production_id, 'raw_material_code_snapshot = ?', [raw_code], new_expected
                            )
                        if not refreshed and raw_name:
                            _refresh_register_usage_expected_quantity(
                                cursor, production_id, 'raw_material_name = ?', [raw_name], new_expected
                            )
                elif bom.get('material_id'):
                    _refresh_register_usage_expected_quantity(
                        cursor, production_id, 'material_id = ?', [int(bom['material_id'])], new_expected
                    )
                elif bom.get('component_product_id'):
                    _refresh_register_usage_expected_quantity(
                        cursor, production_id, 'component_product_id = ?', [int(bom['component_product_id'])], new_expected
                    )

        # 2. ?癒?겧 ??쇱㉦ ?醫뤾문 筌ｌ꼶??(raw_rm_id_N ?類ㅻ뻼)
        raw_entries = {}
        for key in request.form:
            if key.startswith('raw_rm_id_'):
                idx = key.replace('raw_rm_id_', '')
                rm_id = request.form.get(key)
                qty_key = f'raw_actual_{idx}'
                qty_raw = (request.form.get(qty_key, '') or '').strip()
                if not rm_id or not qty_raw:
                    continue
                qty = round(float(qty_raw), 4)
                if qty <= 0:
                    continue
                raw_entries[idx] = {
                    'rm_id': rm_id,
                    'qty': qty,
                    'override_receiving_date': (request.form.get(f'raw_override_receiving_date_{idx}') or '').strip(),
                    'override_car_number': (request.form.get(f'raw_override_car_number_{idx}') or '').strip(),
                    'note': _compose_raw_usage_note(
                        (request.form.get(f'raw_note_{idx}') or '').strip(),
                        raw_sok_mode,
                        active_per_box,
                        active_sheets_per_pack,
                        base_sheets_per_pack,
                        sample_auto_note=sample_usage_auto_note,
                    ),
                }

        if save_action == 'temp':
            cursor.execute(
                '''
                UPDATE production_material_usage
                SET actual_quantity = NULL, loss_quantity = NULL, yield_rate = NULL
                WHERE production_id = ?
                ''',
                (production_id,),
            )
        else:
            if not skip_stock_impact:
                touched_material_ids |= _rollback_material_lot_usage_for_production(cursor, production_id, 'resave')
                _restore_component_usage_for_production(
                    cursor,
                    production_id,
                    current_workplace,
                    session.get('user', {}).get('username'),
                    note_prefix='production_edit_component',
                )
                if is_completed_status:
                    if _is_set_stock_product_row(prod_row):
                        previous_output_qty = float(prod_row['actual_boxes'] or 0)
                        if previous_output_qty > 0:
                            _adjust_product_stock(
                                cursor,
                                int(product_id or 0),
                                current_workplace,
                                -previous_output_qty,
                                'RETURN_OUTPUT',
                                f'production_output_edit:{production_id}',
                                production_id,
                                session.get('user', {}).get('username'),
                            )
            if is_completed_status and raw_stock_impact_enabled:
                _rollback_raw_usage_for_production(
                    cursor,
                    production_id,
                    session.get('user', {}).get('username'),
                    note_prefix='production_edit',
                )
            if not skip_stock_impact and is_completed_status and not touched_material_ids:
                cursor.execute(
                    '''
                    SELECT material_id, COALESCE(actual_quantity, 0) as qty
                    FROM production_material_usage
                    WHERE production_id = ?
                      AND material_id IS NOT NULL
                      AND COALESCE(actual_quantity, 0) > 0
                    ''',
                    (production_id,),
                )
                legacy_rows = cursor.fetchall()
                for legacy in legacy_rows:
                    cursor.execute(
                        'UPDATE materials SET current_stock = current_stock + ? WHERE id = ?',
                        (legacy['qty'], legacy['material_id']),
                    )
                    touched_material_ids.add(legacy['material_id'])

        # ???癒?겧 ?????븃??野껓쭩?(筌△몿而??袁⑸퓠 ?믪눘? 筌ｋ똾寃?
        raw_requests = []
        for idx in sorted(raw_entries.keys(), key=lambda x: int(x)):
            entry = raw_entries[idx]
            cursor.execute('SELECT id, code, lot, name, workplace FROM raw_materials WHERE id = ?', (entry['rm_id'],))
            rm = cursor.fetchone()
            if not rm:
                continue
            rm_workplace = (rm['workplace'] or '').strip()
            # 등록모드는 재고를 소비하지 않는 생산 이력 입력이다. BOM에 연결된
            # 원초가 다른 작업장에 등록돼 있어도 자호/입고일 이력을 남길 수 있다.
            if raw_stock_impact_enabled and production_workplace and rm_workplace != production_workplace:
                rollback_db(conn)
                return "<script>alert('다른 작업장 원초는 선택할 수 없습니다.'); window.history.back();</script>"
            raw_requests.append(
                {
                    'source_rm_id': int(rm['id']),
                    'code': (rm['code'] or '').strip(),
                    'lot': (rm['lot'] or '').strip(),
                    'name': rm['name'],
                    'workplace': rm['workplace'],
                    'actual_qty': float(entry['qty'] or 0),
                    'override_receiving_date': entry.get('override_receiving_date', ''),
                    'override_car_number': entry.get('override_car_number', ''),
                    'note': entry.get('note', ''),
                }
            )

        cursor.execute(
            '''
            SELECT COUNT(*) as cnt
            FROM bom
            WHERE product_id = ?
              AND raw_material_id IS NOT NULL
            ''',
            (product_id,),
        )
        has_raw_bom = (cursor.fetchone()['cnt'] or 0) > 0
        # 등록 모드 생산건은 원초/부자재 재고를 차감하지 않는다. 완료건 수정에서도
        # 일반 생산건의 원초 사용량 필수 검증을 적용하면 안 된다.
        if save_action != 'temp' and raw_stock_impact_enabled and has_raw_bom and not raw_requests:
            rollback_db(conn)
            return "<script>alert('Please enter raw material usage.'); window.history.back();</script>"

        insufficient_raw = []
        if save_action != 'temp':
            for req in raw_requests:
                if req['actual_qty'] <= 0:
                    continue
                cursor.execute(
                    '''
                    SELECT
                        id,
                        name,
                        code,
                        lot,
                        workplace,
                        COALESCE(current_stock, 0) as current_stock
                    FROM raw_materials
                    WHERE id = ?
                    ''',
                    (req['source_rm_id'],),
                )
                row = cursor.fetchone()
                need_qty = float(req['actual_qty'] or 0)
                if not row:
                    insufficient_raw.append(
                        {
                            'name': f"id:{req['source_rm_id']}",
                            'code': '-',
                            'lot': 'ALL',
                            'need': need_qty,
                            'have': 0.0,
                            'short': need_qty,
                        }
                    )
                    continue
                row_workplace = (row['workplace'] or '').strip()
                if production_workplace and row_workplace != production_workplace:
                    insufficient_raw.append(
                        {
                            'name': row['name'] or '-',
                            'code': row['code'] or '-',
                            'lot': row['lot'] or '-',
                            'need': need_qty,
                            'have': 0.0,
                            'short': need_qty,
                        }
                    )
                    continue
                available = float(row['current_stock'] or 0)
                if available + 1e-9 < need_qty:
                    insufficient_raw.append(
                        {
                            'name': row['name'] or '-',
                            'code': row['code'] or '-',
                            'lot': row['lot'] or '-',
                            'need': need_qty,
                            'have': available,
                            'short': need_qty - available,
                        }
                    )

        if save_action != 'temp' and raw_stock_impact_enabled and insufficient_raw:
            if conn:
                try:
                    rollback_db(conn)
                except Exception:
                    pass
                conn.close()

            msg = 'Selected raw lots do not have enough stock:\n'
            for item in insufficient_raw:
                msg += (
                    f"\n- {item['name']} [{item.get('code', '-')} / {item.get('lot', '-')}] "
                    f"?? {item['short']:.1f}? (?? {item['need']:.1f}?, ?? {item['have']:.1f}?)"
                )

            return f'''
                <script>
                    if (confirm("{msg}\n\nGo to Raw Materials page?")) {{
                        window.location.href = "/raw-materials";
                    }} else {{
                        window.history.back();
                    }}
                </script>
            '''

        cursor.execute('SELECT sok_per_box, sok_per_box_2, sok_per_box_3 FROM products WHERE id = ?', (product_id,))
        p = cursor.fetchone()
        raw_sok_mode, active_raw_option, _ = _resolve_raw_sok_mode(dict(p) if p else {}, raw_sok_mode)
        per_box = float(active_raw_option.get('sok_per_box') or 0)
        boxes_for_need = actual_boxes if actual_boxes > 0 else planned_boxes
        total_need = per_box * boxes_for_need

        if save_action != 'temp' and not skip_stock_impact and not material_management_disabled:
            cursor.execute(
                '''
                SELECT id, material_id, component_product_id
                FROM production_material_usage
                WHERE production_id = ?
                  AND (material_id IS NOT NULL OR component_product_id IS NOT NULL)
                ''',
                (production_id,),
            )
            usage_map = {
                str(r['id']): {
                    'material_id': r['material_id'],
                    'component_product_id': r['component_product_id'],
                }
                for r in cursor.fetchall()
            }
            needed_by_material = {}
            needed_by_component = {}
            for key in request.form:
                if not key.startswith('actual_mat_'):
                    continue
                usage_id = key.removeprefix('actual_mat_')
                actual_str = (request.form.get(key) or '').strip()
                if not actual_str:
                    continue
                qty = round(float(actual_str), 4)
                if qty <= 0:
                    continue
                usage_target = usage_map.get(usage_id) or {}
                material_id = int(usage_target.get('material_id') or 0)
                component_product_id = int(usage_target.get('component_product_id') or 0)
                if material_id > 0:
                    needed_by_material[material_id] = needed_by_material.get(material_id, 0.0) + qty
                elif component_product_id > 0:
                    needed_by_component[component_product_id] = needed_by_component.get(component_product_id, 0.0) + qty

            material_shortages = []
            for material_id, need_qty in needed_by_material.items():
                if workplace_location_id:
                    cursor.execute(
                        '''
                        SELECT
                            m.name,
                            m.unit,
                            COALESCE(SUM(b.qty), 0) as workplace_available
                        FROM materials m
                        LEFT JOIN material_lots ml
                          ON ml.material_id = m.id
                         AND COALESCE(ml.is_disposed, 0) = 0
                        LEFT JOIN inv_material_lot_balances b
                          ON b.material_lot_id = ml.id
                         AND b.location_id = ?
                        WHERE m.id = ?
                        GROUP BY m.id
                        ''',
                        (workplace_location_id, material_id),
                    )
                else:
                    cursor.execute(
                        '''
                        SELECT
                            m.name,
                            m.unit,
                            m.current_stock,
                            COUNT(ml.id) as lot_count,
                            COALESCE(SUM(COALESCE(ml.current_quantity, ml.quantity, 0)), 0) as lot_available
                        FROM materials m
                        LEFT JOIN material_lots ml
                          ON ml.material_id = m.id
                         AND COALESCE(ml.is_disposed, 0) = 0
                        WHERE m.id = ?
                        GROUP BY m.id
                        ''',
                        (material_id,),
                    )
                row = cursor.fetchone()
                if not row:
                    continue
                if workplace_location_id:
                    available = float(row['workplace_available'] or 0)
                else:
                    lot_available = float(row['lot_available'] or 0)
                    available = lot_available if int(row['lot_count'] or 0) > 0 else float(row['current_stock'] or 0)
                if available + 1e-9 < need_qty:
                    material_shortages.append(
                        {
                            'material_id': material_id,
                            'name': row['name'],
                            'unit': row['unit'],
                            'have': available,
                            'need': need_qty,
                        }
                    )

            for component_product_id, need_qty in needed_by_component.items():
                if is_set_assembly_production:
                    set_available_map = _get_set_schedule_component_remaining_stock(
                        cursor,
                        int(prod_row.get('set_schedule_id') or 0),
                        exclude_assembly_production_id=production_id,
                    )
                    set_available = float(set_available_map.get(component_product_id, 0.0) or 0.0)
                    if set_available + 1e-9 < need_qty:
                        cursor.execute('SELECT name FROM products WHERE id = ?', (component_product_id,))
                        component_row = cursor.fetchone()
                        material_shortages.append(
                            {
                                'material_id': f'set-product:{component_product_id}',
                                'name': (component_row['name'] if component_row else f'반제품 {component_product_id}') + ' (세트 일정 생산분)',
                                'unit': 'EA',
                                'have': set_available,
                                'need': need_qty,
                            }
                        )
                    # 세트 조립 반제품은 일반 상품 재고가 아니라 세트 생산분을 사용한다.
                    # 아래 일반 product_stocks 검증을 중복 적용하지 않는다.
                    continue
                available = _get_product_stock(cursor, component_product_id, current_workplace)
                cursor.execute('SELECT name FROM products WHERE id = ?', (component_product_id,))
                component_row = cursor.fetchone()
                if available + 1e-9 < need_qty:
                    material_shortages.append(
                        {
                            'material_id': f'product:{component_product_id}',
                            'name': component_row['name'] if component_row else f'반제품 {component_product_id}',
                            'unit': 'EA',
                            'have': available,
                            'need': need_qty,
                        }
                    )

            if material_shortages:
                if conn:
                    try:
                        rollback_db(conn)
                    except Exception:
                        pass
                    conn.close()
                form_payload = []
                for k in request.form.keys():
                    if k in ('save_action', 'move_to_materials'):
                        continue
                    for v in request.form.getlist(k):
                        form_payload.append({'name': k, 'value': v})
                session['material_shortage_popup'] = {
                    'production_id': int(production_id),
                    'shortages': material_shortages,
                    'form_payload': form_payload,
                    'shortage_label': '반제품' if is_set_assembly_production else '부자재',
                }
                return redirect(url_for('production.production_detail', production_id=production_id))

        cursor.execute(
            '''
            DELETE FROM production_material_usage
            WHERE production_id = ?
              AND material_id IS NULL
              AND component_product_id IS NULL
            ''',
            (production_id,),
        )

        used_expected = 0.0
        for req in raw_requests:
            actual_qty = float(req['actual_qty'] or 0)
            if actual_qty <= 0:
                continue

            remaining_need = max(total_need - used_expected, 0)
            expected_qty = min(remaining_need, actual_qty)
            used_expected += expected_qty

            if save_action == 'temp':
                loss = actual_qty - expected_qty
                yield_rate = round(expected_qty / actual_qty * 100, 2) if actual_qty > 0 and expected_qty > 0 else None
                cursor.execute(
                    '''
                    INSERT INTO production_material_usage
                    (production_id, material_id, raw_material_id, raw_material_name, expected_quantity, actual_quantity, loss_quantity, yield_rate, usage_note)
                    VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?)
                    ''',
                    (production_id, req['source_rm_id'], req['name'], expected_qty, actual_qty, loss, yield_rate, req.get('note', '')),
                )
                continue

            if not raw_stock_impact_enabled:
                seg_loss = actual_qty - expected_qty
                seg_yield = round(expected_qty / actual_qty * 100, 2) if actual_qty > 0 and expected_qty > 0 else None
                cursor.execute(
                    '''
                    INSERT INTO production_material_usage
                    (production_id, material_id, raw_material_id, raw_material_name, expected_quantity, actual_quantity, loss_quantity, yield_rate, usage_note,
                     override_receiving_date, override_car_number, raw_material_code_snapshot)
                    VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ''',
                    (
                        production_id,
                        req['source_rm_id'],
                        req['name'],
                        expected_qty,
                        actual_qty,
                        seg_loss,
                        seg_yield,
                        req.get('note', ''),
                        req.get('override_receiving_date', ''),
                        req.get('override_car_number', ''),
                        req.get('code') or None,
                    ),
                )
            else:
                consumed = _consume_raw_by_code_fifo(
                    cursor,
                    req['source_rm_id'],
                    actual_qty,
                    production_id,
                    session['user']['username'],
                )
                if not consumed:
                    continue
                expected_remain = expected_qty
                consumed_total = sum(float(seg['quantity'] or 0) for seg in consumed)
                for i, seg in enumerate(consumed):
                    seg_qty = float(seg['quantity'] or 0)
                    if seg_qty <= 0:
                        continue
                    if i == len(consumed) - 1:
                        seg_expected = max(expected_remain, 0.0)
                    else:
                        ratio = seg_qty / consumed_total if consumed_total > 0 else 0
                        seg_expected = round(expected_qty * ratio, 4)
                        expected_remain -= seg_expected
                    seg_loss = seg_qty - seg_expected
                    seg_yield = round(seg_expected / seg_qty * 100, 2) if seg_qty > 0 and seg_expected > 0 else None
                    cursor.execute(
                        '''
                        INSERT INTO production_material_usage
                        (production_id, material_id, raw_material_id, raw_material_name, expected_quantity, actual_quantity, loss_quantity, yield_rate, usage_note)
                        VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?)
                        ''',
                        (
                            production_id,
                            seg['raw_material_id'],
                            seg['raw_material_name'],
                            seg_expected,
                            seg_qty,
                            seg_loss,
                            seg_yield,
                            req.get('note', ''),
                        ),
                    )

        # Register mode creates one raw usage row for each selected lot.  Once
        # all rows exist, allocate the product's single BOM requirement across
        # them so the finished-sok total is never duplicated per lot.
        if skip_stock_impact and actual_boxes > 0:
            _refresh_register_raw_usage_expected_quantities(
                cursor, production_id, product_id, actual_boxes
            )

        # 3. ??곗뺘 ??癒?삺 ??쇨텢??몄쎗 筌ｌ꼶??
        for key in request.form:
            if key.startswith('actual_mat_'):
                if material_management_disabled:
                    continue
                input_id = key.removeprefix('actual_mat_')
                usage_id = register_variant_usage_ids.get(input_id, input_id)
                actual_str = request.form.get(key, '').strip()
                if not actual_str:
                    continue
                actual = round(float(actual_str), 4)

                cursor.execute(
                    '''
                    SELECT pmu.expected_quantity, pmu.material_id, pmu.component_product_id, COALESCE(m.category, '') AS category
                    FROM production_material_usage pmu
                    LEFT JOIN materials m ON pmu.material_id = m.id
                    WHERE pmu.id = ? AND pmu.production_id = ?
                ''',
                    (usage_id, production_id),
                )
                row = cursor.fetchone()
                if not row:
                    continue

                expected = float(row['expected_quantity']) if row['expected_quantity'] else 0
                loss = round(actual - expected, 4)
                yield_rate = round(expected / actual * 100, 2) if actual > 0 and expected > 0 else None
                register_lot_entries = []
                if skip_stock_impact and row['material_id']:
                    lot_quantities = request.form.getlist(f'register_lot_quantity_{input_id}[]')
                    lot_receiving_dates = request.form.getlist(f'register_lot_receiving_{input_id}[]')
                    lot_manufacture_dates = request.form.getlist(f'register_lot_manufacture_{input_id}[]')
                    lot_expiry_dates = request.form.getlist(f'register_lot_expiry_{input_id}[]')
                    lot_deferred_values = request.form.getlist(f'register_lot_deferred_{input_id}[]')
                    lot_count = max(
                        len(lot_quantities), len(lot_receiving_dates), len(lot_manufacture_dates),
                        len(lot_expiry_dates), len(lot_deferred_values),
                    )
                    for lot_index in range(lot_count):
                        def _lot_value(values):
                            return (values[lot_index] or '').strip() if lot_index < len(values) else ''

                        quantity_text = _lot_value(lot_quantities)
                        receiving_date = _lot_value(lot_receiving_dates)
                        manufacture_date = _lot_value(lot_manufacture_dates)
                        expiry_date_value = _lot_value(lot_expiry_dates)
                        deferred = _lot_value(lot_deferred_values) == '1'
                        if not any((quantity_text, receiving_date, manufacture_date, expiry_date_value, deferred)):
                            continue
                        try:
                            lot_quantity = round(float(quantity_text or 0), 4)
                        except ValueError:
                            rollback_db(conn)
                            return "<script>alert('로트 사용량은 숫자로 입력해 주세요.'); window.history.back();</script>"
                        if lot_quantity < 0:
                            rollback_db(conn)
                            return "<script>alert('로트 사용량은 0 이상이어야 합니다.'); window.history.back();</script>"
                        register_lot_entries.append(
                            {
                                'quantity': lot_quantity,
                                'receiving_date': '' if deferred else receiving_date,
                                'manufacture_date': '' if deferred else manufacture_date,
                                'expiry_date': '' if deferred else expiry_date_value,
                                'deferred': deferred,
                            }
                        )
                    active_register_lots = [entry for entry in register_lot_entries if not entry['deferred']]
                    if active_register_lots:
                        lot_total = round(sum(entry['quantity'] for entry in active_register_lots), 4)
                        if abs(lot_total - actual) > 0.0001:
                            rollback_db(conn)
                            return "<script>alert('로트별 사용량 합계가 실제 사용량과 일치해야 합니다.'); window.history.back();</script>"
                register_lot_deferred = (
                    skip_stock_impact
                    and (
                        (request.form.get(f'mat_lot_deferred_{input_id}') or '').strip() == '1'
                        or (bool(register_lot_entries) and not any(not entry['deferred'] for entry in register_lot_entries))
                    )
                )
                first_register_lot = next((entry for entry in register_lot_entries if not entry['deferred']), None)
                override_receiving_date = '' if register_lot_deferred else (first_register_lot['receiving_date'] if first_register_lot else (request.form.get(f'mat_override_receiving_{usage_id}') or '').strip())
                override_expiry_date = '' if register_lot_deferred else (first_register_lot['expiry_date'] if first_register_lot else (request.form.get(f'mat_override_expiry_{usage_id}') or '').strip())
                override_manufacture_date = '' if register_lot_deferred else (first_register_lot['manufacture_date'] if first_register_lot else (request.form.get(f'mat_override_manufacture_{usage_id}') or '').strip())
                cursor.execute(
                    '''
                    UPDATE production_material_usage
                    SET actual_quantity = ?, loss_quantity = ?, yield_rate = ?,
                        override_receiving_date = CASE WHEN ? THEN ? ELSE override_receiving_date END,
                        override_expiry_date = CASE WHEN ? THEN ? ELSE override_expiry_date END,
                        override_manufacture_date = CASE WHEN ? THEN ? ELSE override_manufacture_date END,
                        register_lot_deferred = CASE WHEN ? THEN ? ELSE register_lot_deferred END
                    WHERE id = ?
                ''',
                    (
                        actual,
                        loss,
                        yield_rate,
                        1 if skip_stock_impact else 0,
                        override_receiving_date,
                        1 if skip_stock_impact else 0,
                        override_expiry_date,
                        1 if skip_stock_impact else 0,
                        override_manufacture_date,
                        1 if skip_stock_impact else 0,
                        1 if register_lot_deferred else 0,
                        usage_id,
                    ),
                )
                if skip_stock_impact and row['material_id']:
                    cursor.execute(
                        'DELETE FROM production_register_material_lots WHERE production_usage_id = ?',
                        (usage_id,),
                    )
                    for entry in register_lot_entries:
                        cursor.execute(
                            '''
                            INSERT INTO production_register_material_lots
                            (production_usage_id, quantity, receiving_date, manufacture_date, expiry_date, deferred)
                            VALUES (?, ?, ?, ?, ?, ?)
                            ''',
                            (
                                usage_id,
                                entry['quantity'],
                                entry['receiving_date'],
                                entry['manufacture_date'],
                                entry['expiry_date'],
                                1 if entry['deferred'] else 0,
                            ),
                        )

                # ??癒?삺 ????筌△몿而?
                if save_action != 'temp' and row['material_id'] and not skip_stock_impact:
                    consumed_lots = _consume_material_fifo(
                        cursor,
                        production_id,
                        usage_id,
                        row['material_id'],
                        actual,
                        current_workplace,
                    )
                    _apply_missing_material_info_to_last_lot(
                        cursor,
                        consumed_lots,
                        row['category'],
                        request.form.get(f'mat_info_receiving_{usage_id}') or '',
                        request.form.get(f'mat_info_manufacture_{usage_id}') or '',
                        request.form.get(f'mat_info_expiry_{usage_id}') or '',
                        (request.form.get(f'mat_info_manufacture_none_{usage_id}') or '').strip() == '1',
                        (request.form.get(f'mat_info_expiry_none_{usage_id}') or '').strip() == '1',
                    )
                    touched_material_ids.add(row['material_id'])
                elif (
                    save_action != 'temp'
                    and row['component_product_id']
                    and not skip_stock_impact
                    and not is_set_assembly_production
                ):
                    _consume_component_product_stock(
                        cursor,
                        int(row['component_product_id']),
                        actual,
                        production_id,
                        current_workplace,
                        session['user']['username'],
                        production_usage_id=int(usage_id),
                    )

        if save_action == 'temp':
            if actual_boxes > 0:
                cursor.execute(
                    '''
                    UPDATE productions
                    SET actual_boxes = ?,
                        status = CASE WHEN status='?꾨즺' OR status LIKE '%袁⑥┷%' THEN '?꾨즺' ELSE '?덉젙' END
                    WHERE id = ?
                    ''',
                    (actual_boxes, production_id),
                )
            audit_log(
                conn,
                'update',
                'production',
                production_id,
                {
                    'save_action': 'temp',
                    'production_date': effective_production_date,
                    'actual_boxes': actual_boxes,
                    'expiry_date': expiry_date,
                    'raw_entries': raw_entries,
                },
            )
            if request.form.get('move_to_materials') == '1':
                shortage_ids = request.form.getlist('shortage_material_id[]')
                shortage_qtys = request.form.getlist('shortage_qty[]')
                issue_prefill_by_material = {}
                for index, raw_material_id in enumerate(shortage_ids):
                    try:
                        material_id = int(raw_material_id or 0)
                        shortage_qty = float(shortage_qtys[index] if index < len(shortage_qtys) else 0)
                    except (TypeError, ValueError):
                        continue
                    if material_id <= 0 or shortage_qty <= 0:
                        continue
                    issue_prefill_by_material[material_id] = (
                        issue_prefill_by_material.get(material_id, 0.0) + shortage_qty
                    )
                if issue_prefill_by_material:
                    placeholders = ','.join(['?'] * len(issue_prefill_by_material))
                    material_rows = cursor.execute(
                        f'''
                        SELECT id, name, unit
                        FROM materials
                        WHERE id IN ({placeholders})
                        ''',
                        list(issue_prefill_by_material),
                    ).fetchall()
                    session['production_issue_prefill'] = [
                        {
                            'material_id': int(row['id']),
                            'requested_quantity': round(issue_prefill_by_material[int(row['id'])], 2),
                            'material_name': str(row['name'] or '').strip(),
                            'unit': str(row['unit'] or '').strip(),
                            'note': f'생산번호 {production_id} 부자재 부족분',
                        }
                        for row in material_rows
                        if issue_prefill_by_material.get(int(row['id']), 0) > 0
                    ]
            commit_db(conn)
            if request.form.get('move_to_materials') == '1':
                return redirect(url_for('materials.materials', req_tab='issue', issue_status='pending'))
            return redirect(url_for('production.production_detail', production_id=production_id))

        # 4. ??밴텦 ?꾨즺 筌ｌ꼶??
        if actual_boxes > 0:
            cursor.execute(
                '''
                UPDATE productions SET actual_boxes = ?, status = '?꾨즺' WHERE id = ?
                ''',
                (actual_boxes, production_id),
            )
            cursor.execute(
                '''
                UPDATE production_schedules SET status = '?꾨즺' WHERE production_id = ?
                ''',
                (production_id,),
            )
            if not skip_stock_impact and _is_set_stock_product_row(prod_row):
                _adjust_product_stock(
                    cursor,
                    int(product_id or 0),
                    current_workplace,
                    actual_boxes,
                    'PRODUCE',
                    f'production_output:{production_id}',
                    production_id,
                    session.get('user', {}).get('username'),
                )

        if save_action != 'temp' and touched_material_ids and not skip_stock_impact:
            for material_id in touched_material_ids:
                _sync_material_stock_with_lots(conn, material_id)

        audit_log(
            conn,
            'update',
            'production',
            production_id,
            {
                'actual_boxes': actual_boxes,
                'planned_boxes': planned_boxes,
                'production_date': effective_production_date,
                'expiry_date': expiry_date,
                'raw_entries': raw_entries,
            },
        )

        linked_set_schedule_id = int(prod_row.get('set_schedule_id') or 0)
        if (
            save_action != 'temp'
            and actual_boxes > 0
            and linked_set_schedule_id <= 0
            and _is_set_semi_product_row(prod_row)
        ):
            linked_set_schedule_id = int(
                _link_completed_semi_production_to_set_schedule(
                    cursor,
                    production_id,
                    product_id,
                    effective_production_date,
                    production_workplace,
                )
                or 0
            )

        if save_action != 'temp' and actual_boxes > 0 and linked_set_schedule_id > 0:
            set_schedule_row = cursor.execute(
                'SELECT * FROM set_schedules WHERE id = ?',
                (linked_set_schedule_id,),
            ).fetchone()
            if set_schedule_row:
                _sync_set_schedule_rows(
                    conn, cursor, dict(set_schedule_row), allow_unallocated_remaining=True
                )

        export_reconnect_result = _reconnect_export_schedule_for_replacement_production(
            conn, cursor, production_id
        )
        if export_reconnect_result is None:
            _resync_export_schedule_for_production(conn, cursor, production_id)
        commit_db(conn)

    except ValueError as e:
        if conn:
            try:
                rollback_db(conn)
            except Exception:
                pass
        msg = str(e).replace("'", "\\'")
        return f"<script>alert('{msg}'); window.history.back();</script>"
    except Exception as e:
        if conn:
            try:
                rollback_db(conn)
            except Exception:
                pass
        import traceback

        traceback.print_exc()
        raise
    finally:
        if conn:
            conn.close()

    return redirect(url_for('production.production_detail', production_id=production_id))


@bp.route('/production/personnel-note-suggestions/hide', methods=['POST'])
@role_required('production')
def hide_personnel_note_suggestion():
    note_text = (request.form.get('note_text') or '').strip()
    workplace = (get_workplace() or session.get('workplace') or '').strip()
    if not note_text or not workplace:
        return jsonify({'ok': False, 'message': 'invalid_request'}), 400

    try:
        with db_transaction() as conn:
            conn.execute(
                '''
                INSERT OR IGNORE INTO production_personnel_note_hidden (workplace, note_text)
                VALUES (?, ?)
                ''',
                (workplace, note_text),
            )
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'ok': False, 'message': str(e)}), 500


@bp.route('/production/<int:production_id>/delete', methods=['POST'])
@role_required('production')
def delete_production(production_id):
    success_redirect = (request.form.get('next') or request.args.get('next') or '').strip()
    if not success_redirect:
        success_redirect = url_for('production.production_list')
    return _delete_production_record_response(production_id, success_redirect)


def _delete_production_record(conn, production_id, actor_user_id=None):
    cursor = conn.cursor()

    cursor.execute('SELECT * FROM productions WHERE id = ?', (production_id,))
    prod = cursor.fetchone()
    if not prod:
        return False

    status = _normalize_production_status(prod['status'])
    entry_mode = _normalize_production_entry_mode(prod['entry_mode'])
    register_raw_stock_enabled = bool(prod['register_raw_stock_enabled'])
    product_id, schedule_id = prod['product_id'], prod['schedule_id']
    workplace = (prod['workplace'] or '').strip()
    actor_username = ''
    if actor_user_id:
        try:
            cursor.execute('SELECT username FROM users WHERE id = ?', (actor_user_id,))
            actor_row = cursor.fetchone()
            actor_username = (actor_row['username'] or '').strip() if actor_row else ''
        except Exception:
            actor_username = ''

    # ``status`` is normalized above.  Comparing it to a legacy mojibake
    # literal skips every completed-production rollback during deletion.
    if (
        status == _normalize_production_status('\uC644\uB8CC')
        and _is_register_entry_mode(entry_mode)
        and register_raw_stock_enabled
    ):
        _rollback_raw_usage_for_production(
            cursor,
            production_id,
            actor_username,
            note_prefix='production_delete_register_raw',
        )
    if status == _normalize_production_status('\uC644\uB8CC') and not _is_register_entry_mode(entry_mode):
        cursor.execute(
            '''
            SELECT raw_material_id, material_id, actual_quantity
            FROM production_material_usage
            WHERE production_id = ?
            ''',
            (production_id,),
        )
        usage_records = cursor.fetchall()
        legacy_material_rollbacks = []

        for record in usage_records:
            rm_id = record['raw_material_id']
            mat_id = record['material_id']
            qty = record['actual_quantity'] or 0

            if qty <= 0:
                continue

            if rm_id:
                cursor.execute(
                    '''
                    UPDATE raw_materials
                    SET current_stock = current_stock + ?,
                        used_quantity = MAX(0, used_quantity - ?)
                    WHERE id = ?
                    ''',
                    (qty, qty, rm_id),
                )
                cursor.execute(
                    '''
                    INSERT INTO raw_material_logs (raw_material_id, type, quantity, note, production_id, created_by)
                    VALUES (?, 'RETURN', ?, '?앹궛 ??젣: ?좎엯?좎텧 遺꾪븷 濡ㅻ갚', ?, ?)
                    ''',
                    (rm_id, qty, production_id, actor_user_id),
                )

            elif mat_id:
                legacy_material_rollbacks.append((mat_id, qty))

        touched = _rollback_material_lot_usage_for_production(cursor, production_id, 'production_delete')
        _restore_component_usage_for_production(
            cursor,
            production_id,
            workplace,
            actor_username,
            note_prefix='production_delete_component',
        )
        for mid in touched:
            _sync_material_stock_with_lots(conn, mid)
        if not touched:
            for mat_id, qty in legacy_material_rollbacks:
                cursor.execute('UPDATE materials SET current_stock = current_stock + ? WHERE id = ?', (qty, mat_id))
        cursor.execute('SELECT category, COALESCE(set_item_type, "") as set_item_type FROM products WHERE id = ?', (product_id,))
        product_row = cursor.fetchone()
        if _is_set_semi_product_row(product_row):
            produced_qty = float(prod['actual_boxes'] or 0)
            if produced_qty > 0:
                _adjust_product_stock(
                    cursor,
                    int(product_id or 0),
                    workplace,
                    -produced_qty,
                    'DELETE_OUTPUT',
                    f'production_delete_output:{production_id}',
                    production_id,
                    actor_username,
                )

    cursor.execute('DELETE FROM production_material_usage WHERE production_id = ?', (production_id,))
    cursor.execute('DELETE FROM productions WHERE id = ?', (production_id,))
    if schedule_id:
        cursor.execute('DELETE FROM production_schedules WHERE id = ?', (schedule_id,))

    audit_log(conn, 'delete', 'production', production_id, {'before': dict(prod)})
    return True


SET_SCHEDULE_OWNER_ONLY_MESSAGE = '세트 일정은 등록한 사용자만 수정 및 삭제할 수 있습니다.'


def _require_set_schedule_owner(cursor, set_schedule_row, password=None, require_password=False):
    creator_username = str(set_schedule_row['created_by'] or '').strip()
    current_username = str((session.get('user') or {}).get('username') or '').strip()
    if not creator_username or creator_username != current_username:
        raise ValueError(SET_SCHEDULE_OWNER_ONLY_MESSAGE)
    if require_password:
        if not password:
            raise ValueError('세트 일정 삭제를 위해 등록한 사용자의 비밀번호를 입력해주세요.')
        user_row = cursor.execute(
            'SELECT password_hash FROM users WHERE username = ?',
            (creator_username,),
        ).fetchone()
        if not user_row or not verify_password(user_row['password_hash'], password):
            raise ValueError('등록한 사용자의 비밀번호가 일치하지 않습니다. 세트 일정 삭제가 취소되었습니다.')
    return creator_username


def _delete_production_record_response(production_id, success_redirect):
    try:
        with db_transaction() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT workplace, set_schedule_id FROM productions WHERE id = ?', (production_id,))
            prod = cursor.fetchone()
            if prod:
                current_workplace = (get_workplace() or session.get('workplace') or '').strip()
                production_workplace = _get_effective_production_workplace(cursor, dict(prod))
                if not _has_production_workplace_access(current_workplace, production_workplace):
                    return redirect(url_for('production.production_detail', production_id=production_id))
            deleted = _delete_production_record(conn, production_id, session.get('user_id'))
            if not deleted:
                return redirect(success_redirect)
    except Exception as e:
        print(f"CRITICAL ERROR: {e}")
        return f"??젣 ?ㅽ뙣: {str(e)}", 500

    return redirect(success_redirect)


@bp.route('/production/search')
@login_required
def production_search():
    """Search completed productions across product and used-material history."""
    start = request.args.get('start', '')
    end = request.args.get('end', '')
    keyword = (request.args.get('keyword', '') or '').strip()
    keywords = [term.strip() for term in keyword.split(',') if term.strip()]
    apply_date = (request.args.get('apply_date', '') or '').strip() == '1'
    workplace = get_workplace()

    conn_context = db_connection()
    conn = conn_context.__enter__()
    cursor = conn.cursor()

    query = """
        SELECT
            pr.*,
            COALESCE(p.name, '') AS product_name,
            COALESCE(p.code, '') AS product_code,
            COALESCE(pr.work_time, '') AS work_time,
            (
                COALESCE(pr.supply_people, 0)
                + COALESCE(pr.packing_people, 0)
                + COALESCE(pr.outer_packing_people, 0)
            ) AS total_people,
            (
                SELECT ROUND(
                    SUM(COALESCE(pmu.expected_quantity, 0)) * 100.0
                    / NULLIF(SUM(COALESCE(pmu.actual_quantity, 0)), 0),
                    1
                )
                FROM production_material_usage pmu
                WHERE pmu.production_id = pr.id
                  AND (
                    pmu.raw_material_id IS NOT NULL
                    OR COALESCE(TRIM(pmu.raw_material_name), '') != ''
                  )
            ) AS raw_yield_rate
        FROM productions pr
        LEFT JOIN products p ON pr.product_id = p.id
        WHERE pr.workplace = ?
    """
    params = [workplace]

    # A keyword is an all-history lookup by default.  Dates remain useful for
    # browsing without a keyword, or when the user explicitly limits a search.
    if not keywords or apply_date:
        if start:
            query += ' AND pr.production_date >= ?'
            params.append(start)
        if end:
            query += ' AND pr.production_date <= ?'
            params.append(end)
    for keyword_term in keywords:
        like_keyword = f'%{keyword_term}%'
        query += """
            AND (
                CAST(pr.id AS TEXT) LIKE ?
                OR COALESCE(p.name, '') LIKE ?
                OR COALESCE(p.code, '') LIKE ?
                OR COALESCE(pr.note, '') LIKE ?
                OR EXISTS (
                    SELECT 1
                    FROM production_material_usage pmu
                    LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
                    LEFT JOIN materials m ON m.id = pmu.material_id
                    WHERE pmu.production_id = pr.id
                      AND (
                        COALESCE(rm.name, '') LIKE ?
                        OR COALESCE(rm.code, '') LIKE ?
                        OR COALESCE(pmu.raw_material_name, '') LIKE ?
                        OR COALESCE(pmu.raw_material_code_snapshot, '') LIKE ?
                        OR COALESCE(m.name, '') LIKE ?
                        OR COALESCE(m.code, '') LIKE ?
                        OR COALESCE(pmu.usage_note, '') LIKE ?
                      )
                )
            )
        """
        params.extend([like_keyword] * 11)

    query += ' ORDER BY pr.production_date DESC, pr.id DESC LIMIT 500'

    cursor.execute(query, params)
    done_status = _normalize_production_status('\uC644\uB8CC')
    results = [
        row for row in cursor.fetchall()
        if _normalize_production_status(row['status']) == done_status
    ][:100]
    conn_context.__exit__(None, None, None)

    # JSON 癰??
    data = [
        {
            'id': r['id'],
            'production_date': r['production_date'],
            'product_name': r['product_name'],
            'product_code': r['product_code'],
            'planned_boxes': r['planned_boxes'],
            'actual_boxes': r['actual_boxes'],
            'work_time': r['work_time'],
            'total_people': r['total_people'],
            'yield_rate': r['raw_yield_rate'],
        }
        for r in results
    ]

    if (request.args.get('format', '') or '').lower() == 'xlsx':
        import io
        from flask import send_file
        from openpyxl import Workbook
        from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

        workbook = Workbook()
        worksheet = workbook.active
        worksheet.title = '완료 생산 검색'
        headers = ['생산번호', '일자', '상품명', '상품코드', '작업 시간', '총인원', '수율', '박스']
        title_fill = PatternFill('solid', fgColor='1F4E78')
        header_fill = PatternFill('solid', fgColor='D9EAF7')
        alternate_fill = PatternFill('solid', fgColor='F7FAFC')
        thin_border = Border(
            left=Side(style='thin', color='CBD5E1'),
            right=Side(style='thin', color='CBD5E1'),
            top=Side(style='thin', color='CBD5E1'),
            bottom=Side(style='thin', color='CBD5E1'),
        )
        worksheet.merge_cells(start_row=1, start_column=1, end_row=1, end_column=len(headers))
        title_cell = worksheet.cell(1, 1, '완료 생산 통합 검색 결과')
        title_cell.font = Font(size=15, bold=True, color='FFFFFF')
        title_cell.fill = title_fill
        title_cell.alignment = Alignment(horizontal='center', vertical='center')
        worksheet.row_dimensions[1].height = 28

        condition_text = f"출력일시: {datetime.now().strftime('%Y-%m-%d %H:%M')}"
        if keyword:
            condition_text += f"  |  검색어(AND): {keyword}"
        if apply_date and (start or end):
            condition_text += f"  |  기간: {start or '전체'} ~ {end or '전체'}"
        elif not keyword and (start or end):
            condition_text += f"  |  기간: {start or '전체'} ~ {end or '전체'}"
        else:
            condition_text += '  |  조회 범위: 전체 기간'
        worksheet.merge_cells(start_row=2, start_column=1, end_row=2, end_column=len(headers))
        worksheet.cell(2, 1, condition_text).font = Font(size=10, color='475569')
        worksheet.cell(2, 1).alignment = Alignment(vertical='center')
        worksheet.row_dimensions[2].height = 20

        header_row = 4
        for column_index, header in enumerate(headers, start=1):
            cell = worksheet.cell(header_row, column_index, header)
            cell.font = Font(bold=True, color='1E3A5F')
            cell.fill = header_fill
            cell.border = thin_border
            cell.alignment = Alignment(horizontal='center', vertical='center')
        worksheet.row_dimensions[header_row].height = 23

        for row_index, row in enumerate(data, start=header_row + 1):
            values = [
                f"PROD-{row['id']}", row['production_date'] or '', row['product_name'] or '',
                row['product_code'] or '', row['work_time'] or '', row['total_people'] or 0,
                row['yield_rate'] if row['yield_rate'] is not None else None,
                row['actual_boxes'] or row['planned_boxes'] or 0,
            ]
            for column_index, value in enumerate(values, start=1):
                cell = worksheet.cell(row_index, column_index, value)
                cell.border = thin_border
                cell.alignment = Alignment(
                    horizontal='right' if column_index in (6, 7, 8) else ('center' if column_index in (1, 2, 4, 5) else 'left'),
                    vertical='center',
                )
                if row_index % 2:
                    cell.fill = alternate_fill
                if column_index == 6:
                    cell.number_format = '#,##0"명"'
                elif column_index == 7:
                    cell.number_format = '#,##0.0"%"'
                elif column_index == 8:
                    cell.number_format = '#,##0.0" BOX"'
            worksheet.row_dimensions[row_index].height = 21
        for column, width in {'A': 15, 'B': 14, 'C': 34, 'D': 18, 'E': 12, 'F': 12, 'G': 12, 'H': 12}.items():
            worksheet.column_dimensions[column].width = width
        worksheet.freeze_panes = 'A5'
        worksheet.auto_filter.ref = f"A{header_row}:H{max(header_row, header_row + len(data))}"
        worksheet.sheet_view.showGridLines = False
        buffer = io.BytesIO()
        workbook.save(buffer)
        buffer.seek(0)
        return send_file(
            buffer,
            as_attachment=True,
            download_name='완료생산_통합검색.xlsx',
            mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        )

    return jsonify({'results': data, 'keyword': keyword, 'date_limited': bool(keywords and apply_date)})



