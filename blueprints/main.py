from flask import Blueprint, render_template, request, redirect, url_for, session, flash
import json
from datetime import datetime, date, timedelta

from core import (
    now_local,
    SHARED_WORKPLACE,
    build_session_user,
    db_connection,
    db_transaction,
    get_db,
    get_workplace,
    hash_password,
    login_required,
    normalize_workplace_name,
    audit_log,
    role_required,
    today_local,
    verify_password,
)

bp = Blueprint('main', __name__)

LOW_STOCK_MATERIAL_GROUP_ORDER = ['내포', '외포', '박스', '실리카', '트레이']


def _normalize_dashboard_schedule_status(status_value):
    s = (status_value or '').strip()
    normalized = s.lower()
    broken_planned_statuses = {'?\ub349\uc819'}
    broken_completed_statuses = {'?\uafa8\uc9ba', '\ufffd\u03f7\ufffd'}
    if not s:
        return '예정'
    if normalized in {'planned', 'plan', 'scheduled', 'pending'}:
        return '예정'
    if normalized in {'in_progress', 'in progress', 'processing'}:
        return '진행중'
    if normalized in {'completed', 'complete', 'done'}:
        return '완료'
    if s in broken_completed_statuses or s == '완료' or '완료' in s:
        return '완료'
    if s == '진행중':
        return '진행중'
    if s in broken_planned_statuses or s in ('계획', '예정') or '예정' in s:
        return '예정'
    return s


def _low_stock_material_group_rank(name_value):
    name = (name_value or '').strip()
    for idx, keyword in enumerate(LOW_STOCK_MATERIAL_GROUP_ORDER):
        if keyword in name:
            return idx
    return len(LOW_STOCK_MATERIAL_GROUP_ORDER)


def _filter_dashboard_selected_variant_bom_rows(rows):
    if not rows:
        return []

    selected_fields = {
        '실리카': 'selected_silica_material_id',
        '파우치': 'selected_pouch_material_id',
    }
    selected_map = {category: {} for category in selected_fields}
    material_maps = {category: {} for category in selected_fields}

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
        if material_id > 0:
            material_maps[category].setdefault(product_id, [])
            if material_id not in material_maps[category][product_id]:
                material_maps[category][product_id].append(material_id)

    effective_maps = {category: {} for category in selected_fields}
    for category, product_materials in material_maps.items():
        for product_id, material_ids in product_materials.items():
            selected_id = int(selected_map[category].get(product_id) or 0)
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


def _parse_dashboard_todo_due_date(raw_value):
    value = (raw_value or '').strip()
    if not value:
        return None
    try:
        return datetime.strptime(value, '%Y-%m-%d').date()
    except ValueError:
        return None


def _todo_sort_key(row):
    due_date = str(row['due_date'] or '').strip()
    has_due = 0 if due_date else 1
    return (has_due, due_date or '9999-12-31', -(int(row['id'] or 0)))


def _normalize_todo_importance(raw_value):
    value = (raw_value or '').strip().lower()
    if value in ('high', 'medium', 'low'):
        return value
    return ''


def _normalize_todo_status(raw_value, default='processing'):
    value = (raw_value or '').strip().lower()
    if value in ('processing', 'info_needed', 'completed'):
        return value
    return default


def _is_todo_owner(username, created_by):
    return bool((username or '').strip()) and (username or '').strip() == (created_by or '').strip()


def _is_todo_admin():
    return bool((session.get('user') or {}).get('is_admin'))


def _can_manage_dashboard_todo(username, todo_row):
    """Announcements are managed by administrators; regular To-Dos by their author."""
    if int(todo_row.get('is_private') or 0):
        return _is_todo_owner(username, todo_row.get('created_by'))
    if int(todo_row.get('is_announcement') or 0):
        return _is_todo_admin()
    return _is_todo_owner(username, todo_row.get('created_by'))


@bp.route('/dashboard/prefill-shortage-issues', methods=['POST'])
@login_required
def prefill_shortage_issues():
    material_ids = request.form.getlist('material_id[]')
    shortage_qtys = request.form.getlist('shortage_qty[]')
    material_names = request.form.getlist('material_name[]')
    material_units = request.form.getlist('material_unit[]')

    items = []
    for idx, raw_id in enumerate(material_ids):
        try:
            material_id = int(raw_id or 0)
        except Exception:
            material_id = 0
        try:
            shortage_qty = float(shortage_qtys[idx] if idx < len(shortage_qtys) else 0)
        except Exception:
            shortage_qty = 0
        if material_id <= 0 or shortage_qty <= 0:
            continue
        items.append({
            'material_id': material_id,
            'requested_quantity': round(shortage_qty, 2),
            'material_name': (material_names[idx] if idx < len(material_names) else '').strip(),
            'unit': (material_units[idx] if idx < len(material_units) else '').strip(),
            'note': '대시보드 부족 부자재 일괄 추가',
        })

    session['dashboard_issue_prefill'] = items
    return redirect(url_for('materials.materials', req_tab='issue', issue_status='pending'))


@bp.route('/dashboard/todos', methods=['POST'])
@login_required
def create_dashboard_todo():
    workplace = get_workplace()
    username = (session.get('user') or {}).get('username')
    title = (request.form.get('title') or '').strip()
    detail = (request.form.get('detail') or '').strip()
    importance = _normalize_todo_importance(request.form.get('importance'))
    todo_status = _normalize_todo_status(request.form.get('todo_status'))
    is_announcement = (request.form.get('is_announcement') or '').strip() in ('1', 'true', 'on', 'yes')
    is_private = (request.form.get('is_private') or '').strip() in ('1', 'true', 'on', 'yes')
    due_date_raw = (request.form.get('due_date') or '').strip()
    due_date = _parse_dashboard_todo_due_date(due_date_raw)

    if not title:
        flash('제목을 입력해 주세요.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
    if due_date_raw and due_date is None:
        flash('올바른 마감일을 입력해 주세요.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
    if is_announcement and not _is_todo_admin():
        flash('공지는 관리자만 등록할 수 있습니다.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
    if is_announcement and is_private:
        flash('공지는 나만보기 메모로 등록할 수 없습니다.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            INSERT INTO dashboard_todos (workplace, title, detail, importance, due_date, todo_status, is_done, is_announcement, is_private, created_by, done_by, done_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CASE WHEN ? = 'completed' THEN CURRENT_TIMESTAMP ELSE NULL END)
            ''',
            (
                workplace,
                title[:120],
                detail[:2000],
                importance or None,
                due_date.isoformat() if due_date else None,
                todo_status,
                1 if todo_status == 'completed' else 0,
                1 if is_announcement else 0,
                1 if is_private else 0,
                username,
                username if todo_status == 'completed' else None,
                todo_status,
            ),
        )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/dashboard/todos/<int:todo_id>/toggle', methods=['POST'])
@login_required
def toggle_dashboard_todo(todo_id):
    workplace = get_workplace()
    username = (session.get('user') or {}).get('username')
    raw_status = (request.form.get('todo_status') or '').strip()
    if raw_status:
        todo_status = _normalize_todo_status(raw_status)
    else:
        is_done = 1 if (request.form.get('is_done') or '').strip() in ('1', 'true', 'on', 'yes') else 0
        todo_status = 'completed' if is_done else 'processing'

    with db_transaction() as conn:
        cursor = conn.cursor()
        todo_row = cursor.execute(
            '''
            SELECT id, workplace, is_done, todo_status, is_announcement, is_private, created_by
            FROM dashboard_todos
            WHERE id = ? AND (workplace = ? OR COALESCE(is_announcement, 0) = 1)
            ''',
            (todo_id, workplace),
        ).fetchone()
        if not todo_row:
            flash('할 일을 찾을 수 없습니다.', 'warning')
            return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
        if not _can_manage_dashboard_todo(username, dict(todo_row)):
            flash('이 할 일의 상태를 변경할 권한이 없습니다.', 'warning')
            return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

        cursor.execute(
            '''
            UPDATE dashboard_todos
            SET todo_status = ?,
                is_done = CASE WHEN ? = 'completed' THEN 1 ELSE 0 END,
                done_by = CASE WHEN ? = 'completed' THEN ? ELSE NULL END,
                done_at = CASE
                    WHEN ? = 'completed' AND COALESCE(done_at, '') = '' THEN CURRENT_TIMESTAMP
                    WHEN ? = 'completed' THEN done_at
                    ELSE NULL
                END
            WHERE id = ? AND (workplace = ? OR COALESCE(is_announcement, 0) = 1)
            ''',
            (todo_status, todo_status, todo_status, username, todo_status, todo_status, todo_id, workplace),
        )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/dashboard/todos/<int:todo_id>/edit', methods=['POST'])
@login_required
def update_dashboard_todo(todo_id):
    workplace = get_workplace()
    username = (session.get('user') or {}).get('username')
    title = (request.form.get('title') or '').strip()
    detail = (request.form.get('detail') or '').strip()
    importance = _normalize_todo_importance(request.form.get('importance'))
    todo_status = _normalize_todo_status(request.form.get('todo_status'))
    is_announcement = (request.form.get('is_announcement') or '').strip() in ('1', 'true', 'on', 'yes')
    is_private = (request.form.get('is_private') or '').strip() in ('1', 'true', 'on', 'yes')
    due_date_raw = (request.form.get('due_date') or '').strip()
    due_date = _parse_dashboard_todo_due_date(due_date_raw)

    if not title:
        flash('제목을 입력해 주세요.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
    if due_date_raw and due_date is None:
        flash('올바른 마감일을 입력해 주세요.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
    if is_announcement and not _is_todo_admin():
        flash('공지는 관리자만 등록할 수 있습니다.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
    if is_announcement and is_private:
        flash('공지는 나만보기 메모로 등록할 수 없습니다.', 'warning')
        return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

    with db_transaction() as conn:
        cursor = conn.cursor()
        existing = cursor.execute(
            '''
            SELECT id, created_by, is_announcement, is_private
            FROM dashboard_todos
            WHERE id = ? AND (workplace = ? OR COALESCE(is_announcement, 0) = 1)
            ''',
            (todo_id, workplace),
        ).fetchone()
        if not existing:
            flash('할 일을 찾을 수 없습니다.', 'warning')
            return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
        if not _can_manage_dashboard_todo(username, dict(existing)):
            flash('이 할 일을 수정할 권한이 없습니다.', 'warning')
            return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

        cursor.execute(
            '''
            UPDATE dashboard_todos
            SET title = ?,
                detail = ?,
                importance = ?,
                due_date = ?,
                is_announcement = ?,
                is_private = ?,
                todo_status = ?,
                is_done = CASE WHEN ? = 'completed' THEN 1 ELSE 0 END,
                done_by = CASE WHEN ? = 'completed' THEN ? ELSE NULL END,
                done_at = CASE
                    WHEN ? = 'completed' AND COALESCE(done_at, '') = '' THEN CURRENT_TIMESTAMP
                    WHEN ? = 'completed' THEN done_at
                    ELSE NULL
                END
            WHERE id = ? AND (workplace = ? OR COALESCE(is_announcement, 0) = 1)
            ''',
            (
                title[:120],
                detail[:2000],
                importance or None,
                due_date.isoformat() if due_date else None,
                1 if is_announcement else 0,
                1 if is_private else 0,
                todo_status,
                todo_status,
                todo_status,
                username,
                todo_status,
                todo_status,
                todo_id,
                workplace,
            ),
        )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/dashboard/todos/<int:todo_id>/delete', methods=['POST'])
@login_required
def delete_dashboard_todo(todo_id):
    workplace = get_workplace()
    username = (session.get('user') or {}).get('username')
    with db_transaction() as conn:
        cursor = conn.cursor()
        existing = cursor.execute(
            '''
            SELECT id, created_by, is_announcement, is_private
            FROM dashboard_todos
            WHERE id = ? AND (workplace = ? OR COALESCE(is_announcement, 0) = 1)
            ''',
            (todo_id, workplace),
        ).fetchone()
        if not existing:
            flash('할 일을 찾을 수 없습니다.', 'warning')
            return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
        if not _can_manage_dashboard_todo(username, dict(existing)):
            flash('이 할 일을 삭제할 권한이 없습니다.', 'warning')
            return redirect(request.form.get('next') or request.referrer or url_for('main.index'))
        cursor.execute(
            '''
            DELETE FROM dashboard_todos
            WHERE id = ? AND (workplace = ? OR COALESCE(is_announcement, 0) = 1)
            ''',
            (todo_id, workplace),
        )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/dashboard')
@bp.route('/')
@login_required
def index():
    """대시보드"""
    view = request.args.get('dashboard_ui')
    if view in ('classic', 'overview'):
        session['dashboard_ui'] = view
    classic = session.get('dashboard_ui') == 'classic'
    workplace = get_workplace()
    todo_username = (session.get('user') or {}).get('username') or ''
    conn = get_db()
    cursor = conn.cursor()

    def _load_fallback_low_stock_materials():
        cursor.execute(
            '''
            SELECT
                m.id,
                COALESCE(NULLIF(TRIM(m.code), ''), printf('M%05d', m.id)) AS code,
                COALESCE(NULLIF(TRIM(m.name), ''), printf('자재 %d', m.id)) AS name,
                COALESCE(m.unit, '') AS unit,
                ROUND(COALESCE(m.current_stock, 0), 1) AS current_stock,
                ROUND(COALESCE(m.min_stock, 0), 1) AS required_qty,
                ROUND(COALESCE(m.min_stock, 0) - COALESCE(m.current_stock, 0), 1) AS shortage_qty
            FROM materials m
            WHERE COALESCE(m.min_stock, 0) > 0
              AND COALESCE(m.current_stock, 0) < COALESCE(m.min_stock, 0)
              AND (m.workplace = ? OR m.workplace = ? OR m.workplace IS NULL)
            ORDER BY shortage_qty DESC, name ASC, code ASC
            ''',
            (workplace, SHARED_WORKPLACE),
        )
        return [dict(row) for row in cursor.fetchall()]

    def _load_fallback_raw_shortages():
        # 원초 부족은 예정 생산량에서 산출한 필요 수량이 있을 때만 판단한다.
        # 재고가 0이라는 사실만으로는 부족 수량이 0인 항목이 알림에 표시될 수 있다.
        return []

    # 오늘부터 7일 후까지와 지난 30일의 미완료 일정
    today = today_local()
    week_end = today + timedelta(days=7)
    schedule_window_start = today - timedelta(days=30)
    cursor.execute('''
        SELECT ps.id, ps.scheduled_date, ps.planned_boxes, ps.status, ps.note,
               p.name AS product_name, ps.line,
               COALESCE(pr.id, (
                   SELECT MIN(linked.id) FROM productions linked
                   WHERE linked.schedule_id = ps.id AND linked.workplace = ps.workplace
                     AND linked.product_id = ps.product_id
                   HAVING COUNT(*) = 1
               )) AS production_id
        FROM production_schedules ps
        LEFT JOIN products p ON ps.product_id = p.id
        LEFT JOIN productions pr ON pr.id = ps.production_id
          AND pr.workplace = ps.workplace AND pr.product_id = ps.product_id
          AND (COALESCE(pr.schedule_id, 0) = 0 OR pr.schedule_id = ps.id)
        WHERE ps.scheduled_date BETWEEN ? AND ? AND ps.workplace = ?
        ORDER BY ps.scheduled_date
    ''', (schedule_window_start.isoformat(), week_end.isoformat(), workplace))
    schedule_rows = cursor.fetchall()
    schedules = []
    for row in schedule_rows:
        schedule = dict(row)
        normalized_status = _normalize_dashboard_schedule_status(schedule.get('status'))
        scheduled_date = str(schedule.get('scheduled_date') or '').strip()
        if scheduled_date and scheduled_date < today.isoformat() and normalized_status not in {'예정', '진행중'}:
            continue
        schedule['display_status'] = normalized_status
        schedules.append(schedule)

    # 전체 예정·진행 중 일정의 BOM 기준 부족량
    cursor.execute(
        '''
        SELECT ps.product_id, ps.planned_boxes, ps.status
        FROM production_schedules ps
        WHERE ps.workplace = ?
        ORDER BY ps.scheduled_date, ps.id
        ''',
        (workplace,),
    )
    product_box_map = {}
    for row in cursor.fetchall():
        status = _normalize_dashboard_schedule_status(row['status'])
        if status not in {'예정', '진행중'}:
            continue
        product_id = int(row['product_id'] or 0)
        planned_boxes = float(row['planned_boxes'] or 0)
        if product_id <= 0 or planned_boxes <= 0:
            continue
        product_box_map[product_id] = product_box_map.get(product_id, 0.0) + planned_boxes

    low_stock_materials = []
    raw_shortages = []
    material_need_map = {}
    has_planned_shortage_basis = bool(product_box_map)
    if product_box_map:
        product_ids = list(product_box_map.keys())
        placeholders = ','.join(['?'] * len(product_ids))
        cursor.execute(
            f'''
            SELECT
                b.product_id,
                b.material_id,
                COALESCE(b.quantity_per_box, 0) as quantity_per_box,
                m.name as material_name,
                COALESCE(m.code, printf('M%05d', m.id)) as material_code,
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
        material_bom_rows = _filter_dashboard_selected_variant_bom_rows(cursor.fetchall())

        material_ids = sorted({int(row['material_id'] or 0) for row in material_bom_rows if int(row['material_id'] or 0) > 0})
        workplace_material_stock_map = {}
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
                workplace_material_stock_map = {int(r['material_id']): float(r['qty'] or 0) for r in cursor.fetchall()}

        for row in material_bom_rows:
            product_id = int(row['product_id'] or 0)
            material_id = int(row['material_id'] or 0)
            if product_id <= 0 or material_id <= 0 or product_id not in product_box_map:
                continue
            qty_per_box = float(row['quantity_per_box'] or 0)
            if qty_per_box <= 0:
                continue
            required_qty = qty_per_box * float(product_box_map.get(product_id) or 0)
            if required_qty <= 0:
                continue
            if material_id not in material_need_map:
                material_need_map[material_id] = {
                    'id': material_id,
                    'code': row['material_code'] or f'M{material_id:05d}',
                    'name': row['material_name'] or f'자재 {material_id}',
                    'unit': row['unit'] or '',
                    'current_stock': float(workplace_material_stock_map.get(material_id, 0.0) or 0.0),
                    'required_qty': 0.0,
                }
            material_need_map[material_id]['required_qty'] += required_qty

        for item in material_need_map.values():
            current_stock = float(item['current_stock'] or 0)
            required_qty = float(item['required_qty'] or 0)

            # Keep the shortage decision aligned with the dashboard's displayed precision
            # so tiny floating-point residuals don't survive as "부족 0.0".
            current_stock_rounded = round(current_stock, 1)
            required_qty_rounded = round(required_qty, 1)
            shortage_qty = round(required_qty_rounded - current_stock_rounded, 1)

            if shortage_qty > 0:
                item['current_stock'] = current_stock_rounded
                item['required_qty'] = required_qty_rounded
                item['shortage_qty'] = shortage_qty
                low_stock_materials.append(item)

        low_stock_materials.sort(
            key=lambda x: (
                _low_stock_material_group_rank(x.get('name')),
                x.get('name') or '',
                x.get('code') or '',
                -float(x.get('shortage_qty') or 0),
            )
        )

        cursor.execute(
            f'''
            SELECT
                b.product_id,
                b.raw_material_id,
                COALESCE(p.sok_per_box, b.quantity_per_box, 0) as raw_qty_per_box,
                COALESCE(b.quantity_per_box, 0) as quantity_per_box,
                rm.name as raw_name,
                COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id)) as raw_code,
                '' as material_category,
                0 as material_id,
                COALESCE(p.selected_silica_material_id, 0) as selected_silica_material_id,
                COALESCE(p.selected_pouch_material_id, 0) as selected_pouch_material_id
            FROM bom b
            JOIN products p ON p.id = b.product_id
            JOIN raw_materials rm ON rm.id = b.raw_material_id
            WHERE b.product_id IN ({placeholders})
              AND b.raw_material_id IS NOT NULL
            ''',
            product_ids,
        )
        bom_rows = _filter_dashboard_selected_variant_bom_rows(cursor.fetchall())

        cursor.execute(
            '''
            SELECT
                COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) as raw_code,
                MIN(name) as raw_name,
                COALESCE(SUM(COALESCE(current_stock, 0)), 0) as current_stock
            FROM raw_materials
            WHERE workplace = ?
            GROUP BY COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id))
            ''',
            (workplace,),
        )
        raw_stock_map = {str(r['raw_code']): float(r['current_stock'] or 0) for r in cursor.fetchall()}

        raw_need_map = {}
        seen_product_raw_keys = set()
        for row in bom_rows:
            product_id = int(row['product_id'] or 0)
            if product_id not in product_box_map:
                continue
            raw_code = str(row['raw_code'] or '').strip()
            if not raw_code:
                continue
            dedupe_key = (product_id, raw_code)
            if dedupe_key in seen_product_raw_keys:
                continue
            seen_product_raw_keys.add(dedupe_key)
            qty_per_box = float(row['raw_qty_per_box'] or row['quantity_per_box'] or 0)
            if qty_per_box <= 0:
                continue
            required_qty = qty_per_box * float(product_box_map.get(product_id) or 0)
            if required_qty <= 0:
                continue
            if raw_code not in raw_need_map:
                raw_need_map[raw_code] = {
                    'code': raw_code,
                    'name': row['raw_name'] or raw_code,
                    'unit': '속',
                    'current_stock': float(raw_stock_map.get(raw_code, 0.0) or 0.0),
                    'required_qty': 0.0,
                }
            raw_need_map[raw_code]['required_qty'] += required_qty

        for item in raw_need_map.values():
            current_stock = float(item['current_stock'] or 0)
            required_qty = float(item['required_qty'] or 0)
            current_stock_rounded = round(current_stock, 1)
            required_qty_rounded = round(required_qty, 1)
            shortage_qty = round(required_qty_rounded - current_stock_rounded, 1)
            if shortage_qty > 0:
                item['current_stock'] = current_stock_rounded
                item['required_qty'] = required_qty_rounded
                item['shortage_qty'] = shortage_qty
                raw_shortages.append(item)

        raw_shortages.sort(key=lambda x: (-x['shortage_qty'], x['code'], x['name']))

    if not has_planned_shortage_basis:
        low_stock_materials = _load_fallback_low_stock_materials()
        raw_shortages = _load_fallback_raw_shortages()

    # 최근 생산 통계
    month_start = today.replace(day=1)
    monthly = cursor.execute("""
        SELECT COUNT(*) AS count, COALESCE(SUM(actual_boxes), 0) AS boxes
        FROM productions
        WHERE workplace = ? AND status = '완료' AND production_date >= ? AND production_date < ?
    """, (workplace, month_start.isoformat(), (today + timedelta(days=1)).isoformat())).fetchone()
    days_ago_30 = today - timedelta(days=29)
    cursor.execute('''
        SELECT p.name, SUM(pr.actual_boxes) as total_boxes, COUNT(*) as production_count
        FROM productions pr
        LEFT JOIN products p ON pr.product_id = p.id
        WHERE pr.production_date >= ? AND pr.production_date < ? AND pr.status = '완료' AND pr.workplace = ?
        GROUP BY pr.product_id
        ORDER BY total_boxes DESC
        LIMIT 5
    ''', (days_ago_30.isoformat(), (today + timedelta(days=1)).isoformat(), workplace))
    production_stats = cursor.fetchall()

    # 진행 중 불출 요청
    cursor.execute('''
        SELECT
            lir.id, lir.material_id,
            lir.status,
            lir.requested_quantity,
            lir.requested_at,
            lir.note,
            lir.requester_workplace,
            COALESCE(m.name, lir.material_name) as material_name,
            COALESCE(m.unit, lir.unit) as material_unit
        FROM logistics_issue_requests lir
        LEFT JOIN materials m ON lir.material_id = m.id
        WHERE COALESCE(lir.request_type, 'ISSUE') = 'ISSUE'
          AND lir.status = '요청'
          AND lir.requester_workplace = ?
        ORDER BY lir.requested_at DESC, lir.id DESC
    ''', (workplace,))
    pending_issues = cursor.fetchall()

    cursor.execute(
        '''
        SELECT
            id,
            workplace,
            title,
            detail,
            due_date,
            importance,
            todo_status,
            is_done,
            is_announcement,
            is_private,
            created_by,
            created_at,
            done_by,
            done_at
        FROM dashboard_todos
        WHERE (workplace = ? OR COALESCE(is_announcement, 0) = 1)
          AND (COALESCE(is_private, 0) = 0 OR created_by = ?)
        ''',
        (workplace, todo_username),
    )
    todo_rows = cursor.fetchall()
    dashboard_todos = []
    completed_dashboard_todos = []
    processing_dashboard_todos = []
    info_needed_dashboard_todos = []
    due_soon_dashboard_todos = []
    overdue_dashboard_todos = []
    for row in todo_rows:
        item = dict(row)
        item['todo_status'] = _normalize_todo_status(item.get('todo_status'), 'completed' if int(item.get('is_done') or 0) else 'processing')
        due_date = _parse_dashboard_todo_due_date(item.get('due_date'))
        item['due_date_obj'] = due_date
        item['is_due_soon'] = bool(due_date and today <= due_date <= (today + timedelta(days=3)))
        item['is_overdue'] = bool(due_date and due_date < today and item['todo_status'] != 'completed')
        item['status_label'] = {
            'completed': '완료',
            'processing': '처리중',
            'info_needed': '정보 보강 필요',
        }.get(item['todo_status'], '처리중')
        if item['todo_status'] == 'completed':
            completed_dashboard_todos.append(item)
        else:
            dashboard_todos.append(item)
            if item['todo_status'] == 'processing':
                processing_dashboard_todos.append(item)
            elif item['todo_status'] == 'info_needed':
                info_needed_dashboard_todos.append(item)
            if item['is_due_soon']:
                due_soon_dashboard_todos.append(item)
            if item['is_overdue']:
                overdue_dashboard_todos.append(item)

    dashboard_todos.sort(key=_todo_sort_key)
    completed_dashboard_todos.sort(key=lambda item: (str(item.get('done_at') or ''), str(item.get('created_at') or '')), reverse=True)
    processing_dashboard_todos.sort(key=_todo_sort_key)
    info_needed_dashboard_todos.sort(key=_todo_sort_key)
    due_soon_dashboard_todos.sort(key=_todo_sort_key)
    overdue_dashboard_todos.sort(key=_todo_sort_key)

    conn.close()

    return render_template('dashboard.html' if classic else 'dashboard_overview.html',
                         monthly=monthly,
                         end_date=week_end,
                         pending_ids={r['material_id'] for r in pending_issues},
                         user=session['user'],
                         workplace=workplace,
                         has_planned_shortage_basis=has_planned_shortage_basis,
                         low_stock_materials=low_stock_materials,
                         low_stock_material_ids_json=json.dumps([int(item['id']) for item in low_stock_materials], ensure_ascii=False),
                         low_stock_material_ids_csv=','.join(str(int(item['id'])) for item in low_stock_materials),
                          raw_shortages=raw_shortages,
                          schedules=schedules,
                          production_stats=production_stats,
                          pending_issues=pending_issues,
                          dashboard_todos=dashboard_todos,
                          completed_dashboard_todos=completed_dashboard_todos,
                          processing_dashboard_todos=processing_dashboard_todos,
                          info_needed_dashboard_todos=info_needed_dashboard_todos,
                          due_soon_dashboard_todos=due_soon_dashboard_todos,
                         overdue_dashboard_todos=overdue_dashboard_todos,
                          updated_at=now_local().strftime("%H:%M"), today=today)


@bp.route('/today-work')
@login_required
def today_work():
    """A compact, mobile-first operating board for the selected workplace."""
    workplace = get_workplace()
    today = today_local()
    todo_username = (session.get('user') or {}).get('username') or ''
    with db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT
                ps.id AS schedule_id, ps.product_id, ps.scheduled_date, ps.planned_boxes,
                ps.status AS schedule_status, ps.note, ps.line, ps.production_id,
                p.name AS product_name, p.code AS product_code,
                pr.id AS production_id_joined, pr.status AS production_status,
                pr.actual_boxes, pr.entry_mode
            FROM production_schedules ps
            LEFT JOIN products p ON p.id = ps.product_id
            LEFT JOIN productions pr ON pr.id = ps.production_id
            WHERE ps.scheduled_date = ? AND ps.workplace = ?
            ORDER BY COALESCE(ps.line, ''), ps.id
            ''',
            (today.isoformat(), workplace),
        )
        productions = []
        for row in cursor.fetchall():
            item = dict(row)
            item['production_id'] = int(item.get('production_id_joined') or item.get('production_id') or 0)
            item['status'] = _normalize_dashboard_schedule_status(
                item.get('production_status') or item.get('schedule_status')
            )
            productions.append(item)

        # Material needs on this page are based exclusively on today's open
        # production schedules. Future schedules must not appear as a current
        # shortage for the operator.
        today_plan_by_product = {}
        for item in productions:
            if item['status'] == '완료':
                continue
            product_id = int(item.get('product_id') or 0)
            planned_boxes = float(item.get('planned_boxes') or 0)
            if product_id > 0 and planned_boxes > 0:
                today_plan_by_product[product_id] = today_plan_by_product.get(product_id, 0.0) + planned_boxes

        material_products = {}
        for production in productions:
            product_id = int(production.get('product_id') or 0)
            if product_id:
                material_products.setdefault(product_id, {
                    'id': product_id, 'name': production.get('product_name') or '상품 미지정',
                    'items': [], 'shortage_count': 0,
                })
        if today_plan_by_product:
            product_ids = list(today_plan_by_product)
            placeholders = ','.join(['?'] * len(product_ids))
            bom_rows = _filter_dashboard_selected_variant_bom_rows(cursor.execute(
                f'''
                SELECT b.product_id, b.material_id, COALESCE(b.quantity_per_box, 0) AS quantity_per_box,
                       m.name AS material_name, COALESCE(m.code, printf('M%05d', m.id)) AS material_code,
                       COALESCE(m.unit, '') AS unit, COALESCE(m.category, '') AS material_category,
                       COALESCE(p.selected_silica_material_id, 0) AS selected_silica_material_id,
                       COALESCE(p.selected_pouch_material_id, 0) AS selected_pouch_material_id
                FROM bom b
                JOIN products p ON p.id = b.product_id
                JOIN materials m ON m.id = b.material_id
                WHERE b.product_id IN ({placeholders}) AND b.material_id IS NOT NULL
                ''',
                product_ids,
            ).fetchall())
            material_ids = sorted({int(row['material_id'] or 0) for row in bom_rows if int(row['material_id'] or 0) > 0})
            stock_by_material = {}
            location = cursor.execute(
                '''SELECT id FROM inv_locations WHERE name = ? OR workplace_code = ?
                   ORDER BY CASE WHEN name = ? THEN 0 ELSE 1 END, id LIMIT 1''',
                (workplace, workplace, workplace),
            ).fetchone()
            if location and material_ids:
                material_placeholders = ','.join(['?'] * len(material_ids))
                stock_rows = cursor.execute(
                    f'''
                    SELECT ml.material_id, COALESCE(SUM(b.qty), 0) AS qty
                    FROM inv_material_lot_balances b
                    JOIN material_lots ml ON ml.id = b.material_lot_id
                    WHERE b.location_id = ? AND ml.material_id IN ({material_placeholders})
                      AND COALESCE(ml.is_disposed, 0) = 0
                    GROUP BY ml.material_id
                    ''',
                    [int(location['id']), *material_ids],
                ).fetchall()
                stock_by_material = {int(row['material_id']): float(row['qty'] or 0) for row in stock_rows}
            needs = {}
            product_needs = {}
            for row in bom_rows:
                material_id = int(row['material_id'] or 0)
                if material_id <= 0:
                    continue
                item = needs.setdefault(material_id, {
                    'id': material_id, 'name': row['material_name'], 'code': row['material_code'],
                    'unit': row['unit'], 'current_stock': float(stock_by_material.get(material_id, 0)), 'required_qty': 0.0,
                })
                item['required_qty'] += float(row['quantity_per_box'] or 0) * today_plan_by_product[int(row['product_id'])]
                product_id = int(row['product_id'])
                key = (product_id, material_id)
                product_needs[key] = product_needs.get(key, 0.0) + float(row['quantity_per_box'] or 0) * today_plan_by_product[product_id]
            for (product_id, material_id), required_qty in product_needs.items():
                total = needs[material_id]
                shortage_qty = max(0, round(total['required_qty'] - total['current_stock'], 1))
                item = dict(total, current_stock=round(total['current_stock'], 1),
                            required_qty=round(required_qty, 1), total_required_qty=round(total['required_qty'], 1),
                            shortage_qty=shortage_qty)
                material_products[product_id]['items'].append(item)
                if shortage_qty > 0:
                    material_products[product_id]['shortage_count'] += 1
            for product in material_products.values():
                product['items'].sort(key=lambda item: (-item['shortage_qty'], item['name'] or ''))

        # Today's planned work is also used to surface raw-material shortages,
        # not only materials that happen to have a configured minimum stock.
        planned_by_product = today_plan_by_product
        raw_shortages = []
        completed_production_ids = sorted({item['production_id'] for item in productions if item['status'] == '완료' and item['production_id']})
        if planned_by_product or completed_production_ids:
            product_ids = list(planned_by_product)
            placeholders = ','.join(['?'] * len(product_ids))
            cursor.execute(
                '''
                SELECT COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id)) AS code,
                       COALESCE(SUM(COALESCE(current_stock, 0)), 0) AS current_stock
                FROM raw_materials
                WHERE workplace = ?
                GROUP BY COALESCE(NULLIF(TRIM(code), ''), printf('RM%05d', id))
                ''',
                (workplace,),
            )
            raw_stock_by_code = {row['code']: float(row['current_stock'] or 0) for row in cursor.fetchall()}
            raw_needs = {}
            # A raw material can have multiple lots/master records with the same
            # code. BOM rows for those records represent the same raw-material
            # requirement, so count that product/code combination only once.
            seen_product_raw_codes = set()
            for row in (cursor.execute(
                f'''
                SELECT b.product_id, b.raw_material_id, b.quantity_per_box,
                       COALESCE(p.sok_per_box, b.quantity_per_box, 0) AS qty_per_box,
                       COALESCE(NULLIF(TRIM(rm.code), ''), printf('RM%05d', rm.id)) AS code,
                       rm.name
                FROM bom b
                JOIN products p ON p.id = b.product_id
                JOIN raw_materials rm ON rm.id = b.raw_material_id
                WHERE b.product_id IN ({placeholders}) AND b.raw_material_id IS NOT NULL
                ''',
                product_ids,
            ).fetchall() if product_ids else []):
                code = row['code']
                product_id = int(row['product_id'] or 0)
                dedupe_key = (product_id, code)
                if not code or dedupe_key in seen_product_raw_codes:
                    continue
                seen_product_raw_codes.add(dedupe_key)
                raw_needs.setdefault(code, {'name': row['name'] or code, 'required_qty': 0.0})
                raw_needs[code]['required_qty'] += float(row['qty_per_box'] or 0) * planned_by_product[product_id]
            if completed_production_ids:
                usage_placeholders = ','.join(['?'] * len(completed_production_ids))
                usage_rows = cursor.execute(
                    f"""
                    SELECT COALESCE(NULLIF(TRIM(rm.code), ''),
                                    CASE WHEN rm.id IS NOT NULL THEN printf('RM%05d', rm.id)
                                         ELSE 'name:' || COALESCE(NULLIF(TRIM(pmu.raw_material_name), ''), '원초') END) AS code,
                           COALESCE(NULLIF(TRIM(rm.name), ''), NULLIF(TRIM(pmu.raw_material_name), ''), '원초') AS name,
                           SUM(COALESCE(pmu.actual_quantity, 0)) AS used_qty
                    FROM production_material_usage pmu
                    LEFT JOIN raw_materials rm ON rm.id = pmu.raw_material_id
                    WHERE pmu.production_id IN ({usage_placeholders})
                      AND pmu.material_id IS NULL AND pmu.component_product_id IS NULL
                      AND COALESCE(pmu.actual_quantity, 0) > 0
                    GROUP BY code, name
                    """, completed_production_ids,
                ).fetchall()
                for row in usage_rows:
                    item = raw_needs.setdefault(row['code'], {'name': row['name'], 'required_qty': 0.0})
                    item['used_qty'] = item.get('used_qty', 0.0) + float(row['used_qty'] or 0)
            for code, item in raw_needs.items():
                current_stock = round(raw_stock_by_code.get(code, 0.0), 1)
                required_qty = round(item['required_qty'], 1)
                raw_shortages.append({
                    'name': item['name'], 'code': code, 'unit': '속', 'current_stock': current_stock,
                    'required_qty': required_qty, 'used_qty': round(item.get('used_qty', 0), 1),
                    'shortage_qty': max(0, round(required_qty - current_stock, 1)),
                })
            raw_shortages.sort(key=lambda item: (-item['shortage_qty'], item['name']))

        cursor.execute(
            '''
            SELECT lir.id, lir.material_name, lir.unit, lir.requested_quantity,
                   lir.requested_at, lir.note, lir.request_type
            FROM logistics_issue_requests lir
            WHERE lir.requester_workplace = ?
              AND lir.status = '요청'
            ORDER BY lir.requested_at DESC, lir.id DESC
            LIMIT 12
            ''',
            (workplace,),
        )
        pending_issues = [dict(row) for row in cursor.fetchall()]
        request_type_labels = {
            'ISSUE': '불출',
            'EXPORT': '반출',
            'RETURN': '반출',
            'TRANSFER': '이동',
        }
        request_type_classes = {
            'ISSUE': 'issue',
            'EXPORT': 'export',
            'RETURN': 'export',
            'TRANSFER': 'transfer',
        }
        for item in pending_issues:
            request_type = str(item.get('request_type') or '').strip().upper()
            item['request_type'] = request_type_labels.get(request_type, '요청')
            item['request_type_class'] = request_type_classes.get(request_type, 'other')

        cursor.execute(
            '''
            SELECT id, title, content, note_color, updated_at
            FROM schedule_special_notes
            WHERE workplace = ? AND note_date = ?
            ORDER BY id DESC
            ''',
            (workplace, today.isoformat()),
        )
        special_notes = [dict(row) for row in cursor.fetchall()]

        # Surface open To-Do items due today through the next three days in
        # the operational exceptions panel. Keep announcement/private access
        # rules identical to the main To-Do list.
        cursor.execute(
            '''
            SELECT id, title, detail, due_date, importance, todo_status, is_done
            FROM dashboard_todos
            WHERE (workplace = ? OR COALESCE(is_announcement, 0) = 1)
              AND (COALESCE(is_private, 0) = 0 OR created_by = ?)
              AND due_date BETWEEN ? AND ?
            ORDER BY due_date ASC, id DESC
            ''',
            (workplace, todo_username, today.isoformat(), (today + timedelta(days=3)).isoformat()),
        )
        urgent_todos = []
        for row in cursor.fetchall():
            item = dict(row)
            status = _normalize_todo_status(
                item.get('todo_status'), 'completed' if int(item.get('is_done') or 0) else 'processing'
            )
            if status == 'completed' or int(item.get('is_done') or 0):
                continue
            due_date = _parse_dashboard_todo_due_date(item.get('due_date'))
            if due_date is None:
                continue
            item['days_remaining'] = (due_date - today).days
            urgent_todos.append(item)

    can_start = (session.get('user') or {}).get('role') in {'production', 'admin'} or bool(
        (session.get('user') or {}).get('is_admin')
    )
    journal_date = today.isoformat()
    # Production entry is handled by the work cards above. Keep the three
    # supporting daily journals together for a fast end-of-shift handoff.
    today_journals = [
        {
            'title': '원재료 일지',
            'description': '원재료 입고·점검 내역 입력',
            'href': f'/journals?tab=raw&raw_date={journal_date}',
            'icon': '🥬',
        },
        {
            'title': '부재료 일지',
            'description': '부재료 사용·점검 내역 입력',
            'href': f'/journals?tab=material&material_scope=yemat&material_date={journal_date}',
            'icon': '📦',
        },
        {
            'title': '포장재 일지',
            'description': '포장재 사용·점검 내역 입력',
            'href': f'/journals?tab=packaging&packaging_date={journal_date}',
            'icon': '🧰',
        },
    ]
    return render_template(
        'today_work.html',
        user=session['user'],
        workplace=workplace,
        today=today,
        productions=productions,
        material_products=list(material_products.values()),
        raw_shortages=raw_shortages,
        pending_issues=pending_issues,
        special_notes=special_notes,
        urgent_todos=urgent_todos,
        can_start=can_start,
        today_journals=today_journals,
    )


@bp.route('/today-work/<int:production_id>/start', methods=['POST'])
@role_required('production')
def start_today_production(production_id):
    """Mark a planned production as in progress without affecting inventory."""
    workplace = get_workplace()
    with db_transaction(mode='IMMEDIATE') as conn:
        production = conn.execute(
            'SELECT id, status, schedule_id, workplace FROM productions WHERE id = ?', (production_id,)
        ).fetchone()
        if not production or (production['workplace'] or '').strip() != workplace:
            return '생산 기록을 찾을 수 없거나 작업장 권한이 없습니다.', 404
        normalized = _normalize_dashboard_schedule_status(production['status'])
        if normalized != '완료':
            conn.execute('UPDATE productions SET status = ? WHERE id = ?', ('\uC9C4\uD589\uC911', production_id))
            if production['schedule_id']:
                conn.execute(
                    'UPDATE production_schedules SET status = ? WHERE id = ?',
                    ('\uC9C4\uD589\uC911', production['schedule_id']),
                )
            audit_log(
                conn, 'update', 'production', production_id,
                {'action': 'start_today_production', 'workplace': workplace},
            )
    return redirect(url_for('main.today_work'))


@bp.route('/select-workplace')
@login_required
def select_workplace():
    """작업장 선택 페이지"""
    return render_template('select_workplace.html', user=session['user'])


@bp.route('/select-workplace/<workplace>')
@login_required
def set_workplace(workplace):
    """작업장 설정"""
    normalized_workplace = normalize_workplace_name(workplace)
    user_workplaces = [normalize_workplace_name(item) for item in session['user']['workplaces']]
    if normalized_workplace in user_workplaces:
        session['workplace'] = normalized_workplace
        session['user'] = build_session_user(session['user'], normalized_workplace)
        return redirect(url_for('main.index'))
    else:
        return "권한이 없습니다", 403


@bp.route('/switch-workplace')
@login_required
def switch_workplace():
    """작업장 전환"""
    return redirect(url_for('main.select_workplace'))


@bp.route('/notifications/<int:notification_id>/read', methods=['POST'])
@login_required
def mark_notification_read(notification_id):
    username = (session.get('user') or {}).get('username')
    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE user_notifications
            SET is_read = 1, read_at = CURRENT_TIMESTAMP
            WHERE id = ? AND username = ?
            ''',
            (notification_id, username),
        )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/notifications/<int:notification_id>/delete', methods=['POST'])
@login_required
def delete_notification(notification_id):
    username = (session.get('user') or {}).get('username')
    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            DELETE FROM user_notifications
            WHERE id = ? AND username = ?
            ''',
            (notification_id, username),
        )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/notifications/dynamic-read', methods=['POST'])
@login_required
def mark_dynamic_notification_read():
    username = (session.get('user') or {}).get('username')
    notification_key = (request.form.get('notification_key') or '').strip()
    signature = (request.form.get('signature') or '').strip()
    if username and notification_key and signature:
        with db_transaction() as conn:
            cursor = conn.cursor()
            cursor.execute(
                '''
                INSERT INTO user_dynamic_notification_reads (username, notification_key, signature, read_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(username, notification_key)
                DO UPDATE SET signature = excluded.signature, read_at = CURRENT_TIMESTAMP
                ''',
                (username, notification_key, signature),
            )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/notifications/dynamic-dismiss', methods=['POST'])
@login_required
def dismiss_dynamic_notification():
    username = (session.get('user') or {}).get('username')
    notification_key = (request.form.get('notification_key') or '').strip()
    signature = (request.form.get('signature') or '').strip()
    if username and notification_key and signature:
        with db_transaction() as conn:
            cursor = conn.cursor()
            cursor.execute(
                '''
                INSERT INTO user_dynamic_notification_reads (username, notification_key, signature, read_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(username, notification_key)
                DO UPDATE SET signature = excluded.signature, read_at = CURRENT_TIMESTAMP
                ''',
                (username, notification_key, signature),
            )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/notifications/read-all', methods=['POST'])
@login_required
def mark_all_notifications_read():
    username = (session.get('user') or {}).get('username')
    dynamic_keys = request.form.getlist('dynamic_notification_key[]')
    dynamic_signatures = request.form.getlist('dynamic_signature[]')
    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE user_notifications
            SET is_read = 1, read_at = CURRENT_TIMESTAMP
            WHERE username = ? AND COALESCE(is_read, 0) = 0
            ''',
            (username,),
        )
        for idx, key in enumerate(dynamic_keys):
            notification_key = (key or '').strip()
            signature = (dynamic_signatures[idx] if idx < len(dynamic_signatures) else '').strip()
            if not notification_key or not signature:
                continue
            cursor.execute(
                '''
                INSERT INTO user_dynamic_notification_reads (username, notification_key, signature, read_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(username, notification_key)
                DO UPDATE SET signature = excluded.signature, read_at = CURRENT_TIMESTAMP
                ''',
                (username, notification_key, signature),
            )
    return redirect(request.form.get('next') or request.referrer or url_for('main.index'))

@bp.route('/profile', methods=['GET', 'POST'])
@login_required
def profile():
    """??? ???"""
    user_id = session['user']['id']

    if request.method == 'POST':
        name = request.form.get('name')
        phone = request.form.get('phone')
        email = request.form.get('email')
        department = request.form.get('department')
        workplace1 = request.form.get('workplace1')
        workplace2 = request.form.get('workplace2')

        with db_transaction() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE users 
                SET name = ?, phone = ?, email = ?, department = ?, workplace1 = ?, workplace2 = ?
                WHERE id = ?
            ''', (name, phone, email, department, workplace1, workplace2, user_id))

            cursor.execute('SELECT * FROM users WHERE id = ?', (user_id,))
            updated_user = cursor.fetchone()

            workplaces = []
            workplace1_value = (updated_user['workplace1'] or '').strip() if updated_user['workplace1'] else ''
            workplace2_value = (updated_user['workplace2'] or '').strip() if updated_user['workplace2'] else ''
            if workplace1_value:
                workplaces.append(workplace1_value)
            if workplace2_value and workplace2_value not in workplaces:
                workplaces.append(workplace2_value)
            if not workplaces:
                workplaces = ['1? ??']

            updated_payload = dict(updated_user)
            updated_payload['workplaces'] = workplaces
            session['user'] = build_session_user(updated_payload, session.get('workplace'))

            current_workplace = session.get('workplace')
            if current_workplace not in workplaces:
                session['workplace'] = workplaces[0]

        return redirect(url_for('main.profile'))

    with db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute('SELECT * FROM users WHERE id = ?', (user_id,))
        user_data = cursor.fetchone()

    return render_template('profile.html', user=user_data)

@bp.route('/profile/change-password', methods=['POST'])
@login_required
def change_password():
    """???? ??"""
    user_id = session['user']['id']
    current_password = request.form.get('current_password')
    new_password = request.form.get('new_password')
    confirm_password = request.form.get('confirm_password')

    if new_password != confirm_password:
        return '''
            <!DOCTYPE html>
            <html><head><meta charset="UTF-8"></head><body>
            <script>
                alert("새 비밀번호가 일치하지 않습니다.");
                window.history.back();
            </script>
            </body></html>
        '''

    with db_transaction() as conn:
        cursor = conn.cursor()
        cursor.execute('SELECT password_hash FROM users WHERE id = ?', (user_id,))
        user = cursor.fetchone()

        if not verify_password(user['password_hash'], current_password):
            return '''
                <!DOCTYPE html>
                <html><head><meta charset="UTF-8"></head><body>
                <script>
                    alert("현재 비밀번호가 올바르지 않습니다.");
                    window.history.back();
                </script>
                </body></html>
            '''

        new_hash = hash_password(new_password)
        cursor.execute('UPDATE users SET password_hash = ? WHERE id = ?', (new_hash, user_id))


    return '''
        <!DOCTYPE html>
        <html><head><meta charset="UTF-8"></head><body>
        <script>
            alert("비밀번호가 변경되었습니다.");
            window.location.href = "/profile";
        </script>
        </body></html>
    '''
