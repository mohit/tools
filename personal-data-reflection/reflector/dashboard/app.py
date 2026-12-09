"""Flask web application for personal data reflection dashboard."""

import hashlib
import hmac
import math
import os
import secrets
from datetime import datetime, timedelta

from flask import Flask, jsonify, redirect, render_template, request

from reflector.analysis import CorrelationAnalyzer, InsightGenerator, PatternDetector
from reflector.database import ReflectionDB

SECRET_ENV = "REFLECT_DASHBOARD_SECRET"
LOGIN_PARAM = "token"


def ensure_dashboard_secret() -> tuple[str, bool]:
    """Return the dashboard secret, generating one into the environment if unset.

    The value lives in the environment so the debug reloader's child process
    serves with the same secret as the parent that printed the login URL.
    Returns ``(secret, generated)``.
    """
    secret = os.environ.get(SECRET_ENV, "")
    if secret:
        return secret, False
    secret = secrets.token_urlsafe(32)
    os.environ[SECRET_ENV] = secret
    return secret, True


def print_login_hint(port: int, secret: str, generated: bool) -> None:
    """Tell the owner how to open the dashboard; only once per reloader pair."""
    if os.environ.get("WERKZEUG_RUN_MAIN") == "true":
        return
    if generated:
        print(f"Open http://localhost:{port}/?{LOGIN_PARAM}={secret}")
    else:
        print(f"Open http://localhost:{port}/?{LOGIN_PARAM}=<value of {SECRET_ENV}>")
    print(f"API clients send the header: Authorization: Bearer <value of {SECRET_ENV}>")


def create_app(db_path: str = "./data/reflection.duckdb", secret: str | None = None):
    """Create and configure Flask app.

    Every request must present the dashboard secret (``secret`` or, when not
    given, ``REFLECT_DASHBOARD_SECRET`` read now). With no secret the app
    refuses every request.
    """
    app = Flask(__name__)
    app.config['DB_PATH'] = db_path

    if secret is None:
        secret = os.environ.get(SECRET_ENV, "")
    secret_bytes = secret.encode() if secret else None
    if secret_bytes:
        cookie_value = hmac.new(secret_bytes, b"reflect-dashboard-cookie", hashlib.sha256).hexdigest()
        # Cookies are shared across ports on one host; a per-secret name keeps
        # two dashboards from overwriting each other's login.
        cookie_name = "reflect_dashboard_" + hashlib.sha256(cookie_value.encode()).hexdigest()[:12]
    else:
        cookie_value = None
        cookie_name = None

    def matches(supplied: str | None, expected: bytes | None) -> bool:
        if not supplied or not expected:
            return False
        return hmac.compare_digest(supplied.encode(), expected)

    def unauthorized():
        response = jsonify({
            'error': {
                'code': 'unauthorized',
                'message': 'Open the login URL printed by `reflect.py serve`, '
                           f'or send Authorization: Bearer <{SECRET_ENV}>.'
            }
        })
        response.status_code = 401
        response.headers['WWW-Authenticate'] = 'Bearer'
        return response

    @app.before_request
    def require_secret():
        if not secret_bytes:
            return unauthorized()

        if request.path == '/' and LOGIN_PARAM in request.args:
            if request.method != 'GET' or not matches(request.args.get(LOGIN_PARAM), secret_bytes):
                return unauthorized()
            response = redirect('./', code=303)
            response.set_cookie(
                cookie_name,
                cookie_value,
                httponly=True,
                samesite='Strict',
            )
            return response

        header = request.headers.get('Authorization')
        if header is not None:
            scheme, _, token = header.partition(' ')
            if scheme.lower() == 'bearer' and matches(token, secret_bytes):
                return None
            return unauthorized()

        if matches(request.cookies.get(cookie_name), cookie_value.encode()):
            return None
        return unauthorized()

    def clean_nan(data):
        """Recursively replace NaN with None for JSON serialization."""
        if isinstance(data, dict):
            return {k: clean_nan(v) for k, v in data.items()}
        elif isinstance(data, list):
            return [clean_nan(v) for v in data]
        elif isinstance(data, float) and math.isnan(data):
            return None
        return data

    def get_db():
        """Get database connection."""
        return ReflectionDB(app.config['DB_PATH'])

    @app.route('/')
    def index():
        """Main dashboard page."""
        return render_template('index.html')

    @app.route('/api/overview')
    def api_overview():
        """Get overview statistics."""
        db = get_db()
        min_date, max_date = db.get_date_range()

        if not min_date or not max_date:
            return jsonify({
                'error': 'No data available',
                'has_data': False
            })

        # Get current month stats
        now = datetime.now()
        current_month_stats = db.get_monthly_stats(now.year, now.month)

        # Get previous month for comparison
        prev_month = now.replace(day=1) - timedelta(days=1)
        prev_month_stats = db.get_monthly_stats(prev_month.year, prev_month.month)

        db.close()

        return jsonify(clean_nan({
            'has_data': True,
            'date_range': {
                'start': str(min_date),
                'end': str(max_date)
            },
            'current_month': {
                'year': now.year,
                'month': now.month,
                'stats': current_month_stats
            },
            'previous_month': {
                'year': prev_month.year,
                'month': prev_month.month,
                'stats': prev_month_stats
            }
        }))

    @app.route('/api/monthly/<int:year>/<int:month>')
    def api_monthly(year, month):
        """Get monthly statistics and insights."""
        db = get_db()
        stats = db.get_monthly_stats(year, month)

        # Generate insights
        insight_gen = InsightGenerator(db.con)
        insights = insight_gen.generate_monthly_insights(year, month)

        db.close()

        return jsonify(clean_nan({
            'year': year,
            'month': month,
            'stats': stats,
            'insights': insights
        }))

    @app.route('/api/daily/<start_date>/<end_date>')
    def api_daily(start_date, end_date):
        """Get daily data for date range."""
        db = get_db()
        metrics = db.get_health_metrics(start_date, end_date)
        workouts = db.get_workouts(start_date, end_date)
        db.close()

        # Convert to JSON-serializable format
        metrics_data = [
            {
                'date': str(row[0]),
                'steps': row[1],
                'distance_km': row[2],
                'active_energy': row[3],
                'resting_energy': row[4],
                'exercise_minutes': row[5],
                'flights_climbed': row[6],
                'resting_hr': row[7],
                'walking_hr': row[8],
                'hrv': row[9],
                'sleep_hours': row[10],
                'sleep_quality': row[11],
                'body_mass': row[12]
            }
            for row in metrics
        ]

        workouts_data = [
            {
                'id': row[0],
                'source': row[1],
                'type': row[2],
                'start_time': str(row[3]),
                'end_time': str(row[4]),
                'duration_minutes': row[5],
                'distance_km': row[6],
                'elevation_gain_m': row[7],
                'calories': row[8],
                'avg_hr': row[9],
                'max_hr': row[10]
            }
            for row in workouts
        ]

        return jsonify(clean_nan({
            'metrics': metrics_data,
            'workouts': workouts_data
        }))

    @app.route('/api/correlations/<start_date>/<end_date>')
    def api_correlations(start_date, end_date):
        """Get correlation analysis."""
        db = get_db()
        analyzer = CorrelationAnalyzer(db.con)
        correlations = analyzer.compute_correlations(start_date, end_date)
        db.close()

        return jsonify(clean_nan(correlations))

    @app.route('/api/patterns/<start_date>/<end_date>')
    def api_patterns(start_date, end_date):
        """Get pattern analysis."""
        db = get_db()
        detector = PatternDetector(db.con)

        patterns = {
            'goals': detector.get_default_criteria(),
            'good_days': detector.find_good_days(start_date, end_date),
            'bad_days': detector.find_bad_days(start_date, end_date),
            'day_of_week': detector.analyze_day_of_week_patterns(start_date, end_date),
            'workouts': detector.find_workout_patterns(start_date, end_date),
            'step_streaks': detector.detect_streaks(start_date, end_date, 'steps', 8000, '>='),
            'sleep_anomalies': detector.detect_anomalies(start_date, end_date, 'sleep_hours', 2.0)
        }

        db.close()

        # Convert dates to strings for JSON serialization
        for day in patterns['good_days']:
            day['date'] = str(day['date'])
        for day in patterns['bad_days']:
            day['date'] = str(day['date'])
        for streak in patterns['step_streaks']:
            streak['start_date'] = str(streak['start_date'])
            streak['end_date'] = str(streak['end_date'])
        for anomaly in patterns['sleep_anomalies']:
            anomaly['date'] = str(anomaly['date'])

        return jsonify(clean_nan(patterns))

    @app.route('/api/summary')
    def api_summary():
        """Get aggregated summary for a specific period."""
        period = request.args.get('period', 'month')
        ref_date_str = request.args.get('date', datetime.now().strftime('%Y-%m-%d'))

        try:
            ref_date = datetime.strptime(ref_date_str, '%Y-%m-%d')
        except ValueError:
            return jsonify({'error': 'Invalid date format'}), 400

        # Calculate date ranges
        if period == 'week':
            # Start of week (Monday)
            start_date = ref_date - timedelta(days=ref_date.weekday())
            end_date = start_date + timedelta(days=6)
            # Previous week
            prev_start = start_date - timedelta(days=7)
            prev_end = end_date - timedelta(days=7)

        elif period == 'month':
            # Start of month
            start_date = ref_date.replace(day=1)
            # End of month
            if start_date.month == 12:
                end_date = start_date.replace(year=start_date.year + 1, month=1, day=1) - timedelta(days=1)
            else:
                end_date = start_date.replace(month=start_date.month + 1, day=1) - timedelta(days=1)

            # Previous month
            prev_end = start_date - timedelta(days=1)
            prev_start = prev_end.replace(day=1)

        elif period == 'quarter':
            # Start of quarter (Jan, Apr, Jul, Oct)
            quarter = (ref_date.month - 1) // 3 + 1
            start_month = (quarter - 1) * 3 + 1
            start_date = ref_date.replace(month=start_month, day=1)

            # End of quarter
            if start_month + 3 > 12:
                end_date = ref_date.replace(year=ref_date.year + 1, month=1, day=1) - timedelta(days=1)
            else:
                end_date = ref_date.replace(month=start_month + 3, day=1) - timedelta(days=1)

            # Previous quarter
            prev_end = start_date - timedelta(days=1)
            # Calculate start of previous quarter
            prev_quarter_end_month = prev_end.month
            prev_quarter_start_month = prev_quarter_end_month - ((prev_quarter_end_month - 1) % 3)
            prev_start = prev_end.replace(month=prev_quarter_start_month, day=1)

        elif period == 'year':
            start_date = ref_date.replace(month=1, day=1)
            end_date = ref_date.replace(month=12, day=31)

            prev_start = start_date.replace(year=start_date.year - 1)
            prev_end = end_date.replace(year=end_date.year - 1)

        else:
            return jsonify({'error': 'Invalid period'}), 400

        # Handle "Period-to-Date" comparison if the period includes today
        today = datetime.now().date()
        current_query_end = end_date.date()
        prev_query_end = prev_end.date()

        if start_date.date() <= today <= end_date.date():
            # Current period is active. We should compare "to-date"
            days_elapsed = (today - start_date.date()).days

            current_query_end = today
            # Clamp previous end to same duration, but do not exceed the previous period end
            prev_query_end = min(
                prev_start.date() + timedelta(days=days_elapsed),
                prev_end.date()
            )

        # Fetch data
        db = get_db()
        current_stats = db.get_aggregated_stats(str(start_date.date()), str(current_query_end))
        previous_stats = db.get_aggregated_stats(str(prev_start.date()), str(prev_query_end))
        db.close()

        return jsonify(clean_nan({
            'period': period,
            'ref_date': ref_date_str,
            'current': {
                'start_date': str(start_date.date()),
                'end_date': str(current_query_end),
                'stats': current_stats
            },
            'previous': {
                'start_date': str(prev_start.date()),
                'end_date': str(prev_query_end),
                'stats': previous_stats
            }
        }))

    @app.route('/api/insights/<int:year>/<int:month>')
    def api_insights(year, month):
        """Get generated insights for a month."""
        db = get_db()
        insight_gen = InsightGenerator(db.con)
        insights = insight_gen.generate_monthly_insights(year, month)
        db.close()

        return jsonify(clean_nan(insights))

    @app.route('/api/goals', methods=['GET'])
    def get_goals():
        """Get user goals."""
        db = get_db()
        goals = db.get_goals()
        db.close()
        return jsonify(goals)

    @app.route('/api/goals', methods=['PUT'])
    def update_goal():
        """Update a goal."""
        data = request.json
        if not data or 'metric' not in data or 'target' not in data:
            return jsonify({
                'error': {
                    'code': 'invalid_payload',
                    'message': 'Missing metric or target'
                }
            }), 400

        target = data['target']
        if isinstance(target, bool):
            return jsonify({
                'error': {
                    'code': 'invalid_target',
                    'message': 'Target must be a number'
                }
            }), 400

        try:
            target_value = float(target)
        except (ValueError, TypeError):
            return jsonify({
                'error': {
                    'code': 'invalid_target',
                    'message': 'Target must be a number'
                }
            }), 400

        db = get_db()
        db.update_goal(data['metric'], target_value, data.get('period', 'daily'))
        goals = db.get_goals()
        db.close()
        return jsonify(goals)

    return app


def run_server(
    db_path: str = "./data/reflection.duckdb",
    port: int = 5000,
    debug: bool = False,
    host: str = "127.0.0.1"
):
    """Run the Flask development server."""
    secret, generated = ensure_dashboard_secret()
    app = create_app(db_path, secret=secret)
    print_login_hint(port, secret, generated)
    # Werkzeug's interactive debugger answers outside the app's secret check,
    # and its PIN is derived from values any local account can read.
    app.run(host=host, port=port, debug=debug, use_debugger=False)
