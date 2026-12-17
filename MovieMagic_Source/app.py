"""Movie Magic: Smart Movie Ticket Booking System (Flask + AWS Boto3 Backend).

Single-file Flask application integrating Amazon DynamoDB, Amazon SNS,
AWS IAM (via instance profile / standard AWS credential chain), and Amazon EC2
deployment support.
"""

from __future__ import annotations

import logging
import os
import re
import secrets
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from typing import Any

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError
import click
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

# Load environment variables from .env if present (safe no-op in production if systemd EnvironmentFile is used)
load_dotenv()

# ---------------------------------------------------------------------------
# Application Configuration & Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("movie_magic")

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

_env_secret = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _env_secret:
    logger.warning(
        "FLASK_SECRET_KEY is not set; using an ephemeral key. "
        "Set FLASK_SECRET_KEY in your environment for persistent sessions."
    )
    _env_secret = secrets.token_hex(32)

app.secret_key = _env_secret
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.environ.get("SESSION_COOKIE_SECURE", "false").lower()
    == "true",
)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "MovieMagic_Users").strip()
MOVIES_TABLE_NAME = os.environ.get("DYNAMODB_MOVIES_TABLE", "MovieMagic_Movies").strip()
SHOWTIMES_TABLE_NAME = os.environ.get(
    "DYNAMODB_SHOWTIMES_TABLE", "MovieMagic_Showtimes"
).strip()
BOOKINGS_TABLE_NAME = os.environ.get(
    "DYNAMODB_BOOKINGS_TABLE", "MovieMagic_Bookings"
).strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

# Theater layout constants: 6 rows (A-F) x 10 columns (1-10) = 60 seats
SEAT_ROWS = ["A", "B", "C", "D", "E", "F"]
SEAT_COLS = list(range(1, 11))
ALL_SEATS = {f"{row}{col}" for row in SEAT_ROWS for col in SEAT_COLS}
TOTAL_SEATS_PER_SHOW = len(ALL_SEATS)

SEAT_TIER_INFO = {
    "A": {"name": "Regular", "multiplier": Decimal("1.00")},
    "B": {"name": "Regular", "multiplier": Decimal("1.00")},
    "C": {"name": "Premium", "multiplier": Decimal("1.25")},
    "D": {"name": "Premium", "multiplier": Decimal("1.25")},
    "E": {"name": "VIP Recliner", "multiplier": Decimal("1.50")},
    "F": {"name": "VIP Recliner", "multiplier": Decimal("1.50")},
}

FORMAT_SURCHARGE = {
    "2D": Decimal("0.00"),
    "3D": Decimal("3.00"),
    "IMAX": Decimal("6.00"),
}

CONVENIENCE_FEE_PER_TICKET = Decimal("1.50")

GENRE_OPTIONS = [
    "Sci-Fi",
    "Action",
    "Drama",
    "Comedy",
    "Thriller",
    "Animation",
    "Fantasy",
]

CITY_OPTIONS = [
    "New York",
    "San Francisco",
    "Chicago",
    "Austin",
    "Seattle",
]

POSTER_THEMES = {
    "nebula": {"bg": "linear-gradient(135deg, #0f172a 0%, #312e81 55%, #be185d 100%)", "accent": "#f472b6", "icon": "cosmos"},
    "crimson": {"bg": "linear-gradient(135deg, #18181b 0%, #7f1d1d 55%, #b45309 100%)", "accent": "#fbbf24", "icon": "flame"},
    "emerald": {"bg": "linear-gradient(135deg, #064e3b 0%, #0f766e 55%, #1e293b 100%)", "accent": "#34d399", "icon": "compass"},
    "royal": {"bg": "linear-gradient(135deg, #1e1b4b 0%, #1d4ed8 55%, #0ea5e9 100%)", "accent": "#38bdf8", "icon": "star"},
    "sunset": {"bg": "linear-gradient(135deg, #451a03 0%, #c2410c 55%, #db2777 100%)", "accent": "#fb923c", "icon": "ticket"},
    "midnight": {"bg": "linear-gradient(135deg, #09090b 0%, #27272a 55%, #52525b 100%)", "accent": "#e4e4e7", "icon": "mask"},
}

EMAIL_REGEX = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


# ---------------------------------------------------------------------------
# AWS SDK (Boto3) Clients & Database Helpers
# ---------------------------------------------------------------------------
def get_dynamodb_resource():
    """Return a Boto3 DynamoDB resource configured for AWS_REGION.

    Uses the standard AWS credential chain (IAM instance profile on EC2,
    environment variables, or local ~/.aws/credentials).
    """
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def get_sns_client():
    """Return a Boto3 SNS client configured for AWS_REGION."""
    return boto3.client("sns", region_name=AWS_REGION)


def get_tables() -> dict[str, Any]:
    """Return Boto3 Table objects for all four Movie Magic DynamoDB tables."""
    dynamodb = get_dynamodb_resource()
    return {
        "users": dynamodb.Table(USERS_TABLE_NAME),
        "movies": dynamodb.Table(MOVIES_TABLE_NAME),
        "showtimes": dynamodb.Table(SHOWTIMES_TABLE_NAME),
        "bookings": dynamodb.Table(BOOKINGS_TABLE_NAME),
    }


def scan_all(table: Any, **kwargs: Any) -> list[dict[str, Any]]:
    """Scan a DynamoDB table with full pagination support."""
    items: list[dict[str, Any]] = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"], **kwargs)
        items.extend(response.get("Items", []))
    return items


def to_float(value: Any, default: float = 0.0) -> float:
    """Safely convert DynamoDB Decimal or numeric values to float for templates/JSON."""
    if value is None:
        return default
    if isinstance(value, Decimal):
        return float(value)
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def to_int(value: Any, default: int = 0) -> int:
    """Safely convert DynamoDB Decimal or numeric values to int."""
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def publish_sns_notification(
    subject: str, message: str, event_type: str, booking_id: str = ""
) -> dict[str, str]:
    """Publish a notification to the configured Amazon SNS topic.

    Returns a status dict with keys: 'status' ('sent' | 'skipped' | 'failed') and 'detail'.
    Never claims delivery unless the SNS Publish API returns a MessageId.
    """
    if not SNS_TOPIC_ARN:
        logger.info("SNS_TOPIC_ARN not configured; skipping SNS publish for %s.", event_type)
        return {
            "status": "skipped",
            "detail": "SNS_TOPIC_ARN is not configured in environment variables.",
        }

    try:
        sns = get_sns_client()
        attributes = {
            "event_type": {"DataType": "String", "StringValue": event_type},
        }
        if booking_id:
            attributes["booking_id"] = {"DataType": "String", "StringValue": booking_id}

        safe_subject = re.sub(r"[\r\n\x00-\x1f\x7f]+", " ", subject).strip()[:99]
        response = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=safe_subject,
            Message=message,
            MessageAttributes=attributes,
        )
        message_id = response.get("MessageId", "")
        logger.info("Published SNS event=%s message_id=%s", event_type, message_id)
        return {
            "status": "sent",
            "detail": f"Published to Amazon SNS (MessageId: {message_id}). Email subscribers with confirmed subscriptions will receive it.",
        }
    except (ClientError, BotoCoreError) as exc:
        logger.error("Amazon SNS publish failed for event=%s: %s", event_type, exc)
        return {
            "status": "failed",
            "detail": "Amazon SNS publish failed. Check IAM sns:Publish permission and SNS_TOPIC_ARN.",
        }


# ---------------------------------------------------------------------------
# Smart Pricing, Crowd Level & Recommendation Helpers
# ---------------------------------------------------------------------------
def get_time_pricing_info(show_time: str) -> dict[str, Any]:
    """Determine smart dynamic pricing multiplier based on showtime hour."""
    try:
        hour = int(show_time.split(":")[0])
    except (ValueError, IndexError, AttributeError):
        hour = 18

    if hour < 12:
        return {
            "label": "Morning Saver (15% Off)",
            "badge": "saver",
            "multiplier": Decimal("0.85"),
        }
    if hour < 17:
        return {
            "label": "Standard Matinee",
            "badge": "standard",
            "multiplier": Decimal("1.00"),
        }
    return {
        "label": "Prime Evening (+15%)",
        "badge": "prime",
        "multiplier": Decimal("1.15"),
    }


def get_crowd_status(booked_count: int) -> dict[str, Any]:
    """Compute occupancy percentage and smart crowd indicator for a showtime."""
    available = max(0, TOTAL_SEATS_PER_SHOW - booked_count)
    occupancy = round((booked_count / TOTAL_SEATS_PER_SHOW) * 100)
    if available == 0:
        return {"label": "Sold Out", "css": "soldout", "available": 0, "occupancy": 100}
    if occupancy >= 75:
        return {
            "label": "Almost Full",
            "css": "critical",
            "available": available,
            "occupancy": occupancy,
        }
    if occupancy >= 45:
        return {
            "label": "Filling Fast",
            "css": "warning",
            "available": available,
            "occupancy": occupancy,
        }
    return {
        "label": "Plenty Available",
        "css": "available",
        "available": available,
        "occupancy": occupancy,
    }


def compute_booking_quote(
    base_price: Decimal, show_time: str, format_name: str, seat_ids: list[str]
) -> dict[str, Any]:
    """Calculate itemized ticket pricing using smart time multiplier & seat tiers."""
    time_info = get_time_pricing_info(show_time)
    format_extra = FORMAT_SURCHARGE.get(format_name, Decimal("0.00"))
    subtotal = Decimal("0.00")
    seat_breakdown: list[dict[str, Any]] = []

    for seat_id in seat_ids:
        row = seat_id[0]
        tier = SEAT_TIER_INFO[row]
        seat_price = (
            (base_price * tier["multiplier"] * time_info["multiplier"]) + format_extra
        ).quantize(Decimal("0.01"))
        subtotal += seat_price
        seat_breakdown.append(
            {
                "seat_id": seat_id,
                "tier": tier["name"],
                "price": seat_price,
            }
        )

    convenience_fee = (CONVENIENCE_FEE_PER_TICKET * len(seat_ids)).quantize(
        Decimal("0.01")
    )
    total_amount = (subtotal + convenience_fee).quantize(Decimal("0.01"))

    return {
        "time_label": time_info["label"],
        "format_surcharge": format_extra,
        "subtotal": subtotal,
        "convenience_fee": convenience_fee,
        "total_amount": total_amount,
        "seat_breakdown": seat_breakdown,
    }


def enrich_movie(movie: dict[str, Any]) -> dict[str, Any]:
    """Attach UI theme and float-formatted fields to a movie dictionary."""
    theme_key = movie.get("poster_theme", "nebula")
    theme = POSTER_THEMES.get(theme_key, POSTER_THEMES["nebula"])
    enriched = dict(movie)
    enriched["base_price_float"] = to_float(movie.get("base_price"), 12.0)
    enriched["duration_int"] = to_int(movie.get("duration_mins"), 120)
    enriched["theme_bg"] = theme["bg"]
    enriched["theme_accent"] = theme["accent"]
    enriched["theme_icon"] = theme["icon"]
    return enriched


def enrich_showtime(showtime: dict[str, Any]) -> dict[str, Any]:
    """Attach pricing, crowd status, and booked seat set to a showtime dictionary."""
    booked = list(showtime.get("booked_seats", []))
    crowd = get_crowd_status(len(booked))
    time_info = get_time_pricing_info(showtime.get("show_time", "18:00"))
    enriched = dict(showtime)
    enriched["booked_seats"] = booked
    enriched["crowd"] = crowd
    enriched["time_info"] = time_info
    enriched["base_price_float"] = to_float(showtime.get("base_price"), 12.0)
    enriched["starting_price_float"] = float(
        (
            Decimal(str(to_float(showtime.get("base_price"), 12.0)))
            * time_info["multiplier"]
            + FORMAT_SURCHARGE.get(showtime.get("format_name", "2D"), Decimal("0.00"))
        ).quantize(Decimal("0.01"))
    )
    return enriched


# ---------------------------------------------------------------------------
# Security: CSRF Protection & Auth Decorators
# ---------------------------------------------------------------------------
def get_csrf_token() -> str:
    """Return or generate the per-session CSRF token."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_hex(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals() -> dict[str, Any]:
    """Expose CSRF token, current user info, and app metadata to all templates."""
    return {
        "csrf_token": get_csrf_token,
        "current_user": {
            "is_authenticated": bool(session.get("user_email")),
            "email": session.get("user_email", ""),
            "name": session.get("user_name", ""),
            "role": session.get("user_role", "customer"),
            "favorite_genre": session.get("favorite_genre", "Sci-Fi"),
            "city": session.get("user_city", "New York"),
        },
        "aws_region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
    }


@app.before_request
def validate_csrf_on_post() -> None:
    """Enforce CSRF token verification on all state-changing POST requests."""
    if request.method == "POST":
        expected = session.get("_csrf_token")
        provided = request.form.get("csrf_token") or request.headers.get("X-CSRFToken")
        if not expected or not provided or not secrets.compare_digest(expected, provided):
            logger.warning("CSRF validation failed for path=%s", request.path)
            abort(403, description="Security token missing or expired. Please reload and try again.")


def login_required(view_func):
    """Redirect unauthenticated visitors to the login page."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please sign in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


def admin_required(view_func):
    """Restrict route access to authenticated administrators."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please sign in as an administrator.", "warning")
            return redirect(url_for("login", next=request.path))
        if session.get("user_role") != "admin":
            abort(403, description="Administrator access is required for this page.")
        return view_func(*args, **kwargs)

    return wrapped


# ---------------------------------------------------------------------------
# Sample Data Seeder Helper (Synthetic Demo Catalog)
# ---------------------------------------------------------------------------
SAMPLE_MOVIES = [
    {
        "movie_id": "mov-starlight-odyssey",
        "title": "Starlight Odyssey",
        "genre": "Sci-Fi",
        "language": "English",
        "duration_mins": 148,
        "rating": "PG-13",
        "imdb_score": "8.9",
        "description": "An orbital navigation engineer intercepts a rhythmic signal from Europa, triggering humanity's fastest deep-space rescue mission.",
        "cast": "Aria Vance, Marcus Cole, Dr. Lin Wei",
        "status": "NOW_SHOWING",
        "base_price": Decimal("14.00"),
        "poster_theme": "nebula",
    },
    {
        "movie_id": "mov-velvet-heist",
        "title": "The Velvet Protocol",
        "genre": "Thriller",
        "language": "English",
        "duration_mins": 126,
        "rating": "UA",
        "imdb_score": "8.4",
        "description": "When an encrypted ledger vanishes inside a Zurich vault, two rival security architects have ninety minutes to outsmart their own system.",
        "cast": "Elena Rostova, Devon Brooks, Kenji Sato",
        "status": "NOW_SHOWING",
        "base_price": Decimal("12.00"),
        "poster_theme": "crimson",
    },
    {
        "movie_id": "mov-monsoon-melody",
        "title": "Monsoon Rhapsody",
        "genre": "Drama",
        "language": "Hindi",
        "duration_mins": 134,
        "rating": "U",
        "imdb_score": "8.6",
        "description": "A small-town coastal radio host brings estranged musicians back together for one unforgettable rainy-season concert.",
        "cast": "Rohan Kapoor, Meera Nair, Kabir Sen",
        "status": "NOW_SHOWING",
        "base_price": Decimal("11.00"),
        "poster_theme": "emerald",
    },
    {
        "movie_id": "mov-cyber-knights",
        "title": "Neon Horizon",
        "genre": "Action",
        "language": "English",
        "duration_mins": 139,
        "rating": "PG-13",
        "imdb_score": "8.2",
        "description": "A retired courier races across a floating megacity to deliver an offline AI core before midnight.",
        "cast": "Zane Mercer, Sofia Alvarez, Hiro Tanaka",
        "status": "NOW_SHOWING",
        "base_price": Decimal("13.00"),
        "poster_theme": "royal",
    },
    {
        "movie_id": "mov-cloud-kingdom",
        "title": "Skyline Lanterns",
        "genre": "Animation",
        "language": "English",
        "duration_mins": 105,
        "rating": "G",
        "imdb_score": "8.7",
        "description": "Two young inventors build a solar glider to return a lost starlight lantern to the floating archipelago.",
        "cast": "Maya Lin, Leo Grant, Nora Brooks",
        "status": "UPCOMING",
        "base_price": Decimal("11.50"),
        "poster_theme": "sunset",
    },
    {
        "movie_id": "mov-midnight-encore",
        "title": "Midnight Encore",
        "genre": "Comedy",
        "language": "English",
        "duration_mins": 112,
        "rating": "PG",
        "imdb_score": "7.9",
        "description": "An overbooked wedding band accidentally books the same grand theater on New Year's Eve as a classical symphony.",
        "cast": "Samir Patel, Chloe Bennett, Max Reid",
        "status": "NOW_SHOWING",
        "base_price": Decimal("10.50"),
        "poster_theme": "midnight",
    },
]


def seed_sample_catalog(tables: dict[str, Any]) -> tuple[int, int]:
    """Insert synthetic sample movies and showtimes if not already present."""
    now = utc_now_iso()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    movies_added = 0
    showtimes_added = 0

    for movie in SAMPLE_MOVIES:
        item = dict(movie)
        item["created_at"] = now
        try:
            tables["movies"].put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(movie_id)",
            )
            movies_added += 1
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    sample_showtimes = [
        {
            "showtime_id": "show-starlight-1030",
            "movie_id": "mov-starlight-odyssey",
            "movie_title": "Starlight Odyssey",
            "city": "New York",
            "theater_name": "Movie Magic Grand IMAX",
            "screen_name": "Screen 1 - Laser IMAX",
            "show_date": today,
            "show_time": "10:30",
            "format_name": "IMAX",
            "base_price": Decimal("14.00"),
            "booked_seats": ["D4", "D5", "E5", "E6"],
            "version": 1,
        },
        {
            "showtime_id": "show-starlight-1930",
            "movie_id": "mov-starlight-odyssey",
            "movie_title": "Starlight Odyssey",
            "city": "San Francisco",
            "theater_name": "Movie Magic Bayfront",
            "screen_name": "Screen 1 - RealD 3D",
            "show_date": today,
            "show_time": "19:30",
            "format_name": "3D",
            "base_price": Decimal("14.00"),
            "booked_seats": ["C3", "C4", "D5", "D6", "D7", "E4", "E5"],
            "version": 1,
        },
        {
            "showtime_id": "show-velvet-1415",
            "movie_id": "mov-velvet-heist",
            "movie_title": "The Velvet Protocol",
            "city": "Chicago",
            "theater_name": "Movie Magic Riverwalk",
            "screen_name": "Screen 2 - Dolby Atmos",
            "show_date": today,
            "show_time": "14:15",
            "format_name": "2D",
            "base_price": Decimal("12.00"),
            "booked_seats": ["B5", "B6"],
            "version": 1,
        },
        {
            "showtime_id": "show-velvet-2100",
            "movie_id": "mov-velvet-heist",
            "movie_title": "The Velvet Protocol",
            "city": "New York",
            "theater_name": "Movie Magic Downtown",
            "screen_name": "Screen 4 - Luxe",
            "show_date": today,
            "show_time": "21:00",
            "format_name": "2D",
            "base_price": Decimal("12.00"),
            "booked_seats": ["D3", "D4", "D5", "D6", "E6", "E7"],
            "version": 1,
        },
        {
            "showtime_id": "show-monsoon-1600",
            "movie_id": "mov-monsoon-melody",
            "movie_title": "Monsoon Rhapsody",
            "city": "Austin",
            "theater_name": "Movie Magic Arts Cinema",
            "screen_name": "Screen 3",
            "show_date": today,
            "show_time": "16:00",
            "format_name": "2D",
            "base_price": Decimal("11.00"),
            "booked_seats": ["C5", "C6"],
            "version": 1,
        },
        {
            "showtime_id": "show-neon-1845",
            "movie_id": "mov-cyber-knights",
            "movie_title": "Neon Horizon",
            "city": "Seattle",
            "theater_name": "Movie Magic Emerald IMAX",
            "screen_name": "Screen 2 - RealD 3D",
            "show_date": today,
            "show_time": "18:45",
            "format_name": "3D",
            "base_price": Decimal("13.00"),
            "booked_seats": ["D4", "D5", "D6"],
            "version": 1,
        },
        {
            "showtime_id": "show-encore-1115",
            "movie_id": "mov-midnight-encore",
            "movie_title": "Midnight Encore",
            "city": "New York",
            "theater_name": "Movie Magic Downtown",
            "screen_name": "Screen 1",
            "show_date": today,
            "show_time": "11:15",
            "format_name": "2D",
            "base_price": Decimal("10.50"),
            "booked_seats": ["C4"],
            "version": 1,
        },
    ]

    for show in sample_showtimes:
        item = dict(show)
        item["created_at"] = now
        try:
            tables["showtimes"].put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(showtime_id)",
            )
            showtimes_added += 1
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    return movies_added, showtimes_added


# ---------------------------------------------------------------------------
# Public Routes: Home, Movie Catalog, Showtimes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    """Render the Movie Magic home page with city/search/genre/format filters and smart picks."""
    search_q = request.args.get("q", "").strip().lower()
    selected_city = request.args.get("city", "All").strip() or "All"
    selected_genre = request.args.get("genre", "All").strip() or "All"
    selected_format = request.args.get("format", "All").strip() or "All"

    movies: list[dict[str, Any]] = []
    showtime_counts: dict[str, int] = {}
    available_cities: set[str] = set(CITY_OPTIONS)
    aws_error = None

    try:
        tables = get_tables()
        raw_movies = scan_all(tables["movies"])
        raw_showtimes = scan_all(tables["showtimes"])

        for st in raw_showtimes:
            st_city = st.get("city", "New York")
            if st_city:
                available_cities.add(st_city)
            mid = st.get("movie_id", "")
            format_ok = selected_format == "All" or st.get("format_name") == selected_format
            city_ok = selected_city == "All" or st_city == selected_city
            if format_ok and city_ok:
                showtime_counts[mid] = showtime_counts.get(mid, 0) + 1

        for raw in raw_movies:
            movie = enrich_movie(raw)
            if search_q and (
                search_q not in movie.get("title", "").lower()
                and search_q not in movie.get("description", "").lower()
                and search_q not in movie.get("cast", "").lower()
            ):
                continue
            if selected_genre != "All" and movie.get("genre") != selected_genre:
                continue
            if (selected_format != "All" or selected_city != "All") and showtime_counts.get(
                movie["movie_id"], 0
            ) == 0:
                continue
            movie["showtime_count"] = showtime_counts.get(movie["movie_id"], 0)
            movies.append(movie)

        movies.sort(key=lambda m: (m.get("status") != "NOW_SHOWING", m.get("title", "")))
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB error on home page: %s", exc)
        aws_error = (
            "Could not load catalog from Amazon DynamoDB. Verify AWS credentials, "
            f"region ({AWS_REGION}), and that table '{MOVIES_TABLE_NAME}' exists."
        )

    now_showing = [m for m in movies if m.get("status") == "NOW_SHOWING"]
    upcoming = [m for m in movies if m.get("status") == "UPCOMING"]

    fav_genre = session.get("favorite_genre", "Sci-Fi")
    smart_picks = [m for m in now_showing if m.get("genre") == fav_genre]
    if not smart_picks:
        smart_picks = sorted(
            now_showing, key=lambda m: to_float(m.get("imdb_score"), 0.0), reverse=True
        )[:3]

    return render_template(
        "index.html",
        now_showing=now_showing,
        upcoming=upcoming,
        smart_picks=smart_picks[:3],
        fav_genre=fav_genre,
        cities=["All"] + sorted(available_cities),
        genres=["All"] + GENRE_OPTIONS,
        formats=["All", "2D", "3D", "IMAX"],
        search_q=request.args.get("q", ""),
        selected_city=selected_city,
        selected_genre=selected_genre,
        selected_format=selected_format,
        aws_error=aws_error,
    )


@app.route("/movies/<movie_id>")
def movie_detail(movie_id: str):
    """Display full movie details and available showtimes with city filter and crowd/pricing badges."""
    selected_city = request.args.get("city", "All").strip() or "All"
    available_cities: set[str] = set()
    try:
        tables = get_tables()
        resp = tables["movies"].get_item(Key={"movie_id": movie_id})
        raw_movie = resp.get("Item")
        if not raw_movie:
            abort(404, description="Movie not found.")

        raw_showtimes = scan_all(
            tables["showtimes"],
            FilterExpression=Attr("movie_id").eq(movie_id),
        )
        all_showtimes = [enrich_showtime(s) for s in raw_showtimes]
        for s in all_showtimes:
            if s.get("city"):
                available_cities.add(s["city"])
        showtimes = [
            s
            for s in all_showtimes
            if selected_city == "All" or s.get("city", "New York") == selected_city
        ]
        showtimes.sort(key=lambda s: (s.get("city", ""), s.get("show_date", ""), s.get("show_time", "")))
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB error loading movie %s: %s", movie_id, exc)
        flash("Unable to load movie details from Amazon DynamoDB right now.", "danger")
        return redirect(url_for("index"))

    return render_template(
        "movie_detail.html",
        movie=enrich_movie(raw_movie),
        showtimes=showtimes,
        cities=["All"] + sorted(available_cities or set(CITY_OPTIONS)),
        selected_city=selected_city,
    )


# ---------------------------------------------------------------------------
# Seat Selection & Atomic Booking Routes
# ---------------------------------------------------------------------------
@app.route("/showtimes/<showtime_id>/seats")
@login_required
def seat_booking(showtime_id: str):
    """Render the interactive seat map and smart seat auto-picker for a showtime."""
    try:
        tables = get_tables()
        show_resp = tables["showtimes"].get_item(Key={"showtime_id": showtime_id})
        raw_showtime = show_resp.get("Item")
        if not raw_showtime:
            abort(404, description="Showtime not found.")

        movie_resp = tables["movies"].get_item(
            Key={"movie_id": raw_showtime["movie_id"]}
        )
        raw_movie = movie_resp.get("Item") or {
            "movie_id": raw_showtime["movie_id"],
            "title": raw_showtime.get("movie_title", "Movie"),
            "genre": "Feature",
            "duration_mins": 120,
            "rating": "PG-13",
            "poster_theme": "nebula",
        }
    except (ClientError, BotoCoreError) as exc:
        logger.error("DynamoDB error loading seat map %s: %s", showtime_id, exc)
        flash("Could not load seat map from Amazon DynamoDB.", "danger")
        return redirect(url_for("index"))

    showtime = enrich_showtime(raw_showtime)
    movie = enrich_movie(raw_movie)

    # Precompute per-row seat prices so client JS displays exact live totals
    base_price = Decimal(str(to_float(raw_showtime.get("base_price"), 12.0)))
    time_mult = showtime["time_info"]["multiplier"]
    fmt_extra = FORMAT_SURCHARGE.get(raw_showtime.get("format_name", "2D"), Decimal("0.00"))
    row_prices = {
        row: float(
            ((base_price * SEAT_TIER_INFO[row]["multiplier"] * time_mult) + fmt_extra).quantize(
                Decimal("0.01")
            )
        )
        for row in SEAT_ROWS
    }

    return render_template(
        "seat_booking.html",
        showtime=showtime,
        movie=movie,
        seat_rows=SEAT_ROWS,
        seat_cols=SEAT_COLS,
        booked_set=set(showtime["booked_seats"]),
        row_prices=row_prices,
        seat_tiers={r: SEAT_TIER_INFO[r]["name"] for r in SEAT_ROWS},
        convenience_fee_per_ticket=float(CONVENIENCE_FEE_PER_TICKET),
    )


@app.route("/bookings/create", methods=["POST"])
@login_required
def create_booking():
    """Atomically reserve selected seats in DynamoDB and publish an SNS notification."""
    showtime_id = request.form.get("showtime_id", "").strip()
    raw_seats = request.form.get("selected_seats", "").strip()
    send_sns = request.form.get("send_sns") == "on"

    if not showtime_id or not raw_seats:
        flash("Please select at least one seat before confirming.", "warning")
        return redirect(
            url_for("seat_booking", showtime_id=showtime_id)
            if showtime_id
            else url_for("index")
        )

    requested_seats = sorted(
        {s.strip().upper() for s in raw_seats.split(",") if s.strip()}
    )
    if not requested_seats or len(requested_seats) > 8:
        flash("You can book between 1 and 8 seats per transaction.", "warning")
        return redirect(url_for("seat_booking", showtime_id=showtime_id))

    if any(seat not in ALL_SEATS for seat in requested_seats):
        flash("One or more selected seat numbers are invalid.", "danger")
        return redirect(url_for("seat_booking", showtime_id=showtime_id))

    try:
        tables = get_tables()
        show_resp = tables["showtimes"].get_item(Key={"showtime_id": showtime_id})
        showtime = show_resp.get("Item")
        if not showtime:
            flash("Selected showtime no longer exists.", "danger")
            return redirect(url_for("index"))

        current_booked = list(showtime.get("booked_seats", []))
        conflicts = sorted(set(current_booked) & set(requested_seats))
        if conflicts:
            flash(
                f"Seat(s) {', '.join(conflicts)} were already booked. Please choose other seats.",
                "danger",
            )
            return redirect(url_for("seat_booking", showtime_id=showtime_id))

        expected_version = to_int(showtime.get("version"), 1)
        updated_booked = sorted(set(current_booked) | set(requested_seats))

        # Optimistic locking ensures concurrent users cannot double-book seats
        try:
            tables["showtimes"].update_item(
                Key={"showtime_id": showtime_id},
                UpdateExpression="SET booked_seats = :seats, version = :new_v",
                ConditionExpression="attribute_exists(showtime_id) AND version = :expected_v",
                ExpressionAttributeValues={
                    ":seats": updated_booked,
                    ":new_v": expected_version + 1,
                    ":expected_v": expected_version,
                },
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                flash(
                    "Seat availability changed while you were checking out. Please select your seats again.",
                    "warning",
                )
                return redirect(url_for("seat_booking", showtime_id=showtime_id))
            raise

        base_price = Decimal(str(to_float(showtime.get("base_price"), 12.0)))
        quote = compute_booking_quote(
            base_price=base_price,
            show_time=showtime.get("show_time", "18:00"),
            format_name=showtime.get("format_name", "2D"),
            seat_ids=requested_seats,
        )

        booking_id = (
            f"MM-{datetime.now(timezone.utc).strftime('%Y%m%d')}-"
            f"{secrets.token_hex(3).upper()}"
        )
        now = utc_now_iso()
        booking_item = {
            "booking_id": booking_id,
            "user_email": session["user_email"],
            "user_name": session.get("user_name", "Guest"),
            "showtime_id": showtime_id,
            "movie_id": showtime.get("movie_id", ""),
            "movie_title": showtime.get("movie_title", "Movie"),
            "city": showtime.get("city", "New York"),
            "theater_name": showtime.get("theater_name", ""),
            "screen_name": showtime.get("screen_name", ""),
            "show_date": showtime.get("show_date", ""),
            "show_time": showtime.get("show_time", ""),
            "format_name": showtime.get("format_name", "2D"),
            "seats": requested_seats,
            "seat_count": len(requested_seats),
            "pricing_tier_label": quote["time_label"],
            "subtotal": quote["subtotal"],
            "convenience_fee": quote["convenience_fee"],
            "total_amount": quote["total_amount"],
            "booking_status": "CONFIRMED",
            "created_at": now,
        }

        try:
            tables["bookings"].put_item(
                Item=booking_item,
                ConditionExpression="attribute_not_exists(booking_id)",
            )
        except ClientError:
            # Best-effort rollback of seat lock if booking record creation fails
            try:
                tables["showtimes"].update_item(
                    Key={"showtime_id": showtime_id},
                    UpdateExpression="SET booked_seats = :seats, version = :new_v",
                    ConditionExpression="version = :expected_v",
                    ExpressionAttributeValues={
                        ":seats": current_booked,
                        ":new_v": expected_version + 2,
                        ":expected_v": expected_version + 1,
                    },
                )
            except ClientError as rb_exc:
                logger.error("Seat rollback failed for %s: %s", showtime_id, rb_exc)
            raise

        sns_result = {"status": "skipped", "detail": "SNS alert unchecked by user."}
        if send_sns:
            sns_message = (
                f"Movie Magic Booking Confirmed!\n"
                f"Booking ID: {booking_id}\n"
                f"Movie: {booking_item['movie_title']} ({booking_item['format_name']})\n"
                f"City: {booking_item['city']}\n"
                f"Theater: {booking_item['theater_name']} - {booking_item['screen_name']}\n"
                f"Showtime: {booking_item['show_date']} at {booking_item['show_time']}\n"
                f"Seats ({len(requested_seats)}): {', '.join(requested_seats)}\n"
                f"Total Paid: ${quote['total_amount']}\n"
                f"Status: CONFIRMED"
            )
            sns_result = publish_sns_notification(
                subject=f"Movie Magic Ticket Confirmed: {booking_item['movie_title']} ({booking_id})",
                message=sns_message,
                event_type="BOOKING_CONFIRMED",
                booking_id=booking_id,
            )

        session["last_sns_result"] = sns_result
        flash("Your tickets are confirmed!", "success")
        return redirect(url_for("booking_confirm", booking_id=booking_id))

    except (ClientError, BotoCoreError) as exc:
        logger.error("Booking creation error for showtime %s: %s", showtime_id, exc)
        flash(
            "An AWS DynamoDB error occurred while finalizing your booking. Please try again.",
            "danger",
        )
        return redirect(url_for("seat_booking", showtime_id=showtime_id))


@app.route("/bookings/<booking_id>")
@login_required
def booking_confirm(booking_id: str):
    """Display the digital e-ticket and SNS notification outcome for a booking."""
    try:
        tables = get_tables()
        resp = tables["bookings"].get_item(Key={"booking_id": booking_id})
        booking = resp.get("Item")
        if not booking:
            abort(404, description="Booking not found.")
        if (
            booking.get("user_email") != session.get("user_email")
            and session.get("user_role") != "admin"
        ):
            abort(403, description="You do not have permission to view this ticket.")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error loading booking %s: %s", booking_id, exc)
        flash("Unable to load booking details from Amazon DynamoDB.", "danger")
        return redirect(url_for("my_bookings"))

    sns_result = session.pop("last_sns_result", None)
    booking_view = dict(booking)
    booking_view["subtotal_float"] = to_float(booking.get("subtotal"))
    booking_view["convenience_fee_float"] = to_float(booking.get("convenience_fee"))
    booking_view["total_amount_float"] = to_float(booking.get("total_amount"))

    return render_template(
        "booking_confirm.html",
        booking=booking_view,
        sns_result=sns_result,
    )


@app.route("/my-bookings")
@login_required
def my_bookings():
    """Render the customer dashboard with personal bookings and genre preference."""
    user_email = session["user_email"]
    bookings: list[dict[str, Any]] = []
    try:
        tables = get_tables()
        raw_bookings = scan_all(
            tables["bookings"],
            FilterExpression=Attr("user_email").eq(user_email),
        )
        for b in raw_bookings:
            item = dict(b)
            item["total_amount_float"] = to_float(b.get("total_amount"))
            bookings.append(item)
        bookings.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error loading bookings for %s: %s", user_email, exc)
        flash("Could not load your booking history from Amazon DynamoDB.", "danger")

    confirmed_count = sum(1 for b in bookings if b.get("booking_status") == "CONFIRMED")
    total_spent = sum(
        b["total_amount_float"] for b in bookings if b.get("booking_status") == "CONFIRMED"
    )

    return render_template(
        "my_bookings.html",
        bookings=bookings,
        confirmed_count=confirmed_count,
        total_spent=round(total_spent, 2),
        genres=GENRE_OPTIONS,
        cities=CITY_OPTIONS,
    )


@app.route("/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id: str):
    """Cancel a confirmed booking, release seats in DynamoDB, and notify via SNS."""
    try:
        tables = get_tables()
        resp = tables["bookings"].get_item(Key={"booking_id": booking_id})
        booking = resp.get("Item")
        if not booking:
            flash("Booking not found.", "danger")
            return redirect(url_for("my_bookings"))

        if (
            booking.get("user_email") != session.get("user_email")
            and session.get("user_role") != "admin"
        ):
            abort(403, description="You cannot cancel another user's booking.")

        if booking.get("booking_status") != "CONFIRMED":
            flash("This booking is already cancelled.", "info")
            return redirect(url_for("my_bookings"))

        # Atomically claim cancellation on the booking record first to prevent double-release races
        try:
            tables["bookings"].update_item(
                Key={"booking_id": booking_id},
                UpdateExpression="SET #st = :cancelled, cancelled_at = :ts",
                ConditionExpression="#st = :confirmed",
                ExpressionAttributeNames={"#st": "booking_status"},
                ExpressionAttributeValues={
                    ":cancelled": "CANCELLED",
                    ":confirmed": "CONFIRMED",
                    ":ts": utc_now_iso(),
                },
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                flash("This booking was already cancelled.", "info")
                return redirect(url_for("my_bookings"))
            raise

        # Release seats back to showtime using optimistic locking (retry up to 3 times)
        showtime_id = booking.get("showtime_id", "")
        seats_to_release = set(booking.get("seats", []))
        if showtime_id and seats_to_release:
            for _ in range(3):
                show_resp = tables["showtimes"].get_item(Key={"showtime_id": showtime_id})
                showtime = show_resp.get("Item")
                if not showtime:
                    break
                expected_v = to_int(showtime.get("version"), 1)
                remaining_seats = sorted(
                    set(showtime.get("booked_seats", [])) - seats_to_release
                )
                try:
                    tables["showtimes"].update_item(
                        Key={"showtime_id": showtime_id},
                        UpdateExpression="SET booked_seats = :seats, version = :new_v",
                        ConditionExpression="version = :expected_v",
                        ExpressionAttributeValues={
                            ":seats": remaining_seats,
                            ":new_v": expected_v + 1,
                            ":expected_v": expected_v,
                        },
                    )
                    break
                except ClientError as exc:
                    if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                        raise

        sns_res = publish_sns_notification(
            subject=f"Movie Magic Booking Cancelled: {booking_id}",
            message=(
                f"Booking {booking_id} for {booking.get('movie_title')} "
                f"in {booking.get('city', 'New York')} ({booking.get('show_date')} {booking.get('show_time')}) "
                f"has been cancelled and seats {', '.join(booking.get('seats', []))} were released."
            ),
            event_type="BOOKING_CANCELLED",
            booking_id=booking_id,
        )
        extra = (
            " SNS cancellation alert published."
            if sns_res["status"] == "sent"
            else ""
        )
        flash(f"Booking {booking_id} cancelled and seats released.{extra}", "success")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Failed to cancel booking %s: %s", booking_id, exc)
        flash("Could not cancel booking due to an AWS DynamoDB error.", "danger")

    return redirect(url_for("my_bookings"))


@app.route("/profile/preferences", methods=["POST"])
@login_required
def update_preferences():
    """Update the logged-in user's favorite genre and preferred city."""
    fav_genre = request.form.get("favorite_genre", "Sci-Fi").strip()
    if fav_genre not in GENRE_OPTIONS:
        fav_genre = "Sci-Fi"

    user_city = request.form.get("city", "New York").strip()
    if user_city not in CITY_OPTIONS:
        user_city = "New York"

    try:
        tables = get_tables()
        tables["users"].update_item(
            Key={"email": session["user_email"]},
            UpdateExpression="SET favorite_genre = :g, city = :c",
            ExpressionAttributeValues={":g": fav_genre, ":c": user_city},
        )
        session["favorite_genre"] = fav_genre
        session["user_city"] = user_city
        flash(
            f"Preferences saved: {fav_genre} recommendations & {user_city} city.",
            "success",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("Preference update failed: %s", exc)
        flash("Could not save preferences to Amazon DynamoDB.", "danger")

    return redirect(url_for("my_bookings"))


# ---------------------------------------------------------------------------
# Authentication Routes: Register, Login, Logout
# ---------------------------------------------------------------------------
@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new customer account stored in MovieMagic_Users."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    if request.method == "POST":
        name = request.form.get("name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")
        favorite_genre = request.form.get("favorite_genre", "Sci-Fi").strip()
        city = request.form.get("city", "New York").strip()
        phone = request.form.get("phone", "").strip()

        if len(name) < 2:
            flash("Please enter your full name (at least 2 characters).", "warning")
            return render_template("register.html", genres=GENRE_OPTIONS, cities=CITY_OPTIONS)
        if not EMAIL_REGEX.match(email):
            flash("Please enter a valid email address.", "warning")
            return render_template("register.html", genres=GENRE_OPTIONS, cities=CITY_OPTIONS)
        if len(password) < 8:
            flash("Password must be at least 8 characters long.", "warning")
            return render_template("register.html", genres=GENRE_OPTIONS, cities=CITY_OPTIONS)
        if password != confirm_password:
            flash("Passwords do not match.", "warning")
            return render_template("register.html", genres=GENRE_OPTIONS, cities=CITY_OPTIONS)
        if favorite_genre not in GENRE_OPTIONS:
            favorite_genre = "Sci-Fi"
        if city not in CITY_OPTIONS:
            city = "New York"

        user_item = {
            "email": email,
            "user_id": str(uuid.uuid4()),
            "name": name,
            "password_hash": generate_password_hash(password),
            "role": "customer",
            "favorite_genre": favorite_genre,
            "city": city,
            "phone": phone,
            "created_at": utc_now_iso(),
        }

        try:
            tables = get_tables()
            tables["users"].put_item(
                Item=user_item,
                ConditionExpression="attribute_not_exists(email)",
            )
            session["user_email"] = email
            session["user_name"] = name
            session["user_role"] = "customer"
            session["favorite_genre"] = favorite_genre
            session["user_city"] = city
            flash("Welcome to Movie Magic! Your account has been created.", "success")
            return redirect(url_for("index"))
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                flash("An account with that email already exists. Please sign in.", "warning")
            else:
                logger.error("DynamoDB registration error: %s", exc)
                flash("Registration failed due to an AWS DynamoDB error.", "danger")
        except BotoCoreError as exc:
            logger.error("AWS SDK error during registration: %s", exc)
            flash("Unable to connect to AWS services. Check configuration.", "danger")

    return render_template("register.html", genres=GENRE_OPTIONS, cities=CITY_OPTIONS)


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate a user against MovieMagic_Users."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        next_url = request.args.get("next", "")

        if not email or not password:
            flash("Email and password are required.", "warning")
            return render_template("login.html")

        try:
            tables = get_tables()
            resp = tables["users"].get_item(Key={"email": email})
            user = resp.get("Item")
            if not user or not check_password_hash(user.get("password_hash", ""), password):
                flash("Invalid email or password.", "danger")
                return render_template("login.html")

            session["user_email"] = user["email"]
            session["user_name"] = user.get("name", "User")
            session["user_role"] = user.get("role", "customer")
            session["favorite_genre"] = user.get("favorite_genre", "Sci-Fi")
            session["user_city"] = user.get("city", "New York")
            flash(f"Welcome back, {session['user_name']}!", "success")

            if next_url and next_url.startswith("/") and not next_url.startswith("//"):
                return redirect(next_url)
            return redirect(
                url_for("admin_dashboard")
                if session["user_role"] == "admin"
                else url_for("index")
            )
        except (ClientError, BotoCoreError) as exc:
            logger.error("DynamoDB login error: %s", exc)
            flash("Could not verify credentials with Amazon DynamoDB.", "danger")

    return render_template("login.html")


@app.route("/logout", methods=["POST"])
def logout():
    """Clear the user's session securely."""
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Admin Dashboard & Management Routes
# ---------------------------------------------------------------------------
@app.route("/admin")
@admin_required
def admin_dashboard():
    """Render the administrator console for managing movies, showtimes, bookings, and SNS."""
    movies: list[dict[str, Any]] = []
    showtimes: list[dict[str, Any]] = []
    bookings: list[dict[str, Any]] = []

    try:
        tables = get_tables()
        movies = [enrich_movie(m) for m in scan_all(tables["movies"])]
        movies.sort(key=lambda m: m.get("title", ""))

        showtimes = [enrich_showtime(s) for s in scan_all(tables["showtimes"])]
        showtimes.sort(key=lambda s: (s.get("show_date", ""), s.get("show_time", "")))

        raw_bookings = scan_all(tables["bookings"])
        for b in raw_bookings:
            item = dict(b)
            item["total_amount_float"] = to_float(b.get("total_amount"))
            bookings.append(item)
        bookings.sort(key=lambda b: b.get("created_at", ""), reverse=True)
    except (ClientError, BotoCoreError) as exc:
        logger.error("Admin dashboard DynamoDB error: %s", exc)
        flash("Error loading admin data from Amazon DynamoDB.", "danger")

    confirmed_bookings = [b for b in bookings if b.get("booking_status") == "CONFIRMED"]
    total_revenue = round(sum(b["total_amount_float"] for b in confirmed_bookings), 2)
    seats_sold = sum(to_int(b.get("seat_count"), 0) for b in confirmed_bookings)

    return render_template(
        "admin.html",
        movies=movies,
        showtimes=showtimes,
        bookings=bookings[:25],
        total_revenue=total_revenue,
        seats_sold=seats_sold,
        confirmed_count=len(confirmed_bookings),
        genres=GENRE_OPTIONS,
        cities=CITY_OPTIONS,
        themes=list(POSTER_THEMES.keys()),
        today_date=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
    )


@app.route("/admin/movies/add", methods=["POST"])
@admin_required
def admin_add_movie():
    """Add a new movie to MovieMagic_Movies."""
    title = request.form.get("title", "").strip()
    genre = request.form.get("genre", "Sci-Fi").strip()
    language = request.form.get("language", "English").strip() or "English"
    rating = request.form.get("rating", "PG-13").strip() or "PG-13"
    imdb_score = request.form.get("imdb_score", "8.0").strip() or "8.0"
    status = request.form.get("status", "NOW_SHOWING").strip()
    poster_theme = request.form.get("poster_theme", "nebula").strip()
    cast = request.form.get("cast", "").strip()
    description = request.form.get("description", "").strip()

    try:
        duration_mins = int(request.form.get("duration_mins", "120"))
        base_price = Decimal(request.form.get("base_price", "12.00")).quantize(
            Decimal("0.01")
        )
    except (ValueError, ArithmeticError):
        flash("Duration and Base Price must be valid numbers.", "warning")
        return redirect(url_for("admin_dashboard"))

    if not title or not description or base_price <= 0 or duration_mins <= 0:
        flash("Title, description, positive duration, and positive price are required.", "warning")
        return redirect(url_for("admin_dashboard"))

    slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")[:24] or "movie"
    movie_id = f"mov-{slug}-{secrets.token_hex(2)}"

    item = {
        "movie_id": movie_id,
        "title": title,
        "genre": genre if genre in GENRE_OPTIONS else "Drama",
        "language": language,
        "duration_mins": duration_mins,
        "rating": rating,
        "imdb_score": imdb_score,
        "description": description,
        "cast": cast or "Featured Cast",
        "status": status if status in ("NOW_SHOWING", "UPCOMING") else "NOW_SHOWING",
        "base_price": base_price,
        "poster_theme": poster_theme if poster_theme in POSTER_THEMES else "nebula",
        "created_at": utc_now_iso(),
    }

    try:
        tables = get_tables()
        tables["movies"].put_item(Item=item)
        flash(f"Added movie '{title}' ({movie_id}).", "success")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error adding movie: %s", exc)
        flash("Failed to add movie to Amazon DynamoDB.", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/movies/<movie_id>/delete", methods=["POST"])
@admin_required
def admin_delete_movie(movie_id: str):
    """Delete a movie and its associated showtimes from DynamoDB."""
    try:
        tables = get_tables()
        tables["movies"].delete_item(Key={"movie_id": movie_id})
        associated = scan_all(
            tables["showtimes"], FilterExpression=Attr("movie_id").eq(movie_id)
        )
        for st in associated:
            tables["showtimes"].delete_item(Key={"showtime_id": st["showtime_id"]})
        flash(
            f"Deleted movie {movie_id} and {len(associated)} associated showtime(s).",
            "info",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error deleting movie %s: %s", movie_id, exc)
        flash("Failed to delete movie from Amazon DynamoDB.", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/showtimes/add", methods=["POST"])
@admin_required
def admin_add_showtime():
    """Schedule a new showtime in MovieMagic_Showtimes."""
    movie_id = request.form.get("movie_id", "").strip()
    city = request.form.get("city", "New York").strip() or "New York"
    theater_name = request.form.get("theater_name", "").strip()
    screen_name = request.form.get("screen_name", "").strip()
    show_date = request.form.get("show_date", "").strip()
    show_time = request.form.get("show_time", "").strip()
    format_name = request.form.get("format_name", "2D").strip()

    if not all([movie_id, city, theater_name, screen_name, show_date, show_time]):
        flash("All showtime fields are required.", "warning")
        return redirect(url_for("admin_dashboard"))

    try:
        tables = get_tables()
        movie_resp = tables["movies"].get_item(Key={"movie_id": movie_id})
        movie = movie_resp.get("Item")
        if not movie:
            flash("Selected movie does not exist.", "danger")
            return redirect(url_for("admin_dashboard"))

        raw_price = request.form.get("base_price", "").strip()
        base_price = (
            Decimal(raw_price).quantize(Decimal("0.01"))
            if raw_price
            else Decimal(str(to_float(movie.get("base_price"), 12.0)))
        )
        if base_price <= 0:
            flash("Base price must be greater than zero.", "warning")
            return redirect(url_for("admin_dashboard"))

        showtime_id = f"show-{secrets.token_hex(4)}"
        tables["showtimes"].put_item(
            Item={
                "showtime_id": showtime_id,
                "movie_id": movie_id,
                "movie_title": movie["title"],
                "city": city,
                "theater_name": theater_name,
                "screen_name": screen_name,
                "show_date": show_date,
                "show_time": show_time,
                "format_name": format_name if format_name in FORMAT_SURCHARGE else "2D",
                "base_price": base_price,
                "booked_seats": [],
                "version": 1,
                "created_at": utc_now_iso(),
            }
        )
        flash(
            f"Scheduled {movie['title']} in {city} on {show_date} at {show_time} ({format_name}).",
            "success",
        )
    except (ValueError, ArithmeticError):
        flash("Base price must be a valid decimal number.", "warning")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error adding showtime: %s", exc)
        flash("Failed to schedule showtime in Amazon DynamoDB.", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/showtimes/<showtime_id>/delete", methods=["POST"])
@admin_required
def admin_delete_showtime(showtime_id: str):
    """Remove a showtime from MovieMagic_Showtimes."""
    try:
        tables = get_tables()
        tables["showtimes"].delete_item(Key={"showtime_id": showtime_id})
        flash(f"Deleted showtime {showtime_id}.", "info")
    except (ClientError, BotoCoreError) as exc:
        logger.error("Error deleting showtime %s: %s", showtime_id, exc)
        flash("Failed to delete showtime from Amazon DynamoDB.", "danger")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/seed", methods=["POST"])
@admin_required
def admin_seed_data():
    """Populate sample movies and showtimes from the admin dashboard."""
    try:
        tables = get_tables()
        movies_added, showtimes_added = seed_sample_catalog(tables)
        flash(
            f"Sample catalog synced: {movies_added} new movie(s) and {showtimes_added} new showtime(s) added.",
            "success",
        )
    except (ClientError, BotoCoreError) as exc:
        logger.error("Seed error: %s", exc)
        flash("Failed to seed sample catalog in Amazon DynamoDB.", "danger")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/sns-broadcast", methods=["POST"])
@admin_required
def admin_sns_broadcast():
    """Publish a promotional or schedule announcement via Amazon SNS."""
    subject = request.form.get("subject", "").strip()
    message = request.form.get("message", "").strip()
    if not subject or not message:
        flash("Subject and announcement message are required.", "warning")
        return redirect(url_for("admin_dashboard"))

    result = publish_sns_notification(
        subject=subject,
        message=message,
        event_type="ADMIN_ANNOUNCEMENT",
    )
    if result["status"] == "sent":
        flash(result["detail"], "success")
    elif result["status"] == "skipped":
        flash(result["detail"], "warning")
    else:
        flash(result["detail"], "danger")
    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# Health Check & Error Handlers
# ---------------------------------------------------------------------------
@app.route("/health")
def health_check():
    """Report application and AWS connectivity health without exposing secrets."""
    db_status = "ok"
    try:
        tables = get_tables()
        tables["movies"].table_status  # Triggers DescribeTable via Boto3
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Health check DynamoDB warning: %s", exc)
        db_status = "error"

    return jsonify(
        {
            "app": "movie-magic",
            "status": "ok" if db_status == "ok" else "degraded",
            "aws_region": AWS_REGION,
            "dynamodb_movies_table": MOVIES_TABLE_NAME,
            "dynamodb_status": db_status,
            "sns_configured": bool(SNS_TOPIC_ARN),
        }
    ), (200 if db_status == "ok" else 503)


@app.errorhandler(403)
@app.errorhandler(404)
@app.errorhandler(500)
def handle_http_error(error):
    """Render a consistent error page for HTTP 403, 404, and 500 responses."""
    code = getattr(error, "code", 500)
    description = getattr(
        error, "description", "An unexpected error occurred. Please try again."
    )
    return render_template("error.html", code=code, message=description), code


# ---------------------------------------------------------------------------
# Flask CLI Commands for Secure Setup on EC2 / Local Dev
# ---------------------------------------------------------------------------
@app.cli.command("init-admin")
@click.option("--email", prompt=True, help="Admin email address.")
@click.option("--name", default="Movie Magic Admin", prompt=True, help="Admin display name.")
@click.option(
    "--password",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Admin password (min 8 characters).",
)
def cli_init_admin(email: str, name: str, password: str) -> None:
    """Create or promote an administrator account in MovieMagic_Users."""
    normalized_email = email.strip().lower()
    if not EMAIL_REGEX.match(normalized_email):
        raise click.ClickException("Invalid email format.")
    if len(password) < 8:
        raise click.ClickException("Password must be at least 8 characters.")

    tables = get_tables()
    tables["users"].put_item(
        Item={
            "email": normalized_email,
            "user_id": str(uuid.uuid4()),
            "name": name.strip(),
            "password_hash": generate_password_hash(password),
            "role": "admin",
            "favorite_genre": "Sci-Fi",
            "city": "New York",
            "phone": "",
            "created_at": utc_now_iso(),
        }
    )
    click.echo(f"Administrator account ready for {normalized_email} in {USERS_TABLE_NAME}.")


@app.cli.command("seed-data")
def cli_seed_data() -> None:
    """Seed synthetic sample movies and showtimes into DynamoDB."""
    tables = get_tables()
    movies_added, showtimes_added = seed_sample_catalog(tables)
    click.echo(
        f"Seed complete: added {movies_added} movie(s) and {showtimes_added} showtime(s)."
    )


if __name__ == "__main__":
    host = os.environ.get("FLASK_HOST", "127.0.0.1")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
    app.run(host=host, port=port, debug=debug)
