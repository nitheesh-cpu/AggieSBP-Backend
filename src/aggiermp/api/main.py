"""
FastAPI application for AggieSBP API
Provides endpoints for departments, courses, and course details with aggregated data
"""

import asyncio
import ast
import hmac
import json
import logging
import re
import time
from typing import Any, Dict, List, Optional, Tuple, cast, Iterator

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address
from sqlalchemy import text
from sqlalchemy.orm import Session
from starlette.middleware.base import BaseHTTPMiddleware
from fastapi.middleware.gzip import GZipMiddleware

from ..database.base import check_database_health, get_session
from ..core.cache import (
    get_redis,
    close_redis,
    cached,
    get_cache_stats,
    clear_all_cache,
    TTL_LONG,
    TTL_15MIN,
    TTL_WEEK,
)
from .structured_summaries import (
    STRUCTURED_SUMMARY_COLUMNS,
    structured_course_fields,
    structured_overall_fields,
    structured_summary_columns_present,
)
from .routers.discover import router as discover_router
from .routers.users import router as users_router
from .routers.professors import router as professors_router
from .routers.prereqs import router as prereqs_router
from .routers.planner import router as planner_router
from .routers.admin import router as admin_router
from .routers.admin_jobs import router as admin_jobs_router
from .routers.admin_monitoring import router as admin_monitoring_router
from .routers.admin_cache import router as admin_cache_router
from .routers.admin_hidden import router as admin_hidden_router
from .routers.admin_links import router as admin_links_router
from ..core.config import settings
from ..core.professor_identity import MATCHING_VERSION as PROFESSOR_MATCHING_VERSION
from ..core.professor_identity import resolve_professor_id
from ..core.admin_auth import require_admin_key
from ..core.name_search import professor_name_condition
from ..core.subject_names import parse_subject_name_query, subject_name_search_keys
from ..core.subjects import course_search_key, current_subject
from supertokens_python import init, InputAppInfo, SupertokensConfig, get_all_cors_headers
from supertokens_python.recipe import (
    session,
    emailpassword,
    thirdparty,
    dashboard,
)
from supertokens_python.recipe.thirdparty import ProviderInput, ProviderConfig, ProviderClientConfig
from supertokens_python.framework.fastapi import get_middleware

# Initialize SuperTokens
init(
    app_info=InputAppInfo(
        app_name=settings.supertokens_app_name,
        api_domain=settings.supertokens_api_domain,
        website_domain=settings.supertokens_website_domain,
        api_base_path="/auth",
        website_base_path="/auth"
    ),
    supertokens_config=SupertokensConfig(
        connection_uri=settings.supertokens_connection_uri,
        api_key=settings.supertokens_api_key
    ),
    framework='fastapi',
    recipe_list=[
        # Header-based session for cross-origin (Vercel frontend → API domain).
        # Cookies are not sent to a different site; without this, verify_session
        # gets no session and returns 401 → frontend redirects to login.
        session.init(
            get_token_transfer_method=lambda _req, _for_create, _uc: "header",
            anti_csrf="NONE",  # not needed when using Bearer token only
        ),
        emailpassword.init(),
        thirdparty.init(
            sign_in_and_up_feature=thirdparty.SignInAndUpFeature(
                providers=[
                    ProviderInput(
                        config=ProviderConfig(
                            third_party_id="google",
                            name="Google",
                            clients=[
                                ProviderClientConfig(
                                    client_id=settings.google_oauth_client_id,
                                    client_secret=settings.google_oauth_client_secret,
                                )
                            ]
                        )
                    )
                ] if settings.google_oauth_client_id and settings.google_oauth_client_secret else []
            )
        ),
        dashboard.init()
    ]
)

INTERNAL_KEY_HEADER = "X-Internal-Key"


def is_internal_request(request: Request) -> bool:
    """True when the request carries the INTERNAL_API_KEY (website SSR fetches)."""
    expected = settings.internal_api_key
    if not expected:
        return False
    provided = request.headers.get(INTERNAL_KEY_HEADER)
    if not provided:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))


class InternalExemptLimiter(Limiter):
    """Limiter that skips every limit (route, default and application) for
    requests with a valid X-Internal-Key header.

    slowapi's own hooks don't fit: request_filter callbacks and exempt_when
    take no arguments, so they can't see the request. Every limit check goes
    through _check_request_limit, so this is the one place to short-circuit.
    """

    def _check_request_limit(
        self,
        request: Request,
        endpoint_func: Optional[Any],
        in_middleware: bool = True,
    ) -> None:
        if is_internal_request(request):
            # The route decorator reads this when injecting rate-limit headers.
            request.state.view_rate_limit = None
            return
        super()._check_request_limit(request, endpoint_func, in_middleware)


# Rate limiter configuration
limiter = InternalExemptLimiter(key_func=get_remote_address)

# Request timeout in seconds
REQUEST_TIMEOUT_SECONDS = 30


class TimeoutMiddleware(BaseHTTPMiddleware):
    """Middleware to enforce request timeout"""

    def __init__(self, app: Any, timeout: int = REQUEST_TIMEOUT_SECONDS):
        super().__init__(app)
        self.timeout = timeout

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        try:
            return await asyncio.wait_for(call_next(request), timeout=self.timeout)
        except asyncio.TimeoutError:
            return JSONResponse(
                status_code=504,
                content={
                    "error": "Gateway Timeout",
                    "message": f"Request timed out after {self.timeout} seconds",
                    "detail": "The server took too long to process this request. Please try again or simplify your query.",
                },
            )


def parse_tag_frequencies(
    tag_frequencies_str: Any, professor_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Helper function to parse tag_frequencies from various formats
    """
    if not tag_frequencies_str:
        return {}

    try:
        if isinstance(tag_frequencies_str, str):
            # Try to parse as JSON first
            try:
                return cast(Dict[str, Any], json.loads(tag_frequencies_str))
            except json.JSONDecodeError:
                # If JSON parsing fails, try to fix common issues (single quotes to double quotes)
                fixed_json = tag_frequencies_str.replace("'", '"')
                try:
                    return cast(Dict[str, Any], json.loads(fixed_json))
                except json.JSONDecodeError:
                    # If still fails, try using ast.literal_eval for Python dict format
                    try:
                        return cast(
                            Dict[str, Any], ast.literal_eval(tag_frequencies_str)
                        )
                    except (ValueError, SyntaxError):
                        if professor_id:
                            logger.warning(
                                f"Failed to parse tag_frequencies for professor {professor_id}: {tag_frequencies_str[:100]}"
                            )
                        return {}
        else:
            return cast(Dict[str, Any], tag_frequencies_str)
    except Exception as e:
        if professor_id:
            logger.warning(
                f"Failed to parse tag_frequencies for professor {professor_id}: {str(e)}"
            )
        return {}


# Pydantic models for request and response bodies
class CourseCompareRequest(BaseModel):
    """Request model for comparing multiple courses"""

    course_ids: List[str]


class DepartmentInfo(BaseModel):
    """Department information response model"""

    code: str
    name: str
    courses: int
    professors: int
    avgGpa: float
    rating: float


class DepartmentsInfoResponse(BaseModel):
    """Response model for departments overview"""

    total_departments: int
    total_courses: int
    total_professors: int
    overall_avg_gpa: float
    overall_avg_rating: float
    stem_departments: int
    liberal_arts_departments: int
    top_departments: List[DepartmentInfo]


class Department(BaseModel):
    """Individual department model"""

    id: str
    code: str
    name: str
    courses: int
    professors: int
    avg_gpa: float
    rating: float
    enrollment: int


class Course(BaseModel):
    """Course information model"""

    id: str
    code: str
    title: str
    department: str
    avg_gpa: float
    total_enrollment: int
    professors: int
    rating: float


class Professor(BaseModel):
    """Professor information model"""

    id: str
    name: str
    overall_rating: float
    total_reviews: int
    would_take_again_percent: float
    departments: List[str]
    courses_taught: List[str]
    total_courses: int


def _review_quality(review: Any) -> Optional[float]:
    """A review's quality rating (1-5) as RateMyProfessor shows it.

    RMP stores quality in clarity_rating and helpful_rating. Difficulty is a
    separate scale and must not be mixed in. None when the review has neither.
    """
    parts = [
        float(r)
        for r in (review.clarity_rating, review.helpful_rating)
        if r is not None and r > 0
    ]
    return round(sum(parts) / len(parts), 1) if parts else None


class Review(BaseModel):
    """Review information model"""

    id: str
    course_code: str
    course_name: str
    department_name: str
    review_text: str
    overall_rating: float
    clarity_rating: Optional[float]
    difficulty_rating: Optional[float]
    helpful_rating: Optional[float]
    would_take_again: Optional[bool]
    grade: Optional[str]
    review_date: Optional[str]
    tags: List[str]


class HealthCheck(BaseModel):
    """Health check response model"""

    status: str
    database: Dict[str, Any]
    api_version: str


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def _db_error(e: Exception, context: str = "") -> HTTPException:
    """Log the full exception and return a safe 500 that doesn't leak internals."""
    msg = f"DB error in {context}: {e}" if context else f"DB error: {e}"
    logger.error(msg, exc_info=True)
    return HTTPException(status_code=500, detail="An internal server error occurred.")


app = FastAPI(
    title="AggieSBP API",
    description="**Texas A&M University Course and Professor Rating API**<br>This API provides comprehensive data about Texas A&M University courses, professors, and student ratings.<br><br>**Features:**<br>- **Departments**: Browse and search university departments<br>- **Courses**: Detailed course information with GPA data and ratings<br>- **Professors**: Professor profiles with reviews and ratings<br>- **Reviews**: Student reviews and ratings for courses and professors- **Comparisons**: Compare multiple courses side by side<br><br>**Data Sources:**<br>- Rate My Professor reviews and ratings<br>- Official university GPA data<br>- Course enrollment statistics<br><br>All endpoints support filtering, pagination, and detailed search capabilities.<br>",
    version="1.0.0",
    contact={
        "name": "AggieSBP Team",
        "url": "https://github.com/yourusername/AggieSBP",
        "email": "support@AggieSBP.com",
    },
    license_info={
        "name": "MIT License",
        "url": "https://opensource.org/licenses/MIT",
    },
    servers=[
        {
            "url": "https://api-aggiesbp.nitheeshk.com",
            "description": "Production server",
        },
        {"url": "http://localhost:8000", "description": "Development server"},
    ],
    docs_url=None,  # Disable default Swagger UI
    redoc_url="/redoc",  # Keep ReDoc available
)

# Configure rate limiter
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)  # type: ignore

# Add timeout middleware (must be added before other middleware)
app.add_middleware(TimeoutMiddleware, timeout=REQUEST_TIMEOUT_SECONDS)

# SuperTokens must run inside CORS (order: outermost first — last added runs first)
app.add_middleware(get_middleware())


def _build_cors_origins() -> List[str]:
    origins: List[str] = []
    primary = (settings.supertokens_website_domain or "").strip()
    if primary:
        origins.append(primary.rstrip("/"))
    extra = getattr(settings, "cors_origins_extra", "") or ""
    for part in str(extra).split(","):
        o = part.strip().rstrip("/")
        if o and o not in origins:
            origins.append(o)
    for loc in (
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "https://localhost:3000",
        "https://127.0.0.1:3000",
        # Extension content script on Howdy needs to POST to local dev server
        "https://howdy.tamu.edu",
    ):
        if loc not in origins:
            origins.append(loc)
    # Never use ["*"] with allow_credentials=True — browsers will block it.
    return origins if origins else ["http://localhost:3000"]


def _normalize_days_of_week(value: Any) -> list[str]:
    """
    Normalize meeting days into a list of day tokens.

    DB `section_meetings.days_of_week` can be stored as either:
    - an array (already iterable as list[str])
    - a compact string like "MWF" or "TTh"
    - a comma/space separated string like "M,W,F" or "Tue Thu"
    """
    if value is None:
        return []
    if isinstance(value, list):
        return [str(v).strip() for v in value if str(v).strip()]
    if isinstance(value, tuple):
        return [str(v).strip() for v in value if str(v).strip()]

    s = str(value).strip()
    if not s:
        return []

    # Normalize common separators to spaces
    s = s.replace(",", " ").replace("/", " ").replace("  ", " ")

    # If it's already tokens like "Mon Wed Fri"
    parts = [p for p in s.split() if p]
    if len(parts) > 1:
        return parts

    # Compact formats: "MWF", "TR", "TTh", "MTWRF"
    # Strategy: scan left-to-right, recognize "Th" as a single token.
    out: list[str] = []
    i = 0
    while i < len(s):
        ch = s[i]
        # Handle "Th" (Thursday) in compact strings
        if ch in ("T", "t") and i + 1 < len(s) and s[i + 1] in ("h", "H"):
            out.append("Th")
            i += 2
            continue
        # Single-letter tokens: M T W R F S U (and lowercase)
        if ch.isalpha():
            out.append(ch.upper())
        i += 1
    return out


_cors_origins = _build_cors_origins()
_cors_kwargs = dict(
    allow_origins=_cors_origins,
    # Also allow requests from the browser extension (origin = chrome-extension://<id>
    # or moz-extension://<id>). The ID is unpredictable so we use regex.
    # Starlette echoes back the matched origin rather than "*", so credentials work.
    # Note: overwritten below, so this regex has no effect; see docs/context/gotchas.md G-010.
    allow_origin_regex=r"(chrome-extension|moz-extension)://[a-z0-9]+",
    allow_credentials=True,
    allow_methods=["GET", "PUT", "POST", "DELETE", "OPTIONS", "PATCH", "HEAD"],
    # X-Admin-Key: the site's /admin pages call the admin endpoints.
    allow_headers=["Content-Type", "Authorization", "X-Admin-Key"] + get_all_cors_headers(),
)
# Local dev: http(s) + localhost / 127.0.0.1 / IPv6 loopback, any port.
_LOCAL_ORIGIN_REGEX = (
    r"^http://localhost(:\d+)?$"
    r"|^http://127\.0\.0\.1(:\d+)?$"
    r"|^https://localhost(:\d+)?$"
    r"|^https://127\.0\.0\.1(:\d+)?$"
    r"|^http://\[::1\](:\d+)?$"
    r"|^https://\[::1\](:\d+)?$"
)
# Vercel preview deployments use unique subdomains; regex allows them without
# listing each preview URL in env.
if getattr(settings, "cors_allow_vercel_previews", False):
    _cors_kwargs["allow_origin_regex"] = (
        r"^https://.*\.vercel\.app$|" + _LOCAL_ORIGIN_REGEX
    )
else:
    _cors_kwargs["allow_origin_regex"] = _LOCAL_ORIGIN_REGEX

# GZip before CORS so CORSMiddleware is outermost: OPTIONS preflight must not
# pass through GZipResponder (can confuse the browser with CORS failures).
app.add_middleware(GZipMiddleware, minimum_size=1000)
app.add_middleware(CORSMiddleware, **_cors_kwargs)


# Redis lifecycle events
@app.on_event("startup")
async def startup_event() -> None:
    """Initialize Redis connection on startup."""
    redis_client = await get_redis()
    if redis_client:
        logger.info("Redis cache connected")
    else:
        logger.warning("Redis cache not available - running without cache")


@app.on_event("shutdown")
async def shutdown_event() -> None:
    """Close Redis connection on shutdown."""
    await close_redis()
    logger.info("Redis cache disconnected")


def get_db_session() -> Iterator[Session]:
    """Dependency to get database session with performance monitoring"""
    start_time = time.time()
    session = get_session()
    try:
        yield session
        session_time = time.time() - start_time
        if session_time > 0.5:  # Log slow session creation
            logger.warning(f"Slow session creation: {session_time:.3f}s")
    finally:
        session.close()


@app.get(
    "/",
    responses={
        200: {
            "description": "Welcome message",
            "content": {
                "application/json": {
                    "example": {"message": "Welcome to AggieSBP API"},
                }
            },
        }
    },
    summary="/",
    description="API root endpoint. Returns welcome message.",
)
async def root() -> Dict[str, str]:
    """
    Root endpoint - API welcome message

    Returns a simple welcome message to confirm the API is running.
    """
    return {"message": "Welcome to AggieSBP API"}


@app.get(
    "/favicon.ico",
    responses={
        200: {
            "description": "Favicon file",
            "content": {"image/x-icon": {"example": "Binary favicon data"}},
        },
        404: {
            "description": "Favicon not found",
            "content": {
                "application/json": {"example": {"detail": "Favicon file not found"}}
            },
        },
    },
    summary="/favicon.ico",
    description="Serves the AggieSBP favicon file for browsers.",
    include_in_schema=False,  # Hide from API documentation
)
async def favicon() -> Any:
    """Serve the AggieSBP favicon file"""
    from pathlib import Path

    # Get the path to the static favicon file
    static_dir = Path(__file__).parent / "static"
    favicon_path = static_dir / "favicon.ico"

    if favicon_path.exists():
        return FileResponse(
            path=str(favicon_path), media_type="image/x-icon", filename="favicon.ico"
        )
    else:
        # Fallback to empty response if file doesn't exist
        raise HTTPException(status_code=404, detail="Favicon file not found")


@app.get(
    "/health",
    responses={
        200: {
            "description": "System health status",
            "content": {
                "application/json": {
                    "example": {
                        "status": "healthy",
                        "database": {
                            "status": "connected",
                            "pool_size": 20,
                            "active_connections": 3,
                        },
                        "api_version": "1.0.0",
                    }
                }
            },
        }
    },
    summary="/health",
    description="Returns system health status including database connectivity and connection pool metrics.",
)
async def health_check() -> Dict[str, Any]:
    """
    Health check endpoint with database status

    Returns the current health status of the API and database connection.
    """
    try:
        db_health = check_database_health()
        return {"status": "healthy", "database": db_health, "api_version": "1.0.0"}
    except Exception as e:
        logger.error(f"Health check failed: {str(e)}")
        return {"status": "unhealthy", "error": str(e), "api_version": "1.0.0"}


@app.get(
    "/db-status",
    responses={
        200: {
            "description": "Database connection pool metrics",
            "content": {
                "application/json": {
                    "example": {
                        "status": "connected",
                        "pool_size": 20,
                        "active_connections": 5,
                        "checked_out": 2,
                        "checked_in": 18,
                    },
                }
            },
        },
        500: {
            "description": "Database status check failed",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Database status check failed: Connection timeout"
                    },
                }
            },
        },
    },
    summary="/db-status",
    description="Returns detailed database connection pool status and performance metrics.",
)
async def database_status() -> Dict[str, Any]:
    """
    Detailed database connection pool status

    Returns comprehensive information about the database connection pool
    and current database performance metrics.
    """
    try:
        return check_database_health()
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Database status check failed: {str(e)}"
        )


@app.get("/docs", include_in_schema=False)
async def scalar_html() -> HTMLResponse:
    """
    Interactive API Documentation Portal

    AggieSBP API documentation powered by Scalar. Provides comprehensive documentation
    for the Texas A&M Rate My Professor API with live testing capabilities.
    """
    html_content = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>AggieSBP API Documentation</title>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <style>
            body {
                margin: 0;
                padding: 0;
            }
        </style>
    </head>
    <body>
        <script
            id="api-reference"
            data-url="/openapi.json"
            data-configuration='{
                "theme": "default",
                "layout": "modern",
                "showSidebar": true,
                "hideDownloadButton": false,
                "searchHotKey": "k",
                "darkMode": true,
                "defaultHttpClient": {
                    "targetKey": "javascript",
                    "clientKey": "fetch"
                },
                "authentication": {
                    "preferredSecurityScheme": "none"
                },
                "defaultOpenAllTags": true,
                "hideModels": true
            }'
        ></script>
        <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference@latest"></script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)


@app.get(
    "/data_stats",
    responses={
        200: {
            "description": "Statistics about the data",
            "content": {
                "application/json": {
                    "example": {
                        "reviews_count": 85579,
                        "courses_count": 5429,
                        "professors_count": 5931,
                        "gpa_data_count": 155317,
                        "sections_count": 70077,
                        "last_updated": "12/24/2025",
                    },
                }
            },
        }
    },
    summary="/data_stats",
    description="Returns statistics about the data",
)
@limiter.limit("30/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_data_stats(
    request: Request, db: Session = Depends(get_db_session)
) -> Dict[str, Any]:
    """
    Returns simple database statistics.
    """
    try:
        # Individual counts for each table and last updated review
        counts = {}

        # Reviews count & last updated
        review_row = db.execute(text("SELECT COUNT(*) AS cnt FROM reviews_merged")).fetchone()
        counts["reviews_count"] = review_row.cnt if review_row else 0

        # Courses count
        courses_row = db.execute(
            text("SELECT COUNT(*) AS cnt, MAX(updated_at) AS last_updated FROM courses")
        ).fetchone()
        counts["courses_count"] = courses_row.cnt if courses_row else 0
        counts["last_updated"] = (
            courses_row.last_updated.strftime("%m/%d/%Y")
            if courses_row and courses_row.last_updated
            else None
        )

        # Professors count
        professors_row = db.execute(
            text("SELECT COUNT(*) AS cnt FROM professors_merged")
        ).fetchone()
        counts["professors_count"] = professors_row.cnt if professors_row else 0

        # GPA data count
        gpa_row = db.execute(text("SELECT COUNT(*) AS cnt FROM gpa_data")).fetchone()
        counts["gpa_data_count"] = gpa_row.cnt if gpa_row else 0

        # Sections count
        sections_row = db.execute(
            text("SELECT COUNT(*) AS cnt FROM sections")
        ).fetchone()
        counts["sections_count"] = sections_row.cnt if sections_row else 0

        return counts

    except Exception as e:
        logger.error(f"Error in get_data_stats: {str(e)}")
        raise _db_error(e)


@app.get(
    "/terms",
    responses={
        200: {
            "description": "List of active and upcoming terms",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "termCode": "202531",
                            "termDesc": "Fall 2025 - College Station",
                            "startDate": "2025-08-25T10:00:00Z",
                            "endDate": "2025-12-16T12:00:00Z",
                            "academicYear": "2025",
                        }
                    ],
                }
            },
        }
    },
    summary="/terms",
    description="Returns all terms with an end date after the current time, sorted by start date.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_LONG)  # 24h cache - terms rarely change
async def get_terms(
    request: Request, db: Session = Depends(get_db_session)
) -> List[Dict[str, Any]]:
    """
    Get active and upcoming terms

    Returns all terms from the database where the end date is after the current time.
    This includes currently active terms and future terms.
    """
    try:
        query = text("""
            SELECT 
                term_code,
                term_desc,
                start_date,
                end_date,
                academic_year
            FROM terms
            WHERE end_date > NOW()
            ORDER BY start_date ASC
        """)

        result = db.execute(query)
        terms = []

        for row in result:
            terms.append(
                {
                    "termCode": row.term_code,
                    "termDesc": row.term_desc,
                    "startDate": row.start_date.isoformat() if row.start_date else None,
                    "endDate": row.end_date.isoformat() if row.end_date else None,
                    "academicYear": row.academic_year,
                }
            )

        return terms

    except Exception as e:
        logger.error(f"Error in get_terms: {str(e)}")
        raise _db_error(e)


@app.get(
    "/sections",
    responses={
        200: {
            "description": "List of course sections with instructors and meetings",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "202611_10001",
                            "termCode": "202611",
                            "crn": "10001",
                            "dept": "ACCT",
                            "courseNumber": "209",
                            "sectionNumber": "599",
                            "courseTitle": "SURVEY OF ACCT PRIN",
                            "creditHours": "3",
                            "campus": "College Station",
                            "scheduleType": "Lecture",
                            "instructionType": "Face to Face",
                            "isOpen": True,
                            "hasSyllabus": False,
                            "instructors": [{"name": "John Doe", "isPrimary": True}],
                            "meetings": [
                                {
                                    "daysOfWeek": ["M", "W", "F"],
                                    "beginTime": "09:00 AM",
                                    "endTime": "09:50 AM",
                                    "building": "WCBA",
                                    "room": "102",
                                }
                            ],
                        }
                    ],
                }
            },
        }
    },
    summary="/sections",
    description="Returns course sections with instructor and meeting data. Supports pagination with skip/limit. Use limit=-1 to get all sections.",
)
@limiter.limit("30/minute")
@cached(ttl=TTL_15MIN)  # 15 min cache
async def get_sections(
    request: Request,
    limit: int = Query(
        500, description="Number of sections to return. Use -1 for all sections."
    ),
    skip: int = Query(0, description="Number of sections to skip"),
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Get all course sections with instructors and meetings

    Returns sections with joined instructor and meeting data.
    Supports pagination with skip and limit parameters.
    Use limit=-1 to retrieve all sections (use with caution for large datasets).
    """
    # Guard: cap unlimited requests to prevent full-table dumps
    if limit == -1:
        limit = 5000
    if limit <= 0:
        limit = 500

    try:
        sections_query = text("""
            SELECT
                s.id,
                s.term_code,
                s.crn,
                s.dept,
                s.dept_desc,
                s.course_number,
                s.section_number,
                s.course_title,
                s.credit_hours,
                s.hours_low,
                s.hours_high,
                s.campus,
                s.part_of_term,
                s.session_type,
                s.schedule_type,
                s.instruction_type,
                s.is_open,
                s.has_syllabus,
                s.syllabus_url,
                s.attributes_text
            FROM sections s
            ORDER BY s.term_code DESC, s.dept, s.course_number, s.section_number
            LIMIT :limit OFFSET :skip
        """)

        sections_result = db.execute(sections_query, {"limit": limit, "skip": skip})
        section_rows = sections_result.fetchall()

        if not section_rows:
            return []

        # Collect section IDs for batch fetching instructors and meetings
        section_ids = [row.id for row in section_rows]

        # Batch fetch instructors
        instructors_query = text("""
            SELECT 
                section_id,
                instructor_name,
                is_primary,
                has_cv,
                cv_url
            FROM section_instructors
            WHERE section_id = ANY(:section_ids)
            ORDER BY section_id, is_primary DESC
        """)
        instructors_result = db.execute(instructors_query, {"section_ids": section_ids})

        # Build instructor lookup
        instructors_by_section: Dict[str, List[Dict[str, Any]]] = {}
        for row in instructors_result:
            if row.section_id not in instructors_by_section:
                instructors_by_section[row.section_id] = []
            instructors_by_section[row.section_id].append(
                {
                    "name": row.instructor_name,
                    "isPrimary": row.is_primary,
                    "hasCv": row.has_cv,
                    "cvUrl": row.cv_url,
                }
            )

        # Batch fetch meetings
        meetings_query = text("""
            SELECT 
                section_id,
                meeting_index,
                days_of_week,
                begin_time,
                end_time,
                start_date,
                end_date,
                building_code,
                room_code,
                meeting_type
            FROM section_meetings
            WHERE section_id = ANY(:section_ids)
            ORDER BY section_id, meeting_index
        """)
        meetings_result = db.execute(meetings_query, {"section_ids": section_ids})

        # Build meeting lookup
        meetings_by_section: Dict[str, List[Dict[str, Any]]] = {}
        for row in meetings_result:
            if row.section_id not in meetings_by_section:
                meetings_by_section[row.section_id] = []
            meetings_by_section[row.section_id].append(
                {
                    "daysOfWeek": _normalize_days_of_week(row.days_of_week),
                    "beginTime": row.begin_time,
                    "endTime": row.end_time,
                    "startDate": row.start_date,
                    "endDate": row.end_date,
                    "building": row.building_code,
                    "room": row.room_code,
                    "meetingType": row.meeting_type,
                }
            )

        # Build response
        sections = []
        for row in section_rows:
            sections.append(
                {
                    "id": row.id,
                    "termCode": row.term_code,
                    "crn": row.crn,
                    "dept": row.dept,
                    "deptDesc": row.dept_desc,
                    "courseNumber": row.course_number,
                    "sectionNumber": row.section_number,
                    "courseTitle": row.course_title,
                    "creditHours": row.credit_hours,
                    "hoursLow": row.hours_low,
                    "hoursHigh": row.hours_high,
                    "campus": row.campus,
                    "partOfTerm": row.part_of_term,
                    "sessionType": row.session_type,
                    "scheduleType": row.schedule_type,
                    "instructionType": row.instruction_type,
                    "isOpen": row.is_open,
                    "hasSyllabus": row.has_syllabus,
                    "syllabusUrl": row.syllabus_url,
                    "attributesText": row.attributes_text,
                    "instructors": instructors_by_section.get(row.id, []),
                    "meetings": meetings_by_section.get(row.id, []),
                }
            )

        return sections

    except Exception as e:
        logger.error(f"Error in get_sections: {str(e)}")
        raise _db_error(e)


@app.get(
    "/sections/{term_code}",
    responses={
        200: {
            "description": "List of course sections for a specific term",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "202611_10001",
                            "termCode": "202611",
                            "crn": "10001",
                            "dept": "ACCT",
                            "courseNumber": "209",
                            "sectionNumber": "599",
                            "courseTitle": "SURVEY OF ACCT PRIN",
                            "instructors": [],
                            "meetings": [],
                        }
                    ],
                }
            },
        },
        404: {
            "description": "Term not found",
            "content": {
                "application/json": {
                    "example": {"detail": "No sections found for term 202611"},
                }
            },
        },
    },
    summary="/sections/{term_code}",
    description="Returns all sections for a specific term code (e.g., 202611 for Spring 2026 College Station). Supports pagination.",
)
@limiter.limit("30/minute")
@cached(ttl=TTL_15MIN)  # 15 min cache
async def get_sections_by_term(
    request: Request,
    term_code: str,
    limit: int = Query(
        500, description="Number of sections to return. Use -1 for all sections."
    ),
    skip: int = Query(0, description="Number of sections to skip"),
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Get all sections for a specific term

    Returns sections for the specified term code with joined instructor and meeting data.
    Term codes follow the format: YYYYSS where YYYY is year and SS is semester code.
    Example: 202611 = Spring 2026 College Station
    """
    if limit == -1:
        limit = 5000
    if limit <= 0:
        limit = 500

    try:
        sections_query = text("""
            SELECT
                s.id,
                s.term_code,
                s.crn,
                s.dept,
                s.dept_desc,
                s.course_number,
                s.section_number,
                s.course_title,
                s.credit_hours,
                s.hours_low,
                s.hours_high,
                s.campus,
                s.part_of_term,
                s.session_type,
                s.schedule_type,
                s.instruction_type,
                s.is_open,
                s.has_syllabus,
                s.syllabus_url,
                s.attributes_text
            FROM sections s
            WHERE s.term_code = :term_code
            ORDER BY s.dept, s.course_number, s.section_number
            LIMIT :limit OFFSET :skip
        """)

        sections_result = db.execute(sections_query, {"term_code": term_code, "limit": limit, "skip": skip})
        section_rows = sections_result.fetchall()

        if not section_rows:
            raise HTTPException(
                status_code=404, detail=f"No sections found for term {term_code}"
            )

        # Collect section IDs for batch fetching instructors and meetings
        section_ids = [row.id for row in section_rows]

        # Batch fetch instructors
        instructors_query = text("""
            SELECT 
                section_id,
                instructor_name,
                is_primary,
                has_cv,
                cv_url
            FROM section_instructors
            WHERE section_id = ANY(:section_ids)
            ORDER BY section_id, is_primary DESC
        """)
        instructors_result = db.execute(instructors_query, {"section_ids": section_ids})

        # Build instructor lookup
        instructors_by_section: Dict[str, List[Dict[str, Any]]] = {}
        for row in instructors_result:
            if row.section_id not in instructors_by_section:
                instructors_by_section[row.section_id] = []
            instructors_by_section[row.section_id].append(
                {
                    "name": row.instructor_name,
                    "isPrimary": row.is_primary,
                    "hasCv": row.has_cv,
                    "cvUrl": row.cv_url,
                }
            )

        # Batch fetch meetings
        meetings_query = text("""
            SELECT 
                section_id,
                meeting_index,
                days_of_week,
                begin_time,
                end_time,
                start_date,
                end_date,
                building_code,
                room_code,
                meeting_type
            FROM section_meetings
            WHERE section_id = ANY(:section_ids)
            ORDER BY section_id, meeting_index
        """)
        meetings_result = db.execute(meetings_query, {"section_ids": section_ids})

        # Build meeting lookup
        meetings_by_section: Dict[str, List[Dict[str, Any]]] = {}
        for row in meetings_result:
            if row.section_id not in meetings_by_section:
                meetings_by_section[row.section_id] = []
            meetings_by_section[row.section_id].append(
                {
                    "daysOfWeek": _normalize_days_of_week(row.days_of_week),
                    "beginTime": row.begin_time,
                    "endTime": row.end_time,
                    "startDate": row.start_date,
                    "endDate": row.end_date,
                    "building": row.building_code,
                    "room": row.room_code,
                    "meetingType": row.meeting_type,
                }
            )

        # Build response
        sections = []
        for row in section_rows:
            sections.append(
                {
                    "id": row.id,
                    "termCode": row.term_code,
                    "crn": row.crn,
                    "dept": row.dept,
                    "deptDesc": row.dept_desc,
                    "courseNumber": row.course_number,
                    "sectionNumber": row.section_number,
                    "courseTitle": row.course_title,
                    "creditHours": row.credit_hours,
                    "hoursLow": row.hours_low,
                    "hoursHigh": row.hours_high,
                    "campus": row.campus,
                    "partOfTerm": row.part_of_term,
                    "sessionType": row.session_type,
                    "scheduleType": row.schedule_type,
                    "instructionType": row.instruction_type,
                    "isOpen": row.is_open,
                    "hasSyllabus": row.has_syllabus,
                    "syllabusUrl": row.syllabus_url,
                    "attributesText": row.attributes_text,
                    "instructors": instructors_by_section.get(row.id, []),
                    "meetings": meetings_by_section.get(row.id, []),
                }
            )

        return sections

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_sections_by_term: {str(e)}")
        raise _db_error(e)


@app.get(
    "/sections/{term_code}/course/{course_code}",
    responses={
        200: {
            "description": "List of sections for a specific course in a term",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "202611_10001",
                            "termCode": "202611",
                            "crn": "10001",
                            "dept": "CSCE",
                            "courseNumber": "121",
                            "sectionNumber": "501",
                            "courseTitle": "INTRO TO PROGRAM DESIGN",
                            "instructors": [{"name": "John Doe", "isPrimary": True}],
                            "meetings": [
                                {
                                    "daysOfWeek": ["M", "W", "F"],
                                    "beginTime": "09:00 AM",
                                    "endTime": "09:50 AM",
                                }
                            ],
                        }
                    ],
                }
            },
        },
        404: {
            "description": "No sections found",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "No sections found for CSCE121 in term 202611"
                    },
                }
            },
        },
    },
    summary="/sections/{term_code}/course/{course_code}",
    description="Returns all sections for a specific course in a specific term. Course code format: CSCE121, MATH151, etc.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_15MIN)  # 15 min cache
async def get_sections_by_term_and_course(
    request: Request,
    term_code: str,
    course_code: str,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Get all sections for a specific course in a specific term

    Returns sections for the specified course and term with joined instructor and meeting data.

    **Path Parameters:**
    - `term_code`: Term code (e.g., 202611 for Spring 2026 College Station)
    - `course_code`: Course code (e.g., CSCE121, MATH151, ACCT209)
    """
    try:
        import re

        # Parse course_code (e.g., "CSCE121" -> dept="CSCE", course_num="121")
        match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_code).upper())
        if not match:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid course code format: {course_code}. Expected format: CSCE121, MATH151, etc.",
            )

        dept = match.group(1)
        course_number = match.group(2)

        sections_query = text("""
            SELECT 
                s.id,
                s.term_code,
                s.crn,
                s.dept,
                s.dept_desc,
                s.course_number,
                s.section_number,
                s.course_title,
                s.credit_hours,
                s.hours_low,
                s.hours_high,
                s.campus,
                s.part_of_term,
                s.session_type,
                s.schedule_type,
                s.instruction_type,
                s.is_open,
                s.has_syllabus,
                s.syllabus_url,
                s.attributes_text
            FROM sections s
            WHERE s.term_code = :term_code
              AND s.dept = :dept
              AND s.course_number = :course_number
            ORDER BY s.section_number
        """)

        sections_result = db.execute(
            sections_query,
            {"term_code": term_code, "dept": dept, "course_number": course_number},
        )
        section_rows = sections_result.fetchall()

        if not section_rows:
            raise HTTPException(
                status_code=404,
                detail=f"No sections found for {dept}{course_number} in term {term_code}",
            )

        # Collect section IDs for batch fetching instructors and meetings
        section_ids = [row.id for row in section_rows]

        # Batch fetch instructors
        instructors_query = text("""
            SELECT 
                section_id,
                instructor_name,
                is_primary,
                has_cv,
                cv_url
            FROM section_instructors
            WHERE section_id = ANY(:section_ids)
            ORDER BY section_id, is_primary DESC
        """)
        instructors_result = db.execute(instructors_query, {"section_ids": section_ids})

        # Build instructor lookup
        instructors_by_section: Dict[str, List[Dict[str, Any]]] = {}
        for row in instructors_result:
            if row.section_id not in instructors_by_section:
                instructors_by_section[row.section_id] = []
            instructors_by_section[row.section_id].append(
                {
                    "name": row.instructor_name,
                    "isPrimary": row.is_primary,
                    "hasCv": row.has_cv,
                    "cvUrl": row.cv_url,
                }
            )

        # Batch fetch meetings
        meetings_query = text("""
            SELECT 
                section_id,
                meeting_index,
                days_of_week,
                begin_time,
                end_time,
                start_date,
                end_date,
                building_code,
                room_code,
                meeting_type
            FROM section_meetings
            WHERE section_id = ANY(:section_ids)
            ORDER BY section_id, meeting_index
        """)
        meetings_result = db.execute(meetings_query, {"section_ids": section_ids})

        # Build meeting lookup
        meetings_by_section: Dict[str, List[Dict[str, Any]]] = {}
        for row in meetings_result:
            if row.section_id not in meetings_by_section:
                meetings_by_section[row.section_id] = []
            meetings_by_section[row.section_id].append(
                {
                    "daysOfWeek": _normalize_days_of_week(row.days_of_week),
                    "beginTime": row.begin_time,
                    "endTime": row.end_time,
                    "startDate": row.start_date,
                    "endDate": row.end_date,
                    "building": row.building_code,
                    "room": row.room_code,
                    "meetingType": row.meeting_type,
                }
            )

        # Build response
        sections = []
        for row in section_rows:
            sections.append(
                {
                    "id": row.id,
                    "termCode": row.term_code,
                    "crn": row.crn,
                    "dept": row.dept,
                    "deptDesc": row.dept_desc,
                    "courseNumber": row.course_number,
                    "sectionNumber": row.section_number,
                    "courseTitle": row.course_title,
                    "creditHours": row.credit_hours,
                    "hoursLow": row.hours_low,
                    "hoursHigh": row.hours_high,
                    "campus": row.campus,
                    "partOfTerm": row.part_of_term,
                    "sessionType": row.session_type,
                    "scheduleType": row.schedule_type,
                    "instructionType": row.instruction_type,
                    "isOpen": row.is_open,
                    "hasSyllabus": row.has_syllabus,
                    "syllabusUrl": row.syllabus_url,
                    "attributesText": row.attributes_text,
                    "instructors": instructors_by_section.get(row.id, []),
                    "meetings": meetings_by_section.get(row.id, []),
                }
            )

        return sections

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_sections_by_term_and_course: {str(e)}")
        raise _db_error(e)


@app.get(
    "/sections/{term_code}/course/{course_code}/professors",
    responses={
        200: {
            "description": "List of professors teaching a specific course in a term",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "name": "John Doe",
                            "sections": ["501", "502"],
                            "isPrimary": True,
                            "hasCv": True,
                            "cvUrl": "https://example.com/cv.pdf",
                        }
                    ],
                }
            },
        },
        404: {
            "description": "No professors found",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "No professors found for CSCE121 in term 202611"
                    },
                }
            },
        },
    },
    summary="/sections/{term_code}/course/{course_code}/professors",
    description="Returns a list of unique professors teaching a specific course in a term, with the sections they teach.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_15MIN)  # 15 min cache
async def get_course_professors_by_term(
    request: Request,
    term_code: str,
    course_code: str,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Get all professors teaching a specific course in a specific term

    Returns a deduplicated list of professors with the sections they teach.

    **Path Parameters:**
    - `term_code`: Term code (e.g., 202611 for Spring 2026 College Station)
    - `course_code`: Course code (e.g., CSCE121, MATH151, ACCT209)
    """
    try:
        import re

        # Parse course_code (e.g., "CSCE121" -> dept="CSCE", course_num="121")
        match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_code).upper())
        if not match:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid course code format: {course_code}. Expected format: CSCE121, MATH151, etc.",
            )

        dept = match.group(1)
        course_number = match.group(2)

        # Get all instructors for this course in this term
        query = text("""
            SELECT DISTINCT
                si.instructor_name,
                si.is_primary,
                si.has_cv,
                si.cv_url,
                s.section_number
            FROM section_instructors si
            JOIN sections s ON si.section_id = s.id
            WHERE s.term_code = :term_code
              AND s.dept = :dept
              AND s.course_number = :course_number
            ORDER BY si.instructor_name, s.section_number
        """)

        result = db.execute(
            query,
            {"term_code": term_code, "dept": dept, "course_number": course_number},
        )
        rows = result.fetchall()

        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"No professors found for {dept}{course_number} in term {term_code}",
            )

        # Aggregate by professor name
        professors_dict = {}
        for row in rows:
            name = row.instructor_name
            if name not in professors_dict:
                professors_dict[name] = {
                    "name": name,
                    "sections": [],
                    "isPrimary": row.is_primary,
                    "hasCv": row.has_cv,
                    "cvUrl": row.cv_url,
                }
            if row.section_number not in professors_dict[name]["sections"]:
                professors_dict[name]["sections"].append(row.section_number)

        # Convert to list and sort by name
        professors = sorted(professors_dict.values(), key=lambda x: x["name"])

        return professors

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_course_professors_by_term: {str(e)}")
        raise _db_error(e)


@app.get(
    "/sections/{term_code}/course/{course_code}/professors/details",
    responses={
        200: {
            "description": "Professors with summaries and grades",
            "content": {
                "application/json": {
                    "example": {
                        "professors": [
                            {
                                "id": "prof123",
                                "name": "John Smith",
                                "rating": 4.5,
                                "totalReviews": 45,
                                "courseSummary": {
                                    "courseCode": "CSCE121",
                                    "teaching": "...",
                                    "exams": "...",
                                    "grading": "...",
                                    "workload": "...",
                                    "reviewCount": 15,
                                },
                                "overallSummary": {
                                    "teaching": "...",
                                    "exams": "...",
                                    "grading": "...",
                                    "workload": "...",
                                    "reviewCount": 45,
                                },
                                "otherCourseSummaries": [
                                    {
                                        "courseCode": "CSCE221",
                                        "teaching": "...",
                                        "reviewCount": 12,
                                    }
                                ],
                            }
                        ]
                    }
                }
            },
        },
    },
    summary="/sections/{term_code}/course/{course_code}/professors/details",
    description="Get all professors teaching a course with their summaries and other course summaries.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK, version=PROFESSOR_MATCHING_VERSION)
# tests/test_campus_matching.py execs this function's source on its own: keep imports
# inside it and the db.query order fixed. See docs/context/gotchas.md G-003.
async def get_course_professors_details(
    request: Request,
    term_code: str,
    course_code: str,
    db: Session = Depends(get_db_session),
    campus: Optional[str] = Query(None),
) -> Dict[str, Any]:
    """
    Get comprehensive professor data for a course in a term.

    Returns for each professor:
    - id, name, rating, totalReviews
    - courseSummary: summary for the specific course
    - overallSummary: aggregated summary across all courses
    - otherCourseSummaries: summaries for other courses they teach
    """
    import re
    from aggiermp.database.base import (
        SectionDB,
        SectionInstructorDB,
        ProfessorSummaryNewDB,
        GpaDataDB,
        TermDB,
    )
    from aggiermp.core.name_matching import grade_row_matches
    from aggiermp.core.professor_identity import load_aliases, match_instructor_any_campus
    from aggiermp.core.instructor_links import load_hidden_ids, load_instructor_links
    from aggiermp.core.campuses import (
        TEXAS_AM_ID, university_id_for_campus, campus_from_term_description,
    )
    from sqlalchemy import or_, func
    from sqlalchemy.orm import undefer
    from aggiermp.api.structured_summaries import (
        STRUCTURED_SUMMARY_COLUMNS,
        structured_course_fields,
        structured_overall_fields,
        structured_summary_columns_present,
    )

    try:
        structured = structured_summary_columns_present(db)
        summary_options = (
            [
                undefer(getattr(ProfessorSummaryNewDB, column))
                for column in STRUCTURED_SUMMARY_COLUMNS
            ]
            if structured
            else []
        )

        # Parse course_code (e.g., "CSCE121" -> dept="CSCE", course_num="121")
        match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_code).upper())
        if not match:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid course code format: {course_code}",
            )

        dept = match.group(1)
        course_num = match.group(2)
        target_course_code = course_code.upper()
        term = db.query(TermDB).filter(TermDB.term_code == term_code).first()
        term_campus = campus_from_term_description(term.term_desc if term else None)
        campus_filters = []
        if campus:
            campus_match = func.lower(func.trim(SectionDB.campus)) == campus.strip().lower()
            if (term_campus or "").casefold() == campus.strip().casefold():
                campus_match = or_(campus_match, SectionDB.campus.is_(None), func.trim(SectionDB.campus) == "")
            campus_filters.append(campus_match)

        # Step 1: Get all instructors teaching this course in this term
        instructor_rows = (
            db.query(
                SectionInstructorDB.instructor_name,
                SectionInstructorDB.instructor_pidm,
                SectionDB.section_number,
                SectionDB.campus,
            )
            .join(SectionDB, SectionInstructorDB.section_id == SectionDB.id)
            .filter(
                SectionInstructorDB.term_code == term_code,
                SectionDB.dept == dept,
                SectionDB.course_number == course_num,
                *campus_filters,
            )
            .distinct()
            .all()
        )

        if not instructor_rows:
            raise HTTPException(
                status_code=404,
                detail=f"No professors found for {course_code} in term {term_code}",
            )

        # Confirmed duplicate-profile merges: alias id -> canonical id.
        aliases = load_aliases(db)
        merged_ids = set(aliases.values())
        # Reviewed instructor <-> profile decisions (admin console). Uses
        # db.execute only, so the db.query sequence is unchanged.
        instructor_links = load_instructor_links(db)
        # Hidden profiles (takedowns), loaded once. db.execute only.
        hidden_ids = load_hidden_ids(db)
        # Official grades for this course (College Station only), loaded once.
        course_gpa_rows: Optional[List[Any]] = None

        # Build unique instructors and their sections. The PIDM separates
        # different people who share a name.
        instructor_sections: Dict[Tuple[str, Optional[int], Optional[str]], List[str]] = {}
        for row in instructor_rows:
            identity = (
                row.instructor_name,
                row.instructor_pidm,
                (row.campus or "").strip() or term_campus,
            )
            if identity not in instructor_sections:
                instructor_sections[identity] = []
            if row.section_number not in instructor_sections[identity]:
                instructor_sections[identity].append(row.section_number)

        # Instructors whose grades the reports may hold (College Station);
        # a grade row two of them fit belongs to neither.
        graded_names = [
            name
            for name, _, campus_name in instructor_sections
            if university_id_for_campus(campus_name) == TEXAS_AM_ID
        ]

        # Step 2: Match instructors to professor profiles and get summaries
        result_professors = []

        for (instructor_name, pidm, instructor_campus), sections in instructor_sections.items():
            university_id = university_id_for_campus(instructor_campus)
            # Shared with pipelines/professors/unmatched_instructors.py.
            matched = match_instructor_any_campus(
                db, instructor_name, pidm, university_id, dept,
                target_course_code, aliases, links=instructor_links,
            )
            if not matched.shown:
                continue
            professor = matched.professor
            # A hidden profile counts as "no profile": the instructor stays
            # listed with grades only.
            if professor is not None and str(professor.id) in hidden_ids:
                professor = None

            # Merged profiles show the ratings of every merged entry.
            avg_rating = professor.avg_rating if professor else None
            num_ratings = professor.num_ratings if professor else 0
            if professor and professor.id in merged_ids:
                merged_row = db.execute(
                    text(
                        "SELECT avg_rating, num_ratings FROM professors_merged "
                        "WHERE id = :id"
                    ),
                    {"id": professor.id},
                ).fetchone()
                if merged_row:
                    avg_rating, num_ratings = merged_row

            # Get overall summary for totalReviews
            overall_summary = None
            if professor:
                overall_summary = (
                    db.query(ProfessorSummaryNewDB)
                    .options(*summary_options)
                    .filter(
                        ProfessorSummaryNewDB.professor_id == professor.id,
                        ProfessorSummaryNewDB.course_code.is_(None),
                    )
                    .first()
                )

            prof_data: Dict[str, Any] = {
                "id": professor.id if professor else None,
                "name": instructor_name,
                "campus": instructor_campus,
                "universityId": university_id,
                "rating": avg_rating,
                "overallRating": avg_rating,
                "overallReviewCount": num_ratings,
                "rmpId": professor.legacy_id if professor else None,
                "courseRating": None,
                "courseReviewCount": 0,
                "totalReviews": overall_summary.total_reviews if overall_summary else 0,
                "courseSummary": None,
                "overallSummary": None,
                "otherCourseSummaries": [],
                "grades": None,
            }

            if professor:
                # Get ALL course summaries for this professor
                all_course_summaries = (
                    db.query(ProfessorSummaryNewDB)
                    .options(*summary_options)
                    .filter(
                        ProfessorSummaryNewDB.professor_id == professor.id,
                        ProfessorSummaryNewDB.course_code.isnot(None),
                    )
                    .all()
                )

                # Helper to format a course summary
                def format_course_summary(s: Any) -> Dict[str, Any]:
                    return {
                        "courseCode": s.course_code,
                        "rating": s.avg_rating,
                        "teaching": s.teaching,
                        "exams": s.exams,
                        "grading": s.grading,
                        "workload": s.workload,
                        "personality": s.personality,
                        "policies": s.policies,
                        "other": s.other,
                        "reviewCount": s.total_reviews,
                        "confidence": s.confidence,
                        **structured_course_fields(s, structured),
                    }

                for cs in all_course_summaries:
                    if cs.course_code == target_course_code:
                        # This is the target course
                        prof_data["courseSummary"] = format_course_summary(cs)
                        prof_data["courseRating"] = cs.avg_rating
                        prof_data["courseReviewCount"] = cs.total_reviews
                    else:
                        prof_data["otherCourseSummaries"].append(format_course_summary(cs))

                # Keep other-course list small + high-signal
                prof_data["otherCourseSummaries"] = sorted(
                    prof_data["otherCourseSummaries"],
                    key=lambda x: x.get("reviewCount", 0),
                    reverse=True,
                )[:5]

                # Overall summary (aggregated across all courses)
                if overall_summary:
                    prof_data["overallSummary"] = {
                        "sentiment": overall_summary.overall_sentiment,
                        "strengths": overall_summary.strengths or [],
                        "complaints": overall_summary.complaints or [],
                        "consistency": overall_summary.consistency,
                        "reviewCount": overall_summary.total_reviews,
                        "confidence": overall_summary.confidence,
                        **structured_overall_fields(overall_summary, structured),
                    }

            # Match individual GPA rows by identity. Last-name-only SQL matching
            # can merge two instructors who happen to share a surname. Done
            # without a profile too: an instructor with no reviews still has
            # official grades ("TAK H" is Hee Yeon Tak). Only the registrar
            # name counts: the profile's name may be a nickname or a variant.
            if university_id == TEXAS_AM_ID and course_gpa_rows is None:
                course_gpa_rows = (
                    db.query(GpaDataDB)
                    .filter(
                        GpaDataDB.dept == dept,
                        GpaDataDB.course_number == course_num,
                    )
                    .all()
                )
            matched_gpa_rows = [
                row
                for row in (course_gpa_rows if university_id == TEXAS_AM_ID else None) or []
                if grade_row_matches(row.professor, instructor_name)
                and sum(grade_row_matches(row.professor, name) for name in graded_names) == 1
            ]
            total_students = sum(row.total_students or 0 for row in matched_gpa_rows)

            if total_students > 0:
                gpa_students = sum(
                    row.total_students or 0
                    for row in matched_gpa_rows
                    if row.gpa is not None
                )
                weighted_gpa_points = sum(
                    (row.gpa or 0) * (row.total_students or 0)
                    for row in matched_gpa_rows
                    if row.gpa is not None
                )
                prof_data["grades"] = {
                    "avgGpa": round(weighted_gpa_points / gpa_students, 2)
                    if gpa_students
                    else None,
                    "totalStudents": total_students,
                    "distribution": {
                        "A": sum(row.grade_a or 0 for row in matched_gpa_rows),
                        "B": sum(row.grade_b or 0 for row in matched_gpa_rows),
                        "C": sum(row.grade_c or 0 for row in matched_gpa_rows),
                        "D": sum(row.grade_d or 0 for row in matched_gpa_rows),
                        "F": sum(row.grade_f or 0 for row in matched_gpa_rows),
                    },
                }

            result_professors.append(prof_data)

        # Sort by name
        result_professors.sort(key=lambda x: x["name"])

        return {
            "professors": result_professors,
            "totalProfessors": len(result_professors),
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_course_professors_details: {str(e)}")
        raise _db_error(e)


@app.get(
    "/departments_info",
    responses={
        200: {
            "description": "University overview statistics",
            "content": {
                "application/json": {
                    "example": {
                        "summary": {
                            "total_departments": 156,
                            "total_courses": 8742,
                            "total_professors": 2341,
                            "overall_avg_gpa": 3.12,
                            "overall_avg_rating": 3.8,
                        },
                        "top_departments_by_courses": [
                            {
                                "code": "ENGR",
                                "name": "Engineering",
                                "courses": 420,
                                "professors": 89,
                                "avgGpa": 2.95,
                                "rating": 3.6,
                            },
                        ],
                    },
                }
            },
        }
    },
    summary="/departments_info",
    description="Returns university-wide statistics including department counts, courses, professors, and GPA averages.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_departments_info(
    request: Request, db: Session = Depends(get_db_session)
) -> Dict[str, Any]:
    """
    Get aggregate statistics about all departments

    Returns comprehensive overview statistics including total counts of departments,
    courses, professors, and average ratings across the university.

    **Example Response:**
    ```json

    ```
    """
    try:
        # Single consolidated query using CTEs for both aggregate stats and top departments
        combined_query = text("""
            WITH gpa_stats AS (
                SELECT 
                    dept,
                    COUNT(DISTINCT course_number) as course_count,
                    COUNT(DISTINCT professor) as professor_count,
                    ROUND(
                        SUM(gpa::numeric * total_students) / NULLIF(SUM(total_students), 0), 
                        2
                    ) as weighted_avg_gpa
                FROM gpa_data 
                WHERE (year, semester) IN (
                    SELECT year, semester FROM gpa_data
                    WHERE gpa IS NOT NULL AND total_students > 0
                    GROUP BY year, semester
                    ORDER BY (year::int) DESC,
                             CASE semester WHEN 'FALL' THEN 1 WHEN 'SUMMER' THEN 2 WHEN 'SPRING' THEN 3 ELSE 4 END
                    LIMIT 4
                )
                  AND gpa IS NOT NULL AND total_students > 0
                GROUP BY dept
            ),
            review_ratings AS (
                SELECT 
                    SUBSTRING(course_code FROM '^[A-Z]+') as dept_code,
                    ROUND(AVG(p.avg_rating::numeric), 1) as avg_professor_rating
                FROM reviews_merged r
                JOIN professors_merged p ON r.professor_id = p.id
                WHERE p.avg_rating IS NOT NULL 
                  AND r.course_code IS NOT NULL
                  AND SUBSTRING(r.course_code FROM '^[A-Z]+') IS NOT NULL
                GROUP BY SUBSTRING(r.course_code FROM '^[A-Z]+')
            ),
            dept_data AS (
                SELECT 
                    d.id as code,
                    d.long_name as name,
                    COALESCE(gs.course_count, 0) as courses,
                    COALESCE(gs.professor_count, 0) as professors,
                    gs.weighted_avg_gpa as avg_gpa,
                    rr.avg_professor_rating as rating
                FROM departments d
                LEFT JOIN gpa_stats gs ON d.id = gs.dept
                LEFT JOIN review_ratings rr ON d.id = rr.dept_code
            ),
            aggregates AS (
                SELECT 
                    COUNT(*) as total_departments,
                    COALESCE(SUM(courses), 0) as total_courses,
                    COALESCE(SUM(professors), 0) as total_professors,
                    ROUND(AVG(avg_gpa)::numeric, 2) as overall_avg_gpa,
                    ROUND(AVG(rating)::numeric, 1) as overall_avg_rating
                FROM dept_data
            ),
            top_depts AS (
                SELECT code, name, courses, professors, avg_gpa, rating
                FROM dept_data
                WHERE courses > 0
                ORDER BY courses DESC
                LIMIT 5
            )
            SELECT 
                'aggregate' as row_type,
                NULL as code, NULL as name, 
                total_departments::text as courses, 
                total_courses::text as professors_or_total_courses,
                total_professors::text as avg_gpa_or_total_professors,
                overall_avg_gpa::text as rating_or_overall_gpa,
                overall_avg_rating::text as overall_rating
            FROM aggregates
            UNION ALL
            SELECT 
                'department' as row_type,
                code, name, 
                courses::text, 
                professors::text,
                avg_gpa::text,
                rating::text,
                NULL
            FROM top_depts
        """)

        result = db.execute(combined_query)
        rows = result.fetchall()

        if not rows:
            raise HTTPException(status_code=404, detail="No department data found")

        # Parse aggregate row
        agg_row = next((r for r in rows if r.row_type == "aggregate"), None)
        if not agg_row:
            raise HTTPException(status_code=404, detail="No department data found")

        total_departments = int(agg_row.courses) if agg_row.courses else 0
        total_courses = (
            int(agg_row.professors_or_total_courses)
            if agg_row.professors_or_total_courses
            else 0
        )
        total_professors = (
            int(agg_row.avg_gpa_or_total_professors)
            if agg_row.avg_gpa_or_total_professors
            else 0
        )
        overall_avg_gpa = (
            float(agg_row.rating_or_overall_gpa)
            if agg_row.rating_or_overall_gpa
            else None
        )
        overall_avg_rating = (
            float(agg_row.overall_rating) if agg_row.overall_rating else None
        )

        # Parse top departments
        top_departments = []
        for dept_row in rows:
            if dept_row.row_type != "department":
                continue
            top_departments.append(
                {
                    "code": dept_row.code,
                    "name": dept_row.name,
                    "courses": int(dept_row.courses) if dept_row.courses else 0,
                    "professors": int(dept_row.professors_or_total_courses)
                    if dept_row.professors_or_total_courses
                    else 0,
                    "avgGpa": float(dept_row.avg_gpa_or_total_professors)
                    if dept_row.avg_gpa_or_total_professors
                    else None,
                    "rating": float(dept_row.rating_or_overall_gpa)
                    if dept_row.rating_or_overall_gpa
                    else None,
                }
            )

        # Get semester statistics
        semester_stats_query = text("""
            SELECT 
                year,
                semester,
                COUNT(DISTINCT dept) as departments_with_data,
                COUNT(DISTINCT dept || course_number) as unique_courses,
                COUNT(DISTINCT professor) as unique_professors,
                SUM(total_students) as total_enrollment
            FROM gpa_data 
            WHERE total_students > 0
            GROUP BY year, semester
            ORDER BY year DESC, 
                     CASE semester 
                         WHEN 'FALL' THEN 1 
                         WHEN 'SUMMER' THEN 2
                         WHEN 'SPRING' THEN 3 
                     END
            LIMIT 4
        """)

        semester_stats_result = db.execute(semester_stats_query)
        semester_stats = []

        for sem_row in semester_stats_result:
            semester_stats.append(
                {
                    "year": sem_row.year,
                    "semester": sem_row.semester,
                    "departments": int(sem_row.departments_with_data),
                    "courses": int(sem_row.unique_courses),
                    "professors": int(sem_row.unique_professors),
                    "enrollment": int(sem_row.total_enrollment),
                }
            )

        return {
            "summary": {
                "total_departments": total_departments,
                "total_courses": total_courses,
                "total_professors": total_professors,
                "overall_avg_gpa": overall_avg_gpa,
                "overall_avg_rating": overall_avg_rating,
            },
            "top_departments_by_courses": top_departments,
            "recent_semesters": semester_stats,
            "data_sources": {
                "gpa_data": "anex.us",
                "reviews": "Rate My Professor",
                "course_catalog": "Texas A&M University",
                "last_updated": "Fall 2024",
            },
        }

    except Exception as e:
        logger.error(f"Error in departments_info: {str(e)}")
        raise _db_error(e)


@app.get(
    "/departments",
    responses={
        200: {
            "description": "List of academic departments",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "csce",
                            "code": "CSCE",
                            "name": "Computer Science & Engineering",
                            "courses": 89,
                            "professors": 42,
                            "avgGpa": 3.21,
                            "rating": 4.1,
                            "topCourses": ["CSCE 121", "CSCE 181", "CSCE 312"],
                            "description": "Computer Science & Engineering is a department that teaches computer science and engineering.",
                        }
                    ],
                }
            },
        }
    },
    summary="/departments",
    description="Returns list of departments with course counts, professor counts, and GPA averages. Supports search and pagination.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_departments(
    request: Request,
    search: Optional[str] = None,
    limit: int = 30,
    skip: int = 0,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Get all departments with aggregated statistics from anex data

    Returns department information with course counts, professor counts, and average GPA
    from the most recent semester. Supports search and pagination.

    **Query Parameters:**
    - `search`: Filter by department code or name (optional)
    - `limit`: Number of results to return (default: 30)
    - `skip`: Number of results to skip for pagination (default: 0)

    **Search Example:**
    `/departments?search=computer` returns departments matching "computer" in name or code.

    **Pagination Example:**
    `/departments?limit=10&skip=20` returns 10 departments starting from the 21st result.
    """
    try:
        # Build WHERE clause for search functionality
        where_clause = ""
        params: Dict[str, Any] = {"limit": limit, "skip": skip}

        if search:
            where_clause = "WHERE (d.id ILIKE :search OR d.long_name ILIKE :search)"
            params["search"] = f"%{search}%"

        # Query departments with aggregated data from last semester (Fall 2024)
        query_string = f"""
            SELECT 
                d.id,
                d.id as code,
                d.long_name as name,
                COALESCE(last_sem.course_count, 0) as courses,
                COALESCE(last_sem.professor_count, 0) as professors,
                last_sem.weighted_avg_gpa as avgGpa,
                review_ratings.avg_professor_rating as rating,
                d.title as description
            FROM departments d
            LEFT JOIN (
                SELECT 
                    dept,
                    COUNT(DISTINCT course_number) as course_count,
                    COUNT(DISTINCT professor) as professor_count,
                    ROUND(
                        SUM(gpa::numeric * total_students) / NULLIF(SUM(total_students), 0), 
                        2
                    ) as weighted_avg_gpa
                FROM gpa_data 
                WHERE (year, semester) IN (
                    SELECT year, semester FROM gpa_data
                    WHERE gpa IS NOT NULL AND total_students > 0
                    GROUP BY year, semester
                    ORDER BY (year::int) DESC,
                             CASE semester WHEN 'FALL' THEN 1 WHEN 'SUMMER' THEN 2 WHEN 'SPRING' THEN 3 ELSE 4 END
                    LIMIT 4
                )
                  AND gpa IS NOT NULL AND total_students > 0
                GROUP BY dept
            ) last_sem ON d.id = last_sem.dept
            LEFT JOIN (
                SELECT 
                    SUBSTRING(course_code FROM '^[A-Z]+') as dept_code,
                    ROUND(AVG(p.avg_rating::numeric), 1) as avg_professor_rating
                FROM reviews_merged r
                JOIN professors_merged p ON r.professor_id = p.id
                WHERE p.avg_rating IS NOT NULL 
                  AND r.course_code IS NOT NULL
                  AND SUBSTRING(r.course_code FROM '^[A-Z]+') IS NOT NULL
                GROUP BY SUBSTRING(r.course_code FROM '^[A-Z]+')
            ) review_ratings ON d.id = review_ratings.dept_code
            {where_clause}
            GROUP BY d.id, d.id, d.long_name, d.title, 
                     last_sem.course_count, last_sem.professor_count, last_sem.weighted_avg_gpa,
                     review_ratings.avg_professor_rating
            ORDER BY d.id
            LIMIT :limit OFFSET :skip
        """

        formatted_query = text(query_string)

        result = db.execute(formatted_query, params)
        dept_rows = result.fetchall()

        if not dept_rows:
            return []

        # Batch fetch top courses for ALL departments in one query
        # Uses window function to rank courses within each department
        top_courses_query = text("""
            WITH ranked_courses AS (
                SELECT 
                    dept,
                    dept || ' ' || course_number as course_code,
                    COUNT(*) as section_count,
                    ROW_NUMBER() OVER (PARTITION BY dept ORDER BY COUNT(*) DESC, course_number) as rn
                FROM sections
                WHERE term_code = (SELECT MAX(term_code) FROM sections WHERE term_code LIKE '%1')
                GROUP BY dept, course_number
            )
            SELECT dept, course_code
            FROM ranked_courses
            WHERE rn <= 3
            ORDER BY dept, rn
        """)

        top_courses_result = db.execute(top_courses_query)

        # Build lookup dict: dept -> [course_codes]
        top_courses_by_dept: Dict[str, List[str]] = {}
        for row in top_courses_result:
            if row.dept not in top_courses_by_dept:
                top_courses_by_dept[row.dept] = []
            top_courses_by_dept[row.dept].append(row.course_code)

        # Build response
        departments = []
        for row in dept_rows:
            departments.append(
                {
                    "id": row.id.lower(),
                    "code": row.code,
                    "name": row.name,
                    "courses": int(row.courses) if row.courses else 0,
                    "professors": int(row.professors) if row.professors else 0,
                    "avgGpa": float(row.avggpa) if row.avggpa else None,
                    "rating": float(row.rating) if row.rating else None,
                    "topCourses": top_courses_by_dept.get(row.code, []),
                    "description": row.description,
                }
            )

        return departments

    except Exception as e:
        raise _db_error(e)


# Subject titles for "<subject name> <number>" course searches. They change
# about once a year, so each worker keeps them for a few hours.
_SUBJECT_TITLES_TTL = 6 * 60 * 60
_subject_titles_cache: Tuple[float, Dict[str, Optional[str]]] = (0.0, {})


def _subject_titles(db: Session) -> Dict[str, Optional[str]]:
    global _subject_titles_cache
    loaded_at, titles = _subject_titles_cache
    if not titles or time.monotonic() - loaded_at > _SUBJECT_TITLES_TTL:
        titles = {
            row.id: row.title
            for row in db.execute(text("SELECT id, title FROM departments"))
        }
        _subject_titles_cache = (time.monotonic(), titles)
    return titles


@app.get(
    "/courses",
    responses={
        200: {
            "description": "List of courses",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "CSCE121",
                            "code": "CSCE 121",
                            "name": "Introduction to Program Design and Concepts",
                            "department": {
                                "id": "CSCE",
                                "name": "Computer Science & Engineering",
                            },
                            "credits": 4,
                            "avgGPA": 3.21,
                            "difficulty": "Moderate",
                            "enrollment": 890,
                            "sections": 12,
                            "rating": 4.1,
                        }
                    ],
                }
            },
        }
    },
    summary="/courses",
    description="Returns list of courses with GPA data, enrollment, and professor ratings. Supports department filtering, search, and pagination.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_courses(
    request: Request,
    department: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 30,
    skip: int = 0,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Get courses with comprehensive data from recent semesters

    Returns course information including GPA data from the last 4 semesters,
    enrollment data from the most recent semester, and professor ratings.

    **Query Parameters:**
    - `department`: Filter by department code (e.g., "CSCE", "MATH")
    - `search`: Search by course code or title
    - `limit`: Number of results to return (default: 30)
    - `skip`: Number of results to skip for pagination (default: 0)

    **Filter Examples:**
    - `/courses?department=CSCE` - All Computer Science courses
    - `/courses?search=calculus` - Courses with "calculus" in title
    - `/courses?department=MATH&limit=10` - First 10 Math courses
    """
    try:
        # Base query with aggregated data from last 4 semesters and last semester
        query_base = """
            WITH recent_semesters AS (
                -- Determine the most recent N (4) semester-year combinations available in gpa_data
                SELECT year, semester
                FROM gpa_data
                WHERE gpa IS NOT NULL AND total_students > 0
                GROUP BY year, semester
                ORDER BY (year::int) DESC,
                         CASE semester WHEN 'FALL' THEN 1 WHEN 'SUMMER' THEN 2 WHEN 'SPRING' THEN 3 ELSE 4 END
                LIMIT 4
            ),
            last_4_semesters_gpa AS (
                SELECT 
                    gd.dept, 
                    gd.course_number,
                    ROUND(
                        SUM(gd.gpa::numeric * gd.total_students) / NULLIF(SUM(gd.total_students), 0), 
                        2
                    ) as weighted_avg_gpa
                FROM gpa_data gd
                JOIN recent_semesters rs ON gd.year = rs.year AND gd.semester = rs.semester
                WHERE gd.gpa IS NOT NULL AND gd.total_students > 0
                GROUP BY gd.dept, gd.course_number
            ),
            current_term AS (
                -- Get most recent College Station term (term_code ending in 1)
                SELECT MAX(term_code) as term_code 
                FROM sections 
                WHERE term_code LIKE '%1'
            ),
            section_data AS (
                -- Get section counts from sections table (real-time data)
                SELECT 
                    s.dept,
                    s.course_number,
                    COUNT(*) as section_count
                FROM sections s
                JOIN current_term ct ON s.term_code = ct.term_code
                GROUP BY s.dept, s.course_number
            ),
            enrollment_data AS (
                -- Get enrollment from gpa_data (historical data)
                SELECT 
                    dept,
                    course_number,
                    SUM(total_students) as total_enrollment
                FROM gpa_data
                WHERE year = (SELECT MAX(year) FROM gpa_data WHERE total_students > 0)
                  AND total_students > 0
                GROUP BY dept, course_number
            ),
            course_reviews AS (
                SELECT 
                    SUBSTRING(course_code FROM '^[A-Z]+') as dept_code,
                    SUBSTRING(course_code FROM '[0-9]+') as course_num,
                    ROUND(AVG(p.avg_rating::numeric), 1) as avg_professor_rating
                FROM reviews_merged r
                JOIN professors_merged p ON r.professor_id = p.id
                WHERE p.avg_rating IS NOT NULL 
                  AND r.course_code IS NOT NULL
                  AND SUBSTRING(r.course_code FROM '^[A-Z]+') IS NOT NULL
                  AND SUBSTRING(r.course_code FROM '[0-9]+') IS NOT NULL
                GROUP BY SUBSTRING(r.course_code FROM '^[A-Z]+'), SUBSTRING(r.course_code FROM '[0-9]+')
            )
            SELECT DISTINCT
                c.subject_id || c.course_number as id,
                c.code as code,
                c.name as name,
                c.subject_id as department_id,
                c.subject_long_name as department_name,
                c.subject_id as sort_dept,
                CASE 
                    WHEN c.course_number ~ '^[0-9]+$' THEN c.course_number::int
                    ELSE COALESCE(SUBSTRING(c.course_number FROM '^[0-9]+')::int, 9999)
                END as sort_course_num,
                COALESCE(c.credits, 4) as credits,
                CASE 
                    WHEN l4s.weighted_avg_gpa IS NOT NULL THEN l4s.weighted_avg_gpa
                    ELSE -1
                END as avgGPA,
                CASE 
                    WHEN l4s.weighted_avg_gpa IS NULL THEN 'Unknown'
                    WHEN l4s.weighted_avg_gpa >= 3.7 THEN 'Light'
                    WHEN l4s.weighted_avg_gpa >= 3.3 THEN 'Moderate'
                    WHEN l4s.weighted_avg_gpa >= 2.7 THEN 'Challenging'
                    WHEN l4s.weighted_avg_gpa >= 2.0 THEN 'Intensive'
                    ELSE 'Rigorous'
                END as difficulty,
                COALESCE(ed.total_enrollment, 0) as enrollment,
                COALESCE(sd.section_count, 0) as sections,
                cr.avg_professor_rating as rating,
                c.description,
                CASE 
                    WHEN c.course_number ~ '^[0-9]+$' AND c.course_number::int < 300 THEN ARRAY['Undergraduate']
                    WHEN c.course_number ~ '^[0-9]+$' AND c.course_number::int < 500 THEN ARRAY['Advanced']
                    WHEN c.course_number ~ '^[0-9]+$' AND c.course_number::int >= 500 THEN ARRAY['Graduate']
                    WHEN SUBSTRING(c.course_number FROM '^[0-9]+') IS NOT NULL THEN 
                        CASE 
                            WHEN SUBSTRING(c.course_number FROM '^[0-9]+')::int < 300 THEN ARRAY['Undergraduate']
                            WHEN SUBSTRING(c.course_number FROM '^[0-9]+')::int < 500 THEN ARRAY['Advanced']
                            ELSE ARRAY['Graduate']
                        END
                    ELSE ARRAY['Other']
                END as tags
            FROM courses c
            LEFT JOIN last_4_semesters_gpa l4s ON c.subject_id = l4s.dept AND c.course_number = l4s.course_number
            LEFT JOIN section_data sd ON c.subject_id = sd.dept AND c.course_number = sd.course_number
            LEFT JOIN enrollment_data ed ON c.subject_id = ed.dept AND c.course_number = ed.course_number
            LEFT JOIN course_reviews cr ON c.subject_id = cr.dept_code AND c.course_number = cr.course_num
        """

        where_conditions = []
        params = {}

        if department:
            where_conditions.append("c.subject_id = :department")
            params["department"] = department.upper()

        if search:
            # Codes are stored as "ACCT 327"; also match "ACCT327", "327 acct".
            search_conditions = ["c.code ILIKE :search", "c.name ILIKE :search"]
            params["search"] = f"%{search.strip()}%"
            code_key = course_search_key(search)
            code_keys = [code_key] if code_key else []
            # "nutrition 300" -> NUTR300, "aerospace 201" -> AERO201 and
            # AERS201 (core/subject_names.py). Titles are only needed when the
            # search looks like "<words> <number>".
            if parse_subject_name_query(search):
                code_keys = (
                    subject_name_search_keys(search, _subject_titles(db)) or code_keys
                )
            for i, key in enumerate(code_keys):
                param = "code_key" if i == 0 else f"code_key_{i}"
                search_conditions.append(f"REPLACE(c.code, ' ', '') ILIKE :{param}")
                params[param] = f"%{key}%"
            # A pasted CRN finds its course. CRNs are reused across years,
            # so only look in recent terms (a few semesters, every campus).
            if re.fullmatch(r"\d{5}", search.strip()):
                search_conditions.append(
                    """EXISTS (
                        SELECT 1 FROM sections crn_s
                        WHERE crn_s.crn = :crn
                          AND crn_s.dept = c.subject_id
                          AND crn_s.course_number = c.course_number
                          AND crn_s.term_code IN (
                              SELECT DISTINCT term_code FROM sections
                              ORDER BY term_code DESC LIMIT 12
                          )
                    )"""
                )
                params["crn"] = search.strip()
            where_conditions.append("(" + " OR ".join(search_conditions) + ")")

        where_clause = ""
        if where_conditions:
            where_clause = " WHERE " + " AND ".join(where_conditions)

        order_clause = """
            ORDER BY sort_dept, sort_course_num
        """

        limit_clause = f" LIMIT {limit} OFFSET {skip}"

        full_query = query_base + where_clause + order_clause + limit_clause

        result = db.execute(text(full_query), params)
        rows = result.fetchall()

        # Batch fetch all section attributes in a single query
        attrs_by_course: Dict[Tuple[str, str], List[str]] = {}
        if rows:
            section_attrs_query = text("""
                SELECT DISTINCT 
                    sa.dept,
                    sa.course_number,
                    sa.attribute_id,
                    sa.attribute_title
                FROM section_attributes sa
                WHERE (sa.year, sa.semester) = (
                    SELECT year, semester FROM section_attributes
                    GROUP BY year, semester
                    ORDER BY year DESC, CASE semester WHEN 'Fall' THEN 1 WHEN 'Summer' THEN 2 WHEN 'Spring' THEN 3 ELSE 4 END
                    LIMIT 1
                )
                ORDER BY sa.dept, sa.course_number, sa.attribute_id
            """)

            section_attrs_result = db.execute(section_attrs_query)

            # Build a lookup dict: (dept, course_number) -> [attributes]
            for attr in section_attrs_result:
                key = (attr.dept, attr.course_number)
                if key not in attrs_by_course:
                    attrs_by_course[key] = []
                if attr.attribute_title and attr.attribute_title.strip():
                    attrs_by_course[key].append(attr.attribute_title)
                else:
                    attrs_by_course[key].append(attr.attribute_id)

        courses = []
        for row in rows:
            course_key = (row.department_id, row.code.split()[1])
            section_attributes = attrs_by_course.get(course_key, [])

            courses.append(
                {
                    "id": row.id,
                    "code": row.code,
                    "name": row.name,
                    "department": {
                        "id": row.department_id,
                        "name": row.department_name,
                    },
                    "credits": row.credits,
                    "avgGPA": float(row.avggpa) if row.avggpa != -1 else -1,
                    "difficulty": row.difficulty,
                    "enrollment": int(row.enrollment),
                    "sections": int(row.sections),
                    "rating": float(row.rating) if row.rating is not None else None,
                    "description": row.description
                    or f"Course in {row.department_name}",
                    "tags": row.tags,
                    "sectionAttributes": section_attributes,
                }
            )

        return courses

    except Exception as e:
        raise _db_error(e)


@app.get(
    "/course/{course_id}",
    responses={
        200: {
            "description": "Detailed course information",
            "content": {
                "application/json": {
                    "example": {
                        "code": "CSCE 121",
                        "name": "Introduction to Program Design and Concepts",
                        "credits": 4,
                        "avgGPA": 3.21,
                        "difficulty": "Moderate",
                        "enrollment": 890,
                        "sections": 12,
                        "professors": [
                            {
                                "id": "prof123",
                                "name": "Dr. Sarah Johnson",
                                "rating": 4.2,
                                "reviews": 45,
                            }
                        ],
                    },
                }
            },
        },
        404: {
            "description": "Course not found",
            "content": {
                "application/json": {
                    "example": {"detail": "Course not found"},
                }
            },
        },
    },
    summary="/course/{course_id}",
    description="Returns detailed information for a specific course including professors, grade distributions, prerequisites, and related courses.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_course_details(
    request: Request, course_id: str, db: Session = Depends(get_db_session)
) -> Dict[str, Any]:
    """
    Get detailed course information with comprehensive data

    Returns complete course details including professors, grade distributions,
    prerequisites, related courses, and section attributes.

    **Path Parameters:**
    - `course_id`: Course identifier (format: CSCE121, MATH151, etc.)
    """
    try:
        # Parse course_id (e.g., "CSCE120" -> dept="CSCE", course_num="120").
        # Law has suffixed numbers ("LAW 7383S").
        import re

        match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_id).upper())
        if not match:
            raise HTTPException(
                status_code=400,
                detail="Invalid course ID format. Use format like CSCE120",
            )

        dept, course_num = match.groups()
        dept = current_subject(dept)
        course_num_int = int(re.match(r"\d+", course_num).group())

        # Get course basic info with anex data
        course_query = text("""
            WITH recent_semesters AS (
                SELECT year, semester
                FROM gpa_data
                WHERE gpa IS NOT NULL AND total_students > 0
                GROUP BY year, semester
                ORDER BY (year::int) DESC,
                         CASE semester WHEN 'FALL' THEN 1 WHEN 'SUMMER' THEN 2 WHEN 'SPRING' THEN 3 ELSE 4 END
                LIMIT 4
            ),
            last_4_semesters_gpa AS (
                SELECT 
                    gd.dept, 
                    gd.course_number,
                    ROUND(
                        SUM(gd.gpa::numeric * gd.total_students) / NULLIF(SUM(gd.total_students), 0), 
                        2
                    ) as weighted_avg_gpa
                FROM gpa_data gd
                JOIN recent_semesters rs ON gd.year = rs.year AND gd.semester = rs.semester
                WHERE gd.gpa IS NOT NULL AND gd.total_students > 0
                GROUP BY gd.dept, gd.course_number
            ),
            current_term AS (
                -- Get most recent College Station term (term_code ending in 1)
                SELECT MAX(term_code) as term_code 
                FROM sections 
                WHERE term_code LIKE '%1'
            ),
            section_data AS (
                -- Get section counts from sections table (real-time data)
                SELECT 
                    s.dept,
                    s.course_number,
                    COUNT(*) as section_count
                FROM sections s
                JOIN current_term ct ON s.term_code = ct.term_code
                GROUP BY s.dept, s.course_number
            ),
            enrollment_data AS (
                -- Get enrollment from gpa_data (historical data)
                SELECT 
                    dept,
                    course_number,
                    SUM(total_students) as total_enrollment
                FROM gpa_data
                WHERE year = (SELECT MAX(year) FROM gpa_data WHERE total_students > 0)
                  AND total_students > 0
                GROUP BY dept, course_number
            ),
            all_time_gpa AS (
                -- Fallback for courses not taught in the recent window
                -- (e.g. renumbered courses): every semester on record.
                SELECT
                    ROUND(
                        SUM(gd.gpa::numeric * gd.total_students) / NULLIF(SUM(gd.total_students), 0),
                        2
                    ) as weighted_avg_gpa,
                    MAX(gd.year) as last_year
                FROM gpa_data gd
                WHERE gd.dept = :dept AND gd.course_number = :course_num
                  AND gd.gpa IS NOT NULL AND gd.total_students > 0
            )
            SELECT
                c.code as code,
                c.name as name,
                c.description,
                COALESCE(c.credits, 4) as credits,
                c.lecture_hours,
                c.lab_hours,
                c.other_hours,
                c.prerequisites as prerequisites_text,
                c.prerequisite_courses,
                c.prerequisite_groups,
                c.corequisites as corequisites_text,
                c.corequisite_courses,
                c.corequisite_groups,
                c.prereq_tree,
                c.coreq_tree,
                c.prereq_parse,
                c.cross_listings,
                COALESCE(l4s.weighted_avg_gpa, atg.weighted_avg_gpa, -1) as avgGPA,
                CASE
                    WHEN l4s.weighted_avg_gpa IS NOT NULL THEN 'recent'
                    WHEN atg.weighted_avg_gpa IS NOT NULL THEN 'all'
                    ELSE NULL
                END as gpa_scope,
                atg.last_year as gpa_last_year,
                CASE
                    WHEN COALESCE(l4s.weighted_avg_gpa, atg.weighted_avg_gpa) IS NULL THEN 'Unknown'
                    WHEN COALESCE(l4s.weighted_avg_gpa, atg.weighted_avg_gpa) >= 3.7 THEN 'Light'
                    WHEN COALESCE(l4s.weighted_avg_gpa, atg.weighted_avg_gpa) >= 3.3 THEN 'Moderate'
                    WHEN COALESCE(l4s.weighted_avg_gpa, atg.weighted_avg_gpa) >= 2.7 THEN 'Challenging'
                    WHEN COALESCE(l4s.weighted_avg_gpa, atg.weighted_avg_gpa) >= 2.0 THEN 'Intensive'
                    ELSE 'Rigorous'
                END as difficulty,
                COALESCE(ed.total_enrollment, 0) as enrollment,
                (SELECT MAX(year) FROM gpa_data WHERE total_students > 0) as enrollment_year,
                COALESCE(sd.section_count, 0) as sections,
                (SELECT term_code FROM current_term) as sections_term_code
            FROM courses c
            CROSS JOIN all_time_gpa atg
            LEFT JOIN last_4_semesters_gpa l4s ON c.subject_id = l4s.dept AND c.course_number = l4s.course_number
            LEFT JOIN section_data sd ON c.subject_id = sd.dept AND c.course_number = sd.course_number
            LEFT JOIN enrollment_data ed ON c.subject_id = ed.dept AND c.course_number = ed.course_number
            WHERE c.subject_id = :dept AND c.course_number = :course_num
            LIMIT 1
        """)

        course_result = db.execute(
            course_query, {"dept": dept, "course_num": course_num}
        ).fetchone()

        if not course_result:
            raise HTTPException(status_code=404, detail="Course not found")

        # First, check if any professors exist in professor_summaries_new for this course
        check_query = text(
            "SELECT COUNT(*) FROM professor_summaries_merged WHERE course_code = :course_code"
        )
        professors_count = (
            db.execute(check_query, {"course_code": course_id.upper()}).scalar() or 0
        )

        structured = professors_count > 0 and structured_summary_columns_present(db)
        structured_select = (
            "ps.tips, ps.review_stats, ps.citations," if structured else ""
        )

        if professors_count > 0:
            # Use full RMP + grade distribution query
            professors_query = text(f"""
                WITH latest_semester_per_prof AS (
                    SELECT 
                        gd.professor,
                        gd.dept,
                        gd.course_number,
                        gd.year,
                        gd.semester,
                        ROW_NUMBER() OVER (
                            PARTITION BY gd.professor, gd.dept, gd.course_number 
                            ORDER BY gd.year DESC, 
                                     CASE gd.semester 
                                         WHEN 'FALL' THEN 1 
                                         WHEN 'SPRING' THEN 2 
                                         WHEN 'SUMMER' THEN 3 
                                     END
                        ) as rn
                    FROM gpa_data gd
                    WHERE gd.dept = :dept 
                      AND gd.course_number = :course_num
                      AND gd.total_students > 0
                ),
                professor_grades AS (
                    SELECT 
                        UPPER(p.last_name) || ' ' || UPPER(LEFT(p.first_name, 1)) as anex_name,
                        SUM(gd.grade_a) as total_a,
                        SUM(gd.grade_b) as total_b,
                        SUM(gd.grade_c) as total_c,
                        SUM(gd.grade_d) as total_d,
                        SUM(gd.grade_f) as total_f,
                        SUM(gd.grade_a + gd.grade_b + gd.grade_c + gd.grade_d + gd.grade_f) as total_grades,
                        p.id as professor_id
                    FROM professors_merged p
                    LEFT JOIN latest_semester_per_prof lsp ON p.university_id = 'U2Nob29sLTEwMDM='
                        AND lsp.professor = UPPER(p.last_name) || ' ' || UPPER(LEFT(p.first_name, 1))
                        AND lsp.rn = 1
                    LEFT JOIN gpa_data gd ON gd.professor = lsp.professor
                        AND gd.dept = lsp.dept
                        AND gd.course_number = lsp.course_number
                        AND gd.year = lsp.year
                        AND gd.semester = lsp.semester
                    WHERE p.id IN (
                        SELECT ps.professor_id 
                        FROM professor_summaries_merged ps 
                        WHERE ps.course_code = :course_code
                    )
                    GROUP BY p.id, p.first_name, p.last_name
                )
                SELECT 
                    ps.professor_id,
                    p.first_name || ' ' || p.last_name as name,
                    COALESCE(p.avg_rating, NULL) as rating,
                    p.legacy_id as rmp_id,
                    p.num_ratings as overall_review_count,
                    ps.avg_rating as course_rating,
                    ps.total_reviews,
                    ps.confidence,
                    ps.teaching,
                    ps.exams,
                    ps.grading,
                    ps.workload,
                    ps.personality,
                    ps.policies,
                    {structured_select}
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_a::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_a_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_b::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_b_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_c::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_c_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_d::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_d_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_f::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_f_percent
                FROM professor_summaries_merged ps
                JOIN professors_merged p ON ps.professor_id = p.id
                LEFT JOIN professor_grades pg ON ps.professor_id = pg.professor_id
                WHERE ps.course_code = :course_code
                ORDER BY ps.total_reviews DESC
                LIMIT 10
            """)
            professors_result = db.execute(
                professors_query,
                {
                    "course_code": course_id.upper(),
                    "dept": dept,
                    "course_num": course_num,
                },
            )
        else:
            # Fall back to anex-only grade distribution data
            professors_query = text("""
                WITH latest_semester_per_prof AS (
                    SELECT 
                        gd.professor,
                        gd.dept,
                        gd.course_number,
                        gd.year,
                        gd.semester,
                        ROW_NUMBER() OVER (
                            PARTITION BY gd.professor, gd.dept, gd.course_number 
                            ORDER BY gd.year DESC, 
                                     CASE gd.semester 
                                         WHEN 'FALL' THEN 1 
                                         WHEN 'SPRING' THEN 2 
                                         WHEN 'SUMMER' THEN 3 
                                     END
                        ) as rn
                    FROM gpa_data gd
                    WHERE gd.dept = :dept 
                      AND gd.course_number = :course_num
                      AND gd.total_students > 0
                ),
                professor_grades AS (
                    SELECT 
                        lsp.professor as anex_name,
                        SUM(gd.grade_a) as total_a,
                        SUM(gd.grade_b) as total_b,
                        SUM(gd.grade_c) as total_c,
                        SUM(gd.grade_d) as total_d,
                        SUM(gd.grade_f) as total_f,
                        SUM(gd.grade_a + gd.grade_b + gd.grade_c + gd.grade_d + gd.grade_f) as total_grades
                    FROM latest_semester_per_prof lsp
                    LEFT JOIN gpa_data gd ON gd.professor = lsp.professor
                        AND gd.dept = lsp.dept
                        AND gd.course_number = lsp.course_number
                        AND gd.year = lsp.year
                        AND gd.semester = lsp.semester
                    WHERE lsp.rn = 1
                    GROUP BY lsp.professor
                )
                SELECT 
                    NULL as professor_id,
                    pg.anex_name as name,
                    NULL as rating,
                    NULL as reviews,
                    NULL as tag_frequencies,
                    NULL as description,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_a::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_a_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_b::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_b_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_c::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_c_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_d::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_d_percent,
                    CASE 
                        WHEN pg.total_grades > 0 THEN ROUND((pg.total_f::numeric / pg.total_grades) * 100)
                        ELSE NULL
                    END as grade_f_percent
                FROM professor_grades pg
                WHERE pg.total_grades > 0
                ORDER BY pg.total_grades DESC
                LIMIT 20
            """)
            professors_result = db.execute(
                professors_query,
                {"dept": dept, "course_num": course_num},
            )

        professors = []
        for prof in professors_result:
            professor_data = {
                "name": prof.name,
            }

            # If we have RMP data (professor_id is not None), include full details
            if prof.professor_id:
                professor_data["id"] = prof.professor_id
                professor_data["rating"] = float(prof.rating) if prof.rating else None
                professor_data["overallRating"] = professor_data["rating"]
                professor_data["overallReviewCount"] = int(prof.overall_review_count or 0)
                professor_data["rmpId"] = prof.rmp_id
                professor_data["courseRating"] = (
                    float(prof.course_rating) if prof.course_rating is not None else None
                )
                professor_data["courseReviewCount"] = int(prof.total_reviews or 0)
                professor_data["totalReviews"] = (
                    int(prof.total_reviews) if prof.total_reviews else 0
                )
                professor_data["confidence"] = (
                    float(prof.confidence) if prof.confidence else None
                )

                # Include detailed course summary fields
                professor_data["courseSummary"] = {
                    "courseCode": course_id.upper(),
                    "rating": professor_data["courseRating"],
                    "reviewCount": professor_data["courseReviewCount"],
                    "teaching": prof.teaching if hasattr(prof, "teaching") else None,
                    "exams": prof.exams if hasattr(prof, "exams") else None,
                    "grading": prof.grading if hasattr(prof, "grading") else None,
                    "workload": prof.workload if hasattr(prof, "workload") else None,
                    "personality": prof.personality
                    if hasattr(prof, "personality")
                    else None,
                    "policies": prof.policies if hasattr(prof, "policies") else None,
                    **structured_course_fields(prof, structured),
                }

            # Only include gradeDistribution if we have actual data
            if prof.grade_a_percent is not None:
                professor_data["gradeDistribution"] = {
                    "A": int(prof.grade_a_percent),
                    "B": int(prof.grade_b_percent),
                    "C": int(prof.grade_c_percent),
                    "D": int(prof.grade_d_percent),
                    "F": int(prof.grade_f_percent),
                }

            professors.append(professor_data)

        # Section attributes from the latest semester this course has data for
        section_attrs_query = text("""
            SELECT DISTINCT 
                sa.attribute_id,
                sa.attribute_title
            FROM section_attributes sa
            WHERE sa.dept = :dept 
              AND sa.course_number = :course_num
              AND (sa.year, sa.semester) = (
                  SELECT year, semester FROM section_attributes
                  WHERE dept = :dept AND course_number = :course_num
                  ORDER BY year DESC, CASE semester WHEN 'Fall' THEN 1 WHEN 'Summer' THEN 2 WHEN 'Spring' THEN 3 ELSE 4 END
                  LIMIT 1
              )
            ORDER BY sa.attribute_id
        """)

        section_attrs_result = db.execute(
            section_attrs_query, {"dept": dept, "course_num": course_num}
        )

        # Use attribute_title when available (already formatted as "name - code"), otherwise use attribute_id
        section_attributes = []
        for attr in section_attrs_result:
            if attr.attribute_title and attr.attribute_title.strip():
                # Use the formatted title (already contains "name - code" format)
                section_attributes.append(attr.attribute_title)
            else:
                # No title available, just use the code
                section_attributes.append(attr.attribute_id)

        # Get related courses (courses in same department with similar numbers).
        # Compare leading digits: a plain ::int cast fails on "7383S" and took
        # every LAW page down with a 500 (G-043).
        related_query = text("""
            WITH numbered AS (
                SELECT
                    c.code,
                    c.name,
                    substring(c.course_number from '^[0-9]+')::int AS num
                FROM courses c
                WHERE c.subject_id = :dept
                  AND c.course_number != :course_num
            )
            SELECT
                code,
                name,
                CASE
                    WHEN ABS(num - :course_num_int) <= 10 THEN 95
                    WHEN ABS(num - :course_num_int) <= 50 THEN 78
                    ELSE 72
                END as similarity
            FROM numbered
            WHERE num IS NOT NULL
              AND ABS(num - :course_num_int) <= 100
            ORDER BY similarity DESC, num, code
            LIMIT 3
        """)

        related_result = db.execute(
            related_query,
            {"dept": dept, "course_num": course_num, "course_num_int": course_num_int},
        )
        related_courses = []
        for rel in related_result:
            related_courses.append(
                {"code": rel.code, "name": rel.name, "similarity": int(rel.similarity)}
            )

        course_details = {
            "code": course_result.code,
            "name": course_result.name,
            "description": course_result.description
            or f"Course covering {course_result.name.lower()} concepts and applications.",
            "credits": course_result.credits,
            "lectureHours": course_result.lecture_hours,
            "labHours": course_result.lab_hours,
            "otherHours": course_result.other_hours,
            "avgGPA": float(course_result.avggpa) if course_result.avggpa != -1 else -1,
            # "recent" = last 4 semesters; "all" = every semester on record,
            # used when the course wasn't taught recently.
            "gpaScope": course_result.gpa_scope,
            "gpaLastYear": str(course_result.gpa_last_year)
            if course_result.gpa_last_year
            else None,
            "difficulty": course_result.difficulty,
            "enrollment": int(course_result.enrollment),
            "enrollmentYear": str(course_result.enrollment_year)
            if course_result.enrollment_year
            else None,
            "sections": int(course_result.sections),
            "sectionsTermCode": course_result.sections_term_code,
            "professors": professors,
            "prerequisites": {
                "text": course_result.prerequisites_text,
                "courses": list(course_result.prerequisite_courses)
                if course_result.prerequisite_courses
                else [],
                "groups": json.loads(course_result.prerequisite_groups)
                if course_result.prerequisite_groups
                else [],
                # AND/OR tree (pipelines/courses/prereq_parser.py); prefer it
                # over `groups`, which mis-parses "A and B".
                "tree": course_result.prereq_tree,
                "confidence": (course_result.prereq_parse or {}).get("confidence"),
            },
            "corequisites": {
                "text": course_result.corequisites_text,
                "courses": list(course_result.corequisite_courses)
                if course_result.corequisite_courses
                else [],
                "groups": json.loads(course_result.corequisite_groups)
                if course_result.corequisite_groups
                else [],
                "tree": course_result.coreq_tree,
            },
            "crossListings": list(course_result.cross_listings)
            if course_result.cross_listings
            else [],
            "relatedCourses": related_courses,
            "sectionAttributes": section_attributes,
        }

        return course_details

    except HTTPException:
        raise
    except Exception as e:
        raise _db_error(e)


@app.get(
    "/course/{course_id}/professors",
    responses={
        200: {
            "description": "👥 Course Faculty Roster - All Professors Teaching This Course",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "prof123",
                            "name": "Dr. Sarah Johnson",
                            "overall_rating": 4.2,
                            "total_reviews": 45,
                            "would_take_again_percent": 78.5,
                            "courses": [
                                {
                                    "course_id": "CSCE121",
                                    "course_name": "Introduction to Programming",
                                    "reviews_count": 15,
                                    "avg_rating": 4.1,
                                }
                            ],
                            "departments": ["CSCE"],
                            "recent_reviews": [
                                {
                                    "id": "review456",
                                    "course_code": "CSCE121",
                                    "course_name": "Introduction to Programming",
                                    "review_text": "Great professor! Explains concepts clearly and is very helpful during office hours.",
                                    "overall_rating": 4.5,
                                    "would_take_again": True,
                                    "grade": "A",
                                    "review_date": "2024-05-15T00:00:00",
                                    "tags": ["Helpful", "Clear", "Fair Grader"],
                                }
                            ],
                            "tag_frequencies": {"Clear": 15, "Helpful": 12, "Fair": 8},
                        }
                    ],
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {
                                    "type": "string",
                                    "description": "Professor identifier",
                                },
                                "name": {
                                    "type": "string",
                                    "description": "Professor name",
                                },
                                "overall_rating": {
                                    "type": "number",
                                    "description": "Average rating across all courses",
                                },
                                "total_reviews": {
                                    "type": "integer",
                                    "description": "Total reviews received",
                                },
                                "would_take_again_percent": {
                                    "type": "number",
                                    "description": "Student recommendation rate",
                                },
                                "courses": {
                                    "type": "array",
                                    "description": "All courses taught by professor",
                                },
                                "departments": {
                                    "type": "array",
                                    "description": "Department affiliations",
                                },
                                "recent_reviews": {
                                    "type": "array",
                                    "description": "Latest student reviews",
                                },
                                "tag_frequencies": {
                                    "type": "object",
                                    "description": "Common student feedback tags",
                                },
                            },
                        },
                    },
                }
            },
        },
        404: {
            "description": "❌ Course Not Found - Invalid Course ID",
            "content": {
                "application/json": {
                    "example": {"detail": "Course not found"},
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {"type": "string", "description": "Error message"}
                        },
                    },
                }
            },
        },
    },
    summary="/course/{course_id}/professors",
    description="Returns all professors teaching a specific course with ratings, reviews, and student feedback.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_course_professors(
    request: Request, course_id: str, db: Session = Depends(get_db_session)
) -> List[Dict[str, Any]]:
    """
    Get all professors who teach a specific course

    Returns detailed professor information for all instructors who teach
    the specified course, including their ratings, reviews, and tag frequencies.

    **Path Parameters:**
    - `course_id`: Course identifier (format: CSCE121, MATH151, etc.)
    """
    try:
        # Parse course_id (e.g., "CSCE120" -> dept="CSCE", course_num="120")
        import re

        match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_id).upper())
        if not match:
            raise HTTPException(
                status_code=400,
                detail="Invalid course ID format. Use format like CSCE120",
            )

        dept, course_num = match.groups()
        dept = current_subject(dept)
        course_code = course_id.upper()

        # Get professors who teach this course
        professors_query = text("""
            SELECT DISTINCT
                ps.professor_id,
                p.first_name || ' ' || p.last_name as name,
                ps.total_reviews,
                p.avg_difficulty,
                p.avg_rating,
                ps.teaching,
                ps.exams,
                ps.grading,
                ps.workload,
                ps.confidence
            FROM professor_summaries_merged ps
            JOIN professors_merged p ON ps.professor_id = p.id
            WHERE ps.course_code = :course_code
            ORDER BY ps.total_reviews DESC
        """)

        professors_result = db.execute(professors_query, {"course_code": course_code})
        prof_rows = professors_result.fetchall()

        if not prof_rows:
            raise HTTPException(
                status_code=404, detail="No professors found for this course"
            )

        # Collect all professor IDs for batch queries
        professor_ids = [row.professor_id for row in prof_rows]

        # BATCH 1: Get would_take_again for all professors
        would_take_again_query = text("""
            SELECT 
                professor_id,
                ROUND(
                    AVG(CASE WHEN would_take_again = 1 THEN 100.0 ELSE 0.0 END)::numeric, 
                    1
                ) as would_take_again_percent
            FROM reviews_merged 
            WHERE professor_id = ANY(:professor_ids)
              AND would_take_again IS NOT NULL
            GROUP BY professor_id
        """)
        wta_result = db.execute(
            would_take_again_query, {"professor_ids": professor_ids}
        )
        wta_by_prof = {
            row.professor_id: float(row.would_take_again_percent)
            if row.would_take_again_percent
            else 0.0
            for row in wta_result
        }

        # BATCH 2: Get all courses for all professors
        all_courses_query = text("""
            SELECT 
                ps.professor_id,
                ps.course_code as course_id,
                COALESCE(c.name, 'Course Title') as course_name,
                ps.total_reviews as reviews_count,
                COALESCE(p.avg_rating, NULL) as avg_rating
            FROM professor_summaries_merged ps
            LEFT JOIN courses c ON c.subject_id || c.course_number = ps.course_code
            LEFT JOIN professors_merged p ON ps.professor_id = p.id
            WHERE ps.professor_id = ANY(:professor_ids)
            ORDER BY ps.professor_id, ps.total_reviews DESC
        """)
        courses_result = db.execute(all_courses_query, {"professor_ids": professor_ids})

        courses_by_prof: Dict[str, List[Dict[str, Any]]] = {}
        depts_by_prof: Dict[str, set[str]] = {}
        for row in courses_result:
            if row.professor_id not in courses_by_prof:
                courses_by_prof[row.professor_id] = []
                depts_by_prof[row.professor_id] = set()
            courses_by_prof[row.professor_id].append(
                {
                    "course_id": row.course_id,
                    "course_name": row.course_name,
                    "reviews_count": int(row.reviews_count) if row.reviews_count else 0,
                    "avg_rating": float(row.avg_rating) if row.avg_rating else None,
                }
            )
            # Extract department from course_id
            dept_match = re.match(r"^([A-Z]+)", row.course_id or "")
            if dept_match:
                depts_by_prof[row.professor_id].add(dept_match.group(1))

        # BATCH 3: Get recent reviews for all professors (for this specific course)
        # Use window function to get top 3 per professor
        recent_reviews_query = text("""
            WITH ranked_reviews AS (
                SELECT 
                    r.professor_id,
                    r.id,
                    r.review_text,
                    r.clarity_rating,
                    r.difficulty_rating,
                    r.helpful_rating,
                    r.would_take_again,
                    r.grade,
                    r.review_date,
                    r.course_code,
                    r.rating_tags,
                    COALESCE(c.name, 'Course') as course_name,
                    ROW_NUMBER() OVER (PARTITION BY r.professor_id ORDER BY r.review_date DESC) as rn
                FROM reviews_merged r
                LEFT JOIN courses c ON c.subject_id || c.course_number = r.course_code
                WHERE r.professor_id = ANY(:professor_ids)
                  AND r.course_code = :course_code
                  AND r.review_text IS NOT NULL
                  AND r.review_text != ''
            )
            SELECT * FROM ranked_reviews WHERE rn <= 3
            ORDER BY professor_id, rn
        """)
        reviews_result = db.execute(
            recent_reviews_query,
            {"professor_ids": professor_ids, "course_code": course_code},
        )

        reviews_by_prof: Dict[str, List[Dict[str, Any]]] = {}
        for review in reviews_result:
            if review.professor_id not in reviews_by_prof:
                reviews_by_prof[review.professor_id] = []

            overall_rating = _review_quality(review)

            tags = []
            if review.rating_tags:
                try:
                    tags = (
                        json.loads(review.rating_tags)
                        if isinstance(review.rating_tags, str)
                        else review.rating_tags
                    )
                except Exception:
                    tags = []

            reviews_by_prof[review.professor_id].append(
                {
                    "id": review.id,
                    "course_code": review.course_code,
                    "course_name": review.course_name,
                    "review_text": review.review_text,
                    "overall_rating": overall_rating,
                    "would_take_again": review.would_take_again == 1
                    if review.would_take_again is not None
                    else None,
                    "grade": review.grade,
                    "review_date": review.review_date.isoformat()
                    if review.review_date
                    else None,
                    "tags": tags,
                }
            )

        # Build response from pre-fetched data
        professor_profiles = []
        for prof_row in prof_rows:
            professor_id = prof_row.professor_id

            course_summary = {
                "teaching": prof_row.teaching
                if hasattr(prof_row, "teaching")
                else None,
                "exams": prof_row.exams if hasattr(prof_row, "exams") else None,
                "grading": prof_row.grading if hasattr(prof_row, "grading") else None,
                "workload": prof_row.workload
                if hasattr(prof_row, "workload")
                else None,
                "confidence": float(prof_row.confidence)
                if hasattr(prof_row, "confidence") and prof_row.confidence
                else None,
            }

            professor_profiles.append(
                {
                    "id": professor_id,
                    "name": prof_row.name,
                    "overall_rating": prof_row.avg_rating
                    if prof_row.avg_rating is not None
                    else None,
                    "total_reviews": int(prof_row.total_reviews)
                    if prof_row.total_reviews
                    else 0,
                    "would_take_again_percent": wta_by_prof.get(professor_id, 0.0),
                    "courses": courses_by_prof.get(professor_id, []),
                    "departments": list(depts_by_prof.get(professor_id, [])),
                    "recent_reviews": reviews_by_prof.get(professor_id, []),
                    "courseSummary": course_summary,
                }
            )

        return professor_profiles

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_course_professors: {str(e)}")
        raise _db_error(e)


@app.get(
    "/course/{course_id}/reviews/{professor_id}",
    responses={
        200: {
            "description": "📋 Course-Professor Review Analysis - Targeted Student Feedback",
            "content": {
                "application/json": {
                    "example": {
                        "courseCode": "CSCE121",
                        "professorId": "prof123",
                        "professorName": "Dr. Sarah Johnson",
                        "totalReviews": 45,
                        "reviews": [
                            {
                                "id": "review456",
                                "overallRating": 4.3,
                                "clarityRating": 4.5,
                                "difficultyRating": 3.0,
                                "helpfulnessRating": 4.2,
                                "wouldTakeAgain": True,
                                "attendanceMandatory": False,
                                "isOnlineClass": False,
                                "isForCredit": True,
                                "reviewText": "Great professor! Explains concepts clearly and is very helpful during office hours. Assignments are challenging but fair.",
                                "grade": "A",
                                "reviewDate": "May 2024",
                                "textbookUse": "Required",
                                "helpfulness": 12,
                                "totalVotes": 15,
                                "tags": ["Helpful", "Clear", "Fair Grader"],
                                "teacherNote": None,
                            },
                            {
                                "id": "review789",
                                "overallRating": 3.7,
                                "clarityRating": 4.0,
                                "difficultyRating": 4.0,
                                "helpfulnessRating": 3.5,
                                "wouldTakeAgain": False,
                                "attendanceMandatory": True,
                                "isOnlineClass": False,
                                "isForCredit": True,
                                "reviewText": "Course content is good but the pace is quite fast. Make sure to keep up with assignments.",
                                "grade": "B",
                                "reviewDate": "April 2024",
                                "textbookUse": "Recommended",
                                "helpfulness": 8,
                                "totalVotes": 10,
                                "tags": ["Fast Paced", "Attendance Required"],
                                "teacherNote": None,
                            },
                        ],
                        "pagination": {"limit": 50, "skip": 0, "hasMore": False},
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "courseCode": {
                                "type": "string",
                                "description": "Course code being reviewed",
                            },
                            "professorId": {
                                "type": "string",
                                "description": "Professor identifier",
                            },
                            "professorName": {
                                "type": "string",
                                "description": "Professor's full name",
                            },
                            "totalReviews": {
                                "type": "integer",
                                "description": "Total reviews for this course-professor combination",
                            },
                            "reviews": {
                                "type": "array",
                                "description": "Collection of student reviews",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "id": {
                                            "type": "string",
                                            "description": "Review identifier",
                                        },
                                        "overallRating": {
                                            "type": "number",
                                            "description": "Overall rating (1-5)",
                                        },
                                        "clarityRating": {
                                            "type": "number",
                                            "description": "Teaching clarity rating",
                                        },
                                        "difficultyRating": {
                                            "type": "number",
                                            "description": "Course difficulty rating",
                                        },
                                        "helpfulnessRating": {
                                            "type": "number",
                                            "description": "Professor helpfulness rating",
                                        },
                                        "wouldTakeAgain": {
                                            "type": "boolean",
                                            "description": "Would recommend",
                                        },
                                        "attendanceMandatory": {
                                            "type": "boolean",
                                            "description": "Attendance required",
                                        },
                                        "isOnlineClass": {
                                            "type": "boolean",
                                            "description": "Online format",
                                        },
                                        "isForCredit": {
                                            "type": "boolean",
                                            "description": "Taken for credit",
                                        },
                                        "reviewText": {
                                            "type": "string",
                                            "description": "Detailed review text",
                                        },
                                        "grade": {
                                            "type": "string",
                                            "description": "Grade received",
                                        },
                                        "reviewDate": {
                                            "type": "string",
                                            "description": "Review date",
                                        },
                                        "textbookUse": {
                                            "type": "string",
                                            "description": "Textbook requirement",
                                        },
                                        "helpfulness": {
                                            "type": "integer",
                                            "description": "Helpful votes",
                                        },
                                        "totalVotes": {
                                            "type": "integer",
                                            "description": "Total votes",
                                        },
                                        "tags": {
                                            "type": "array",
                                            "items": {"type": "string"},
                                            "description": "Review tags",
                                        },
                                        "teacherNote": {
                                            "type": "string",
                                            "description": "Professor response",
                                        },
                                    },
                                },
                            },
                            "pagination": {
                                "type": "object",
                                "description": "Pagination information",
                                "properties": {
                                    "limit": {
                                        "type": "integer",
                                        "description": "Results per page",
                                    },
                                    "skip": {
                                        "type": "integer",
                                        "description": "Results skipped",
                                    },
                                    "hasMore": {
                                        "type": "boolean",
                                        "description": "More results available",
                                    },
                                },
                            },
                        },
                    },
                }
            },
        },
        404: {
            "description": "❌ Course or Professor Not Found - Invalid Combination",
            "content": {
                "application/json": {
                    "examples": {
                        "professor_not_found": {
                            "summary": "Professor Not Found",
                            "description": "The specified professor does not exist or doesn't teach this course",
                            "value": {"detail": "Professor not found"},
                        },
                        "course_not_found": {
                            "summary": "Course Not Found",
                            "description": "The specified course does not exist",
                            "value": {"detail": "Course not found"},
                        },
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {
                                "type": "string",
                                "description": "Error message explaining what wasn't found",
                            }
                        },
                    },
                }
            },
        },
    },
    summary="/course/{course_id}/reviews/{professor_id}",
    description="Returns student reviews for a specific course-professor combination with ratings and detailed feedback.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_course_professor_reviews(
    request: Request,
    course_id: str,
    professor_id: str,
    limit: int = 50,
    skip: int = 0,
    db: Session = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Get all reviews for a specific course and professor combination

    Returns detailed student reviews for a specific professor teaching a specific course,
    including ratings, review text, grades, and helpfulness scores.

    **Path Parameters:**
    - `course_id`: Course identifier (e.g., CSCE121)
    - `professor_id`: Professor identifier

    **Query Parameters:**
    - `limit`: Number of reviews to return (default: 50)
    - `skip`: Number of reviews to skip for pagination (default: 0)
    """
    try:
        # A merged duplicate profile is shown under its canonical id.
        professor_id = resolve_professor_id(db, professor_id)
        # Parse course_id (e.g., "CSCE120" -> dept="CSCE", course_num="120")
        import re

        match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_id).upper())
        if not match:
            raise HTTPException(
                status_code=400,
                detail="Invalid course ID format. Use format like CSCE120",
            )

        dept, course_num = match.groups()
        dept = current_subject(dept)

        # Get professor name for context
        professor_query = text("""
            SELECT first_name || ' ' || last_name as name
            FROM professors_merged 
            WHERE id = :professor_id
        """)

        professor_result = db.execute(
            professor_query, {"professor_id": professor_id}
        ).fetchone()

        if not professor_result:
            raise HTTPException(status_code=404, detail="Professor not found")

        # Get reviews - try multiple course code formats
        reviews_query = text("""
            SELECT 
                id,
                legacy_id,
                clarity_rating,
                difficulty_rating,
                helpful_rating,
                would_take_again,
                attendance_mandatory,
                is_online_class,
                is_for_credit,
                review_text,
                grade,
                review_date,
                textbook_use,
                thumbs_up_total,
                thumbs_down_total,
                rating_tags,
                teacher_note
            FROM reviews_merged 
            WHERE professor_id = :professor_id 
              AND (course_code = :course_code_format1 
                   OR course_code = :course_code_format2 
                   OR course_code = :course_code_format3)
            ORDER BY review_date DESC
            LIMIT :limit OFFSET :skip
        """)

        # Try different course code formats that might exist in the database
        course_formats = {
            "course_code_format1": course_id.upper(),  # CSCE120
            "course_code_format2": f"{dept}-{course_num}",  # CSCE-120
            "course_code_format3": course_num,  # 120
        }

        reviews_result = db.execute(
            reviews_query,
            {
                "professor_id": professor_id,
                "limit": limit,
                "skip": skip,
                **course_formats,
            },
        )

        reviews = []
        for review in reviews_result:
            overall_rating = _review_quality(review)

            # Convert would_take_again to boolean
            would_take_again = (
                review.would_take_again == 1
                if review.would_take_again is not None
                else None
            )

            # Format review date
            review_date = (
                review.review_date.strftime("%B %Y")
                if review.review_date
                else "Unknown"
            )

            # Calculate helpfulness score
            total_votes = (review.thumbs_up_total or 0) + (
                review.thumbs_down_total or 0
            )
            helpfulness = review.thumbs_up_total or 0 if total_votes > 0 else 0

            reviews.append(
                {
                    "id": review.legacy_id or review.id,
                    "overallRating": overall_rating,
                    "clarityRating": review.clarity_rating,
                    "difficultyRating": review.difficulty_rating,
                    "helpfulnessRating": review.helpful_rating,
                    "wouldTakeAgain": would_take_again,
                    "attendanceMandatory": review.attendance_mandatory,
                    "isOnlineClass": review.is_online_class,
                    "isForCredit": review.is_for_credit,
                    "reviewText": review.review_text,
                    "grade": review.grade,
                    "reviewDate": review_date,
                    "textbookUse": review.textbook_use,
                    "helpfulness": helpfulness,
                    "totalVotes": total_votes,
                    "tags": review.rating_tags or [],
                    "teacherNote": review.teacher_note,
                }
            )

        # Get total count for pagination
        count_query = text("""
            SELECT COUNT(*) as total
            FROM reviews_merged 
            WHERE professor_id = :professor_id 
              AND (course_code = :course_code_format1 
                   OR course_code = :course_code_format2 
                   OR course_code = :course_code_format3)
        """)

        count_result = db.execute(
            count_query, {"professor_id": professor_id, **course_formats}
        ).fetchone()

        total_reviews = count_result.total if count_result else 0

        return {
            "courseCode": course_id.upper(),
            "professorId": professor_id,
            "professorName": professor_result.name,
            "totalReviews": total_reviews,
            "reviews": reviews,
            "pagination": {
                "limit": limit,
                "skip": skip,
                "hasMore": skip + len(reviews) < total_reviews,
            },
        }

    except Exception as e:
        raise _db_error(e)


@app.post(
    "/courses/compare",
    responses={
        200: {
            "description": "📊 Course Comparison Analysis - Side-by-Side Academic Metrics",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "CSCE121",
                            "code": "CSCE 121",
                            "name": "Introduction to Program Design and Concepts",
                            "description": "Fundamental concepts of computer programming with an object-oriented approach using C++.",
                            "credits": 4,
                            "avgGPA": 3.21,
                            "difficulty": "Moderate",
                            "rating": 4.1,
                            "reviewCount": 45,
                            "enrollment": 890,
                            "sections": 12,
                            "professors": [
                                {
                                    "id": "prof123",
                                    "name": "Dr. Sarah Johnson",
                                    "rating": 4.2,
                                    "reviews": 45,
                                }
                            ],
                            "sectionAttributes": [
                                "Core Curriculum - CTR",
                                "Writing Intensive - W",
                            ],
                        },
                        {
                            "id": "MATH151",
                            "code": "MATH 151",
                            "name": "Engineering Mathematics I",
                            "description": "Differential and integral calculus, applications to engineering problems.",
                            "credits": 4,
                            "avgGPA": 2.95,
                            "difficulty": "Challenging",
                            "rating": 3.7,
                            "reviewCount": 32,
                            "enrollment": 1245,
                            "sections": 18,
                            "professors": [
                                {
                                    "id": "prof456",
                                    "name": "Dr. Michael Chen",
                                    "rating": 3.8,
                                    "reviews": 32,
                                }
                            ],
                            "sectionAttributes": [
                                "Core Curriculum - MATH",
                                "MPE Required",
                            ],
                        },
                    ],
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {
                                    "type": "string",
                                    "description": "Course identifier",
                                },
                                "code": {
                                    "type": "string",
                                    "description": "Course code",
                                },
                                "name": {
                                    "type": "string",
                                    "description": "Course title",
                                },
                                "description": {
                                    "type": "string",
                                    "description": "Course description",
                                },
                                "credits": {
                                    "type": "integer",
                                    "description": "Credit hours",
                                },
                                "avgGPA": {
                                    "type": "number",
                                    "description": "Average GPA",
                                },
                                "difficulty": {
                                    "type": "string",
                                    "description": "Difficulty level",
                                },
                                "rating": {
                                    "type": "number",
                                    "description": "Student rating",
                                },
                                "reviewCount": {
                                    "type": "integer",
                                    "description": "Number of reviews",
                                },
                                "enrollment": {
                                    "type": "integer",
                                    "description": "Enrollment numbers",
                                },
                                "sections": {
                                    "type": "integer",
                                    "description": "Number of sections",
                                },
                                "professors": {
                                    "type": "array",
                                    "description": "Teaching faculty",
                                },
                                "sectionAttributes": {
                                    "type": "array",
                                    "description": "Course attributes",
                                },
                            },
                        },
                    },
                }
            },
        },
        400: {
            "description": "❌ Invalid Request - Course ID Format Error",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "Invalid course ID format. Use format like CSCE120"
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {
                                "type": "string",
                                "description": "Error message explaining the issue",
                            }
                        },
                    },
                }
            },
        },
    },
    summary="/courses/compare",
    description="Compare multiple courses side-by-side with GPA data, ratings, enrollment, and professor information.",
)
@limiter.limit("30/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def compare_courses(
    http_request: Request,
    request: CourseCompareRequest,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Bulk fetch course details for comparison

    Returns detailed course information for multiple courses at once,
    enabling efficient comparison of courses across various metrics.

    **Request Body:**
    ```json
    {
        "course_ids": ["CSCE121", "MATH151", "ENGL104"]
    }
    ```

    **Use Cases:**
    - Compare difficulty and GPA across multiple courses
    - Analyze professor ratings for different courses
    - Build course comparison interfaces for registration
    """
    try:
        course_details = []

        for course_id in request.course_ids:
            # Parse course_id (e.g., "CSCE120" -> dept="CSCE", course_num="120")
            import re

            match = re.match(r"^([A-Z]+)(\d+[A-Z]?)$", re.sub(r"\s+", "", course_id).upper())
            if not match:
                # Skip invalid course IDs rather than failing the entire request
                continue

            dept, course_num = match.groups()
            dept = current_subject(dept)

            # Get course basic info with anex data (reuse logic from /course/{course_id})
            course_query = text("""
                WITH last_4_semesters_gpa AS (
                    SELECT 
                        dept, 
                        course_number,
                        ROUND(
                            SUM(gpa::numeric * total_students) / NULLIF(SUM(total_students), 0), 
                            2
                        ) as weighted_avg_gpa
                    FROM gpa_data 
                    WHERE (year, semester) IN (
                        SELECT year, semester FROM gpa_data
                        WHERE gpa IS NOT NULL AND total_students > 0
                        GROUP BY year, semester
                        ORDER BY (year::int) DESC,
                                 CASE semester WHEN 'FALL' THEN 1 WHEN 'SUMMER' THEN 2 WHEN 'SPRING' THEN 3 ELSE 4 END
                        LIMIT 4
                    )
                      AND gpa IS NOT NULL AND total_students > 0
                    GROUP BY dept, course_number
                ),
                current_term AS (
                    -- Get most recent College Station term (term_code ending in 1)
                    SELECT MAX(term_code) as term_code 
                    FROM sections 
                    WHERE term_code LIKE '%1'
                ),
                section_data AS (
                    -- Get section counts from sections table (real-time data)
                    SELECT 
                        s.dept,
                        s.course_number,
                        COUNT(*) as section_count
                    FROM sections s
                    JOIN current_term ct ON s.term_code = ct.term_code
                    GROUP BY s.dept, s.course_number
                ),
                enrollment_data AS (
                    -- Get enrollment from gpa_data (historical data)
                    SELECT 
                        dept,
                        course_number,
                        SUM(total_students) as total_enrollment
                    FROM gpa_data
                    WHERE year = (SELECT MAX(year) FROM gpa_data WHERE total_students > 0)
                      AND total_students > 0
                    GROUP BY dept, course_number
                )
                SELECT 
                    c.code as code,
                    c.name as name,
                    c.description,
                    COALESCE(c.credits, 4) as credits,
                    CASE 
                        WHEN l4s.weighted_avg_gpa IS NOT NULL THEN l4s.weighted_avg_gpa
                        ELSE -1
                    END as avggpa,
                    CASE 
                        WHEN l4s.weighted_avg_gpa IS NULL THEN 'Unknown'
                        WHEN l4s.weighted_avg_gpa >= 3.7 THEN 'Light'
                        WHEN l4s.weighted_avg_gpa >= 3.3 THEN 'Moderate'
                        WHEN l4s.weighted_avg_gpa >= 2.7 THEN 'Challenging'
                        WHEN l4s.weighted_avg_gpa >= 2.0 THEN 'Intensive'
                        ELSE 'Rigorous'
                    END as difficulty,
                    COALESCE(ed.total_enrollment, 0) as enrollment,
                    COALESCE(sd.section_count, 0) as sections
                FROM courses c
                LEFT JOIN last_4_semesters_gpa l4s ON c.subject_id = l4s.dept AND c.course_number = l4s.course_number
                LEFT JOIN section_data sd ON c.subject_id = sd.dept AND c.course_number = sd.course_number
                LEFT JOIN enrollment_data ed ON c.subject_id = ed.dept AND c.course_number = ed.course_number
                WHERE c.subject_id = :dept AND c.course_number = :course_num
                LIMIT 1
            """)

            course_result = db.execute(
                course_query, {"dept": dept, "course_num": course_num}
            ).fetchone()

            if not course_result:
                continue  # Skip courses that don't exist

            # Get professors for this course (simplified version)
            professors_query = text("""
                SELECT 
                    ps.professor_id,
                    p.first_name || ' ' || p.last_name as name,
                    COALESCE(p.avg_rating, NULL) as rating,
                    ps.total_reviews as reviews
                FROM professor_summaries_merged ps
                JOIN professors_merged p ON ps.professor_id = p.id
                WHERE ps.course_code = :course_code
                ORDER BY ps.total_reviews DESC
                LIMIT 5
            """)

            professors_result = db.execute(
                professors_query, {"course_code": course_id.upper()}
            )
            professors = []
            for prof in professors_result:
                professors.append(
                    {
                        "id": prof.professor_id,
                        "name": prof.name,
                        "rating": float(prof.rating) if prof.rating else None,
                        "reviews": int(prof.reviews) if prof.reviews else 0,
                    }
                )

            # Get section attributes
            section_attrs_query = text("""
                SELECT DISTINCT 
                    sa.attribute_id,
                    sa.attribute_title
                FROM section_attributes sa
                WHERE sa.dept = :dept 
                  AND sa.course_number = :course_num
                  AND (sa.year, sa.semester) = (
                      SELECT year, semester FROM section_attributes
                      WHERE dept = :dept AND course_number = :course_num
                      ORDER BY year DESC, CASE semester WHEN 'Fall' THEN 1 WHEN 'Summer' THEN 2 WHEN 'Spring' THEN 3 ELSE 4 END
                      LIMIT 1
                  )
                ORDER BY sa.attribute_id
            """)

            section_attrs_result = db.execute(
                section_attrs_query, {"dept": dept, "course_num": course_num}
            )
            section_attributes = []
            for attr in section_attrs_result:
                if attr.attribute_title and attr.attribute_title.strip():
                    section_attributes.append(attr.attribute_title)
                else:
                    section_attributes.append(attr.attribute_id)

            # Course rating = average review quality for this course
            rating_query = text("""
                SELECT 
                    ROUND(AVG((COALESCE(clarity_rating, helpful_rating) + COALESCE(helpful_rating, clarity_rating)) / 2.0)::numeric, 1) as course_rating,
                    COUNT(*) as review_count
                FROM reviews_merged 
                WHERE course_code = :course_code
                  AND COALESCE(clarity_rating, helpful_rating) IS NOT NULL
            """)

            rating_result = db.execute(
                rating_query, {"course_code": course_id.upper()}
            ).fetchone()
            course_rating = (
                float(rating_result.course_rating)
                if rating_result and rating_result.course_rating
                else None
            )
            review_count = (
                int(rating_result.review_count)
                if rating_result and rating_result.review_count
                else 0
            )

            course_detail = {
                "id": course_id.upper(),
                "code": course_result.code,
                "name": course_result.name,
                "description": course_result.description
                or f"Course covering {course_result.name.lower()} concepts and applications.",
                "credits": course_result.credits,
                "avgGPA": float(course_result.avggpa)
                if course_result.avggpa != -1
                else -1,
                "difficulty": course_result.difficulty,
                "rating": course_rating,
                "reviewCount": review_count,
                "enrollment": int(course_result.enrollment),
                "sections": int(course_result.sections),
                "professors": professors,
                "sectionAttributes": section_attributes,
            }

            course_details.append(course_detail)

        return course_details

    except Exception as e:
        logger.error(f"Error in courses compare: {str(e)}")
        raise _db_error(e)


@app.get(
    "/professors",
    responses={
        200: {
            "description": "👨‍🏫 Faculty Directory - Professor Profiles with Ratings & Statistics",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "prof123",
                            "name": "Dr. Sarah Johnson",
                            "overall_rating": 4.2,
                            "total_reviews": 45,
                            "departments": ["CSCE"],
                            "courses_taught": ["CSCE121", "CSCE221", "CSCE314"],
                        },
                        {
                            "id": "prof456",
                            "name": "Dr. Michael Chen",
                            "overall_rating": 3.8,
                            "total_reviews": 32,
                            "departments": ["MATH"],
                            "courses_taught": ["MATH151", "MATH152", "MATH251"],
                        },
                        {
                            "id": "prof789",
                            "name": "Dr. Emily Rodriguez",
                            "overall_rating": 4.5,
                            "total_reviews": 67,
                            "departments": ["ENGL"],
                            "courses_taught": ["ENGL104", "ENGL210", "ENGL301"],
                        },
                    ],
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {
                                    "type": "string",
                                    "description": "Unique professor identifier",
                                },
                                "name": {
                                    "type": "string",
                                    "description": "Professor's full name with title",
                                },
                                "overall_rating": {
                                    "type": "number",
                                    "description": "Average rating across all reviews (1-5 scale)",
                                    "minimum": 1.0,
                                    "maximum": 5.0,
                                },
                                "total_reviews": {
                                    "type": "integer",
                                    "description": "Total number of student reviews received",
                                },
                                "departments": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "List of departments where professor teaches",
                                },
                                "courses_taught": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "Course codes taught by the professor",
                                },
                            },
                        },
                    },
                }
            },
        }
    },
    summary="/professors",
    description="Returns list of professors with ratings, review counts, departments, and courses taught. Supports search, department filtering, and pagination.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_professors(
    request: Request,
    search: Optional[str] = None,
    department: Optional[str] = None,
    limit: int = 30,
    skip: int = 0,
    min_rating: Optional[float] = None,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    List all professors with basic statistics

    Returns a list of professors with their ratings, review counts, departments,
    and courses taught. Supports filtering and search functionality.

    **Query Parameters:**
    - `search`: Search by professor name (optional)
    - `department`: Filter by department code (e.g., "CSCE", "MATH")
    - `min_rating`: Minimum rating filter (1.0-5.0)
    - `limit`: Number of results to return (default: 30)
    - `skip`: Number of results to skip for pagination (default: 0)

    **Filter Examples:**
    - `/professors?search=johnson` - Search for professors named Johnson
    - `/professors?department=CSCE` - All Computer Science professors
    - `/professors?min_rating=4.0` - Professors with rating 4.0 or higher
    - `/professors?department=MATH&min_rating=3.5&limit=10` - Top 10 Math professors with rating ≥ 3.5
    """
    try:
        # Build WHERE conditions
        where_conditions = []
        params: Dict[str, Any] = {"limit": limit, "skip": skip}

        if search:
            name_condition, name_params = professor_name_condition(search, "search")
            where_conditions.append(name_condition)
            params.update(name_params)

        if department:
            where_conditions.append(
                "EXISTS (SELECT 1 FROM professor_summaries_merged ps WHERE ps.professor_id = p.id AND SUBSTRING(ps.course_code FROM '^[A-Z]+') = :department)"
            )
            params["department"] = department.upper()

        if min_rating:
            where_conditions.append(
                "pst.overall_rating IS NOT NULL AND pst.overall_rating >= :min_rating"
            )
            params["min_rating"] = min_rating

        where_clause = ""
        if where_conditions:
            where_clause = "WHERE " + " AND ".join(where_conditions)

        # Get professors with aggregated statistics
        professors_query = text(f"""
            WITH professor_stats AS (
                SELECT 
                    ps.professor_id,
                    COUNT(DISTINCT ps.course_code) as total_courses,
                    -- The overall row (course_code NULL) already counts every
                    -- review; adding the per-course rows counted them twice.
                    COALESCE(
                        MAX(ps.total_reviews) FILTER (WHERE ps.course_code IS NULL),
                        SUM(ps.total_reviews)
                    ) as total_reviews,
                    p.avg_rating as overall_rating,
                    ARRAY_AGG(DISTINCT SUBSTRING(ps.course_code FROM '^[A-Z]+')) FILTER (WHERE ps.course_code IS NOT NULL) as departments,
                    ARRAY_AGG(DISTINCT ps.course_code) FILTER (WHERE ps.course_code IS NOT NULL) as courses_taught
                FROM professor_summaries_merged ps
                JOIN professors_merged p ON ps.professor_id = p.id
                GROUP BY ps.professor_id, p.avg_rating
            )
            SELECT DISTINCT
                p.id,
                p.first_name || ' ' || p.last_name as name,
                p.first_name,
                p.last_name,
                COALESCE(pst.overall_rating, NULL) as overall_rating,
                COALESCE(pst.total_reviews, 0) as total_reviews,
                COALESCE(pst.departments, ARRAY[]::text[]) as departments,
                COALESCE(pst.courses_taught, ARRAY[]::text[]) as courses_taught
            FROM professors_merged p
            LEFT JOIN professor_stats pst ON p.id = pst.professor_id
            {where_clause}
            ORDER BY COALESCE(pst.total_reviews, 0) DESC, p.last_name, p.first_name
            LIMIT :limit OFFSET :skip
        """)

        result = db.execute(professors_query, params)
        professors = []

        for row in result:
            professors.append(
                {
                    "id": row.id,
                    "name": row.name,
                    "overall_rating": float(row.overall_rating)
                    if row.overall_rating
                    else None,
                    "total_reviews": int(row.total_reviews) if row.total_reviews else 0,
                    "departments": list(row.departments) if row.departments else [],
                    "courses_taught": list(row.courses_taught)
                    if row.courses_taught
                    else [],
                }
            )

        return professors

    except Exception as e:
        logger.error(f"Error in get_professors: {str(e)}")
        raise _db_error(e)


@app.get(
    "/professor/find",
    responses={
        200: {
            "description": "Professor lookup result",
            "content": {
                "application/json": {
                    "example": {
                        "matches": [
                            {
                                "id": "abc123",
                                "name": "John Smith",
                                "rmpId": 456789,
                                "score": 95.5,
                            }
                        ]
                    }
                }
            },
        }
    },
    summary="/professor/find",
    description="Advanced fuzzy search for professors by name with intelligent handling of multi-part surnames and complex names. Uses PostgreSQL trigram similarity when available, falls back to token-based matching. Returns professors with RateMyProf IDs and relevance scores.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def find_professor(
    request: Request,
    name: str = Query(..., description="Professor name to search (e.g. 'Smith, John')"),
    limit: int = 5,
    min_score: float = 20.0,
    db: Session = Depends(get_db_session),
) -> Dict[str, Any]:
    """Fuzzy lookup professor by name and return RateMyProf ID if available.

    Uses PostgreSQL similarity functions for fuzzy matching when available,
    falls back to token-based scoring for multi-part names.
    """
    import re

    from sqlalchemy.exc import ProgrammingError

    # Clean and normalize the input name
    name = name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Name cannot be empty")

    # Split into tokens for fallback scoring
    tokens = [t.strip().lower() for t in re.split(r"[ ,]+", name) if t.strip()]

    try:
        # First, try using PostgreSQL's similarity function (requires pg_trgm extension)
        similarity_query = text("""
            WITH scored_professors AS (
                SELECT 
                    p.id,
                    p.first_name || ' ' || p.last_name AS name,
                    p.legacy_id AS rmp_id,
                    p.num_ratings,
                    (similarity(LOWER(p.first_name || ' ' || p.last_name), LOWER(:search_name)) * 100) AS score
                FROM professors_merged p
                WHERE p.legacy_id IS NOT NULL
                  AND similarity(LOWER(p.first_name || ' ' || p.last_name), LOWER(:search_name)) > (:min_score / 100.0)
            )
            SELECT id, name, rmp_id, score
            FROM scored_professors
            ORDER BY score DESC, num_ratings DESC NULLS LAST
            LIMIT :limit
        """)

        result = db.execute(
            similarity_query,
            {"search_name": name, "min_score": min_score, "limit": limit},
        )

        matches = [
            {
                "id": row.id,
                "name": row.name,
                "rmpId": row.rmp_id,
                "score": round(float(row.score), 1),
            }
            for row in result
        ]

        return {"matches": matches}

    except ProgrammingError:
        # pg_trgm extension not available, fall back to token-based scoring
        pass

    # Fallback: Token-based fuzzy matching
    if not tokens:
        return {"matches": []}

    # Build scoring query based on token matches
    token_conditions = []
    params: Dict[str, Any] = {
        "limit": limit,
        "min_score": min_score,
        "total_tokens": len(tokens),
    }

    for idx, token in enumerate(tokens):
        token_key = f"token_{idx}"
        params[token_key] = f"%{token}%"
        token_conditions.append(
            f"CASE WHEN LOWER(p.first_name || ' ' || p.last_name) ILIKE :{token_key} THEN 1 ELSE 0 END"
        )

    token_sum = " + ".join(token_conditions)

    fallback_query = text(f"""
        WITH scored_professors AS (
            SELECT 
                p.id,
                p.first_name || ' ' || p.last_name AS name,
                p.legacy_id AS rmp_id,
                p.num_ratings,
                CASE 
                    WHEN LOWER(p.first_name || ' ' || p.last_name) = LOWER(:exact_name) THEN 100.0
                    ELSE (({token_sum}) * 100.0 / :total_tokens)
                END AS score
            FROM professors_merged p
            WHERE p.legacy_id IS NOT NULL
        )
        SELECT id, name, rmp_id, score
        FROM scored_professors
        WHERE score >= :min_score
        ORDER BY score DESC, num_ratings DESC NULLS LAST
        LIMIT :limit
    """)

    params["exact_name"] = name

    result = db.execute(fallback_query, params)
    matches = [
        {
            "id": row.id,
            "name": row.name,
            "rmpId": row.rmp_id,
            "score": round(float(row.score), 1),
        }
        for row in result
    ]

    return {"matches": matches}


@app.get(
    "/professor/{professor_id}",
    responses={
        200: {
            "description": "👨‍🏫 Complete Professor Profile - Ratings, Reviews & Teaching Analytics",
            "content": {
                "application/json": {
                    "example": {
                        "id": "prof123",
                        "name": "Dr. Sarah Johnson",
                        "overall_rating": 4.2,
                        "total_reviews": 45,
                        "would_take_again_percent": 78.5,
                        "courses": [
                            {
                                "course_id": "CSCE121",
                                "course_name": "Introduction to Program Design and Concepts",
                                "reviews_count": 15,
                                "avg_rating": 4.1,
                            },
                            {
                                "course_id": "CSCE221",
                                "course_name": "Data Structures and Algorithms",
                                "reviews_count": 20,
                                "avg_rating": 4.3,
                            },
                            {
                                "course_id": "CSCE314",
                                "course_name": "Programming Languages",
                                "reviews_count": 10,
                                "avg_rating": 4.0,
                            },
                        ],
                        "departments": ["CSCE"],
                        "recent_reviews": [
                            {
                                "id": "review456",
                                "course_code": "CSCE121",
                                "course_name": "Introduction to Program Design and Concepts",
                                "review_text": "Great professor! Explains concepts clearly and is very helpful during office hours.",
                                "overall_rating": 4.5,
                                "would_take_again": True,
                                "grade": "A",
                                "review_date": "2024-05-15T00:00:00",
                            },
                            {
                                "id": "review789",
                                "course_code": "CSCE221",
                                "course_name": "Data Structures and Algorithms",
                                "review_text": "Challenging course but Dr. Johnson makes it engaging. Good use of examples.",
                                "overall_rating": 4.0,
                                "would_take_again": True,
                                "grade": "B+",
                                "review_date": "2024-04-22T00:00:00",
                            },
                        ],
                        "tag_frequencies": {
                            "Clear": 15,
                            "Helpful": 12,
                            "Fair": 8,
                            "Engaging": 6,
                        },
                        "overall_summary": "Dr. Johnson is consistently praised by students for her clear explanations and helpful teaching style. Students appreciate her availability during office hours and fair grading practices. Many students find her courses challenging but rewarding, with excellent preparation for advanced coursework.",
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "id": {
                                "type": "string",
                                "description": "Unique professor identifier",
                            },
                            "name": {
                                "type": "string",
                                "description": "Professor's full name with title",
                            },
                            "overall_rating": {
                                "type": "number",
                                "description": "Average rating across all courses (1-5 scale)",
                            },
                            "total_reviews": {
                                "type": "integer",
                                "description": "Total number of student reviews",
                            },
                            "would_take_again_percent": {
                                "type": "number",
                                "description": "Percentage of students who would take again",
                            },
                            "courses": {
                                "type": "array",
                                "description": "Courses taught by the professor",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "course_id": {
                                            "type": "string",
                                            "description": "Course identifier",
                                        },
                                        "course_name": {
                                            "type": "string",
                                            "description": "Full course name",
                                        },
                                        "reviews_count": {
                                            "type": "integer",
                                            "description": "Reviews for this course",
                                        },
                                        "avg_rating": {
                                            "type": "number",
                                            "description": "Average rating for this course",
                                        },
                                    },
                                },
                            },
                            "departments": {
                                "type": "array",
                                "items": {"type": "string"},
                                "description": "Department affiliations",
                            },
                            "recent_reviews": {
                                "type": "array",
                                "description": "Most recent student reviews",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "id": {
                                            "type": "string",
                                            "description": "Review identifier",
                                        },
                                        "course_code": {
                                            "type": "string",
                                            "description": "Course code",
                                        },
                                        "course_name": {
                                            "type": "string",
                                            "description": "Course name",
                                        },
                                        "review_text": {
                                            "type": "string",
                                            "description": "Student review text",
                                        },
                                        "overall_rating": {
                                            "type": "number",
                                            "description": "Review rating",
                                        },
                                        "would_take_again": {
                                            "type": "boolean",
                                            "description": "Would take again",
                                        },
                                        "grade": {
                                            "type": "string",
                                            "description": "Grade received",
                                        },
                                        "review_date": {
                                            "type": "string",
                                            "description": "Review date",
                                        },
                                    },
                                },
                            },
                            "tag_frequencies": {
                                "type": "object",
                                "description": "Most common student tags with frequencies",
                            },
                            "overall_summary": {
                                "type": "string",
                                "description": "AI-generated summary of all student reviews for this professor (null if no summary available)",
                            },
                        },
                    },
                }
            },
        },
        404: {
            "description": "❌ Professor Not Found - Invalid Professor ID",
            "content": {
                "application/json": {
                    "example": {"detail": "Professor not found"},
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {"type": "string", "description": "Error message"}
                        },
                    },
                }
            },
        },
    },
    summary="/professor/{professor_id}",
    description="Returns detailed professor profile with ratings, courses taught, recent reviews, tag frequencies, and overall summary.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_professor_profile(
    request: Request, professor_id: str, db: Session = Depends(get_db_session)
) -> Dict[str, Any]:
    """
    Professor profile with comprehensive details

    Returns complete professor information including overall statistics,
    courses taught with individual ratings, and recent student reviews.

    **Path Parameters:**
    - `professor_id`: Professor identifier

    """
    try:
        # A merged duplicate profile is shown under its canonical id.
        professor_id = resolve_professor_id(db, professor_id)
        # Get professor basic info
        professor_query = text("""
            SELECT 
                p.id,
                p.first_name || ' ' || p.last_name as name,
                p.first_name,
                p.last_name
            FROM professors_merged p
            WHERE p.id = :professor_id
        """)

        professor_result = db.execute(
            professor_query, {"professor_id": professor_id}
        ).fetchone()

        if not professor_result:
            raise HTTPException(status_code=404, detail="Professor not found")

        # Get professor statistics and courses
        stats_query = text("""
            WITH professor_stats AS (
                SELECT 
                    ps.course_code,
                    ps.total_reviews,
                    ps.confidence,
                    c.name,
                    p.avg_rating,
                    p.avg_difficulty
                FROM professor_summaries_merged ps
                LEFT JOIN courses c ON c.subject_id || c.course_number = ps.course_code
                JOIN professors_merged p ON ps.professor_id = p.id
                WHERE ps.professor_id = :professor_id
                  AND ps.course_code IS NOT NULL
            )
            SELECT 
                COUNT(course_code) as total_courses,
                SUM(total_reviews) as total_reviews,
                AVG(avg_rating) as overall_rating,
                ARRAY_AGG(DISTINCT SUBSTRING(course_code FROM '^[A-Z]+')) as departments
            FROM professor_stats
        """)

        stats_result = db.execute(
            stats_query, {"professor_id": professor_id}
        ).fetchone()

        # Get would_take_again percentage from reviews
        would_take_again_query = text("""
            SELECT 
                ROUND(
                    AVG(CASE WHEN would_take_again = 1 THEN 100.0 ELSE 0.0 END)::numeric, 
                    1
                ) as would_take_again_percent
            FROM reviews_merged 
            WHERE professor_id = :professor_id 
              AND would_take_again IS NOT NULL
        """)

        would_take_again_result = db.execute(
            would_take_again_query, {"professor_id": professor_id}
        ).fetchone()

        structured = structured_summary_columns_present(db)

        # Get courses taught by professor and overall tag frequencies
        # avg_rating is this course's rating, not the professor's overall one.
        courses_query = text(f"""
            SELECT
                ps.course_code as course_id,
                c.name as course_name,
                ps.total_reviews as reviews_count,
                {"ps.tips," if structured else ""}
                ps.avg_rating as avg_rating
            FROM professor_summaries_merged ps
            LEFT JOIN courses c ON c.subject_id || c.course_number = ps.course_code
            WHERE ps.professor_id = :professor_id
              AND ps.course_code IS NOT NULL
            ORDER BY ps.total_reviews DESC
        """)

        courses_result = db.execute(courses_query, {"professor_id": professor_id})

        # Official grade data (anex) for this professor, keyed by course code.
        # anex names professors "LASTNAME F".
        gpa_by_course: Dict[str, Any] = {}
        first_name = (professor_result.first_name or "").strip()
        last_name = (professor_result.last_name or "").strip()
        if first_name and last_name:
            gpa_query = text("""
                SELECT
                    gd.dept || gd.course_number as course_code,
                    ROUND(
                        SUM(gd.gpa::numeric * gd.total_students)
                        / NULLIF(SUM(gd.total_students), 0),
                        2
                    ) as avg_gpa,
                    SUM(gd.total_students) as students,
                    MAX(gd.year) as last_year
                FROM gpa_data gd
                WHERE gd.professor = :anex_name
                  AND gd.gpa IS NOT NULL AND gd.total_students > 0
                GROUP BY gd.dept, gd.course_number
            """)
            for row in db.execute(
                gpa_query,
                {"anex_name": f"{last_name.upper()} {first_name[0].upper()}"},
            ):
                gpa_by_course[row.course_code] = row

        courses = []

        for course in courses_result:
            gpa_row = gpa_by_course.get(course.course_id)
            courses.append(
                {
                    "course_id": course.course_id,
                    "course_name": course.course_name,
                    "reviews_count": int(course.reviews_count)
                    if course.reviews_count
                    else 0,
                    "avg_rating": float(course.avg_rating)
                    if course.avg_rating
                    else None,
                    "avg_gpa": float(gpa_row.avg_gpa)
                    if gpa_row is not None and gpa_row.avg_gpa is not None
                    else None,
                    "gpa_students": int(gpa_row.students)
                    if gpa_row is not None and gpa_row.students
                    else 0,
                    "gpa_last_year": str(gpa_row.last_year)
                    if gpa_row is not None and gpa_row.last_year
                    else None,
                    "tips": structured_course_fields(course, structured)["tips"],
                }
            )

        # Get overall professor summary (course_code IS NULL in new schema)
        overall_summary_query = text(f"""
            SELECT 
                ps.overall_sentiment,
                ps.strengths,
                ps.complaints,
                ps.consistency,
                ps.confidence,
                {"ps.tldr, ps.review_stats, ps.citations," if structured else ""}
                ps.total_reviews
            FROM professor_summaries_merged ps
            WHERE ps.professor_id = :professor_id
              AND ps.course_code IS NULL
            LIMIT 1
        """)

        overall_summary_result = db.execute(
            overall_summary_query, {"professor_id": professor_id}
        ).fetchone()

        overall_summary = None
        strengths = []
        complaints = []
        if overall_summary_result:
            overall_summary = overall_summary_result.overall_sentiment
            strengths = (
                list(overall_summary_result.strengths)
                if overall_summary_result.strengths
                else []
            )
            complaints = (
                list(overall_summary_result.complaints)
                if overall_summary_result.complaints
                else []
            )

        # Get recent reviews (last 5)
        recent_reviews_query = text("""
            SELECT 
                r.id,
                r.review_text,
                r.clarity_rating,
                r.difficulty_rating,
                r.helpful_rating,
                r.would_take_again,
                r.grade,
                r.review_date,
                r.course_code,
                r.rating_tags,
                c.name as course_name
            FROM reviews_merged r
            LEFT JOIN courses c ON c.subject_id || c.course_number = r.course_code
            WHERE r.professor_id = :professor_id
              AND r.review_text IS NOT NULL
              AND r.review_text != ''
            ORDER BY r.review_date DESC
            LIMIT 5
        """)

        recent_reviews_result = db.execute(
            recent_reviews_query, {"professor_id": professor_id}
        )
        recent_reviews = []

        for review in recent_reviews_result:
            overall_rating = _review_quality(review)

            # Parse rating tags
            tags = []
            if review.rating_tags:
                try:
                    tags = (
                        json.loads(review.rating_tags)
                        if isinstance(review.rating_tags, str)
                        else review.rating_tags
                    )
                except Exception as e:
                    tags = []
                    logger.debug(f"Failed to parse rating_tags: {e}")

            recent_reviews.append(
                {
                    "id": review.id,
                    "course_code": review.course_code,
                    "course_name": review.course_name,
                    "review_text": review.review_text,
                    "overall_rating": overall_rating,
                    "difficulty_rating": float(review.difficulty_rating)
                    if review.difficulty_rating
                    else None,
                    "would_take_again": review.would_take_again == 1
                    if review.would_take_again is not None
                    else None,
                    "grade": review.grade,
                    "review_date": review.review_date.isoformat()
                    if review.review_date
                    else None,
                    "tags": tags,
                }
            )

        # Build professor profile
        professor_profile = {
            "id": professor_result.id,
            "name": professor_result.name,
            "overall_rating": float(stats_result.overall_rating)
            if stats_result and stats_result.overall_rating
            else None,
            "total_reviews": int(stats_result.total_reviews)
            if stats_result and stats_result.total_reviews
            else 0,
            "would_take_again_percent": float(
                would_take_again_result.would_take_again_percent
            )
            if would_take_again_result
            and would_take_again_result.would_take_again_percent is not None
            else None,
            "courses": courses,
            "departments": list(stats_result.departments)
            if stats_result and stats_result.departments and stats_result.departments[0]
            else [],
            "recent_reviews": recent_reviews,
            "overallSummary": {
                "sentiment": overall_summary,
                "strengths": strengths,
                "complaints": complaints,
                "consistency": overall_summary_result.consistency
                if overall_summary_result and overall_summary_result.consistency
                else None,
                "confidence": float(overall_summary_result.confidence)
                if overall_summary_result and overall_summary_result.confidence
                else None,
                **structured_overall_fields(overall_summary_result, structured),
            }
            if overall_summary_result
            else None,
        }

        return professor_profile

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_professor_profile: {str(e)}")
        raise _db_error(e)


@app.get(
    "/professor/{professor_id}/reviews",
    responses={
        200: {
            "description": "📝 Professor Reviews Collection - Detailed Student Feedback & Ratings",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "review456",
                            "course_code": "CSCE121",
                            "course_name": "Introduction to Program Design and Concepts",
                            "department_name": "Computer Science & Engineering",
                            "review_text": "Great professor! Explains concepts clearly and is very helpful during office hours.",
                            "overall_rating": 4.3,
                            "clarity_rating": 4.5,
                            "difficulty_rating": 3.0,
                            "helpful_rating": 4.2,
                            "would_take_again": True,
                            "attendance_mandatory": False,
                            "is_online_class": False,
                            "is_for_credit": True,
                            "grade": "A",
                            "review_date": "2024-05-15T00: 00:00",
                            "textbook_use": "Required",
                            "thumbs_up": 12,
                            "thumbs_down": 3,
                            "tags": ["Helpful", "Clear", "Fair Grader"],
                            "teacher_note": None,
                        },
                        {
                            "id": "review789",
                            "course_code": "CSCE221",
                            "course_name": "Data Structures and Algorithms",
                            "department_name": "Computer Science & Engineering",
                            "review_text": "Challenging course but Dr. Johnson makes it engaging. Good use of examples.",
                            "overall_rating": 4.0,
                            "clarity_rating": 4.0,
                            "difficulty_rating": 4.0,
                            "helpful_rating": 3.8,
                            "would_take_again": True,
                            "attendance_mandatory": True,
                            "is_online_class": False,
                            "is_for_credit": True,
                            "grade": "B+",
                            "review_date": "2024-04-22T00:00:00",
                            "textbook_use": "Recommended",
                            "thumbs_up": 8,
                            "thumbs_down": 1,
                            "tags": ["Engaging", "Challenging"],
                            "teacher_note": None,
                        },
                    ],
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {
                                    "type": "string",
                                    "description": "Review identifier",
                                },
                                "course_code": {
                                    "type": "string",
                                    "description": "Course code reviewed",
                                },
                                "course_name": {
                                    "type": "string",
                                    "description": "Full course name",
                                },
                                "department_name": {
                                    "type": "string",
                                    "description": "Department name",
                                },
                                "review_text": {
                                    "type": "string",
                                    "description": "Student's written review",
                                },
                                "overall_rating": {
                                    "type": "number",
                                    "description": "Overall professor rating (1-5)",
                                },
                                "clarity_rating": {
                                    "type": "number",
                                    "description": "Teaching clarity rating",
                                },
                                "difficulty_rating": {
                                    "type": "number",
                                    "description": "Course difficulty rating",
                                },
                                "helpful_rating": {
                                    "type": "number",
                                    "description": "Helpfulness rating",
                                },
                                "would_take_again": {
                                    "type": "boolean",
                                    "description": "Would take again",
                                },
                                "attendance_mandatory": {
                                    "type": "boolean",
                                    "description": "Attendance required",
                                },
                                "is_online_class": {
                                    "type": "boolean",
                                    "description": "Online class format",
                                },
                                "is_for_credit": {
                                    "type": "boolean",
                                    "description": "Taken for credit",
                                },
                                "grade": {
                                    "type": "string",
                                    "description": "Grade received",
                                },
                                "review_date": {
                                    "type": "string",
                                    "description": "Review submission date",
                                },
                                "textbook_use": {
                                    "type": "string",
                                    "description": "Textbook requirement level",
                                },
                                "thumbs_up": {
                                    "type": "integer",
                                    "description": "Helpful votes",
                                },
                                "thumbs_down": {
                                    "type": "integer",
                                    "description": "Not helpful votes",
                                },
                                "tags": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "Review tags",
                                },
                                "teacher_note": {
                                    "type": "string",
                                    "description": "Professor response",
                                },
                            },
                        },
                    },
                }
            },
        },
        404: {
            "description": "❌ Professor Not Found - Invalid Professor ID",
            "content": {
                "application/json": {
                    "example": {"detail": "Professor not found"},
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {"type": "string", "description": "Error message"}
                        },
                    },
                }
            },
        },
    },
    summary="/professor/{professor_id}/reviews",
    description="Returns all reviews for a professor with detailed ratings, review text, grades, and filtering options. Supports course filtering, sorting, and pagination.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def get_professor_reviews(
    request: Request,
    professor_id: str,
    course_filter: Optional[str] = None,
    limit: int = 50,
    skip: int = 0,
    sort_by: str = "date",
    min_rating: Optional[float] = None,
    max_rating: Optional[float] = None,
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    All reviews for professor across all courses

    Returns comprehensive list of student reviews for a professor,
    with advanced filtering and sorting options.

    **Path Parameters:**
    - `professor_id`: Professor identifier

    **Query Parameters:**
    - `course_filter`: Filter by specific course code (optional)
    - `limit`: Number of reviews to return (default: 50)
    - `skip`: Number of reviews to skip for pagination (default: 0)
    - `sort_by`: Sort order - "date", "rating", or "course" (default: "date")
    - `min_rating`: Minimum rating filter (1.0-5.0)
    - `max_rating`: Maximum rating filter (1.0-5.0)

    **Filter Examples:**
    - `/professor/prof123/reviews?course_filter=CSCE121` - Reviews for specific course
    - `/professor/prof123/reviews?min_rating=4.0` - Reviews with rating ≥ 4.0
    - `/professor/prof123/reviews?sort_by=rating&limit=10` - Top 10 highest-rated reviews
    """
    try:
        # A merged duplicate profile is shown under its canonical id.
        professor_id = resolve_professor_id(db, professor_id)
        # Verify professor exists
        professor_check = db.execute(
            text("SELECT id FROM professors_merged WHERE id = :professor_id"),
            {"professor_id": professor_id},
        ).fetchone()

        if not professor_check:
            raise HTTPException(status_code=404, detail="Professor not found")

        # Build WHERE conditions
        where_conditions = ["r.professor_id = :professor_id"]
        params: Dict[str, Any] = {
            "professor_id": professor_id,
            "limit": limit,
            "skip": skip,
        }

        if course_filter:
            where_conditions.append("r.course_code = :course_filter")
            params["course_filter"] = course_filter.upper()

        if min_rating:
            where_conditions.append(
                "((r.clarity_rating + (6 - r.difficulty_rating) + r.helpful_rating) / 3.0) >= :min_rating"
            )
            params["min_rating"] = min_rating

        if max_rating:
            where_conditions.append(
                "((r.clarity_rating + (6 - r.difficulty_rating) + r.helpful_rating) / 3.0) <= :max_rating"
            )
            params["max_rating"] = max_rating

        where_clause = " AND ".join(where_conditions)

        # Determine sort order
        sort_order = "r.review_date DESC"
        if sort_by == "rating":
            sort_order = "((r.clarity_rating + (6 - r.difficulty_rating) + r.helpful_rating) / 3.0) DESC NULLS LAST"
        elif sort_by == "course":
            sort_order = "r.course_code ASC, r.review_date DESC"

        # Get reviews with course information
        reviews_query = text(f"""
            SELECT 
                r.id,
                r.review_text,
                r.clarity_rating,
                r.difficulty_rating,
                r.helpful_rating,
                r.would_take_again,
                r.attendance_mandatory,
                r.is_online_class,
                r.is_for_credit,
                r.grade,
                r.review_date,
                r.textbook_use,
                r.thumbs_up_total,
                r.thumbs_down_total,
                r.rating_tags,
                r.teacher_note,
                r.course_code,
                COALESCE(c.name, 'Course') as course_name,
                c.subject_long_name as department_name
            FROM reviews_merged r
            LEFT JOIN courses c ON c.subject_id || c.course_number = r.course_code
            WHERE {where_clause}
              AND r.review_text IS NOT NULL
              AND r.review_text != ''
            ORDER BY {sort_order}
            LIMIT :limit OFFSET :skip
        """)

        result = db.execute(reviews_query, params)
        reviews = []

        for review in result:
            overall_rating = _review_quality(review)

            # Convert would_take_again to boolean
            would_take_again = (
                review.would_take_again == 1
                if review.would_take_again is not None
                else None
            )

            # Parse rating tags
            tags = []
            if review.rating_tags:
                try:
                    tags = (
                        json.loads(review.rating_tags)
                        if isinstance(review.rating_tags, str)
                        else review.rating_tags
                    )
                except Exception as e:
                    tags = []
                    logger.debug(f"Failed to parse rating_tags: {e}")

            review_data = {
                "id": review.id,
                "course_code": review.course_code,
                "course_name": review.course_name,
                "department_name": review.department_name,
                "review_text": review.review_text,
                "overall_rating": overall_rating,
                "clarity_rating": review.clarity_rating,
                "difficulty_rating": review.difficulty_rating,
                "helpful_rating": review.helpful_rating,
                "would_take_again": would_take_again,
                "attendance_mandatory": review.attendance_mandatory,
                "is_online_class": review.is_online_class,
                "is_for_credit": review.is_for_credit,
                "grade": review.grade,
                "review_date": review.review_date.isoformat()
                if review.review_date
                else None,
                "textbook_use": review.textbook_use,
                "thumbs_up": review.thumbs_up_total or 0,
                "thumbs_down": review.thumbs_down_total or 0,
                "tags": tags,
                "teacher_note": review.teacher_note,
            }

            reviews.append(review_data)

        return reviews

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_professor_reviews: {str(e)}")
        raise _db_error(e)


@app.get(
    "/professors/search",
    responses={
        200: {
            "description": "🔍 Advanced Professor Search - Multi-Criteria Faculty Discovery",
            "content": {
                "application/json": {
                    "example": {
                        "professors": [
                            {
                                "id": "prof123",
                                "name": "Dr. Sarah Johnson",
                                "overall_rating": 4.2,
                                "total_reviews": 45,
                                "would_take_again_percent": 78.5,
                                "departments": ["CSCE"],
                                "courses_taught": ["CSCE121", "CSCE221", "CSCE314"],
                                "total_courses": 3,
                                "course_titles": "Introduction to Program Design and Concepts, Data Structures and Algorithms, Programming Languages",
                            },
                            {
                                "id": "prof456",
                                "name": "Dr. Michael Chen",
                                "overall_rating": 3.8,
                                "total_reviews": 32,
                                "would_take_again_percent": 65.0,
                                "departments": ["MATH"],
                                "courses_taught": ["MATH151", "MATH152"],
                                "total_courses": 2,
                                "course_titles": "Engineering Mathematics I, Engineering Mathematics II",
                            },
                        ],
                        "total_found": 2,
                        "search_criteria": {
                            "name": "johnson",
                            "department": None,
                            "min_rating": 3.5,
                            "courses_taught": None,
                        },
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "professors": {
                                "type": "array",
                                "description": "List of professors matching search criteria",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "id": {
                                            "type": "string",
                                            "description": "Professor identifier",
                                        },
                                        "name": {
                                            "type": "string",
                                            "description": "Professor name",
                                        },
                                        "overall_rating": {
                                            "type": "number",
                                            "description": "Average rating",
                                        },
                                        "total_reviews": {
                                            "type": "integer",
                                            "description": "Total reviews",
                                        },
                                        "would_take_again_percent": {
                                            "type": "number",
                                            "description": "Recommendation percentage",
                                        },
                                        "departments": {
                                            "type": "array",
                                            "items": {"type": "string"},
                                            "description": "Department affiliations",
                                        },
                                        "courses_taught": {
                                            "type": "array",
                                            "items": {"type": "string"},
                                            "description": "Course codes taught",
                                        },
                                        "total_courses": {
                                            "type": "integer",
                                            "description": "Number of courses taught",
                                        },
                                        "course_titles": {
                                            "type": "string",
                                            "description": "Comma-separated course titles",
                                        },
                                    },
                                },
                            },
                            "total_found": {
                                "type": "integer",
                                "description": "Total professors matching criteria",
                            },
                            "search_criteria": {
                                "type": "object",
                                "description": "Applied search filters",
                            },
                        },
                    },
                }
            },
        }
    },
    summary="/professors/search",
    description="Advanced professor search with multiple criteria including name, department, rating, and courses taught. Returns detailed professor profiles.",
)
@limiter.limit("60/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def search_professors(
    request: Request,
    name: Optional[str] = None,
    department: Optional[str] = None,
    min_rating: Optional[float] = None,
    courses_taught: Optional[str] = None,
    limit: int = 30,
    skip: int = 0,
    db: Session = Depends(get_db_session),
) -> Dict[str, Any]:
    """
    Advanced professor search with multiple criteria

    Enables sophisticated search across professors using multiple filters
    including name, department, rating, and specific courses taught.

    **Query Parameters:**
    - `name`: Search by professor name (partial match)
    - `department`: Filter by department code (e.g., "CSCE", "MATH")
    - `min_rating`: Minimum rating filter (1.0-5.0)
    - `courses_taught`: Filter by specific course code
    - `limit`: Number of results to return (default: 30)
    - `skip`: Number of results to skip for pagination (default: 0)

    **Search Examples:**
    - `/professors/search?name=johnson` - Search for professors named Johnson
    - `/professors/search?department=CSCE&min_rating=4.0` - Top-rated CS professors
    - `/professors/search?courses_taught=MATH151` - Professors who teach Calculus I
    - `/professors/search?name=smith&department=ENGR&min_rating=3.8` - Combined criteria search
    """
    try:
        # Build WHERE conditions
        where_conditions = []
        params: Dict[str, Any] = {"limit": limit, "skip": skip}

        if name:
            name_condition, name_params = professor_name_condition(name, "name")
            where_conditions.append(name_condition)
            params.update(name_params)

        if department:
            where_conditions.append(
                "EXISTS (SELECT 1 FROM professor_summaries_merged ps WHERE ps.professor_id = p.id AND SUBSTRING(ps.course_code FROM '^[A-Z]+') = :department)"
            )
            params["department"] = department.upper()

        if courses_taught:
            where_conditions.append(
                "EXISTS (SELECT 1 FROM professor_summaries_merged ps WHERE ps.professor_id = p.id AND ps.course_code = :courses_taught)"
            )
            params["courses_taught"] = courses_taught.upper()

        if min_rating:
            where_conditions.append("pst.overall_rating >= :min_rating")
            params["min_rating"] = min_rating

        where_clause = ""
        if where_conditions:
            where_clause = "WHERE " + " AND ".join(where_conditions)

        # Advanced search query
        search_query = text(f"""
            WITH professor_stats AS (
                SELECT 
                    ps.professor_id,
                    COUNT(DISTINCT ps.course_code) as total_courses,
                    -- The overall row (course_code NULL) already counts every
                    -- review; adding the per-course rows counted them twice.
                    COALESCE(
                        MAX(ps.total_reviews) FILTER (WHERE ps.course_code IS NULL),
                        SUM(ps.total_reviews)
                    ) as total_reviews,
                    p.avg_rating as overall_rating,
                    ARRAY_AGG(DISTINCT SUBSTRING(ps.course_code FROM '^[A-Z]+')) FILTER (WHERE ps.course_code IS NOT NULL) as departments,
                    ARRAY_AGG(DISTINCT ps.course_code) FILTER (WHERE ps.course_code IS NOT NULL) as courses_taught,
                    STRING_AGG(DISTINCT c.name, ', ') as course_titles
                FROM professor_summaries_merged ps
                LEFT JOIN courses c ON c.subject_id || c.course_number = ps.course_code
                JOIN professors_merged p ON ps.professor_id = p.id
                GROUP BY ps.professor_id, p.avg_rating
            ),
            would_take_again_stats AS (
                SELECT 
                    professor_id,
                    ROUND(
                        AVG(CASE WHEN would_take_again = 1 THEN 100.0 ELSE 0.0 END)::numeric, 
                        1
                    ) as would_take_again_percent
                FROM reviews_merged 
                WHERE would_take_again IS NOT NULL
                GROUP BY professor_id
            )
            SELECT 
                p.id,
                p.first_name || ' ' || p.last_name as name,
                p.first_name,
                p.last_name,
                COALESCE(pst.overall_rating, NULL) as overall_rating,
                COALESCE(pst.total_reviews, 0) as total_reviews,
                COALESCE(wta.would_take_again_percent, 0.0) as would_take_again_percent,
                COALESCE(pst.departments, ARRAY[]::text[]) as departments,
                COALESCE(pst.courses_taught, ARRAY[]::text[]) as courses_taught,
                COALESCE(pst.course_titles, '') as course_titles,
                COALESCE(pst.total_courses, 0) as total_courses
            FROM professors_merged p
            LEFT JOIN professor_stats pst ON p.id = pst.professor_id
            LEFT JOIN would_take_again_stats wta ON p.id = wta.professor_id
            {where_clause}
            ORDER BY pst.total_reviews DESC NULLS LAST, p.last_name, p.first_name
            LIMIT :limit OFFSET :skip
        """)

        result = db.execute(search_query, params)
        professors = []

        for row in result:
            professor_data = {
                "id": row.id,
                "name": row.name,
                "overall_rating": float(row.overall_rating)
                if row.overall_rating
                else None,
                "total_reviews": int(row.total_reviews) if row.total_reviews else 0,
                "would_take_again_percent": float(row.would_take_again_percent)
                if row.would_take_again_percent
                else 0.0,
                "departments": list(row.departments) if row.departments else [],
                "courses_taught": list(row.courses_taught)
                if row.courses_taught
                else [],
                "total_courses": int(row.total_courses) if row.total_courses else 0,
            }

            # Add course titles if available
            if row.course_titles:
                professor_data["course_titles"] = row.course_titles

            professors.append(professor_data)

        return {
            "professors": professors,
            "total_found": len(professors),
            "search_criteria": {
                "name": name,
                "department": department,
                "min_rating": min_rating,
                "courses_taught": courses_taught,
            },
        }

    except Exception as e:
        logger.error(f"Error in search_professors: {str(e)}")
        raise _db_error(e)


@app.get(
    "/instructors/search",
    summary="/instructors/search",
    description=(
        "Instructors teaching in recent terms whose name matches, including "
        "those with no review profile, with their courses and official grades. "
        "Used when a professor search finds no profile."
    ),
)
@limiter.limit("60/minute")
@cached(ttl=TTL_LONG)
async def search_instructors(
    request: Request,
    name: str = Query(..., min_length=2, max_length=80),
    limit: int = Query(8, ge=1, le=20),
    db: Session = Depends(get_db_session),
) -> Dict[str, Any]:
    from sqlalchemy import bindparam
    from ..core.instructor_search import (
        attach_grades, group_instructors, instructor_name_condition, to_json,
    )

    try:
        condition, params = instructor_name_condition(name)
        # The latest semester of every campus (term codes end in the campus).
        rows = db.execute(
            text(f"""
                WITH recent AS (
                    SELECT DISTINCT term_code FROM section_instructors
                    ORDER BY term_code DESC LIMIT 6
                )
                SELECT si.instructor_name, si.instructor_pidm, si.term_code,
                       s.dept, s.course_number, s.campus,
                       COALESCE(c.name, s.course_title) AS course_title
                FROM section_instructors si
                JOIN sections s ON s.id = si.section_id
                LEFT JOIN courses c
                  ON c.subject_id = s.dept AND c.course_number = s.course_number
                WHERE si.term_code IN (SELECT term_code FROM recent)
                  AND {condition}
                LIMIT 500
            """),
            params,
        ).fetchall()
        instructors = group_instructors(rows, name, limit)
        codes = sorted({code for person in instructors for code in person.courses})
        if codes:
            gpa_rows = db.execute(
                text("""
                    SELECT professor, dept, course_number, gpa, total_students,
                           grade_a, grade_b, grade_c, grade_d, grade_f
                    FROM gpa_data WHERE dept || course_number IN :codes
                """).bindparams(bindparam("codes", expanding=True)),
                {"codes": codes},
            ).fetchall()
            attach_grades(instructors, gpa_rows)
        term_codes = sorted({person.term_code for person in instructors if person.term_code})
        term_names = {}
        if term_codes:
            term_names = {
                row.term_code: row.term_desc
                for row in db.execute(
                    text("SELECT term_code, term_desc FROM terms WHERE term_code IN :codes")
                    .bindparams(bindparam("codes", expanding=True)),
                    {"codes": term_codes},
                ).fetchall()
            }
        return {"instructors": [to_json(person, term_names) for person in instructors]}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in search_instructors: {str(e)}")
        raise _db_error(e)


@app.get(
    "/professors/compare",
    responses={
        200: {
            "description": "👥 Professor Comparison Dashboard - Side-by-Side Faculty Analysis",
            "content": {
                "application/json": {
                    "example": [
                        {
                            "id": "prof123",
                            "name": "Dr. Sarah Johnson",
                            "overall_rating": 4.2,
                            "total_reviews": 45,
                            "would_take_again_percent": 78.5,
                            "courses": [
                                {
                                    "course_id": "CSCE121",
                                    "course_name": "Introduction to Programming",
                                    "reviews_count": 15,
                                    "avg_rating": 4.1,
                                },
                                {
                                    "course_id": "CSCE221",
                                    "course_name": "Data Structures",
                                    "reviews_count": 20,
                                    "avg_rating": 4.3,
                                },
                            ],
                            "departments": ["CSCE"],
                            "recent_reviews": [
                                {
                                    "id": "review456",
                                    "course_code": "CSCE121",
                                    "course_name": "Introduction to Programming",
                                    "review_text": "Great professor! Explains concepts clearly and is very helpful during office hours.",
                                    "overall_rating": 4.5,
                                    "would_take_again": True,
                                    "grade": "A",
                                    "review_date": "2024-05-15T00:00:00",
                                }
                            ],
                            "tag_frequencies": {"Clear": 15, "Helpful": 12, "Fair": 8},
                        },
                        {
                            "id": "prof456",
                            "name": "Dr. Michael Chen",
                            "overall_rating": 3.8,
                            "total_reviews": 32,
                            "would_take_again_percent": 65.0,
                            "courses": [
                                {
                                    "course_id": "MATH151",
                                    "course_name": "Engineering Mathematics I",
                                    "reviews_count": 18,
                                    "avg_rating": 3.7,
                                },
                                {
                                    "course_id": "MATH152",
                                    "course_name": "Engineering Mathematics II",
                                    "reviews_count": 14,
                                    "avg_rating": 3.9,
                                },
                            ],
                            "departments": ["MATH"],
                            "recent_reviews": [
                                {
                                    "id": "review789",
                                    "course_code": "MATH151",
                                    "course_name": "Engineering Mathematics I",
                                    "review_text": "Challenging but fair. Homework helps prepare for exams.",
                                    "overall_rating": 4.0,
                                    "would_take_again": True,
                                    "grade": "B+",
                                    "review_date": "2024-04-22T00:00:00",
                                    "tags": ["Challenging", "Fair", "Helpful"],
                                }
                            ],
                            "tag_frequencies": {
                                "Challenging": 10,
                                "Fair": 8,
                                "Clear": 6,
                            },
                        },
                    ],
                    "schema": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {
                                    "type": "string",
                                    "description": "Professor identifier",
                                },
                                "name": {
                                    "type": "string",
                                    "description": "Professor full name",
                                },
                                "overall_rating": {
                                    "type": "number",
                                    "description": "Average rating across all courses",
                                },
                                "total_reviews": {
                                    "type": "integer",
                                    "description": "Total student reviews",
                                },
                                "would_take_again_percent": {
                                    "type": "number",
                                    "description": "Student recommendation rate",
                                },
                                "courses": {
                                    "type": "array",
                                    "description": "Teaching portfolio with performance metrics",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "course_id": {
                                                "type": "string",
                                                "description": "Course identifier",
                                            },
                                            "course_name": {
                                                "type": "string",
                                                "description": "Course title",
                                            },
                                            "reviews_count": {
                                                "type": "integer",
                                                "description": "Reviews for this course",
                                            },
                                            "avg_rating": {
                                                "type": "number",
                                                "description": "Average rating for this course",
                                            },
                                        },
                                    },
                                },
                                "departments": {
                                    "type": "array",
                                    "items": {"type": "string"},
                                    "description": "Department affiliations",
                                },
                                "recent_reviews": {
                                    "type": "array",
                                    "description": "Latest student feedback",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "id": {
                                                "type": "string",
                                                "description": "Review ID",
                                            },
                                            "course_code": {
                                                "type": "string",
                                                "description": "Course code",
                                            },
                                            "course_name": {
                                                "type": "string",
                                                "description": "Course name",
                                            },
                                            "review_text": {
                                                "type": "string",
                                                "description": "Review content",
                                            },
                                            "overall_rating": {
                                                "type": "number",
                                                "description": "Review rating",
                                            },
                                            "would_take_again": {
                                                "type": "boolean",
                                                "description": "Recommendation",
                                            },
                                            "grade": {
                                                "type": "string",
                                                "description": "Grade received",
                                            },
                                            "review_date": {
                                                "type": "string",
                                                "description": "Review date",
                                            },
                                        },
                                    },
                                },
                                "tag_frequencies": {
                                    "type": "object",
                                    "description": "Common student feedback themes",
                                },
                            },
                        },
                    },
                }
            },
        },
        400: {
            "description": "❌ Bad Request - Invalid Professor Comparison Input",
            "content": {
                "application/json": {
                    "examples": {
                        "no_ids": {
                            "summary": "❌ No Professors Specified",
                            "description": "Request must include at least one professor ID",
                            "value": {"detail": "No professor IDs provided"},
                        },
                        "too_many_ids": {
                            "summary": "❌ Too Many Professors",
                            "description": "Maximum of 10 professors can be compared at once",
                            "value": {
                                "detail": "Too many professor IDs. Maximum 10 allowed."
                            },
                        },
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {
                                "type": "string",
                                "description": "Error description and resolution guidance",
                            }
                        },
                    },
                }
            },
        },
        404: {
            "description": "❌ Professors Not Found - Invalid Professor IDs",
            "content": {
                "application/json": {
                    "example": {
                        "detail": "No valid professors found for the provided IDs"
                    },
                    "schema": {
                        "type": "object",
                        "properties": {
                            "detail": {
                                "type": "string",
                                "description": "Error message explaining missing professors",
                            }
                        },
                    },
                }
            },
        },
    },
    summary="/professors/compare",
    description="Compare up to 10 professors side-by-side with ratings, courses taught, reviews, and tag frequencies. Query format: ?ids=prof1,prof2,prof3",
)
@limiter.limit("30/minute")
@cached(ttl=TTL_WEEK)  # 1 week cache
async def compare_professors(
    request: Request,
    ids: str = Query(
        ...,
        description="Comma-separated list of professor IDs (max 10)",
        examples=["prof123,prof456,prof789"],
    ),
    db: Session = Depends(get_db_session),
) -> List[Dict[str, Any]]:
    """
    Compare multiple professors by their IDs

    This endpoint allows you to fetch detailed information for multiple professors
    at once, enabling efficient comparison of professors across various metrics.

    **Features:**
    - Returns the same detailed structure as the individual professor endpoint
    - Supports up to 10 professors per request
    - Gracefully handles invalid professor IDs by skipping them
    - Includes professor ratings, courses taught, recent reviews, and statistics

    **Use Cases:**
    - Compare professors before course registration
    - Analyze teaching effectiveness across multiple instructors
    - Build professor comparison interfaces

    **Example Usage:**
    - `/professors/compare?ids=prof123,prof456`
    - `/professors/compare?ids=smith_j1,johnson_m2,davis_l3`
    """
    try:
        import re

        # Parse comma-separated professor IDs
        professor_ids = [pid.strip() for pid in ids.split(",") if pid.strip()]

        if not professor_ids:
            raise HTTPException(status_code=400, detail="No professor IDs provided")

        # Merged duplicate profiles are shown under their canonical id.
        professor_ids = list(
            dict.fromkeys(resolve_professor_id(db, pid) for pid in professor_ids)
        )

        if len(professor_ids) > 10:  # Reasonable limit to prevent abuse
            raise HTTPException(
                status_code=400, detail="Too many professor IDs. Maximum 10 allowed."
            )

        # BATCH 1: Get all professor basic info
        professors_query = text("""
            SELECT 
                p.id,
                p.first_name || ' ' || p.last_name as name,
                p.avg_rating
            FROM professors_merged p
            WHERE p.id = ANY(:professor_ids)
        """)
        professors_result = db.execute(
            professors_query, {"professor_ids": professor_ids}
        )
        prof_rows = {row.id: row for row in professors_result}

        if not prof_rows:
            raise HTTPException(
                status_code=404, detail="No valid professors found for the provided IDs"
            )

        # Use only the valid professor IDs
        valid_ids = list(prof_rows.keys())

        # BATCH 2: Get would_take_again for all professors
        wta_query = text("""
            SELECT 
                professor_id,
                ROUND(
                    AVG(CASE WHEN would_take_again = 1 THEN 100.0 ELSE 0.0 END)::numeric, 
                    1
                ) as would_take_again_percent
            FROM reviews_merged 
            WHERE professor_id = ANY(:professor_ids)
              AND would_take_again IS NOT NULL
            GROUP BY professor_id
        """)
        wta_result = db.execute(wta_query, {"professor_ids": valid_ids})
        wta_by_prof = {
            row.professor_id: float(row.would_take_again_percent)
            if row.would_take_again_percent
            else 0.0
            for row in wta_result
        }

        # BATCH 3: Get all courses and stats for all professors
        courses_query = text("""
            SELECT 
                ps.professor_id,
                ps.course_code as course_id,
                COALESCE(c.name, 'Course Title') as course_name,
                ps.total_reviews as reviews_count,
                -- This course's rating, not the professor's overall one.
                ps.avg_rating
            FROM professor_summaries_merged ps
            LEFT JOIN courses c ON c.subject_id || c.course_number = ps.course_code
            WHERE ps.professor_id = ANY(:professor_ids)
              AND ps.course_code IS NOT NULL
            ORDER BY ps.professor_id, ps.total_reviews DESC
        """)
        courses_result = db.execute(courses_query, {"professor_ids": valid_ids})

        courses_by_prof: Dict[str, List[Dict[str, Any]]] = {}
        depts_by_prof: Dict[str, set[str]] = {}
        total_reviews_by_prof = {}
        for row in courses_result:
            if row.professor_id not in courses_by_prof:
                courses_by_prof[row.professor_id] = []
                depts_by_prof[row.professor_id] = set()
                total_reviews_by_prof[row.professor_id] = 0
            courses_by_prof[row.professor_id].append(
                {
                    "course_id": row.course_id,
                    "course_name": row.course_name,
                    "reviews_count": int(row.reviews_count) if row.reviews_count else 0,
                    "avg_rating": float(row.avg_rating) if row.avg_rating else None,
                }
            )
            total_reviews_by_prof[row.professor_id] += (
                int(row.reviews_count) if row.reviews_count else 0
            )
            dept_match = re.match(r"^([A-Z]+)", row.course_id or "")
            if dept_match:
                depts_by_prof[row.professor_id].add(dept_match.group(1))

        # BATCH 4: Get overall summaries for all professors
        summary_query = text("""
            SELECT 
                ps.professor_id,
                ps.overall_sentiment,
                ps.strengths,
                ps.complaints,
                ps.consistency,
                ps.confidence
            FROM professor_summaries_merged ps
            WHERE ps.professor_id = ANY(:professor_ids)
              AND ps.course_code IS NULL
        """)
        summary_result = db.execute(summary_query, {"professor_ids": valid_ids})
        summary_by_prof = {row.professor_id: row for row in summary_result}

        # BATCH 5: Get recent reviews for all professors (top 5 each)
        reviews_query = text("""
            WITH ranked_reviews AS (
                SELECT 
                    r.professor_id,
                    r.id,
                    r.review_text,
                    r.clarity_rating,
                    r.difficulty_rating,
                    r.helpful_rating,
                    r.would_take_again,
                    r.grade,
                    r.review_date,
                    r.course_code,
                    r.rating_tags,
                    COALESCE(c.name, 'Course') as course_name,
                    ROW_NUMBER() OVER (PARTITION BY r.professor_id ORDER BY r.review_date DESC) as rn
                FROM reviews_merged r
                LEFT JOIN courses c ON c.subject_id || c.course_number = r.course_code
                WHERE r.professor_id = ANY(:professor_ids)
                  AND r.review_text IS NOT NULL
                  AND r.review_text != ''
            )
            SELECT * FROM ranked_reviews WHERE rn <= 5
            ORDER BY professor_id, rn
        """)
        reviews_result = db.execute(reviews_query, {"professor_ids": valid_ids})

        reviews_by_prof: Dict[str, List[Dict[str, Any]]] = {}
        for review in reviews_result:
            if review.professor_id not in reviews_by_prof:
                reviews_by_prof[review.professor_id] = []

            overall_rating = _review_quality(review)

            tags = []
            if review.rating_tags:
                try:
                    tags = (
                        json.loads(review.rating_tags)
                        if isinstance(review.rating_tags, str)
                        else review.rating_tags
                    )
                except Exception:
                    tags = []

            reviews_by_prof[review.professor_id].append(
                {
                    "id": review.id,
                    "course_code": review.course_code,
                    "course_name": review.course_name,
                    "review_text": review.review_text,
                    "overall_rating": overall_rating,
                    "would_take_again": review.would_take_again == 1
                    if review.would_take_again is not None
                    else None,
                    "grade": review.grade,
                    "review_date": review.review_date.isoformat()
                    if review.review_date
                    else None,
                    "tags": tags,
                }
            )

        # Build response from pre-fetched data
        professor_profiles = []
        for prof_id in professor_ids:  # Maintain original order
            if prof_id not in prof_rows:
                continue

            prof = prof_rows[prof_id]
            summary = summary_by_prof.get(prof_id)

            professor_profiles.append(
                {
                    "id": prof_id,
                    "name": prof.name,
                    "overall_rating": float(prof.avg_rating)
                    if prof.avg_rating
                    else None,
                    "total_reviews": total_reviews_by_prof.get(prof_id, 0),
                    "would_take_again_percent": wta_by_prof.get(prof_id, 0.0),
                    "courses": courses_by_prof.get(prof_id, []),
                    "departments": list(depts_by_prof.get(prof_id, [])),
                    "recent_reviews": reviews_by_prof.get(prof_id, []),
                    "overallSummary": {
                        "sentiment": summary.overall_sentiment if summary else None,
                        "strengths": list(summary.strengths)
                        if summary and summary.strengths
                        else [],
                        "complaints": list(summary.complaints)
                        if summary and summary.complaints
                        else [],
                        "consistency": summary.consistency if summary else None,
                        "confidence": float(summary.confidence)
                        if summary and summary.confidence
                        else None,
                    }
                    if summary
                    else None,
                }
            )

        if not professor_profiles:
            raise HTTPException(
                status_code=404, detail="No valid professors found for the provided IDs"
            )

        return professor_profiles

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in compare_professors: {str(e)}")
        raise _db_error(e)


# if __name__ == "__main__":
#     import uvicorn
#     uvicorn.run(app, host="0.0.0.0", port=8000)


# Cache management endpoints
@app.get(
    "/cache/status",
    responses={
        200: {
            "description": "Cache status and statistics",
            "content": {
                "application/json": {
                    "example": {
                        "status": "connected",
                        "cached_endpoints": 15,
                        "used_memory": "1.5M",
                    }
                }
            },
        }
    },
    summary="/cache/status",
    description="Returns Redis cache status and statistics.",
    tags=["Admin"],
)
async def cache_status() -> Dict[str, Any]:
    """Get cache status and statistics."""
    return await get_cache_stats()


@app.delete(
    "/cache/clear",
    responses={
        200: {
            "description": "Cache cleared successfully",
            "content": {
                "application/json": {
                    "example": {"message": "Cache cleared", "keys_deleted": 15}
                }
            },
        },
        401: {"description": "Missing or invalid X-Admin-Key header"},
        503: {"description": "ADMIN_API_KEY is not configured"},
    },
    summary="/cache/clear",
    description="Clear all cached API responses. Requires the X-Admin-Key header. Use with caution.",
    tags=["Admin"],
    dependencies=[Depends(require_admin_key)],
)
@limiter.limit("5/minute")
async def cache_clear(request: Request) -> Dict[str, Any]:
    """Clear all cached API responses."""
    deleted = await clear_all_cache()
    return {"message": "Cache cleared", "keys_deleted": deleted}


# Force reload for UCC stats update
app.include_router(users_router)
app.include_router(discover_router)
app.include_router(professors_router)
app.include_router(prereqs_router)
app.include_router(planner_router)
app.include_router(admin_router)
app.include_router(admin_jobs_router)
app.include_router(admin_monitoring_router)
app.include_router(admin_cache_router)
app.include_router(admin_hidden_router)
app.include_router(admin_links_router)
