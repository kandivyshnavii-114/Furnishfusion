
from __future__ import annotations
import boto3
import argparse
import base64
import copy
import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    Response,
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
# ---------------- AWS CONNECTION ----------------
REGION = os.environ.get("AWS_REGION", "ap-south-1")

dynamodb = boto3.resource('dynamodb', region_name=REGION)
sns = boto3.client('sns', region_name=REGION)

users_table = dynamodb.Table('FurnishFusion_Users')
products_table = dynamodb.Table('FurnishFusion_Products')
cart_table = dynamodb.Table('FurnishFusion_Cart')
orders_table = dynamodb.Table('FurnishFusion_Orders')
SNS_TOPIC_ARN =" arn:aws:sns:ap-southeast-2:736681843439:FurnishFusion"
# Load .env if python-dotenv is installed (optional for beginner setups)
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# Graceful Boto3 import so beginners can inspect/test locally before installing AWS SDK
try:
    import boto3
    from boto3.dynamodb.conditions import Key
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:
    boto3 = None
    Key = None
    BotoCoreError = Exception
    ClientError = Exception
    NoCredentialsError = Exception
    BOTO3_AVAILABLE = False

# Optional urllib for EC2 IMDSv2 metadata lookup
import urllib.request


# ---------------------------------------------------------------------------
# Application & AWS Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
LOCAL_DB_FILE = BASE_DIR / "furnishfusion_local_db.json"
MEDIA_BUNDLE_FILE = BASE_DIR / "furnishfusion_media.json"

def _load_media_store() -> dict[str, bytes]:
    if not MEDIA_BUNDLE_FILE.exists():
        return {}
    try:
        raw = json.loads(MEDIA_BUNDLE_FILE.read_text(encoding="utf-8-sig"))
        return {k: base64.b64decode(v) for k, v in raw.items()}
    except Exception:
        return {}

MEDIA_STORE: dict[str, bytes] = _load_media_store()

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
STORAGE_MODE = os.environ.get("STORAGE_MODE", "auto").strip().lower()  # auto | dynamodb | local

USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "FurnishFusion_Users")
PRODUCTS_TABLE_NAME = os.environ.get("DYNAMODB_PRODUCTS_TABLE", "FurnishFusion_Products")
CART_TABLE_NAME = os.environ.get("DYNAMODB_CART_TABLE", "FurnishFusion_Cart")
ORDERS_TABLE_NAME = os.environ.get("DYNAMODB_ORDERS_TABLE", "FurnishFusion_Orders")

SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
S3_BUCKET_NAME = os.environ.get("S3_BUCKET_NAME", "").strip()
LAMBDA_CONFIRM_FUNCTION = os.environ.get("LAMBDA_CONFIRM_FUNCTION", "").strip()
SES_SENDER_EMAIL = os.environ.get("SES_SENDER_EMAIL", "").strip()

CATEGORIES = [
    "Living Room",
    "Bedroom",
    "Dining",
    "Workspace",
    "Lighting & Decor",
]

COLLECTIONS = [
    "Nordic Oak",
    "Velvet Luxe",
    "Atelier Brass",
    "Minimalist Slate",
]

COLOR_FAMILIES = [
    "Green & Sage",
    "Blue & Navy",
    "Terracotta & Rose",
    "Yellow & Brass",
    "Wood & Cognac",
    "Ivory & Neutral",
    "Charcoal & Espresso",
]

ORDER_STATUSES = [
    "Confirmed",
    "Processing",
    "Shipped",
    "Delivered",
    "Cancelled",
]

app = Flask(__name__, template_folder="templates", static_folder=None)
app.secret_key = os.environ.get(
    "FLASK_SECRET_KEY", "furnishfusion-dev-secret-change-in-production"
)
# Trust ELB / ALB reverse proxy headers when deployed on AWS EC2
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_port=1)


# ---------------------------------------------------------------------------
# Starter Catalog & Demo Accounts (for instant usability & DynamoDB seeding)
# ---------------------------------------------------------------------------

SEED_PRODUCTS: list[dict[str, Any]] = [
    {
        "product_id": "ff-sofa-001",
        "name": "Oslo Velvet 3-Seater Sofa",
        "category": "Living Room",
        "collection": "Velvet Luxe",
        "material": "Performance Velvet & Solid Oak",
        "dimensions": "220 x 92 x 82 cm",
        "color": "Emerald Green",
        "color_family": "Green & Sage",
        "color_options": [
            {"name": "Emerald Green", "hex": "#1B5E4A", "family": "Green & Sage", "image_url": "/media/sofa_emerald"},
            {"name": "Warm Ivory", "hex": "#EAE3D5", "family": "Ivory & Neutral", "image_url": "https://images.unsplash.com/photo-1565182999561-18d7dc61c393?auto=format&fit=crop&w=900&q=80"},
            {"name": "Cognac Brown", "hex": "#8B5A3C", "family": "Wood & Cognac", "image_url": "https://images.unsplash.com/photo-1567767292278-a4f21aa2d36e?auto=format&fit=crop&w=900&q=80"},
            {"name": "Charcoal Slate", "hex": "#36393F", "family": "Charcoal & Espresso", "image_url": "https://images.unsplash.com/photo-1550254478-ead40cc54513?auto=format&fit=crop&w=900&q=80"},
        ],
        "price": 1299.00,
        "stock": 14,
        "rating": 4.9,
        "featured": True,
        "image_url": "/media/sofa_emerald",
        "description": (
            "Deep-seated Scandinavian lounge sofa upholstered in stain-resistant jewel velvet "
            "over a kiln-dried solid white oak frame with high-resilience feather-blend cushions."
        ),
    },
    {
        "product_id": "ff-chair-002",
        "name": "Copenhagen Boucle Swivel Chair",
        "category": "Living Room",
        "collection": "Velvet Luxe",
        "material": "Textured Boucle & Brushed Bronze",
        "dimensions": "82 x 84 x 76 cm",
        "color": "Peacock Teal",
        "color_family": "Blue & Navy",
        "color_options": [
            {"name": "Peacock Teal", "hex": "#15616D", "family": "Blue & Navy", "image_url": "/media/armchair_teal"},
            {"name": "Terracotta Clay", "hex": "#C45B3B", "family": "Terracotta & Rose"},
            {"name": "Mustard Ochre", "hex": "#D49B27", "family": "Yellow & Brass"},
            {"name": "Pearl Cream", "hex": "#ECE7DF", "family": "Ivory & Neutral"},
        ],
        "price": 649.00,
        "stock": 22,
        "rating": 4.9,
        "featured": True,
        "image_url": "/media/armchair_teal",
        "description": (
            "Sculptural 360-degree swivel lounge chair wrapped in plush boucle upholstery "
            "over a weighted brushed bronze base for living rooms and reading corners."
        ),
    },
    {
        "product_id": "ff-table-003",
        "name": "Koto Fluted Walnut Coffee Table",
        "category": "Living Room",
        "collection": "Atelier Brass",
        "material": "American Walnut & Honed Travertine",
        "dimensions": "125 x 65 x 38 cm",
        "color": "Warm Walnut",
        "color_family": "Wood & Cognac",
        "color_options": [
            {"name": "Warm Walnut", "hex": "#6E4730", "family": "Wood & Cognac", "image_url": "/media/coffee_table_walnut"},
            {"name": "Smoked Espresso", "hex": "#3D2B22", "family": "Charcoal & Espresso"},
            {"name": "Natural Oak", "hex": "#C49E71", "family": "Wood & Cognac"},
            {"name": "Travertine Ivory", "hex": "#E6DDD0", "family": "Ivory & Neutral"},
        ],
        "price": 680.00,
        "stock": 9,
        "rating": 4.8,
        "featured": True,
        "image_url": "/media/coffee_table_walnut",
        "description": (
            "Architectural low-profile coffee table pairing an organic oval honed travertine top "
            "with fluted solid American walnut cylindrical bases."
        ),
    },
    {
        "product_id": "ff-bed-004",
        "name": "Aarhus Upholstered Platform Bed",
        "category": "Bedroom",
        "collection": "Nordic Oak",
        "material": "Belgian Linen & Solid White Oak",
        "dimensions": "215 x 175 x 106 cm (Queen)",
        "color": "Warm Ivory",
        "color_family": "Ivory & Neutral",
        "color_options": [
            {"name": "Warm Ivory", "hex": "#EFEAE1", "family": "Ivory & Neutral", "image_url": "https://images.unsplash.com/photo-1646838116343-1fd356d7e4e8?auto=format&fit=crop&w=900&q=80"},
            {"name": "Sage Linen", "hex": "#6E856B", "family": "Green & Sage"},
            {"name": "Midnight Navy", "hex": "#1E324F", "family": "Blue & Navy"},
            {"name": "Terracotta Clay", "hex": "#B85C38", "family": "Terracotta & Rose"},
        ],
        "price": 1450.00,
        "stock": 7,
        "rating": 4.9,
        "featured": True,
        "image_url": "https://images.unsplash.com/photo-1646838116343-1fd356d7e4e8?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Softly padded linen headboard set atop a whisper-quiet solid oak "
            "slatted platform frame—no box spring required."
        ),
    },
    {
        "product_id": "ff-night-005",
        "name": "Kyoto Cane 2-Drawer Nightstand",
        "category": "Bedroom",
        "collection": "Nordic Oak",
        "material": "Honey Ash Wood & Natural Rattan",
        "dimensions": "52 x 42 x 56 cm",
        "color": "Honey Ash",
        "color_family": "Wood & Cognac",
        "color_options": [
            {"name": "Honey Ash", "hex": "#C8945C", "family": "Wood & Cognac", "image_url": "/media/nightstand_honey"},
            {"name": "Dark Walnut", "hex": "#5E3E29", "family": "Wood & Cognac"},
            {"name": "Matte Charcoal", "hex": "#333538", "family": "Charcoal & Espresso"},
            {"name": "Sage Ash", "hex": "#7D917B", "family": "Green & Sage"},
        ],
        "price": 329.00,
        "stock": 18,
        "rating": 4.7,
        "featured": False,
        "image_url": "/media/nightstand_honey",
        "description": (
            "Airy woven rattan cane drawer fronts paired with brushed brass knobs and soft-close glides "
            "for bedside essentials and uncluttered mornings."
        ),
    },
    {
        "product_id": "ff-dresser-006",
        "name": "Bergen 6-Drawer Wide Dresser",
        "category": "Bedroom",
        "collection": "Minimalist Slate",
        "material": "Lacquered Hardwood & Satin Brass",
        "dimensions": "160 x 48 x 82 cm",
        "color": "Midnight Navy",
        "color_family": "Blue & Navy",
        "color_options": [
            {"name": "Midnight Navy", "hex": "#1C2E4A", "family": "Blue & Navy", "image_url": "/media/dresser_navy"},
            {"name": "Forest Olive", "hex": "#385241", "family": "Green & Sage"},
            {"name": "Warm Espresso", "hex": "#433227", "family": "Charcoal & Espresso"},
            {"name": "Dusty Rose", "hex": "#C58989", "family": "Terracotta & Rose"},
        ],
        "price": 1090.00,
        "stock": 5,
        "rating": 4.8,
        "featured": True,
        "image_url": "/media/dresser_navy",
        "description": (
            "Statement six-drawer bedroom dresser finished in satin midnight navy lacquer "
            "with solid brushed brass pulls and anti-tip wall anchor hardware."
        ),
    },
    {
        "product_id": "ff-dining-007",
        "name": "Verona Solid Walnut Dining Table",
        "category": "Dining",
        "collection": "Nordic Oak",
        "material": "Solid European Oak & Walnut",
        "dimensions": "180-240 x 95 x 75 cm",
        "color": "Natural Walnut",
        "color_family": "Wood & Cognac",
        "color_options": [
            {"name": "Natural Walnut", "hex": "#7A5236", "family": "Wood & Cognac", "image_url": "https://images.unsplash.com/photo-1615870216515-4f6a87c87fec?auto=format&fit=crop&w=900&q=80"},
            {"name": "Honey Oak", "hex": "#C49762", "family": "Wood & Cognac"},
            {"name": "Bleached Ash", "hex": "#D9CCB9", "family": "Ivory & Neutral"},
            {"name": "Ebony Stain", "hex": "#292524", "family": "Charcoal & Espresso"},
        ],
        "price": 1590.00,
        "stock": 6,
        "rating": 4.9,
        "featured": True,
        "image_url": "https://images.unsplash.com/photo-1615870216515-4f6a87c87fec?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Butterfly-leaf dining table that smoothly expands from six to ten guests, "
            "finished in matte plant-based oil for everyday spill protection."
        ),
    },
    {
        "product_id": "ff-dchair-008",
        "name": "Milan Wishbone Velvet Dining Chairs (Set of 2)",
        "category": "Dining",
        "collection": "Atelier Brass",
        "material": "Beechwood & Performance Velvet",
        "dimensions": "55 x 51 x 76 cm",
        "color": "Cobalt Blue",
        "color_family": "Blue & Navy",
        "color_options": [
            {"name": "Cobalt Blue", "hex": "#1E4D8C", "family": "Blue & Navy", "image_url": "/media/dining_chair_cobalt"},
            {"name": "Emerald Velvet", "hex": "#1F634D", "family": "Green & Sage"},
            {"name": "Burnt Sienna", "hex": "#B64E2E", "family": "Terracotta & Rose"},
            {"name": "Warm Sand", "hex": "#D6C5AD", "family": "Ivory & Neutral", "image_url": "https://images.unsplash.com/photo-1598300188992-fb5c3408c9a5?auto=format&fit=crop&w=900&q=80"},
        ],
        "price": 460.00,
        "stock": 28,
        "rating": 4.8,
        "featured": True,
        "image_url": "/media/dining_chair_cobalt",
        "description": (
            "Steam-bent solid beechwood backrest paired with vibrant cobalt velvet cushioning "
            "engineered for multi-hour dinner conversation comfort."
        ),
    },
    {
        "product_id": "ff-desk-009",
        "name": "Studio Modular Standing Desk",
        "category": "Workspace",
        "collection": "Minimalist Slate",
        "material": "American Walnut & Powder-Coated Steel",
        "dimensions": "150 x 75 x 65-125 cm",
        "color": "Walnut & Slate",
        "color_family": "Wood & Cognac",
        "color_options": [
            {"name": "Walnut & Slate", "hex": "#6E4A32", "family": "Wood & Cognac", "image_url": "https://images.unsplash.com/photo-1766330977451-de1b64b5e641?auto=format&fit=crop&w=900&q=80"},
            {"name": "Matte Black", "hex": "#232528", "family": "Charcoal & Espresso"},
            {"name": "Nordic Birch", "hex": "#D8C3A5", "family": "Ivory & Neutral"},
            {"name": "Sage Ash", "hex": "#657A67", "family": "Green & Sage"},
        ],
        "price": 790.00,
        "stock": 15,
        "rating": 4.8,
        "featured": True,
        "image_url": "https://images.unsplash.com/photo-1766330977451-de1b64b5e641?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Dual-motor whisper-quiet sit-stand desk with integrated cable trough, "
            "memory height presets, and beveled walnut desktop."
        ),
    },
    {
        "product_id": "ff-erchair-010",
        "name": "Aether Executive Studio Chair",
        "category": "Workspace",
        "collection": "Minimalist Slate",
        "material": "Saddle Leather & Brushed Aluminum",
        "dimensions": "66 x 64 x 102 cm",
        "color": "Graphite & Oak",
        "color_family": "Charcoal & Espresso",
        "color_options": [
            {"name": "Graphite & Oak", "hex": "#3E4247", "family": "Charcoal & Espresso", "image_url": "https://images.unsplash.com/photo-1767277680055-34f1eeec0c26?auto=format&fit=crop&w=900&q=80"},
            {"name": "Mustard Ochre", "hex": "#C98E24", "family": "Yellow & Brass"},
            {"name": "Terracotta", "hex": "#BC5838", "family": "Terracotta & Rose"},
            {"name": "Ocean Teal", "hex": "#226873", "family": "Blue & Navy"},
        ],
        "price": 620.00,
        "stock": 19,
        "rating": 4.8,
        "featured": False,
        "image_url": "https://images.unsplash.com/photo-1767277680055-34f1eeec0c26?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Dynamic lumbar support, 4D adjustable armrests, and synchronized tilt "
            "mechanism tailored for full-day studio and remote work."
        ),
    },
    {
        "product_id": "ff-lamp-011",
        "name": "Solstice Brass Arc Floor Lamp",
        "category": "Lighting & Decor",
        "collection": "Atelier Brass",
        "material": "Aged Brass & Carrara Marble",
        "dimensions": "42 x 110 x 205 cm",
        "color": "Antique Brass",
        "color_family": "Yellow & Brass",
        "color_options": [
            {"name": "Antique Brass", "hex": "#C29545", "family": "Yellow & Brass", "image_url": "https://images.unsplash.com/photo-1507473885765-e6ed057f782c?auto=format&fit=crop&w=900&q=80"},
            {"name": "Champagne Gold", "hex": "#D6B87A", "family": "Yellow & Brass"},
            {"name": "Matte Bronze", "hex": "#4B3F35", "family": "Charcoal & Espresso"},
            {"name": "Brushed Nickel", "hex": "#A7ACB2", "family": "Ivory & Neutral"},
        ],
        "price": 385.00,
        "stock": 12,
        "rating": 4.9,
        "featured": True,
        "image_url": "https://images.unsplash.com/photo-1507473885765-e6ed057f782c?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Sweeping architectural brass arc anchored by a solid stone base "
            "with warm 2700K dimmable ambient illumination."
        ),
    },
    {
        "product_id": "ff-shelf-012",
        "name": "Vesper Sculptural Bookshelf & Decor",
        "category": "Lighting & Decor",
        "collection": "Velvet Luxe",
        "material": "Satin Brass & Warm Timber",
        "dimensions": "100 x 36 x 185 cm",
        "color": "Champagne Brass",
        "color_family": "Yellow & Brass",
        "color_options": [
            {"name": "Champagne Brass", "hex": "#C9A45C", "family": "Yellow & Brass", "image_url": "https://images.unsplash.com/photo-1702226632131-076a24d03c13?auto=format&fit=crop&w=900&q=80"},
            {"name": "Dusty Rose", "hex": "#C47B7B", "family": "Terracotta & Rose"},
            {"name": "Forest Bronze", "hex": "#3E5544", "family": "Green & Sage"},
            {"name": "Matte Noir", "hex": "#262626", "family": "Charcoal & Espresso"},
        ],
        "price": 840.00,
        "stock": 8,
        "rating": 4.7,
        "featured": False,
        "image_url": "https://images.unsplash.com/photo-1702226632131-076a24d03c13?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Five-tier asymmetrical display etagere balancing slender satin brass frames "
            "with floating architectural shelves."
        ),
    },
    {
        "product_id": "ff-sofa-013",
        "name": "Soho Cognac Leather Sectional",
        "category": "Living Room",
        "collection": "Atelier Brass",
        "material": "Full-Grain Italian Leather & Walnut",
        "dimensions": "255 x 102 x 80 cm",
        "color": "Cognac Tan",
        "color_family": "Wood & Cognac",
        "color_options": [
            {"name": "Cognac Tan", "hex": "#9E5C34", "family": "Wood & Cognac", "image_url": "https://images.unsplash.com/photo-1567767292278-a4f21aa2d36e?auto=format&fit=crop&w=900&q=80"},
            {"name": "Emerald Velvet", "hex": "#1B5E4A", "family": "Green & Sage", "image_url": "/media/sofa_emerald"},
            {"name": "Alabaster Linen", "hex": "#EDE8DF", "family": "Ivory & Neutral", "image_url": "https://images.unsplash.com/photo-1565182999561-18d7dc61c393?auto=format&fit=crop&w=900&q=80"},
            {"name": "Espresso Hide", "hex": "#4C3223", "family": "Charcoal & Espresso"},
        ],
        "price": 1890.00,
        "stock": 6,
        "rating": 4.9,
        "featured": True,
        "image_url": "https://images.unsplash.com/photo-1567767292278-a4f21aa2d36e?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Loft-inspired modular sofa wrapped in supple cognac upholstery that develops "
            "a rich patina over years of everyday lounging."
        ),
    },
    {
        "product_id": "ff-chair-014",
        "name": "Sienna Curved Lounge Armchair",
        "category": "Living Room",
        "collection": "Velvet Luxe",
        "material": "Brushed Linen & Smoked Oak",
        "dimensions": "78 x 82 x 79 cm",
        "color": "Terracotta Rose",
        "color_family": "Terracotta & Rose",
        "color_options": [
            {"name": "Terracotta Rose", "hex": "#BF5B3B", "family": "Terracotta & Rose", "image_url": "https://images.unsplash.com/photo-1551215717-8bc8cfe833ee?auto=format&fit=crop&w=900&q=80"},
            {"name": "Peacock Teal", "hex": "#15616D", "family": "Blue & Navy", "image_url": "/media/armchair_teal"},
            {"name": "Saffron Gold", "hex": "#D1982E", "family": "Yellow & Brass"},
            {"name": "Blush Velvet", "hex": "#D48A8A", "family": "Terracotta & Rose"},
        ],
        "price": 580.00,
        "stock": 14,
        "rating": 4.8,
        "featured": False,
        "image_url": "https://images.unsplash.com/photo-1551215717-8bc8cfe833ee?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Embracing curved silhouette tailored for conversation areas, pairing tactile upholstery "
            "with solid architectural wood joinery."
        ),
    },
    {
        "product_id": "ff-sofa-015",
        "name": "Alabaster Cloud Modular Sofa",
        "category": "Living Room",
        "collection": "Nordic Oak",
        "material": "Organic Cotton Boucle & Beech",
        "dimensions": "235 x 98 x 80 cm",
        "color": "Chalk Ivory",
        "color_family": "Ivory & Neutral",
        "color_options": [
            {"name": "Chalk Ivory", "hex": "#F1ECE3", "family": "Ivory & Neutral", "image_url": "https://images.unsplash.com/photo-1565182999561-18d7dc61c393?auto=format&fit=crop&w=900&q=80"},
            {"name": "Sage Mist", "hex": "#7E947B", "family": "Green & Sage", "image_url": "/media/sofa_emerald"},
            {"name": "Slate Charcoal", "hex": "#3B3E44", "family": "Charcoal & Espresso", "image_url": "https://images.unsplash.com/photo-1550254478-ead40cc54513?auto=format&fit=crop&w=900&q=80"},
            {"name": "Terracotta Clay", "hex": "#BA5C3D", "family": "Terracotta & Rose"},
        ],
        "price": 1620.00,
        "stock": 10,
        "rating": 4.9,
        "featured": False,
        "image_url": "https://images.unsplash.com/photo-1565182999561-18d7dc61c393?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Generous cloud-soft cushions with washable slipcovers in crisp chalk ivory "
            "and serene mineral-dyed color options."
        ),
    },
    {
        "product_id": "ff-dchair-016",
        "name": "Nordic Sculpted Accent Chair",
        "category": "Dining",
        "collection": "Minimalist Slate",
        "material": "Molded Shell & Solid Oak Legs",
        "dimensions": "56 x 54 x 78 cm",
        "color": "Blush Sand",
        "color_family": "Terracotta & Rose",
        "color_options": [
            {"name": "Blush Sand", "hex": "#D7A69E", "family": "Terracotta & Rose", "image_url": "https://images.unsplash.com/photo-1598300188992-fb5c3408c9a5?auto=format&fit=crop&w=900&q=80"},
            {"name": "Cobalt Blue", "hex": "#1E4D8C", "family": "Blue & Navy", "image_url": "/media/dining_chair_cobalt"},
            {"name": "Mustard Ochre", "hex": "#CFA036", "family": "Yellow & Brass"},
            {"name": "Forest Pine", "hex": "#2E5240", "family": "Green & Sage"},
        ],
        "price": 340.00,
        "stock": 24,
        "rating": 4.7,
        "featured": False,
        "image_url": "https://images.unsplash.com/photo-1598300188992-fb5c3408c9a5?auto=format&fit=crop&w=900&q=80",
        "description": (
            "Lightweight contoured dining and accent chair available in joyful matte shades "
            "to brighten minimalist dining tables."
        ),
    },
]


def _default_local_db() -> dict[str, Any]:
    """Create initial local database state for offline/first-run usability."""
    now = utc_now_iso()
    products = {}
    for item in SEED_PRODUCTS:
        p = copy.deepcopy(item)
        p["created_at"] = now
        products[p["product_id"]] = p

    users = {
        "admin@furnishfusion.com": {
            "email": "admin@furnishfusion.com",
            "user_id": "usr-admin-001",
            "full_name": "FurnishFusion Curator",
            "password_hash": generate_password_hash("Admin@123"),
            "role": "admin",
            "phone": "+1-555-0100",
            "created_at": now,
        },
        "alex@furnishfusion.com": {
            "email": "alex@furnishfusion.com",
            "user_id": "usr-cust-001",
            "full_name": "Alex Rivera",
            "password_hash": generate_password_hash("Customer@123"),
            "role": "customer",
            "phone": "+1-555-0142",
            "created_at": now,
        },
    }
    return {
        "users": users,
        "products": products,
        "carts": {},
        "orders": {},
        "notifications": [],
    }


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_dynamo_value(val: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(val, float):
        return Decimal(str(round(val, 2)))
    if isinstance(val, dict):
        return {k: to_dynamo_value(v) for k, v in val.items()}
    if isinstance(val, list):
        return [to_dynamo_value(v) for v in val]
    return val


def from_dynamo_value(val: Any) -> Any:
    """Recursively convert DynamoDB Decimal values back to float/int."""
    if isinstance(val, Decimal):
        if val % 1 == 0:
            return int(val)
        return float(val)
    if isinstance(val, dict):
        return {k: from_dynamo_value(v) for k, v in val.items()}
    if isinstance(val, list):
        return [from_dynamo_value(v) for v in val]
    return val


# ---------------------------------------------------------------------------
# AWS Service Layer (DynamoDB, SNS, IAM/STS, EC2, S3/Lambda/SES hooks)
# ---------------------------------------------------------------------------


class AWSServiceManager:
    """Manages Boto3 clients/resources with graceful local fallback."""

    def __init__(self) -> None:
        self.mode = "local"
        self.init_error: str | None = None
        self.dynamodb = None
        self.sns_client = None
        self.sts_client = None
        self.s3_client = None
        self.lambda_client = None
        self.ses_client = None

        self.users_table = None
        self.products_table = None
        self.cart_table = None
        self.orders_table = None

        self._initialize()

    def _initialize(self) -> None:
        if STORAGE_MODE == "local":
            self.mode = "local"
            self.init_error = "Configured with STORAGE_MODE=local"
            self._ensure_local_db()
            return

        if not BOTO3_AVAILABLE:
            self.mode = "local"
            self.init_error = "boto3 is not installed; running in local fallback mode."
            self._ensure_local_db()
            return

        try:
            self.dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
            self.sns_client = boto3.client("sns", region_name=AWS_REGION)
            self.sts_client = boto3.client("sts", region_name=AWS_REGION)
            self.s3_client = boto3.client("s3", region_name=AWS_REGION)
            self.lambda_client = boto3.client("lambda", region_name=AWS_REGION)
            self.ses_client = boto3.client("ses", region_name=AWS_REGION)

            self.users_table = self.dynamodb.Table(USERS_TABLE_NAME)
            self.products_table = self.dynamodb.Table(PRODUCTS_TABLE_NAME)
            self.cart_table = self.dynamodb.Table(CART_TABLE_NAME)
            self.orders_table = self.dynamodb.Table(ORDERS_TABLE_NAME)

            # Verify IAM credentials and DynamoDB table availability
            self.sts_client.get_caller_identity()
            for tbl in (
                self.users_table,
                self.products_table,
                self.cart_table,
                self.orders_table,
            ):
                _ = tbl.table_status

            self.mode = "dynamodb"
            self.init_error = None
        except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
            if STORAGE_MODE == "dynamodb":
                raise RuntimeError(
                    f"STORAGE_MODE=dynamodb requested, but AWS initialization failed: {exc}"
                ) from exc
            self.mode = "local"
            self.init_error = str(exc)
            self._ensure_local_db()

    # -- Local JSON store helpers --
    def _ensure_local_db(self) -> dict[str, Any]:
        if not LOCAL_DB_FILE.exists():
            data = _default_local_db()
            self._save_local_db(data)
            return data
        data = self._load_local_db()
        # Upgrade legacy SVG-only seed items to realistic photos & colorways
        products = data.setdefault("products", {})
        changed = False
        now = utc_now_iso()
        for item in SEED_PRODUCTS:
            pid = item["product_id"]
            existing = products.get(pid)
            if not existing:
                rec = copy.deepcopy(item)
                rec["created_at"] = now
                products[pid] = rec
                changed = True
            elif str(existing.get("image_url", "")).startswith("svg:") or "color_options" not in existing:
                rec = copy.deepcopy(item)
                rec["stock"] = existing.get("stock", item["stock"])
                rec["created_at"] = existing.get("created_at", now)
                products[pid] = rec
                changed = True
        if changed:
            self._save_local_db(data)
        return data

    def _load_local_db(self) -> dict[str, Any]:
        if not LOCAL_DB_FILE.exists():
            return self._ensure_local_db()
        with LOCAL_DB_FILE.open("r", encoding="utf-8") as f:
            return json.load(f)

    def _save_local_db(self, data: dict[str, Any]) -> None:
        with LOCAL_DB_FILE.open("w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)

    # -- Users CRUD --
    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        email = email.strip().lower()
        if self.mode == "dynamodb":
            resp = self.users_table.get_item(Key={"email": email})
            item = resp.get("Item")
            return from_dynamo_value(item) if item else None
        db = self._load_local_db()
        user = db["users"].get(email)
        return copy.deepcopy(user) if user else None

    def create_user(self, user: dict[str, Any]) -> None:
        email = user["email"].strip().lower()
        user["email"] = email
        if self.mode == "dynamodb":
            self.users_table.put_item(
                Item=to_dynamo_value(user),
                ConditionExpression="attribute_not_exists(email)",
            )
            return
        db = self._load_local_db()
        if email in db["users"]:
            raise ValueError("An account with this email already exists.")
        db["users"][email] = user
        self._save_local_db(db)

    # -- Products CRUD --
    def list_products(self) -> list[dict[str, Any]]:
        if self.mode == "dynamodb":
            items: list[dict[str, Any]] = []
            resp = self.products_table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = self.products_table.scan(
                    ExclusiveStartKey=resp["LastEvaluatedKey"]
                )
                items.extend(resp.get("Items", []))
            return [from_dynamo_value(i) for i in items]

        db = self._load_local_db()
        return [copy.deepcopy(v) for v in db["products"].values()]

    def get_product(self, product_id: str) -> dict[str, Any] | None:
        if self.mode == "dynamodb":
            resp = self.products_table.get_item(Key={"product_id": product_id})
            item = resp.get("Item")
            return from_dynamo_value(item) if item else None
        db = self._load_local_db()
        p = db["products"].get(product_id)
        return copy.deepcopy(p) if p else None

    def put_product(self, product: dict[str, Any]) -> None:
        if self.mode == "dynamodb":
            self.products_table.put_item(Item=to_dynamo_value(product))
            return
        db = self._load_local_db()
        db["products"][product["product_id"]] = product
        self._save_local_db(db)

    def delete_product(self, product_id: str) -> None:
        if self.mode == "dynamodb":
            self.products_table.delete_item(Key={"product_id": product_id})
            return
        db = self._load_local_db()
        db["products"].pop(product_id, None)
        self._save_local_db(db)

    def decrement_stock(self, product_id: str, quantity: int) -> bool:
        product = self.get_product(product_id)
        if not product or int(product.get("stock", 0)) < quantity:
            return False

        if self.mode == "dynamodb":
            try:
                self.products_table.update_item(
                    Key={"product_id": product_id},
                    UpdateExpression="SET stock = stock - :qty",
                    ConditionExpression="stock >= :qty",
                    ExpressionAttributeValues={":qty": int(quantity)},
                )
                return True
            except ClientError:
                return False

        db = self._load_local_db()
        if product_id in db["products"] and db["products"][product_id]["stock"] >= quantity:
            db["products"][product_id]["stock"] -= quantity
            self._save_local_db(db)
            return True
        return False

    def seed_products_and_users(self) -> dict[str, int]:
        """Populate starter catalog and upgrade legacy SVG seed entries."""
        now = utc_now_iso()
        added_products = 0
        for item in SEED_PRODUCTS:
            existing = self.get_product(item["product_id"])
            if not existing or str(existing.get("image_url", "")).startswith("svg:") or "color_options" not in existing:
                record = copy.deepcopy(item)
                record["created_at"] = existing.get("created_at", now) if existing else now
                if existing and "stock" in existing:
                    record["stock"] = existing["stock"]
                self.put_product(record)
                added_products += 1

        added_users = 0
        defaults = _default_local_db()["users"]
        for email, u in defaults.items():
            if not self.get_user_by_email(email):
                try:
                    self.create_user(u)
                    added_users += 1
                except Exception:
                    pass
        return {"products_added": added_products, "users_added": added_users}

    # -- Cart CRUD --
    def get_cart_items(self, user_email: str) -> list[dict[str, Any]]:
        user_email = user_email.strip().lower()
        if self.mode == "dynamodb":
            resp = self.cart_table.query(
                KeyConditionExpression=Key("user_email").eq(user_email)
            )
            return [from_dynamo_value(i) for i in resp.get("Items", [])]

        db = self._load_local_db()
        user_cart = db["carts"].get(user_email, {})
        return [copy.deepcopy(v) for v in user_cart.values()]

    def upsert_cart_item(self, user_email: str, item: dict[str, Any]) -> None:
        user_email = user_email.strip().lower()
        item["user_email"] = user_email
        item["updated_at"] = utc_now_iso()
        if self.mode == "dynamodb":
            self.cart_table.put_item(Item=to_dynamo_value(item))
            return

        db = self._load_local_db()
        db["carts"].setdefault(user_email, {})[item["product_id"]] = item
        self._save_local_db(db)

    def remove_cart_item(self, user_email: str, product_id: str) -> None:
        user_email = user_email.strip().lower()
        if self.mode == "dynamodb":
            self.cart_table.delete_item(
                Key={"user_email": user_email, "product_id": product_id}
            )
            return

        db = self._load_local_db()
        if user_email in db["carts"]:
            db["carts"][user_email].pop(product_id, None)
            self._save_local_db(db)

    def clear_cart(self, user_email: str) -> None:
        user_email = user_email.strip().lower()
        if self.mode == "dynamodb":
            items = self.get_cart_items(user_email)
            with self.cart_table.batch_writer() as batch:
                for it in items:
                    batch.delete_item(
                        Key={"user_email": user_email, "product_id": it["product_id"]}
                    )
            return

        db = self._load_local_db()
        db["carts"][user_email] = {}
        self._save_local_db(db)

    # -- Orders CRUD --
    def create_order(self, order: dict[str, Any]) -> None:
        order["user_email"] = order["user_email"].strip().lower()
        if self.mode == "dynamodb":
            self.orders_table.put_item(Item=to_dynamo_value(order))
            return

        db = self._load_local_db()
        db["orders"].setdefault(order["user_email"], {})[order["order_id"]] = order
        self._save_local_db(db)

    def list_orders_for_user(self, user_email: str) -> list[dict[str, Any]]:
        user_email = user_email.strip().lower()
        if self.mode == "dynamodb":
            resp = self.orders_table.query(
                KeyConditionExpression=Key("user_email").eq(user_email)
            )
            orders = [from_dynamo_value(i) for i in resp.get("Items", [])]
        else:
            db = self._load_local_db()
            orders = [
                copy.deepcopy(v) for v in db["orders"].get(user_email, {}).values()
            ]
        orders.sort(key=lambda o: o.get("created_at", ""), reverse=True)
        return orders

    def list_all_orders(self) -> list[dict[str, Any]]:
        if self.mode == "dynamodb":
            items: list[dict[str, Any]] = []
            resp = self.orders_table.scan()
            items.extend(resp.get("Items", []))
            while "LastEvaluatedKey" in resp:
                resp = self.orders_table.scan(
                    ExclusiveStartKey=resp["LastEvaluatedKey"]
                )
                items.extend(resp.get("Items", []))
            orders = [from_dynamo_value(i) for i in items]
        else:
            db = self._load_local_db()
            orders = []
            for user_orders in db["orders"].values():
                orders.extend(copy.deepcopy(v) for v in user_orders.values())
        orders.sort(key=lambda o: o.get("created_at", ""), reverse=True)
        return orders

    def update_order_status(
        self, user_email: str, order_id: str, new_status: str
    ) -> dict[str, Any] | None:
        user_email = user_email.strip().lower()
        if self.mode == "dynamodb":
            resp = self.orders_table.update_item(
                Key={"user_email": user_email, "order_id": order_id},
                UpdateExpression="SET #st = :status, updated_at = :ts",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":status": new_status,
                    ":ts": utc_now_iso(),
                },
                ReturnValues="ALL_NEW",
            )
            attrs = resp.get("Attributes")
            return from_dynamo_value(attrs) if attrs else None

        db = self._load_local_db()
        order = db["orders"].get(user_email, {}).get(order_id)
        if not order:
            return None
        order["status"] = new_status
        order["updated_at"] = utc_now_iso()
        self._save_local_db(db)
        return copy.deepcopy(order)

    # -- Amazon SNS Notification Integration --
    def publish_sns_notification(
        self, subject: str, message: str, attributes: dict[str, str] | None = None
    ) -> dict[str, Any]:
        """Publish an order/status notification via Amazon SNS (or log locally)."""
        if self.mode == "dynamodb" and self.sns_client and SNS_TOPIC_ARN:
            try:
                msg_attrs = {}
                if attributes:
                    for k, v in attributes.items():
                        msg_attrs[k] = {"DataType": "String", "StringValue": str(v)}
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes=msg_attrs,
                )
                return {
                    "provider": "Amazon SNS",
                    "status": "sent",
                    "message_id": resp.get("MessageId", ""),
                    "topic_arn": SNS_TOPIC_ARN,
                }
            except (ClientError, BotoCoreError) as exc:
                return {
                    "provider": "Amazon SNS",
                    "status": "error",
                    "message_id": f"sns-error: {exc}",
                }

        # Local simulation record so checkout works seamlessly before SNS ARN is set
        simulated_id = f"local-sns-{uuid.uuid4().hex[:10]}"
        if self.mode == "local":
            db = self._load_local_db()
            db.setdefault("notifications", []).append(
                {
                    "message_id": simulated_id,
                    "subject": subject,
                    "message": message,
                    "attributes": attributes or {},
                    "created_at": utc_now_iso(),
                }
            )
            # Keep most recent 50 notifications
            db["notifications"] = db["notifications"][-50:]
            self._save_local_db(db)

        return {
            "provider": "Local SNS Simulator",
            "status": "simulated",
            "message_id": simulated_id,
            "topic_arn": SNS_TOPIC_ARN or "Not configured (simulated locally)",
        }

    # -- Optional AWS Lambda & Amazon SES Hooks (from project architecture) --
    def trigger_confirmation_hooks(self, order: dict[str, Any]) -> None:
        """Optionally invoke AWS Lambda or Amazon SES when configured."""
        if not BOTO3_AVAILABLE or self.mode != "dynamodb":
            return

        if LAMBDA_CONFIRM_FUNCTION and self.lambda_client:
            try:
                self.lambda_client.invoke(
                    FunctionName=LAMBDA_CONFIRM_FUNCTION,
                    InvocationType="Event",
                    Payload=json.dumps(order, default=str).encode("utf-8"),
                )
            except Exception:
                pass

        if SES_SENDER_EMAIL and self.ses_client:
            try:
                self.ses_client.send_email(
                    Source=SES_SENDER_EMAIL,
                    Destination={"ToAddresses": [order["user_email"]]},
                    Message={
                        "Subject": {
                            "Data": f"FurnishFusion Order Confirmed: {order['order_id']}"
                        },
                        "Body": {
                            "Text": {
                                "Data": (
                                    f"Thank you for shopping with FurnishFusion!\n\n"
                                    f"Order ID: {order['order_id']}\n"
                                    f"Total: ${order['total_amount']:.2f}\n"
                                    f"Status: {order['status']}\n"
                                )
                            }
                        },
                    },
                )
            except Exception:
                pass

    # -- AWS IAM / STS / EC2 / S3 Diagnostics --
    def get_aws_diagnostics(self) -> dict[str, Any]:
        iam_identity = "Local Dev Mode (No IAM credentials active)"
        iam_arn = None
        if BOTO3_AVAILABLE and self.sts_client:
            try:
                ident = self.sts_client.get_caller_identity()
                iam_identity = ident.get("Account", "Unknown")
                iam_arn = ident.get("Arn", "Unknown")
            except Exception as exc:
                iam_identity = f"Not authenticated ({type(exc).__name__})"

        ec2_instance_id = _get_ec2_instance_id()
        return {
            "storage_mode": self.mode,
            "region": AWS_REGION,
            "boto3_installed": BOTO3_AVAILABLE,
            "init_note": self.init_error,
            "tables": {
                "users": USERS_TABLE_NAME,
                "products": PRODUCTS_TABLE_NAME,
                "cart": CART_TABLE_NAME,
                "orders": ORDERS_TABLE_NAME,
            },
            "sns_topic_arn": SNS_TOPIC_ARN or "Not configured",
            "s3_bucket": S3_BUCKET_NAME or "Not configured (using built-in SVG art)",
            "iam_account": iam_identity,
            "iam_arn": iam_arn or "N/A",
            "ec2_instance_id": ec2_instance_id or "Localhost / Non-EC2 environment",
        }


def _get_ec2_instance_id() -> str | None:
    """Query EC2 IMDSv2 safely with a tiny timeout for ELB instance identification."""
    try:
        token_req = urllib.request.Request(
            "http://169.254.169.254/latest/api/token",
            method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
        )
        with urllib.request.urlopen(token_req, timeout=0.3) as resp:
            token = resp.read().decode("utf-8")

        id_req = urllib.request.Request(
            "http://169.254.169.254/latest/meta-data/instance-id",
            headers={"X-aws-ec2-metadata-token": token},
        )
        with urllib.request.urlopen(id_req, timeout=0.3) as resp:
            return resp.read().decode("utf-8")
    except Exception:
        return None


aws = AWSServiceManager()


# ---------------------------------------------------------------------------
# Helpers: Authentication, Cart Sync, Filtering & Image URL Resolution
# ---------------------------------------------------------------------------


def current_user() -> dict[str, Any] | None:
    email = session.get("user_email")
    if not email:
        return None
    return {
        "email": email,
        "user_id": session.get("user_id", ""),
        "full_name": session.get("full_name", "Guest"),
        "role": session.get("role", "customer"),
    }


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user():
            flash("Please sign in to continue.", "info")
            return redirect(url_for("login", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            flash("Please sign in with an administrator account.", "info")
            return redirect(url_for("login", next=request.path))
        if user.get("role") != "admin":
            flash("Administrator access is required for collection management.", "error")
            return redirect(url_for("index"))
        return fn(*args, **kwargs)

    return wrapper


def resolve_product_image(image_url: str | None) -> str:
    """Resolve S3 relative keys, local /media/ assets, or external HTTPS photo URLs."""
    if not image_url:
        return "/media/sofa_emerald"
    if image_url.startswith(("http://", "https://", "/media/", "svg:")):
        return image_url
    if S3_BUCKET_NAME:
        clean_key = image_url.lstrip("/")
        return f"https://{S3_BUCKET_NAME}.s3.{AWS_REGION}.amazonaws.com/{clean_key}"
    return "/media/sofa_emerald"


def resolve_color_options(product: dict[str, Any]) -> list[dict[str, str]]:
    """Return normalized color swatch options with resolved photo URLs."""
    base_img = resolve_product_image(product.get("image_url"))
    raw_opts = product.get("color_options") or []
    if not raw_opts:
        return [
            {
                "name": product.get("color", "Natural"),
                "hex": "#8B6F56",
                "family": product.get("color_family", "Wood & Cognac"),
                "image_url": base_img,
            }
        ]
    resolved = []
    for opt in raw_opts:
        resolved.append(
            {
                "name": str(opt.get("name", product.get("color", "Natural"))),
                "hex": str(opt.get("hex", "#8B6F56")),
                "family": str(opt.get("family", product.get("color_family", "Wood & Cognac"))),
                "image_url": resolve_product_image(opt.get("image_url")) if opt.get("image_url") else base_img,
            }
        )
    return resolved


def get_active_cart_items() -> list[dict[str, Any]]:
    """Return cart items from DynamoDB (logged-in) or Flask session (guest)."""
    user = current_user()
    if user:
        items = aws.get_cart_items(user["email"])
    else:
        guest_cart: dict[str, dict[str, Any]] = session.get("guest_cart", {})
        items = list(guest_cart.values())

    # Enrich with latest product stock & resolved image
    enriched = []
    for item in items:
        product = aws.get_product(item["product_id"])
        if not product:
            continue
        qty = max(1, int(item.get("quantity", 1)))
        unit_price = float(product.get("price", item.get("unit_price", 0)))
        chosen_color = item.get("selected_color") or product.get("color", "")
        chosen_img = item.get("image_url") or product.get("image_url")
        enriched.append(
            {
                "product_id": product["product_id"],
                "product_name": product["name"],
                "category": product.get("category", ""),
                "collection": product.get("collection", ""),
                "color": chosen_color,
                "unit_price": unit_price,
                "quantity": qty,
                "line_total": round(unit_price * qty, 2),
                "stock": int(product.get("stock", 0)),
                "image_url": resolve_product_image(chosen_img),
            }
        )
    enriched.sort(key=lambda x: x["product_name"])
    return enriched


def calculate_totals(cart_items: list[dict[str, Any]]) -> dict[str, float]:
    subtotal = round(sum(i["line_total"] for i in cart_items), 2)
    shipping_fee = 0.0 if subtotal == 0 or subtotal >= 1000 else 49.00
    tax = round(subtotal * 0.08, 2)
    total = round(subtotal + shipping_fee + tax, 2)
    return {
        "subtotal": subtotal,
        "shipping_fee": shipping_fee,
        "tax": tax,
        "total": total,
    }


def merge_guest_cart_into_user(user_email: str) -> None:
    guest_cart: dict[str, dict[str, Any]] = session.pop("guest_cart", {})
    if not guest_cart:
        return
    existing = {i["product_id"]: i for i in aws.get_cart_items(user_email)}
    for pid, item in guest_cart.items():
        if pid in existing:
            new_qty = int(existing[pid]["quantity"]) + int(item.get("quantity", 1))
            existing[pid]["quantity"] = new_qty
            aws.upsert_cart_item(user_email, existing[pid])
        else:
            aws.upsert_cart_item(user_email, item)


def filter_products(products: list[dict[str, Any]], params: dict[str, Any]) -> list[dict[str, Any]]:
    q = str(params.get("q", "")).strip().lower()
    category = str(params.get("category", "")).strip()
    collection = str(params.get("collection", "")).strip()
    color_family = str(params.get("color_family", "")).strip()
    material = str(params.get("material", "")).strip().lower()
    in_stock = str(params.get("in_stock", "")).strip().lower() in ("1", "true", "on", "yes")
    sort = str(params.get("sort", "featured")).strip()

    try:
        min_price = float(params["min_price"]) if params.get("min_price") else None
    except ValueError:
        min_price = None
    try:
        max_price = float(params["max_price"]) if params.get("max_price") else None
    except ValueError:
        max_price = None

    filtered = []
    for p in products:
        price = float(p.get("price", 0))
        color_opts = resolve_color_options(p)
        opt_families = {o["family"] for o in color_opts}
        if p.get("color_family"):
            opt_families.add(p["color_family"])
        opt_names = " ".join(o["name"] for o in color_opts)

        if category and category != "All" and p.get("category") != category:
            continue
        if collection and collection != "All" and p.get("collection") != collection:
            continue
        if color_family and color_family != "All" and color_family not in opt_families:
            continue
        if material and material not in p.get("material", "").lower():
            continue
        if in_stock and int(p.get("stock", 0)) <= 0:
            continue
        if min_price is not None and price < min_price:
            continue
        if max_price is not None and price > max_price:
            continue
        if q:
            haystack = " ".join(
                [
                    str(p.get("name", "")),
                    str(p.get("description", "")),
                    str(p.get("category", "")),
                    str(p.get("collection", "")),
                    str(p.get("material", "")),
                    str(p.get("color", "")),
                    opt_names,
                ]
            ).lower()
            if q not in haystack:
                continue
        item = copy.deepcopy(p)
        item["resolved_image"] = resolve_product_image(p.get("image_url"))
        item["resolved_colors"] = color_opts
        filtered.append(item)

    if sort == "price_asc":
        filtered.sort(key=lambda x: float(x.get("price", 0)))
    elif sort == "price_desc":
        filtered.sort(key=lambda x: float(x.get("price", 0)), reverse=True)
    elif sort == "rating":
        filtered.sort(key=lambda x: float(x.get("rating", 0)), reverse=True)
    elif sort == "newest":
        filtered.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    else:
        filtered.sort(
            key=lambda x: (bool(x.get("featured", False)), float(x.get("rating", 0))),
            reverse=True,
        )

    return filtered


@app.context_processor
def inject_globals():
    cart_items = get_active_cart_items()
    cart_count = sum(i["quantity"] for i in cart_items)
    return {
        "current_user": current_user(),
        "cart_count": cart_count,
        "categories": CATEGORIES,
        "collections": COLLECTIONS,
        "color_families": COLOR_FAMILIES,
        "storage_mode": aws.mode,
    }


@app.route("/media/<media_key>")
def serve_media(media_key: str):
    """Serve bundled photorealistic furniture images without needing a static/ folder."""
    raw_bytes = MEDIA_STORE.get(media_key)
    if not raw_bytes:
        abort(404)
    return Response(
        raw_bytes,
        mimetype="image/jpeg",
        headers={"Cache-Control": "public, max-age=86400"},
    )


# ---------------------------------------------------------------------------
# Storefront & Product Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    all_products = aws.list_products()
    filters = {
        "q": request.args.get("q", ""),
        "category": request.args.get("category", "All"),
        "collection": request.args.get("collection", "All"),
        "color_family": request.args.get("color_family", "All"),
        "material": request.args.get("material", ""),
        "min_price": request.args.get("min_price", ""),
        "max_price": request.args.get("max_price", ""),
        "in_stock": request.args.get("in_stock", ""),
        "sort": request.args.get("sort", "featured"),
    }
    products = filter_products(all_products, filters)
    return render_template(
        "index.html",
        products=products,
        total_catalog_count=len(all_products),
        filters=filters,
    )


@app.route("/api/products")
def api_products():
    all_products = aws.list_products()
    products = filter_products(all_products, request.args)
    return jsonify({"count": len(products), "products": products})


@app.route("/product/<product_id>")
def product_detail(product_id: str):
    product = aws.get_product(product_id)
    if not product:
        flash("That furniture piece could not be found.", "error")
        return redirect(url_for("index"))

    product["resolved_image"] = resolve_product_image(product.get("image_url"))
    product["resolved_colors"] = resolve_color_options(product)
    related = [
        {
            **p,
            "resolved_image": resolve_product_image(p.get("image_url")),
            "resolved_colors": resolve_color_options(p),
        }
        for p in aws.list_products()
        if p["product_id"] != product_id
        and (
            p.get("category") == product.get("category")
            or p.get("collection") == product.get("collection")
        )
    ][:4]
    return render_template("product_detail.html", product=product, related=related)


# ---------------------------------------------------------------------------
# Authentication Routes
# ---------------------------------------------------------------------------


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        next_url = request.form.get("next") or request.args.get("next") or url_for("index")

        user = aws.get_user_by_email(email)
        if not user or not check_password_hash(user["password_hash"], password):
            flash("Invalid email or password. Please try again.", "error")
            return render_template("login.html", email=email)

        session["user_email"] = user["email"]
        session["user_id"] = user["user_id"]
        session["full_name"] = user["full_name"]
        session["role"] = user.get("role", "customer")
        merge_guest_cart_into_user(user["email"])

        flash(f"Welcome back, {user['full_name']}!", "success")
        if not next_url.startswith("/"):
            next_url = url_for("index")
        return redirect(next_url)

    return render_template("login.html", email="")


@app.route("/register", methods=["GET", "POST"])
def register():
    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if not full_name or not email or not password:
            flash("Full name, email, and password are required.", "error")
            return render_template("register.html", full_name=full_name, email=email, phone=phone)

        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "error")
            return render_template("register.html", full_name=full_name, email=email, phone=phone)

        if password != confirm_password:
            flash("Passwords do not match.", "error")
            return render_template("register.html", full_name=full_name, email=email, phone=phone)

        if aws.get_user_by_email(email):
            flash("An account with that email already exists. Please sign in.", "error")
            return redirect(url_for("login"))

        new_user = {
            "email": email,
            "user_id": f"usr-{uuid.uuid4().hex[:10]}",
            "full_name": full_name,
            "phone": phone,
            "password_hash": generate_password_hash(password),
            "role": "customer",
            "created_at": utc_now_iso(),
        }
        aws.create_user(new_user)

        session["user_email"] = new_user["email"]
        session["user_id"] = new_user["user_id"]
        session["full_name"] = new_user["full_name"]
        session["role"] = "customer"
        merge_guest_cart_into_user(new_user["email"])

        flash("Account created! Welcome to FurnishFusion.", "success")
        return redirect(url_for("index"))

    return render_template("register.html", full_name="", email="", phone="")


@app.route("/logout", methods=["GET", "POST"])
def logout():
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Shopping Cart Routes
# ---------------------------------------------------------------------------


@app.route("/cart")
def cart():
    items = get_active_cart_items()
    totals = calculate_totals(items)
    return render_template("cart.html", items=items, totals=totals)


@app.route("/cart/add", methods=["POST"])
def cart_add():
    wants_json = request.is_json or request.headers.get("X-Requested-With") == "XMLHttpRequest"
    payload = request.get_json(silent=True) if request.is_json else request.form

    product_id = str(payload.get("product_id", "")).strip()
    selected_color = str(payload.get("color", "")).strip()
    try:
        quantity = max(1, int(payload.get("quantity", 1)))
    except (ValueError, TypeError):
        quantity = 1

    product = aws.get_product(product_id)
    if not product:
        if wants_json:
            return jsonify({"ok": False, "error": "Product not found."}), 404
        flash("Product not found.", "error")
        return redirect(url_for("index"))

    available_stock = int(product.get("stock", 0))
    if available_stock <= 0:
        if wants_json:
            return jsonify({"ok": False, "error": "This item is currently out of stock."}), 400
        flash("This item is currently out of stock.", "error")
        return redirect(request.referrer or url_for("index"))

    color_opts = resolve_color_options(product)
    chosen_opt = next((o for o in color_opts if o["name"].lower() == selected_color.lower()), None)
    final_color = chosen_opt["name"] if chosen_opt else (selected_color or product.get("color", ""))
    final_img = chosen_opt["image_url"] if chosen_opt else product.get("image_url", "/media/sofa_emerald")

    user = current_user()
    if user:
        existing_items = {i["product_id"]: i for i in aws.get_cart_items(user["email"])}
        current_qty = int(existing_items.get(product_id, {}).get("quantity", 0))
        new_qty = min(available_stock, current_qty + quantity)
        aws.upsert_cart_item(
            user["email"],
            {
                "product_id": product_id,
                "product_name": product["name"],
                "selected_color": final_color,
                "unit_price": float(product["price"]),
                "quantity": new_qty,
                "image_url": final_img,
            },
        )
    else:
        guest_cart = session.get("guest_cart", {})
        current_qty = int(guest_cart.get(product_id, {}).get("quantity", 0))
        new_qty = min(available_stock, current_qty + quantity)
        guest_cart[product_id] = {
            "product_id": product_id,
            "product_name": product["name"],
            "selected_color": final_color,
            "unit_price": float(product["price"]),
            "quantity": new_qty,
            "image_url": final_img,
        }
        session["guest_cart"] = guest_cart
        session.modified = True

    cart_count = sum(i["quantity"] for i in get_active_cart_items())
    if wants_json:
        return jsonify(
            {
                "ok": True,
                "message": f"Added {product['name']} ({final_color}) to your cart.",
                "cart_count": cart_count,
            }
        )

    flash(f"Added {product['name']} ({final_color}) to your cart.", "success")
    return redirect(request.referrer or url_for("cart"))


@app.route("/cart/update", methods=["POST"])
def cart_update():
    product_id = request.form.get("product_id", "").strip()
    action = request.form.get("action", "set")
    product = aws.get_product(product_id)
    if not product:
        flash("Product not found.", "error")
        return redirect(url_for("cart"))

    max_stock = int(product.get("stock", 0))
    user = current_user()

    if user:
        existing = {i["product_id"]: i for i in aws.get_cart_items(user["email"])}
        item = existing.get(product_id)
        if not item:
            return redirect(url_for("cart"))
        qty = int(item["quantity"])
    else:
        guest_cart = session.get("guest_cart", {})
        item = guest_cart.get(product_id)
        if not item:
            return redirect(url_for("cart"))
        qty = int(item["quantity"])

    if action == "inc":
        qty += 1
    elif action == "dec":
        qty -= 1
    else:
        try:
            qty = int(request.form.get("quantity", qty))
        except ValueError:
            pass

    if qty <= 0:
        if user:
            aws.remove_cart_item(user["email"], product_id)
        else:
            session["guest_cart"].pop(product_id, None)
            session.modified = True
        flash(f"Removed {product['name']} from your cart.", "info")
        return redirect(url_for("cart"))

    qty = min(qty, max(1, max_stock))
    item["quantity"] = qty
    item["unit_price"] = float(product["price"])
    if user:
        aws.upsert_cart_item(user["email"], item)
    else:
        session["guest_cart"][product_id] = item
        session.modified = True

    return redirect(url_for("cart"))


@app.route("/cart/remove", methods=["POST"])
def cart_remove():
    product_id = request.form.get("product_id", "").strip()
    user = current_user()
    if user:
        aws.remove_cart_item(user["email"], product_id)
    else:
        session.get("guest_cart", {}).pop(product_id, None)
        session.modified = True
    flash("Item removed from your cart.", "info")
    return redirect(url_for("cart"))


@app.route("/cart/clear", methods=["POST"])
def cart_clear():
    user = current_user()
    if user:
        aws.clear_cart(user["email"])
    else:
        session.pop("guest_cart", None)
    flash("Your cart has been cleared.", "info")
    return redirect(url_for("cart"))


# ---------------------------------------------------------------------------
# Checkout & Orders Routes (with Amazon SNS Notifications)
# ---------------------------------------------------------------------------


@app.route("/checkout", methods=["GET", "POST"])
@login_required
def checkout():
    user = current_user()
    items = get_active_cart_items()
    if not items:
        flash("Your cart is empty. Browse our catalog to add furniture first.", "info")
        return redirect(url_for("index"))

    totals = calculate_totals(items)
    user_record = aws.get_user_by_email(user["email"]) or {}

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        phone = request.form.get("phone", "").strip()
        street = request.form.get("street", "").strip()
        city = request.form.get("city", "").strip()
        state = request.form.get("state", "").strip()
        postal_code = request.form.get("postal_code", "").strip()
        country = request.form.get("country", "United States").strip()
        payment_method = request.form.get("payment_method", "Credit Card").strip()

        if not all([full_name, phone, street, city, state, postal_code]):
            flash("Please complete all shipping address fields.", "error")
            return render_template(
                "checkout.html", items=items, totals=totals, user_record=user_record
            )

        # Verify stock before committing order
        for item in items:
            live_product = aws.get_product(item["product_id"])
            if not live_product or int(live_product.get("stock", 0)) < item["quantity"]:
                flash(
                    f"Sorry, insufficient stock for {item['product_name']}. Please adjust quantity.",
                    "error",
                )
                return redirect(url_for("cart"))

        for item in items:
            if not aws.decrement_stock(item["product_id"], item["quantity"]):
                flash(
                    f"Stock changed for {item['product_name']}. Please review your cart.",
                    "error",
                )
                return redirect(url_for("cart"))

        order_id = f"ORD-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
        order_items = [
            {
                "product_id": i["product_id"],
                "product_name": i["product_name"],
                "color": i.get("color", ""),
                "unit_price": i["unit_price"],
                "quantity": i["quantity"],
                "line_total": i["line_total"],
            }
            for i in items
        ]

        # Trigger Amazon SNS automated checkout notification
        item_lines = "\n".join(
            f" - {i['product_name']} x{i['quantity']} (${i['line_total']:.2f})"
            for i in order_items
        )
        sns_subject = f"FurnishFusion Order Confirmed - {order_id}"
        sns_message = (
            f"Hello {full_name},\n\n"
            f"Your FurnishFusion order {order_id} has been confirmed!\n\n"
            f"Items Ordered:\n{item_lines}\n\n"
            f"Subtotal: ${totals['subtotal']:.2f}\n"
            f"Shipping: ${totals['shipping_fee']:.2f}\n"
            f"Tax: ${totals['tax']:.2f}\n"
            f"Total Charged: ${totals['total']:.2f}\n\n"
            f"Shipping To: {street}, {city}, {state} {postal_code}, {country}\n"
            f"Thank you for furnishing your space with FurnishFusion."
        )
        sns_result = aws.publish_sns_notification(
            subject=sns_subject,
            message=sns_message,
            attributes={"order_id": order_id, "customer_email": user["email"]},
        )

        order = {
            "user_email": user["email"],
            "order_id": order_id,
            "customer_name": full_name,
            "items": order_items,
            "subtotal": totals["subtotal"],
            "shipping_fee": totals["shipping_fee"],
            "tax": totals["tax"],
            "total_amount": totals["total"],
            "shipping_address": {
                "full_name": full_name,
                "phone": phone,
                "street": street,
                "city": city,
                "state": state,
                "postal_code": postal_code,
                "country": country,
            },
            "payment_method": payment_method,
            "status": "Confirmed",
            "sns_message_id": sns_result.get("message_id", ""),
            "sns_provider": sns_result.get("provider", ""),
            "created_at": utc_now_iso(),
        }
        aws.create_order(order)
        aws.clear_cart(user["email"])
        aws.trigger_confirmation_hooks(order)

        flash(
            f"Order {order_id} placed! Notification sent via {sns_result['provider']}.",
            "success",
        )
        return redirect(url_for("orders", placed=order_id))

    return render_template(
        "checkout.html", items=items, totals=totals, user_record=user_record
    )


@app.route("/orders")
@login_required
def orders():
    user = current_user()
    placed_id = request.args.get("placed", "")
    user_orders = aws.list_orders_for_user(user["email"])
    return render_template(
        "orders.html", orders=user_orders, placed_id=placed_id
    )


# ---------------------------------------------------------------------------
# Admin / Collection Management Routes
# ---------------------------------------------------------------------------


@app.route("/admin")
@admin_required
def admin_dashboard():
    products = aws.list_products()
    products.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    for p in products:
        p["resolved_image"] = resolve_product_image(p.get("image_url"))

    all_orders = aws.list_all_orders()
    total_revenue = round(sum(float(o.get("total_amount", 0)) for o in all_orders), 2)
    low_stock_count = sum(1 for p in products if int(p.get("stock", 0)) <= 5)
    diagnostics = aws.get_aws_diagnostics()

    return render_template(
        "admin.html",
        products=products,
        orders=all_orders,
        order_statuses=ORDER_STATUSES,
        total_revenue=total_revenue,
        low_stock_count=low_stock_count,
        diagnostics=diagnostics,
    )


@app.route("/admin/products/create", methods=["POST"])
@admin_required
def admin_create_product():
    name = request.form.get("name", "").strip()
    category = request.form.get("category", CATEGORIES[0]).strip()
    collection = request.form.get("collection", COLLECTIONS[0]).strip()
    material = request.form.get("material", "").strip()
    dimensions = request.form.get("dimensions", "").strip()
    color = request.form.get("color", "").strip()
    image_url = request.form.get("image_url", "svg:sofa").strip() or "svg:sofa"
    description = request.form.get("description", "").strip()
    featured = request.form.get("featured") in ("1", "true", "on", "yes")

    try:
        price = round(float(request.form.get("price", 0)), 2)
        stock = max(0, int(request.form.get("stock", 0)))
    except ValueError:
        flash("Price and stock must be valid numbers.", "error")
        return redirect(url_for("admin_dashboard"))

    if not name or price <= 0:
        flash("Product name and a positive price are required.", "error")
        return redirect(url_for("admin_dashboard"))

    product = {
        "product_id": f"ff-{uuid.uuid4().hex[:8]}",
        "name": name,
        "category": category,
        "collection": collection,
        "material": material or "Solid Wood & Upholstery",
        "dimensions": dimensions or "Standard Dimensions",
        "color": color or "Natural",
        "price": price,
        "stock": stock,
        "rating": 4.8,
        "featured": featured,
        "image_url": image_url,
        "description": description or f"Handcrafted {name} from our {collection} collection.",
        "created_at": utc_now_iso(),
    }
    aws.put_product(product)
    flash(f"Added '{name}' to the FurnishFusion catalog.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/products/<product_id>/update", methods=["POST"])
@admin_required
def admin_update_product(product_id: str):
    existing = aws.get_product(product_id)
    if not existing:
        flash("Product not found.", "error")
        return redirect(url_for("admin_dashboard"))

    try:
        price = round(float(request.form.get("price", existing["price"])), 2)
        stock = max(0, int(request.form.get("stock", existing["stock"])))
    except ValueError:
        flash("Invalid price or stock value.", "error")
        return redirect(url_for("admin_dashboard"))

    existing["name"] = request.form.get("name", existing["name"]).strip() or existing["name"]
    existing["category"] = request.form.get("category", existing["category"]).strip()
    existing["collection"] = request.form.get("collection", existing["collection"]).strip()
    existing["price"] = price
    existing["stock"] = stock
    existing["featured"] = request.form.get("featured") in ("1", "true", "on", "yes")
    existing["description"] = request.form.get("description", existing.get("description", "")).strip()
    image_url = request.form.get("image_url", existing.get("image_url", "svg:sofa")).strip()
    if image_url:
        existing["image_url"] = image_url

    aws.put_product(existing)
    flash(f"Updated '{existing['name']}'.", "success")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/products/<product_id>/delete", methods=["POST"])
@admin_required
def admin_delete_product(product_id: str):
    aws.delete_product(product_id)
    flash("Product removed from catalog.", "info")
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/orders/status", methods=["POST"])
@admin_required
def admin_update_order_status():
    user_email = request.form.get("user_email", "").strip()
    order_id = request.form.get("order_id", "").strip()
    new_status = request.form.get("status", "").strip()

    if new_status not in ORDER_STATUSES:
        flash("Invalid order status.", "error")
        return redirect(url_for("admin_dashboard"))

    updated = aws.update_order_status(user_email, order_id, new_status)
    if not updated:
        flash("Order could not be found.", "error")
        return redirect(url_for("admin_dashboard"))

    sns_res = aws.publish_sns_notification(
        subject=f"FurnishFusion Order {order_id} Update: {new_status}",
        message=(
            f"Hello,\n\nYour FurnishFusion order {order_id} status is now: {new_status}.\n"
            f"Thank you for shopping with us."
        ),
        attributes={"order_id": order_id, "status": new_status},
    )
    flash(
        f"Order {order_id} updated to {new_status} ({sns_res['provider']}).",
        "success",
    )
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/seed", methods=["POST"])
@admin_required
def admin_seed():
    counts = aws.seed_products_and_users()
    flash(
        f"Seeded {counts['products_added']} products and {counts['users_added']} users.",
        "success",
    )
    return redirect(url_for("admin_dashboard"))


# ---------------------------------------------------------------------------
# AWS Elastic Load Balancer (ELB) Health Check Endpoint
# ---------------------------------------------------------------------------


@app.route("/health")
def health():
    diag = aws.get_aws_diagnostics()
    return jsonify(
        {
            "status": "healthy",
            "service": "FurnishFusion",
            "timestamp": utc_now_iso(),
            "storage_mode": diag["storage_mode"],
            "region": diag["region"],
            "ec2_instance_id": diag["ec2_instance_id"],
            "iam_account": diag["iam_account"],
        }
    ), 200


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the FurnishFusion Flask server.")
    parser.add_argument(
        "--seed-aws",
        action="store_true",
        help="Seed starter furniture catalog and demo users into active storage backend.",
    )
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "5000")))
    args = parser.parse_args()

    if args.seed_aws:
        result = aws.seed_products_and_users()
        print(
            f"[FurnishFusion Seed] Mode={aws.mode} | "
            f"Products added={result['products_added']} | Users added={result['users_added']}"
        )

    print(
        f"Starting FurnishFusion [Storage Mode: {aws.mode.upper()} | Region: {AWS_REGION}]"
    )
    print(f"Preview URL: http://127.0.0.1:{args.port}  (Leave this terminal running while viewing)")
    if aws.init_error:
        print(f"Info: Using local demo database ({aws.init_error})")

    app.run(
        host=args.host,
        port=args.port,
        debug=os.environ.get("FLASK_DEBUG", "false").lower() == "true",
    )
