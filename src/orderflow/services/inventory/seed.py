"""Demo catalogue. Idempotent: existing products are left alone (stock included)."""

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderflow.services.inventory.models import Product

PRODUCTS: list[dict[str, object]] = [
    {
        "sku": "KB-75",
        "name": "Klawiatura mechaniczna 75%",
        "category": "Peryferia",
        "emoji": "⌨️",
        "price_minor": 44900,
        "stock": 40,
        "description": "Przełączniki hot-swap, aluminiowa obudowa, podświetlenie RGB.",
    },
    {
        "sku": "MS-PRO",
        "name": "Mysz bezprzewodowa Pro",
        "category": "Peryferia",
        "emoji": "🖱️",
        "price_minor": 27900,
        "stock": 40,
        "description": "26 000 DPI, 60 g, do 90 h pracy.",
    },
    {
        "sku": "MON-27",
        "name": 'Monitor 27" 4K',
        "category": "Monitory",
        "emoji": "🖥️",
        "price_minor": 189900,
        "stock": 25,
        "description": "IPS, 144 Hz, USB-C 90 W.",
    },
    {
        "sku": "HP-ANC",
        "name": "Słuchawki z ANC",
        "category": "Audio",
        "emoji": "🎧",
        "price_minor": 79900,
        "stock": 30,
        "description": "Aktywna redukcja szumów, 40 h baterii.",
    },
    {
        "sku": "CAM-4K",
        "name": "Kamera internetowa 4K",
        "category": "Peryferia",
        "emoji": "📷",
        "price_minor": 59900,
        "stock": 30,
        "description": "Autofocus, korekcja światła, dwa mikrofony.",
    },
    {
        "sku": "DOCK-12",
        "name": "Stacja dokująca 12w1",
        "category": "Akcesoria",
        "emoji": "🔌",
        "price_minor": 64900,
        "stock": 30,
        "description": "Dwa wyjścia HDMI, 2.5 GbE, czytnik SD.",
    },
    {
        "sku": "MIC-USB",
        "name": "Mikrofon USB",
        "category": "Audio",
        "emoji": "🎙️",
        "price_minor": 39900,
        "stock": 30,
        "description": "Pojemnościowy, wzór kardioidalny, 24 bit.",
    },
    {
        "sku": "LTD-DESK",
        "name": "Biurko elektryczne (edycja limitowana)",
        "category": "Biuro",
        "emoji": "🪑",
        "price_minor": 249900,
        "stock": 3,
        "description": "Tylko 3 sztuki: dobre do sprawdzenia prawdziwego braku towaru.",
    },
]


async def seed(session: AsyncSession) -> None:
    rows = [{**p, "position": i} for i, p in enumerate(PRODUCTS)]
    await session.execute(insert(Product).values(rows).on_conflict_do_nothing())
