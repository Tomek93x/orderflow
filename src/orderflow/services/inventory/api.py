from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from sqlalchemy import select

from orderflow.services.inventory.models import Product, Reservation
from orderflow.shared.runtime import SessionDep

router = APIRouter(tags=["inventory"])


class ProductOut(BaseModel):
    sku: str
    name: str
    description: str
    category: str
    emoji: str
    price_minor: int
    stock: int


class ReservationOut(BaseModel):
    order_id: UUID
    status: str
    items: list[dict[str, object]]


@router.get("/products")
async def list_products(session: SessionDep) -> list[ProductOut]:
    products = await session.scalars(select(Product).order_by(Product.position, Product.sku))
    return [ProductOut.model_validate(p, from_attributes=True) for p in products]


@router.get("/products/{sku}")
async def get_product(sku: str, session: SessionDep) -> ProductOut:
    product = await session.get(Product, sku)
    if product is None:
        raise HTTPException(404, "product not found")
    return ProductOut.model_validate(product, from_attributes=True)


@router.get("/reservations/{order_id}")
async def get_reservation(order_id: UUID, session: SessionDep) -> ReservationOut:
    reservation = await session.get(Reservation, order_id)
    if reservation is None:
        raise HTTPException(404, "reservation not found")
    return ReservationOut.model_validate(reservation, from_attributes=True)
