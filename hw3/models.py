from dataclasses import dataclass


@dataclass(frozen=True)
class User:
    id: int
    first_name: str
    last_name: str
    is_verified: bool
    violations_qty: int


@dataclass(frozen=True)
class Item:
    id: int
    seller_id: int
    name: str
    description: str
    category: int
    images_qty: int


@dataclass(frozen=True)
class Listing:
    item_id: int
    seller_id: int
    is_verified_seller: bool
    name: str
    description: str
    category: int
    images_qty: int
