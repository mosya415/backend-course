from models import Listing


def predict_violation(listing: Listing) -> bool:
    return not listing.is_verified_seller and listing.images_qty == 0
