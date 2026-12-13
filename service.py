from repository import ModerationRulesRepository
from schemas import PredictRequest


class ModerationService:
    def __init__(self, repository: ModerationRulesRepository) -> None:
        self.repository = repository

    def predict(self, advertisement: PredictRequest) -> bool:
        if advertisement.is_verified_seller:
            return False

        minimum_images = self.repository.get_minimum_images()
        return advertisement.images_qty < minimum_images


moderation_service = ModerationService(ModerationRulesRepository())
