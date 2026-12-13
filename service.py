from asyncio import sleep
from random import uniform

from repository import ModerationRulesRepository
from schemas import PredictRequest


class ModerationService:
    def __init__(self, repository: ModerationRulesRepository) -> None:
        self.repository = repository

    async def predict(self, advertisement: PredictRequest) -> bool:
        await sleep(uniform(0.1, 6))
        if advertisement.is_verified_seller:
            return False

        minimum_images = self.repository.get_minimum_images()
        return advertisement.images_qty < minimum_images


moderation_service = ModerationService(ModerationRulesRepository())
