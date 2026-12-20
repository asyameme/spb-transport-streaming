import time

from pydantic import BaseModel


class VehicleMessage(BaseModel):

    vehicle_id: str
    label: str
    route_id: str
    lat: float
    lon: float
    speed: float | None = None
    bearing: float | None = None
    ts: int
    ingested_at: int | None = None

    def is_valid(self) -> bool:
        return bool(self.vehicle_id and self.route_id and self.lat and self.lon)

    @classmethod
    def from_entity(cls, entity) -> "VehicleMessage | None":
        vehicle = entity.vehicle
        descriptor = vehicle.vehicle
        position = vehicle.position

        if not (
            descriptor.id
            and vehicle.trip.route_id
            and position.latitude
            and position.longitude
        ) or not vehicle.HasField("timestamp"):
            return None

        speed = position.speed if position.HasField("speed") else None
        bearing = position.bearing if position.HasField("bearing") else None

        return cls(
            vehicle_id=descriptor.id,
            label=descriptor.label,
            route_id=vehicle.trip.route_id,
            lat=position.latitude,
            lon=position.longitude,
            speed=speed,
            bearing=bearing,
            ts=vehicle.timestamp,
            ingested_at=int(time.time()),
        )
