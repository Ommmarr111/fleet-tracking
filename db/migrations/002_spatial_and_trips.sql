-- 002: spatial index, geofences and trips.

-- Defined on the partitioned parent: Postgres builds it on every existing partition and on each new one.
CREATE INDEX ix_location_history_location ON location_history USING gist (location);

CREATE TABLE geofences (
    id          bigint                 GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        varchar(100)           NOT NULL,
    area        geometry(Polygon, 4326) NOT NULL CHECK (ST_IsValid(area)),
    created_at  timestamptz            NOT NULL DEFAULT now()
);

CREATE TABLE trips (
    id                           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vehicle_id                   integer     NOT NULL,
    destination_geofence_id      bigint      NOT NULL REFERENCES geofences (id),
    status                       varchar(16) NOT NULL DEFAULT 'active'
                                 CHECK (status IN ('active', 'arrived', 'cancelled')),
    started_at                   timestamptz NOT NULL,
    -- The first ETA computed for the trip. Kept as is, so it can be compared with the real arrival.
    initial_estimated_arrival_at timestamptz,
    arrived_at                   timestamptz,
    CHECK ((status = 'arrived') = (arrived_at IS NOT NULL))
);

-- One active trip per vehicle. Also the index arrival detection uses on every flush.
CREATE UNIQUE INDEX ux_trips_active_vehicle ON trips (vehicle_id) WHERE status = 'active';
