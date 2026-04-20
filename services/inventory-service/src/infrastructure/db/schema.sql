CREATE TYPE seat_status AS ENUM ('AVAILABLE', 'LOCKED', 'SOLD');

CREATE TABLE IF NOT EXISTS seats (
    id UUID PRIMARY KEY,
    status seat_status NOT NULL DEFAULT 'AVAILABLE',
    booking_id UUID,
    version INTEGER NOT NULL DEFAULT 0
);

-- Seed some seats for testing
INSERT INTO seats (id, status, version) VALUES 
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0),
(uuid_generate_v4(), 'AVAILABLE', 0);
