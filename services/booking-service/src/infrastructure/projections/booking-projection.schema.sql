CREATE TABLE IF NOT EXISTS booking_projections (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    seat_ids JSONB NOT NULL,
    total_price DECIMAL(12, 2) NOT NULL,
    status TEXT NOT NULL,
    version INTEGER NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_booking_projections_user_id ON booking_projections(user_id);
CREATE INDEX IF NOT EXISTS idx_booking_projections_status ON booking_projections(status);
