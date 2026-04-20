CREATE DATABASE booking_db;
CREATE DATABASE inventory_db;
CREATE DATABASE payment_db;
CREATE DATABASE saga_db;

-- Common extensions if needed
\c booking_db
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

\c inventory_db
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

\c payment_db
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

\c saga_db
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
