-- Users table
CREATE TABLE users (
    user_id SERIAL PRIMARY KEY,
    email VARCHAR(255) NOT NULL UNIQUE
);

-- Exclusive lock table
CREATE TABLE exclusive_locks (
    lock_key VARCHAR(255) PRIMARY KEY
);
