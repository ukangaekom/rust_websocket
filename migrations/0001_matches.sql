-- Creating matches table

CREATE TABLE IF NOT EXISTS matches(
    id SERIAL PRIMARY KEY,
    sport VARCHAR(50) NOT NULL,
    home_team VARCHAR(50) NOT NULL,
    away_team VARCHAR(50) NOT NULL,
    match_status VARCHAR(50) NOT NULL,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP NOT NULL,
    home_score SMALLINT DEFAULT 0,
    away_score SMALLINT DEFAULT 0,
    createdAt TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

