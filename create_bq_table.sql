CREATE TABLE `project-bb885080-1abb-4cf9-9a9.gears_dataset.raw_gears_table` (
  player_id STRING,
  eliminations INT64,
  deaths INT64,
  score INT64,
  quit STRING,
  win_or_loss STRING,
  region STRING,
  event_time TIMESTAMP,
  processing_time TIMESTAMP
)

PARTITION BY DATE(event_time)
CLUSTER BY player_id;

# Bronze
SELECT * 
FROM gears_dataset.raw_gears_table;

# Silver 
CREATE VIEW gears_dataset.silver_player_stats AS
WITH CTE AS (
SELECT 
  player_id,
  SUM(eliminations) AS total_eliminations,
  SUM(deaths) AS total_deaths,
  SUM(score) AS total_score,
  SUM(CASE WHEN win_or_loss = 'Win' THEN 1 ELSE 0 END) AS win_count,
  SUM(CASE WHEN win_or_loss = 'Loss' THEN 1 ELSE 0 END) AS loss_count,
  SUM(CASE WHEN quit = 'Yes' THEN 1 ELSE 0 END) AS total_games_quit,
  region
FROM gears_dataset.raw_gears_table
GROUP BY player_id, region
)
SELECT *,
  ROUND(
    CASE 
    WHEN total_eliminations > 0 AND total_deaths > 0 THEN total_eliminations / total_deaths 
    WHEN total_eliminations > 0 AND total_deaths = 0 THEN total_eliminations
    ELSE 0 
    END
    , 2) AS kd_ratio
FROM CTE;
# Gold
CREATE TABLE gears_dataset.gold_player_leaderboard AS 
SELECT 
  *,
  ROW_NUMBER() OVER(ORDER BY total_score DESC) AS ranking
FROM gears_dataset.silver_player_stats;